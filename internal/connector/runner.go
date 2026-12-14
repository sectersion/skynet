package connector

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"time"

	"github.com/sectersion/skynet/internal/auth"
	"github.com/sectersion/skynet/internal/store"
)

// Runner executes a connector as a child process. The connector never sees the
// database: it gets a run token scoped to one source, an ingest URL, its config and
// cursor, and a private state directory. That boundary is the whole isolation story.
type Runner struct {
	ConnectorsDir string
	Python        string
	IngestURL     string
	Secret        string
	StateDir      string
	Timeout       time.Duration
	// CursorFunc reads the stored cursor for the source, so the runner stays free
	// of database knowledge.
	CursorFunc func(ctx context.Context) ([]byte, error)
}

type Result struct {
	Stats []byte
	Logs  string
}

func (r *Runner) Run(ctx context.Context, src store.Source, runID string) (Result, error) {
	if r.Timeout == 0 {
		r.Timeout = 10 * time.Minute
	}
	connectorDir, err := filepath.Abs(filepath.Join(r.ConnectorsDir, src.Connector))
	if err != nil {
		return Result{}, err
	}
	script := filepath.Join(connectorDir, "connector.py")
	if _, err := os.Stat(script); err != nil {
		return Result{}, fmt.Errorf("connector %q not found at %s", src.Connector, script)
	}
	python := r.Python
	if python == "" {
		python = "python3"
	}

	cursor := "{}"
	if r.CursorFunc != nil {
		if cur, err := r.CursorFunc(ctx); err == nil && len(cur) > 0 {
			cursor = string(cur)
		}
	}

	runCtx, cancel := context.WithTimeout(ctx, r.Timeout)
	defer cancel()

	cmd := exec.CommandContext(runCtx, python, script)
	cmd.Dir = connectorDir
	cmd.Env = append(os.Environ(),
		"SKYNET_SOURCE="+src.ID,
		"SKYNET_RUN_ID="+runID,
		"SKYNET_TOKEN="+auth.MintRunToken(r.Secret, src.ID, runID),
		"SKYNET_INGEST_URL="+r.IngestURL,
		"SKYNET_CONFIG="+string(src.Config),
		"SKYNET_CURSOR="+cursor,
		"SKYNET_STATE_DIR="+filepath.Join(r.StateDir, slug(src.ID)),
	)
	var stdout, stderr bytes.Buffer
	cmd.Stdout = &stdout
	cmd.Stderr = &stderr

	runErr := cmd.Run()
	res := Result{Logs: stderr.String()}
	if runCtx.Err() == context.DeadlineExceeded {
		return res, fmt.Errorf("connector %s timed out after %s", src.ID, r.Timeout)
	}
	if runErr != nil {
		return res, fmt.Errorf("connector %s failed: %w: %s", src.ID, runErr, tail(stderr.String(), 2000))
	}
	out := bytes.TrimSpace(stdout.Bytes())
	if len(out) > 0 && json.Valid(out) {
		res.Stats = out
	} else {
		res.Stats = []byte(`{}`)
	}
	return res, nil
}

func slug(s string) string {
	out := make([]rune, 0, len(s))
	for _, ch := range s {
		switch {
		case ch >= 'a' && ch <= 'z', ch >= 'A' && ch <= 'Z', ch >= '0' && ch <= '9', ch == '-', ch == '_':
			out = append(out, ch)
		default:
			out = append(out, '-')
		}
	}
	return string(out)
}

func tail(s string, n int) string {
	if len(s) <= n {
		return s
	}
	return s[len(s)-n:]
}
