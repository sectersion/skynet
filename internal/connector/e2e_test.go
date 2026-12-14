package connector_test

import (
	"context"
	"crypto/sha1"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/sectersion/skynet/internal/blob"
	"github.com/sectersion/skynet/internal/connector"
	"github.com/sectersion/skynet/internal/ingest"
	"github.com/sectersion/skynet/internal/normalize"
	"github.com/sectersion/skynet/internal/store"
	"github.com/sectersion/skynet/internal/testutil"
)

// TestGitConnectorEndToEnd drives the real Python connector against a real git
// remote and a real Postgres, which is the only way to prove the whole path:
// poll refs, fetch movement, pin commits, post records, normalize, advance cursor.
func TestGitConnectorEndToEnd(t *testing.T) {
	if _, err := exec.LookPath("python3"); err != nil {
		t.Skip("python3 not available")
	}
	if _, err := exec.LookPath("git"); err != nil {
		t.Skip("git not available")
	}

	ctx := context.Background()
	pg, err := store.Open(ctx, testutil.StartPostgres(t))
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	t.Cleanup(pg.Close)
	if err := pg.Migrate(ctx); err != nil {
		t.Fatalf("migrate: %v", err)
	}
	blobs, err := blob.Open(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}

	srv := httptest.NewServer(&ingest.Handler{
		Store:  pg,
		Blobs:  blobs,
		Norm:   normalize.NewRegistry(),
		Secret: "test-secret",
	})
	t.Cleanup(srv.Close)

	repoDir := t.TempDir()
	origin := filepath.Join(repoDir, "origin.git")
	runGit(t, repoDir, "init", "--bare", "-q", origin)

	work := filepath.Join(repoDir, "work")
	runGit(t, repoDir, "clone", "-q", origin, work)
	runGit(t, work, "config", "user.name", "Ada Lovelace")
	runGit(t, work, "config", "user.email", "ada@example.com")
	runGit(t, work, "checkout", "-q", "-b", "main")

	write := func(path, body string) {
		if err := os.MkdirAll(filepath.Dir(filepath.Join(work, path)), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(work, path), []byte(body), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	write("package.json", `{"name":"widget","dependencies":{"left-pad":"1.3.0"}}`)
	write("README.md", "# widget\n")
	runGit(t, work, "add", ".")
	runGit(t, work, "commit", "-q", "-m", "initial import")
	firstSHA := runGit(t, work, "rev-parse", "HEAD")
	runGit(t, work, "push", "-q", "origin", "main")

	sourceID := "git:widget"
	config := fmt.Sprintf(`{"repos":[%q],"interval_s":60}`, origin)
	if err := pg.CreateSource(ctx, sourceID, "git", []byte(config), "static-token"); err != nil {
		t.Fatal(err)
	}

	stateDir := t.TempDir()
	runner := &connector.Runner{
		ConnectorsDir: filepath.Join("..", "..", "connectors"),
		IngestURL:     srv.URL,
		Secret:        "test-secret",
		StateDir:      stateDir,
		CursorFunc:    func(ctx context.Context) ([]byte, error) { return pg.Cursor(ctx, sourceID) },
	}

	src, err := pg.SourceByID(ctx, sourceID)
	if err != nil {
		t.Fatal(err)
	}
	res, err := runner.Run(ctx, src, "run_1")
	if err != nil {
		t.Fatalf("run 1: %v\nlogs: %s", err, res.Logs)
	}
	assertStats(t, res.Stats, 1)

	kinds, err := pg.ObservationKinds(ctx, sourceID)
	if err != nil {
		t.Fatal(err)
	}
	for _, want := range []string{"repo.ref_changed", "repo.commit", "person.committed", "repo.dependency_changed"} {
		if !contains(kinds, want) {
			t.Fatalf("missing observation kind %q in %v", want, kinds)
		}
	}

	// The author is a first-class entity keyed by email, not a string in a payload.
	var personEmail string
	if err := pg.Pool.QueryRow(ctx, `
		select i.value from identifier i
		join entity e on e.id = i.entity_id
		where e.kind = 'person' and i.scheme = 'email'`).Scan(&personEmail); err != nil {
		t.Fatalf("person entity: %v", err)
	}
	if personEmail != "ada@example.com" {
		t.Fatalf("person email = %q", personEmail)
	}

	cursor, err := pg.Cursor(ctx, sourceID)
	if err != nil {
		t.Fatalf("cursor: %v", err)
	}
	if !strings.Contains(string(cursor), firstSHA) {
		t.Fatalf("cursor does not record the observed head: %s", cursor)
	}

	// A second run with nothing changed must produce no new records.
	before := countRecords(t, pg)
	res2, err := runner.Run(ctx, src, "run_2")
	if err != nil {
		t.Fatalf("run 2: %v\nlogs: %s", err, res2.Logs)
	}
	if after := countRecords(t, pg); after != before {
		t.Fatalf("idle poll added %d records", after-before)
	}

	// Push a commit, then rewrite history so the ref moves non-fast-forward.
	write("README.md", "# widget\n\nsecond line\n")
	runGit(t, work, "add", ".")
	runGit(t, work, "commit", "-q", "-m", "second commit")
	secondSHA := runGit(t, work, "rev-parse", "HEAD")
	runGit(t, work, "push", "-q", "origin", "main")
	if _, err := runner.Run(ctx, src, "run_3"); err != nil {
		t.Fatalf("run 3: %v", err)
	}

	runGit(t, work, "commit", "-q", "--amend", "-m", "second commit (amended)")
	rewrittenSHA := runGit(t, work, "rev-parse", "HEAD")
	runGit(t, work, "push", "-q", "--force", "origin", "main")
	res4, err := runner.Run(ctx, src, "run_4")
	if err != nil {
		t.Fatalf("run 4: %v\nlogs: %s", err, res4.Logs)
	}

	kinds, err = pg.ObservationKinds(ctx, sourceID)
	if err != nil {
		t.Fatal(err)
	}
	if !contains(kinds, "repo.history_rewritten") {
		t.Fatalf("force-push was not detected as a rewrite: %v", kinds)
	}

	// The orphaned commit must still be present locally, pinned against GC.
	mirror := filepath.Join(stateDir, "git-widget", "mirrors", shortHash(origin)+".git")
	cmd := exec.Command("git", "cat-file", "-e", secondSHA+"^{commit}")
	cmd.Dir = mirror
	if out, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("orphaned commit %s was garbage collected: %s", secondSHA, out)
	}
	if secondSHA == rewrittenSHA {
		t.Fatal("amend should have produced a new sha")
	}
}

func assertStats(t *testing.T, stats []byte, wantRepos int) {
	t.Helper()
	var parsed map[string]any
	if err := json.Unmarshal(stats, &parsed); err != nil {
		t.Fatalf("stats not json: %s", stats)
	}
	if int(parsed["repos"].(float64)) != wantRepos {
		t.Fatalf("stats repos=%v want %d (%s)", parsed["repos"], wantRepos, stats)
	}
	if accepted, ok := parsed["accepted"].(float64); !ok || accepted == 0 {
		t.Fatalf("stats report no accepted records: %s", stats)
	}
}

func countRecords(t *testing.T, s *store.Store) int {
	t.Helper()
	var n int
	if err := s.Pool.QueryRow(context.Background(), `select count(*) from record`).Scan(&n); err != nil {
		t.Fatal(err)
	}
	return n
}

func contains(list []string, want string) bool {
	for _, item := range list {
		if item == want {
			return true
		}
	}
	return false
}

func shortHash(url string) string {
	sum := sha1.Sum([]byte(url))
	return hex.EncodeToString(sum[:])[:16]
}

func runGit(t *testing.T, dir string, args ...string) string {
	t.Helper()
	cmd := exec.Command("git", args...)
	cmd.Dir = dir
	cmd.Env = append(os.Environ(),
		"GIT_TERMINAL_PROMPT=0",
		"GIT_AUTHOR_DATE=2026-12-14T10:00:00Z",
		"GIT_COMMITTER_DATE=2026-12-14T10:00:00Z",
	)
	out, err := cmd.CombinedOutput()
	if err != nil {
		t.Fatalf("git %s: %v\n%s", strings.Join(args, " "), err, out)
	}
	return strings.TrimSpace(string(out))
}

var _ = time.Now
