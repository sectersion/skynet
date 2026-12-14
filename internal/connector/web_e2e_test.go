package connector_test

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os/exec"
	"path/filepath"
	"sync"
	"testing"

	"github.com/sectersion/skynet/internal/blob"
	"github.com/sectersion/skynet/internal/connector"
	"github.com/sectersion/skynet/internal/ingest"
	"github.com/sectersion/skynet/internal/jobs"
	"github.com/sectersion/skynet/internal/normalize"
	"github.com/sectersion/skynet/internal/store"
	"github.com/sectersion/skynet/internal/testutil"
	"github.com/sectersion/skynet/internal/web"
)

// TestWebConnectorEndToEnd drives the real Python web connector against a live page,
// then the real differ, and asserts the thing the feature exists for: a second fetch
// produces a change set, not another baseline.
func TestWebConnectorEndToEnd(t *testing.T) {
	if _, err := exec.LookPath("python3"); err != nil {
		t.Skip("python3 not available")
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

	var mu sync.Mutex
	pageHTML := `<!doctype html><html><head><title>Pricing</title></head><body>
<main><h1>Pricing</h1><p>Pro plan is $20 per month.</p><ul><li>Feature one</li></ul></main></body></html>`
	page := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/robots.txt" {
			w.Header().Set("Content-Type", "text/plain")
			fmt.Fprint(w, "User-agent: *\nAllow: /\n")
			return
		}
		mu.Lock()
		body := pageHTML
		mu.Unlock()
		w.Header().Set("Content-Type", "text/html; charset=utf-8")
		fmt.Fprint(w, body)
	}))
	t.Cleanup(page.Close)

	sourceID := "web:example"
	config := fmt.Sprintf(`{"targets":[%q],"interval_s":60}`, page.URL+"/")
	if err := pg.CreateSource(ctx, sourceID, "web", []byte(config), "static-token"); err != nil {
		t.Fatal(err)
	}
	src, err := pg.SourceByID(ctx, sourceID)
	if err != nil {
		t.Fatal(err)
	}

	proc := &web.Processor{Store: pg, Blobs: blobs}
	q := jobs.New(pg.Pool)
	runner := &connector.Runner{
		ConnectorsDir: filepath.Join("..", "..", "connectors"),
		IngestURL:     srv.URL,
		Secret:        "test-secret",
		StateDir:      t.TempDir(),
		CursorFunc:    func(ctx context.Context) ([]byte, error) { return pg.Cursor(ctx, sourceID) },
	}

	runConnector := func(runID string) map[string]any {
		t.Helper()
		res, err := runner.Run(ctx, src, runID)
		if err != nil {
			t.Fatalf("%s: %v\nlogs: %s", runID, err, res.Logs)
		}
		var stats map[string]any
		if err := json.Unmarshal(res.Stats, &stats); err != nil {
			t.Fatalf("%s stats: %s", runID, res.Stats)
		}
		return stats
	}
	processDiffJobs := func() int {
		t.Helper()
		handled := 0
		for {
			job, err := q.Claim(ctx, []string{"diff.page"}, 60*1e9)
			if err != nil {
				return handled
			}
			var payload struct {
				RecordID int64 `json:"record_id"`
			}
			if err := json.Unmarshal(job.Payload, &payload); err != nil {
				t.Fatal(err)
			}
			if _, err := proc.ProcessRecord(ctx, payload.RecordID); err != nil {
				t.Fatalf("diff record %d: %v", payload.RecordID, err)
			}
			if err := q.Complete(ctx, job.ID); err != nil {
				t.Fatal(err)
			}
			handled++
		}
	}

	stats := runConnector("run_1")
	if stats["changed"].(float64) != 1 {
		t.Fatalf("first fetch should record one page: %v", stats)
	}
	if n := processDiffJobs(); n != 1 {
		t.Fatalf("first fetch scheduled %d diff job(s), want 1", n)
	}

	var baselines, changeSets int
	if err := pg.Pool.QueryRow(ctx, `select count(*) from observation where kind = 'page.baseline'`).Scan(&baselines); err != nil {
		t.Fatal(err)
	}
	if err := pg.Pool.QueryRow(ctx, `select count(*) from change_set`).Scan(&changeSets); err != nil {
		t.Fatal(err)
	}
	if baselines != 1 || changeSets != 0 {
		t.Fatalf("baseline=%d change_sets=%d, want 1/0", baselines, changeSets)
	}

	// Nothing changed: the connector must post nothing at all.
	stats = runConnector("run_2")
	if stats["records"].(float64) != 0 {
		t.Fatalf("an unchanged page produced %v records", stats["records"])
	}
	if n := processDiffJobs(); n != 0 {
		t.Fatalf("unchanged page scheduled %d diff job(s)", n)
	}

	// Change the price and add a section.
	mu.Lock()
	pageHTML = `<!doctype html><html><head><title>Pricing</title></head><body>
<main><h1>Pricing</h1><p>Pro plan is $25 per month.</p>
<h2>Team plan</h2><p>Team plan is $60 per month.</p>
<ul><li>Feature one</li></ul></main></body></html>`
	mu.Unlock()

	stats = runConnector("run_3")
	if stats["changed"].(float64) != 1 {
		t.Fatalf("changed page not detected: %v", stats)
	}
	if n := processDiffJobs(); n != 1 {
		t.Fatalf("changed page scheduled %d diff job(s), want 1", n)
	}

	var summary string
	var sig float32
	if err := pg.Pool.QueryRow(ctx, `select summary, significance from change_set order by id desc limit 1`).
		Scan(&summary, &sig); err != nil {
		t.Fatalf("change set missing: %v", err)
	}
	if summary == "" || sig <= 0 {
		t.Fatalf("change set empty: %q sig=%v", summary, sig)
	}

	var units []byte
	if err := pg.Pool.QueryRow(ctx, `
		select units from change_set order by id desc limit 1`).Scan(&units); err != nil {
		t.Fatal(err)
	}
	var parsed []web.Unit
	if err := json.Unmarshal(units, &parsed); err != nil {
		t.Fatal(err)
	}
	var sawModified, sawAdded bool
	for _, u := range parsed {
		if u.Type == "modified" && u.Before != "" && u.After != "" {
			sawModified = true
		}
		if u.Type == "added" {
			sawAdded = true
		}
	}
	if !sawModified || !sawAdded {
		t.Fatalf("units lack before/after evidence: %+v", parsed)
	}

	var changedObs int
	if err := pg.Pool.QueryRow(ctx, `select count(*) from observation where kind = 'page.changed'`).Scan(&changedObs); err != nil {
		t.Fatal(err)
	}
	if changedObs != 1 {
		t.Fatalf("page.changed observations=%d, want 1", changedObs)
	}
}
