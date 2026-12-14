package web_test

import (
	"context"
	"encoding/json"
	"testing"
	"time"

	"github.com/sectersion/skynet/internal/blob"
	"github.com/sectersion/skynet/internal/normalize"
	"github.com/sectersion/skynet/internal/store"
	"github.com/sectersion/skynet/internal/testutil"
	"github.com/sectersion/skynet/internal/web"
)

func setup(t *testing.T) (*store.Store, *blob.Store, *web.Processor) {
	t.Helper()
	ctx := context.Background()
	s, err := store.Open(ctx, testutil.StartPostgres(t))
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	t.Cleanup(s.Close)
	if err := s.Migrate(ctx); err != nil {
		t.Fatalf("migrate: %v", err)
	}
	blobs, err := blob.Open(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	if err := s.CreateSource(ctx, "web:example", "web", []byte(`{"targets":[]}`), "tok"); err != nil {
		t.Fatal(err)
	}
	return s, blobs, &web.Processor{Store: s, Blobs: blobs}
}

func pageBody(t *testing.T, url string, blocks ...web.Block) []byte {
	t.Helper()
	structure := ""
	for _, b := range blocks {
		structure += b.Anchor + b.Hash
	}
	body := web.Snapshot{
		URL:           url,
		FetchedAt:     time.Now().UTC().Format(time.RFC3339),
		Status:        200,
		ContentType:   "text/html",
		StructureHash: structure,
		Title:         "Pricing",
		Blocks:        blocks,
	}
	out, err := json.Marshal(body)
	if err != nil {
		t.Fatal(err)
	}
	return out
}

func ingest(t *testing.T, s *store.Store, blobs *blob.Store, body []byte, externalID string) int64 {
	t.Helper()
	ctx := context.Background()
	_, err := s.Ingest(ctx, blobs, store.IngestBatch{
		SourceID: "web:example",
		Records: []store.RawRecord{{
			ExternalID: externalID,
			Kind:       "web.page",
			FetchedAt:  time.Now().UTC(),
			Body:       body,
		}},
	}, normalize.NewRegistry())
	if err != nil {
		t.Fatalf("ingest: %v", err)
	}
	var id int64
	if err := s.Pool.QueryRow(ctx, `select id from record where source_id = 'web:example' and external_id = $1`, externalID).Scan(&id); err != nil {
		t.Fatal(err)
	}
	return id
}

func TestFirstFetchIsABaselineThenChangesBecomeChangeSets(t *testing.T) {
	ctx := context.Background()
	s, blobs, proc := setup(t)
	url := "https://example.com/pricing"

	first := ingest(t, s, blobs, pageBody(t, url,
		web.Block{Anchor: "main/p[1]", Tag: "p", Role: "text", Hash: "h1", Text: "Pro is $20"},
		web.Block{Anchor: "main/h1[1]", Tag: "h1", Role: "heading", Hash: "h2", Text: "Pricing"},
	), "page:1")

	res, err := proc.ProcessRecord(ctx, first)
	if err != nil {
		t.Fatalf("process baseline: %v", err)
	}
	if !res.Baseline {
		t.Fatal("first fetch of a page must be a baseline, not a change")
	}

	var changes int
	if err := s.Pool.QueryRow(ctx, `select count(*) from change_set`).Scan(&changes); err != nil {
		t.Fatal(err)
	}
	if changes != 0 {
		t.Fatalf("baseline produced %d change set(s)", changes)
	}

	// Second fetch: the price changed and a heading was added.
	second := ingest(t, s, blobs, pageBody(t, url,
		web.Block{Anchor: "main/p[1]", Tag: "p", Role: "text", Hash: "h1b", Text: "Pro is $25"},
		web.Block{Anchor: "main/h1[1]", Tag: "h1", Role: "heading", Hash: "h2", Text: "Pricing"},
		web.Block{Anchor: "main/h2[1]", Tag: "h2", Role: "heading", Hash: "h3", Text: "Team plan"},
	), "page:2")

	res, err = proc.ProcessRecord(ctx, second)
	if err != nil {
		t.Fatalf("process change: %v", err)
	}
	if res.ChangeSet == nil {
		t.Fatal("a changed page must produce a change set")
	}
	if res.ChangeSet.Counts["modified"] != 1 || res.ChangeSet.Counts["added"] != 1 {
		t.Fatalf("counts=%v, want 1 modified and 1 added", res.ChangeSet.Counts)
	}

	var summary string
	var sig float32
	if err := s.Pool.QueryRow(ctx, `select summary, significance from change_set order by id desc limit 1`).
		Scan(&summary, &sig); err != nil {
		t.Fatal(err)
	}
	if summary == "" || sig <= 0 {
		t.Fatalf("stored change set is empty: summary=%q sig=%v", summary, sig)
	}

	var payload []byte
	if err := s.Pool.QueryRow(ctx, `
		select payload from observation where kind = 'page.changed' order by id desc limit 1`).Scan(&payload); err != nil {
		t.Fatal(err)
	}
	var observed map[string]any
	if err := json.Unmarshal(payload, &observed); err != nil {
		t.Fatal(err)
	}
	if observed["url"] != url {
		t.Fatalf("observation url=%v", observed["url"])
	}

	// Re-processing the same record must not duplicate anything.
	res, err = proc.ProcessRecord(ctx, second)
	if err != nil {
		t.Fatal(err)
	}
	if res.ChangeSet != nil {
		t.Fatal("re-processing a record must be a no-op")
	}
	if err := s.Pool.QueryRow(ctx, `select count(*) from change_set`).Scan(&changes); err != nil {
		t.Fatal(err)
	}
	if changes != 1 {
		t.Fatalf("change sets=%d after re-processing, want 1", changes)
	}
}
