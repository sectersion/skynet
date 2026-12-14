package ui_test

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/sectersion/skynet/internal/blob"
	"github.com/sectersion/skynet/internal/normalize"
	"github.com/sectersion/skynet/internal/store"
	"github.com/sectersion/skynet/internal/testutil"
	"github.com/sectersion/skynet/internal/ui"
	"github.com/sectersion/skynet/internal/web"
)

// TestPagesRenderAgainstRealData boots the UI over a real Postgres, seeds one
// source, one page change set and one commit, and asserts every route answers with
// the content it is supposed to show. Templates and SQL are both exercised.
func TestPagesRenderAgainstRealData(t *testing.T) {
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
	if err := s.CreateSource(ctx, "web:acme", "web", []byte(`{"targets":[]}`), "tok"); err != nil {
		t.Fatal(err)
	}
	if err := s.CreateSource(ctx, "git:widget", "git", []byte(`{"repos":[]}`), "tok2"); err != nil {
		t.Fatal(err)
	}

	norm := normalize.NewRegistry()
	ingest := func(kind, externalID string, body []byte) int64 {
		t.Helper()
		_, err := s.Ingest(ctx, blobs, store.IngestBatch{
			SourceID: "web:acme",
			Records: []store.RawRecord{{
				ExternalID: externalID,
				Kind:       kind,
				FetchedAt:  time.Now().UTC(),
				Body:       body,
			}},
		}, norm)
		if err != nil {
			t.Fatalf("ingest %s: %v", externalID, err)
		}
		var id int64
		if err := s.Pool.QueryRow(ctx,
			`select id from record where external_id = $1`, externalID).Scan(&id); err != nil {
			t.Fatal(err)
		}
		return id
	}

	page := func(text string) []byte {
		out, _ := json.Marshal(web.Snapshot{
			URL:           "https://acme.example/pricing",
			FetchedAt:     time.Now().UTC().Format(time.RFC3339),
			Status:        200,
			ContentType:   "text/html",
			StructureHash: text,
			Title:         "Acme pricing",
			Blocks: []web.Block{
				{Anchor: "main/p[1]", Tag: "p", Role: "text", Hash: text, Text: text},
			},
		})
		return out
	}

	first := ingest("web.page", "page:1", page("Pro is $20"))
	second := ingest("web.page", "page:2", page("Pro is $25"))

	proc := &web.Processor{Store: s, Blobs: blobs}
	if res, err := proc.ProcessRecord(ctx, first); err != nil || !res.Baseline {
		t.Fatalf("baseline: res=%+v err=%v", res, err)
	}
	res, err := proc.ProcessRecord(ctx, second)
	if err != nil || res.ChangeSet == nil {
		t.Fatalf("change: res=%+v err=%v", res, err)
	}

	// A commit, so the entity and dashboard paths have a second kind of fact.
	if _, err := s.Ingest(ctx, blobs, store.IngestBatch{
		SourceID: "git:widget",
		Records: []store.RawRecord{{
			ExternalID: "commit:widget:abc",
			Kind:       "git.commits",
			FetchedAt:  time.Now().UTC(),
			Body:       []byte(`{"repo":"github.com/acme/widget","commits":[{"sha":"abc","author_name":"Ada","author_email":"ada@example.com","message":"tidy the ledger","files":[{"path":"a.go","status":"M"}]}]}`),
		}},
	}, norm); err != nil {
		t.Fatalf("ingest commit: %v", err)
	}

	uiServer, err := ui.New(s)
	if err != nil {
		t.Fatalf("ui: %v", err)
	}
	mux := http.NewServeMux()
	uiServer.Mount(mux)
	srv := httptest.NewServer(mux)
	t.Cleanup(srv.Close)

	var changeID int64
	if err := s.Pool.QueryRow(ctx, `select id from change_set limit 1`).Scan(&changeID); err != nil {
		t.Fatal(err)
	}
	var entityID int64
	if err := s.Pool.QueryRow(ctx,
		`select id from entity where canonical_name = 'github.com/acme/widget'`).Scan(&entityID); err != nil {
		t.Fatal(err)
	}

	cases := []struct {
		path string
		want []string
	}{
		{"/", []string{"Sources", "web:acme", "git:widget", "Recent changes", "Latest observations"}},
		{"/changes", []string{"Change feed", "modified"}},
		{"/changes/" + itoa(changeID), []string{"Before", "After", "modified"}},
		{"/entities", []string{"Entities", "github.com/acme/widget", "Acme pricing"}},
		{"/entities/" + itoa(entityID), []string{"github.com/acme/widget", "repo", "tidy the ledger"}},
		{"/sources/web%3Aacme", []string{"web:acme", "Runs"}},
		{"/static/app.css", []string{"--text"}},
	}

	for _, tc := range cases {
		resp, err := http.Get(srv.URL + tc.path)
		if err != nil {
			t.Fatalf("GET %s: %v", tc.path, err)
		}
		body, _ := io.ReadAll(resp.Body)
		resp.Body.Close()
		if resp.StatusCode != http.StatusOK {
			t.Fatalf("GET %s: status %d", tc.path, resp.StatusCode)
		}
		for _, want := range tc.want {
			if !strings.Contains(string(body), want) {
				t.Fatalf("GET %s: missing %q in %d bytes", tc.path, want, len(body))
			}
		}
	}

	// A missing entity is a 404, not a panic or a blank page.
	resp, err := http.Get(srv.URL + "/entities/999999")
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusNotFound {
		t.Fatalf("missing entity returned %d", resp.StatusCode)
	}
}

func itoa(v int64) string {
	out, _ := json.Marshal(v)
	return string(out)
}
