package ingest_test

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/sectersion/skynet/internal/auth"
	"github.com/sectersion/skynet/internal/blob"
	"github.com/sectersion/skynet/internal/ingest"
	"github.com/sectersion/skynet/internal/normalize"
	"github.com/sectersion/skynet/internal/store"
	"github.com/sectersion/skynet/internal/testutil"
)

type env struct {
	store  *store.Store
	server *httptest.Server
}

func newEnv(t *testing.T) env {
	t.Helper()
	ctx := context.Background()
	s, err := store.Open(ctx, testutil.StartPostgres(t))
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	t.Cleanup(s.Close)
	if err := s.Migrate(ctx); err != nil {
		t.Fatal(err)
	}
	blobs, err := blob.Open(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	srv := httptest.NewServer(&ingest.Handler{
		Store:  s,
		Blobs:  blobs,
		Norm:   normalize.NewRegistry(),
		Secret: "shh",
	})
	t.Cleanup(srv.Close)
	return env{store: s, server: srv}
}

func batchBody(t *testing.T, source, externalID string) []byte {
	t.Helper()
	rec := map[string]any{
		"external_id": externalID,
		"kind":        "git.commits",
		"fetched_at":  time.Now().UTC().Format(time.RFC3339),
		"media_type":  "application/json",
		"body": base64.StdEncoding.EncodeToString([]byte(
			`{"repo":"acme/widget","commits":[{"sha":"abc","author_name":"Ada","author_email":"ada@example.com","message":"m","files":[]}]}`)),
	}
	payload := map[string]any{
		"source": source,
		"run_id": "run_test",
		"cursor": map[string]any{"head": "abc"},
		"records": []any{
			rec,
		},
	}
	out, err := json.Marshal(payload)
	if err != nil {
		t.Fatal(err)
	}
	return out
}

func post(t *testing.T, url, token string, body []byte) (int, map[string]any) {
	t.Helper()
	req, err := http.NewRequest(http.MethodPost, url+"/v1/ingest", bytes.NewReader(body))
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Authorization", "Bearer "+token)
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	var parsed map[string]any
	_ = json.NewDecoder(resp.Body).Decode(&parsed)
	return resp.StatusCode, parsed
}

func TestIngestAuthAndIdempotency(t *testing.T) {
	e := newEnv(t)
	ctx := context.Background()
	if err := e.store.CreateSource(ctx, "git:acme/widget", "git", nil, "static-token"); err != nil {
		t.Fatal(err)
	}

	code, body := post(t, e.server.URL, "static-token", batchBody(t, "git:acme/widget", "commit:acme/widget:abc"))
	if code != http.StatusOK {
		t.Fatalf("static token rejected: %d %v", code, body)
	}
	if body["accepted"].(float64) != 1 || body["observations"].(float64) != 2 {
		t.Fatalf("first ingest: %v", body)
	}

	code, body = post(t, e.server.URL, "static-token", batchBody(t, "git:acme/widget", "commit:acme/widget:abc"))
	if code != http.StatusOK || body["duplicates"].(float64) != 1 || body["accepted"].(float64) != 0 {
		t.Fatalf("duplicate ingest: %d %v", code, body)
	}

	// A wrong static token is refused before any work happens.
	if code, _ := post(t, e.server.URL, "wrong", batchBody(t, "git:acme/widget", "x")); code != http.StatusUnauthorized {
		t.Fatalf("wrong token gave %d, want 401", code)
	}

	// A run token is accepted for its own source...
	runToken := auth.MintRunToken("shh", "git:acme/widget", "run_42")
	if code, body := post(t, e.server.URL, runToken, batchBody(t, "git:acme/widget", "commit:acme/widget:def")); code != http.StatusOK {
		t.Fatalf("run token rejected: %d %v", code, body)
	}

	// ...and refused for another source, which is what makes per-run tokens safe.
	if err := e.store.CreateSource(ctx, "git:other", "git", nil, "other-token"); err != nil {
		t.Fatal(err)
	}
	if code, _ := post(t, e.server.URL, runToken, batchBody(t, "git:other", "commit:other:abc")); code != http.StatusUnauthorized {
		t.Fatalf("run token accepted for a different source: %d", code)
	}
}

func TestWebPageIngestSchedulesADiffJob(t *testing.T) {
	e := newEnv(t)
	ctx := context.Background()
	if err := e.store.CreateSource(ctx, "web:example", "web", nil, "web-token"); err != nil {
		t.Fatal(err)
	}
	body := []byte(`{"url":"https://example.com/","fetched_at":"2026-12-14T10:00:00Z","status":200,"content_type":"text/html","structure_hash":"abc","title":"Example","blocks":[{"anchor":"main/p[1]","tag":"p","role":"text","hash":"h1","text":"hello"}],"assets":[]}`)
	payload, err := json.Marshal(map[string]any{
		"source": "web:example",
		"records": []any{map[string]any{
			"external_id": "page:example",
			"kind":        "web.page",
			"media_type":  "application/json",
			"body":        base64.StdEncoding.EncodeToString(body),
		}},
	})
	if err != nil {
		t.Fatal(err)
	}
	code, resp := post(t, e.server.URL, "web-token", payload)
	if code != http.StatusOK {
		t.Fatalf("ingest gave %d: %v", code, resp)
	}

	var kind, payloadJSON string
	if err := e.store.Pool.QueryRow(ctx, `
		select kind, payload::text from job where kind = 'diff.page' limit 1`).Scan(&kind, &payloadJSON); err != nil {
		t.Fatalf("diff job not enqueued: %v", err)
	}
	var parsed map[string]any
	if err := json.Unmarshal([]byte(payloadJSON), &parsed); err != nil {
		t.Fatal(err)
	}
	if parsed["record_id"] == nil {
		t.Fatalf("diff job payload lacks record_id: %s", payloadJSON)
	}

	// The page entity exists, which is what the differ resolves the URL against.
	var url string
	if err := e.store.Pool.QueryRow(ctx, `
		select i.value from identifier i where i.scheme = 'page.url'`).Scan(&url); err != nil {
		t.Fatal(err)
	}
	if url != "https://example.com/" {
		t.Fatalf("page identifier=%q", url)
	}
}

func TestUnknownNormalizerIsRejectedWithoutPartialWrites(t *testing.T) {
	e := newEnv(t)
	ctx := context.Background()
	if err := e.store.CreateSource(ctx, "git:acme/widget", "git", nil, "static-token"); err != nil {
		t.Fatal(err)
	}
	rec := map[string]any{
		"external_id": "weird:1",
		"kind":        "git.unknown_kind",
		"body":        base64.StdEncoding.EncodeToString([]byte(`{}`)),
	}
	payload, _ := json.Marshal(map[string]any{"source": "git:acme/widget", "records": []any{rec}})
	code, _ := post(t, e.server.URL, "static-token", payload)
	if code != http.StatusInternalServerError {
		t.Fatalf("unknown kind gave %d, want 500", code)
	}
	var records int
	if err := e.store.Pool.QueryRow(ctx, `select count(*) from record`).Scan(&records); err != nil {
		t.Fatal(err)
	}
	if records != 0 {
		t.Fatalf("failed ingest left %d record(s) behind", records)
	}
}
