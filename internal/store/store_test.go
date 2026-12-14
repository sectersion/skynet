package store_test

import (
	"context"
	"encoding/json"
	"testing"
	"time"

	"github.com/sectersion/skynet/internal/blob"
	"github.com/sectersion/skynet/internal/normalize"
	"github.com/sectersion/skynet/internal/store"
	"github.com/sectersion/skynet/internal/testutil"
)

type fixedNorm struct {
	version int
	obs     []store.Observation
}

func (f fixedNorm) Version(string) int { return f.version }
func (f fixedNorm) Normalize(store.RawRecord) ([]store.Observation, error) {
	return f.obs, nil
}

func newStore(t *testing.T) (*store.Store, *blob.Store) {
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
		t.Fatalf("blob: %v", err)
	}
	return s, blobs
}

func TestIngestIsIdempotentAndAdvancesCursorAtomically(t *testing.T) {
	ctx := context.Background()
	s, blobs := newStore(t)
	if err := s.CreateSource(ctx, "git:acme/widget", "git", []byte(`{"repos":[]}`), "token-1"); err != nil {
		t.Fatalf("source: %v", err)
	}
	norm := normalize.NewRegistry()
	batch := store.IngestBatch{
		SourceID: "git:acme/widget",
		RunID:    "",
		Cursor:   []byte(`{"refs":{"refs/heads/main":"abc"}}`),
		Records: []store.RawRecord{{
			ExternalID: "commit:acme/widget:abc",
			Kind:       "git.commits",
			FetchedAt:  time.Date(2026, 12, 14, 10, 0, 0, 0, time.UTC),
			Body:       []byte(`{"repo":"acme/widget","commits":[{"sha":"abc","author_name":"Ada","author_email":"ada@example.com","authored_at":"2026-12-14T09:59:00Z","message":"add thing","files":[{"path":"a.go","status":"A"}]}]}`),
		}},
	}

	first, err := s.Ingest(ctx, blobs, batch, norm)
	if err != nil {
		t.Fatalf("ingest: %v", err)
	}
	if first.Accepted != 1 || first.Duplicates != 0 {
		t.Fatalf("first ingest accepted=%d duplicates=%d", first.Accepted, first.Duplicates)
	}
	// one observation for the person, one for the repo
	if first.Observations != 2 {
		t.Fatalf("observations=%d, want 2", first.Observations)
	}

	second, err := s.Ingest(ctx, blobs, batch, norm)
	if err != nil {
		t.Fatalf("re-ingest: %v", err)
	}
	if second.Accepted != 0 || second.Duplicates != 1 || second.Observations != 0 {
		t.Fatalf("replay of same batch accepted=%d duplicates=%d observations=%d",
			second.Accepted, second.Duplicates, second.Observations)
	}

	cursor, err := s.Cursor(ctx, "git:acme/widget")
	if err != nil {
		t.Fatalf("cursor: %v", err)
	}
	var parsed map[string]map[string]string
	if err := json.Unmarshal(cursor, &parsed); err != nil {
		t.Fatalf("cursor json: %v", err)
	}
	if parsed["refs"]["refs/heads/main"] != "abc" {
		t.Fatalf("cursor not advanced: %s", cursor)
	}

	n, err := s.CountObservations(ctx, "git:acme/widget")
	if err != nil || n != 2 {
		t.Fatalf("count=%d err=%v", n, err)
	}

	// The person and repo are distinct entities, both resolvable by identifier.
	var entities int
	if err := s.Pool.QueryRow(ctx, `select count(*) from entity`).Scan(&entities); err != nil {
		t.Fatal(err)
	}
	if entities != 2 {
		t.Fatalf("entities=%d, want 2", entities)
	}
}

func TestReplayWritesNewVersionWithoutMutatingOld(t *testing.T) {
	ctx := context.Background()
	s, blobs := newStore(t)
	if err := s.CreateSource(ctx, "git:acme/widget", "git", nil, "token-1"); err != nil {
		t.Fatal(err)
	}
	rec := store.RawRecord{
		ExternalID: "commit:acme/widget:abc",
		Kind:       "git.commits",
		FetchedAt:  time.Now().UTC(),
		Body:       []byte(`{"repo":"acme/widget","commits":[{"sha":"abc","author_name":"Ada","author_email":"ada@example.com","message":"m","files":[]}]}`),
	}
	v1 := fixedNorm{version: 1, obs: []store.Observation{{
		Entity:     store.EntityRef{Kind: "person", Scheme: "email", Value: "ada@example.com", Strength: "strong"},
		Kind:       "person.committed",
		ObservedAt: time.Now().UTC(),
		Payload:    []byte(`{"v":1}`),
		Confidence: 1,
	}}}
	if _, err := s.Ingest(ctx, blobs, store.IngestBatch{SourceID: "git:acme/widget", Records: []store.RawRecord{rec}}, v1); err != nil {
		t.Fatal(err)
	}

	v2 := fixedNorm{version: 2, obs: []store.Observation{{
		Entity:     store.EntityRef{Kind: "person", Scheme: "email", Value: "ada@example.com", Strength: "strong"},
		Kind:       "person.committed",
		ObservedAt: time.Now().UTC(),
		Payload:    []byte(`{"v":2}`),
		Confidence: 1,
	}}}
	res, err := s.Replay(ctx, "git:acme/widget", blobs, v2)
	if err != nil {
		t.Fatalf("replay: %v", err)
	}
	if res.Records != 1 || res.Observations != 1 {
		t.Fatalf("replay records=%d observations=%d", res.Records, res.Observations)
	}

	var versions []int
	rows, err := s.Pool.Query(ctx, `select norm_version from observation order by norm_version`)
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	for rows.Next() {
		var v int
		if err := rows.Scan(&v); err != nil {
			t.Fatal(err)
		}
		versions = append(versions, v)
	}
	if len(versions) != 2 || versions[0] != 1 || versions[1] != 2 {
		t.Fatalf("versions=%v, want [1 2] (old rows must survive a replay)", versions)
	}

	// A second replay at the current version is a no-op.
	res, err = s.Replay(ctx, "git:acme/widget", blobs, v2)
	if err != nil {
		t.Fatal(err)
	}
	if res.Records != 0 || res.Skipped != 1 {
		t.Fatalf("second replay records=%d skipped=%d", res.Records, res.Skipped)
	}
}

func TestBlobStoreIsContentAddressed(t *testing.T) {
	ctx := context.Background()
	blobs, err := blob.Open(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	body := []byte(`{"hello":"world"}`)
	rel1, hash1, _, err := blobs.Put(ctx, body)
	if err != nil {
		t.Fatal(err)
	}
	rel2, hash2, _, err := blobs.Put(ctx, body)
	if err != nil {
		t.Fatal(err)
	}
	if rel1 != rel2 || hash1 != hash2 {
		t.Fatalf("same body must produce one path: %s/%s vs %s/%s", rel1, hash1, rel2, hash2)
	}
	got, err := blobs.Get(ctx, rel1, hash1)
	if err != nil {
		t.Fatal(err)
	}
	if string(got) != string(body) {
		t.Fatalf("round trip mismatch: %s", got)
	}
	if _, err := blobs.Get(ctx, rel1, "deadbeef"); err == nil {
		t.Fatal("expected hash mismatch to be rejected")
	}
}
