package store

import (
	"context"
	"crypto/sha256"
	"embed"
	"encoding/hex"
	"errors"
	"fmt"
	"io/fs"
	"sort"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

//go:embed migrations/*.sql
var migrationFS embed.FS

// Store owns the Postgres pool and the transactional ingest path.
type Store struct {
	Pool *pgxpool.Pool
}

func Open(ctx context.Context, dsn string) (*Store, error) {
	cfg, err := pgxpool.ParseConfig(dsn)
	if err != nil {
		return nil, fmt.Errorf("parse dsn: %w", err)
	}
	cfg.MaxConns = 8
	cfg.MaxConnLifetime = time.Hour
	pool, err := pgxpool.NewWithConfig(ctx, cfg)
	if err != nil {
		return nil, fmt.Errorf("open pool: %w", err)
	}
	if err := pool.Ping(ctx); err != nil {
		pool.Close()
		return nil, fmt.Errorf("ping: %w", err)
	}
	return &Store{Pool: pool}, nil
}

func (s *Store) Close() { s.Pool.Close() }

// Migrate applies every embedded migration that has not run yet, in filename order.
func (s *Store) Migrate(ctx context.Context) error {
	_, err := s.Pool.Exec(ctx, `create table if not exists schema_migrations (
		version text primary key, applied_at timestamptz not null default now())`)
	if err != nil {
		return fmt.Errorf("schema_migrations: %w", err)
	}
	entries, err := fs.ReadDir(migrationFS, "migrations")
	if err != nil {
		return err
	}
	names := make([]string, 0, len(entries))
	for _, e := range entries {
		if !e.IsDir() {
			names = append(names, e.Name())
		}
	}
	sort.Strings(names)
	for _, name := range names {
		var exists bool
		if err := s.Pool.QueryRow(ctx,
			`select exists (select 1 from schema_migrations where version = $1)`, name).Scan(&exists); err != nil {
			return err
		}
		if exists {
			continue
		}
		body, err := migrationFS.ReadFile("migrations/" + name)
		if err != nil {
			return err
		}
		tx, err := s.Pool.Begin(ctx)
		if err != nil {
			return err
		}
		if _, err := tx.Exec(ctx, string(body)); err != nil {
			_ = tx.Rollback(ctx)
			return fmt.Errorf("migration %s: %w", name, err)
		}
		if _, err := tx.Exec(ctx, `insert into schema_migrations (version) values ($1)`, name); err != nil {
			_ = tx.Rollback(ctx)
			return err
		}
		if err := tx.Commit(ctx); err != nil {
			return err
		}
	}
	return nil
}

// Source is a connector instance and its ingest credential.
type Source struct {
	ID        string
	Connector string
	Config    []byte
	TokenHash string
	Status    string
}

func HashToken(token string) string {
	sum := sha256.Sum256([]byte(token))
	return hex.EncodeToString(sum[:])
}

func (s *Store) SourceByID(ctx context.Context, id string) (Source, error) {
	var src Source
	err := s.Pool.QueryRow(ctx,
		`select id, connector, config, token_hash, status from source where id = $1`, id).
		Scan(&src.ID, &src.Connector, &src.Config, &src.TokenHash, &src.Status)
	if errors.Is(err, pgx.ErrNoRows) {
		return Source{}, ErrNotFound
	}
	return src, err
}

var ErrNotFound = errors.New("not found")

// CreateSource registers a connector instance. The token is stored only as a hash.
func (s *Store) CreateSource(ctx context.Context, id, connector string, config []byte, token string) error {
	if len(config) == 0 {
		config = []byte("{}")
	}
	_, err := s.Pool.Exec(ctx,
		`insert into source (id, connector, config, token_hash) values ($1, $2, $3, $4)
		 on conflict (id) do update set connector = excluded.connector,
		   config = excluded.config, token_hash = excluded.token_hash`,
		id, connector, config, HashToken(token))
	return err
}

func (s *Store) StartRun(ctx context.Context, runID, sourceID string) error {
	_, err := s.Pool.Exec(ctx, `insert into run (id, source_id) values ($1, $2)`, runID, sourceID)
	return err
}

func (s *Store) FinishRun(ctx context.Context, runID string, stats []byte, runErr string) error {
	if len(stats) == 0 {
		stats = []byte("{}")
	}
	var errText *string
	if runErr != "" {
		errText = &runErr
	}
	_, err := s.Pool.Exec(ctx,
		`update run set finished_at = now(), stats = $2, error = $3 where id = $1`,
		runID, stats, errText)
	return err
}

// IngestBatch is one atomic delivery from a connector: records, the cursor that
// accounts for them, and the run they belong to.
type IngestBatch struct {
	SourceID string
	RunID    string
	Cursor   []byte // opaque JSON, optional
	Records  []RawRecord
}

// RawRecord is an archived artifact. Body is stored compressed and content-addressed.
type RawRecord struct {
	ExternalID string
	Kind       string
	FetchedAt  time.Time
	MediaType  string
	Body       []byte
}

type IngestResult struct {
	Accepted     int
	Duplicates   int
	Observations int
	NormVersion  int
}

// Ingest writes a batch in one transaction. A record and the observations derived
// from it commit together with the cursor, so a crash cannot advance collection
// past data that was never stored.
func (s *Store) Ingest(ctx context.Context, blob BlobWriter, batch IngestBatch, norm Normalizer) (IngestResult, error) {
	var res IngestResult
	var runID *string
	if batch.RunID != "" {
		runID = &batch.RunID
	}

	tx, err := s.Pool.Begin(ctx)
	if err != nil {
		return res, err
	}
	defer func() { _ = tx.Rollback(ctx) }()

	// A run row is created by the supervisor, but a connector may post before it
	// lands (or again after a retry). Records must still be attributable, so the
	// reference is satisfied here rather than dropped.
	if runID != nil {
		if _, err := tx.Exec(ctx,
			`insert into run (id, source_id) values ($1, $2) on conflict (id) do nothing`,
			*runID, batch.SourceID); err != nil {
			return res, fmt.Errorf("ensure run: %w", err)
		}
	}

	for _, rec := range batch.Records {
		path, hash, size, err := blob.Put(ctx, rec.Body)
		if err != nil {
			return res, fmt.Errorf("blob %s: %w", rec.ExternalID, err)
		}
		nv := norm.Version(rec.Kind)
		var recordID int64
		err = tx.QueryRow(ctx, `
			insert into record (source_id, external_id, kind, fetched_at, content_hash, blob_path, run_id, size_bytes, norm_version)
			values ($1, $2, $3, $4, $5, $6, $7, $8, $9)
			on conflict (source_id, external_id) do nothing
			returning id`,
			batch.SourceID, rec.ExternalID, rec.Kind, rec.FetchedAt, hash, path, runID, size, nv).Scan(&recordID)
		if errors.Is(err, pgx.ErrNoRows) {
			res.Duplicates++
			continue
		}
		if err != nil {
			return res, fmt.Errorf("insert record %s: %w", rec.ExternalID, err)
		}
		res.Accepted++

		observations, err := norm.Normalize(rec)
		if err != nil {
			return res, fmt.Errorf("normalize %s: %w", rec.ExternalID, err)
		}
		for _, ob := range observations {
			entityID, err := upsertEntity(ctx, tx, ob.Entity)
			if err != nil {
				return res, err
			}
			if _, err := tx.Exec(ctx, `
				insert into observation (entity_id, source_id, record_id, kind, observed_at, payload, confidence, norm_version)
				values ($1, $2, $3, $4, $5, $6, $7, $8)
				on conflict (record_id, entity_id, kind, norm_version) do nothing`,
				entityID, batch.SourceID, recordID, ob.Kind, ob.ObservedAt, ob.Payload, ob.Confidence, nv); err != nil {
				return res, fmt.Errorf("insert observation: %w", err)
			}
			res.Observations++
		}
	}

	if len(batch.Cursor) > 0 {
		if _, err := tx.Exec(ctx, `
			insert into cursor_state (source_id, cursor) values ($1, $2)
			on conflict (source_id) do update set cursor = excluded.cursor, updated_at = now()`,
			batch.SourceID, batch.Cursor); err != nil {
			return res, fmt.Errorf("cursor: %w", err)
		}
	}
	if _, err := tx.Exec(ctx, `update source set last_run_at = now() where id = $1`, batch.SourceID); err != nil {
		return res, err
	}
	if err := tx.Commit(ctx); err != nil {
		return res, err
	}
	return res, nil
}

func upsertEntity(ctx context.Context, tx pgx.Tx, ref EntityRef) (int64, error) {
	var entityID int64
	err := tx.QueryRow(ctx,
		`select entity_id from identifier where scheme = $1 and value = $2`,
		ref.Scheme, ref.Value).Scan(&entityID)
	if err == nil {
		return entityID, nil
	}
	if !errors.Is(err, pgx.ErrNoRows) {
		return 0, err
	}

	name := ref.DisplayName
	if name == "" {
		name = ref.Value
	}
	if err := tx.QueryRow(ctx,
		`insert into entity (kind, canonical_name) values ($1, $2) returning id`,
		ref.Kind, name).Scan(&entityID); err != nil {
		return 0, err
	}
	if _, err := tx.Exec(ctx,
		`insert into identifier (entity_id, scheme, value, strength) values ($1, $2, $3, $4)
		 on conflict (scheme, value) do nothing`,
		entityID, ref.Scheme, ref.Value, ref.Strength); err != nil {
		return 0, err
	}
	return entityID, nil
}

// EntityRef identifies the subject of an observation.
type EntityRef struct {
	Kind        string
	Scheme      string
	Value       string
	Strength    string
	DisplayName string
}

// Observation is one normalized fact derived from a record.
type Observation struct {
	Entity     EntityRef
	Kind       string
	ObservedAt time.Time
	Payload    []byte
	Confidence float32
}

type Normalizer interface {
	// Version returns the normalizer version for a record kind; 0 means unregistered.
	Version(kind string) int
	Normalize(rec RawRecord) ([]Observation, error)
}

// ReplayResult reports what a re-normalization pass produced.
type ReplayResult struct {
	Records      int
	Skipped      int
	Observations int
}

// Replay re-normalizes archived records under the current normalizer versions.
// Old observations are never mutated: a new version writes new rows, so the two
// resolutions can be diffed.
func (s *Store) Replay(ctx context.Context, sourceID string, blobs BlobReader, norm Normalizer) (ReplayResult, error) {
	var res ReplayResult
	rows, err := s.Pool.Query(ctx, `
		select id, external_id, kind, fetched_at, content_hash, blob_path, coalesce(norm_version, 0)
		from record where source_id = $1 order by id`, sourceID)
	if err != nil {
		return res, err
	}
	type row struct {
		id      int64
		ext     string
		kind    string
		fetched time.Time
		hash    string
		path    string
		version int
	}
	var pending []row
	for rows.Next() {
		var r row
		if err := rows.Scan(&r.id, &r.ext, &r.kind, &r.fetched, &r.hash, &r.path, &r.version); err != nil {
			rows.Close()
			return res, err
		}
		pending = append(pending, r)
	}
	rows.Close()
	if err := rows.Err(); err != nil {
		return res, err
	}

	for _, r := range pending {
		nv := norm.Version(r.kind)
		if nv == 0 || nv == r.version {
			res.Skipped++
			continue
		}
		body, err := blobs.Get(ctx, r.path, r.hash)
		if err != nil {
			return res, fmt.Errorf("replay %s: %w", r.ext, err)
		}
		observations, err := norm.Normalize(RawRecord{
			ExternalID: r.ext,
			Kind:       r.kind,
			FetchedAt:  r.fetched,
			Body:       body,
		})
		if err != nil {
			return res, fmt.Errorf("replay normalize %s: %w", r.ext, err)
		}
		tx, err := s.Pool.Begin(ctx)
		if err != nil {
			return res, err
		}
		for _, ob := range observations {
			entityID, err := upsertEntity(ctx, tx, ob.Entity)
			if err != nil {
				_ = tx.Rollback(ctx)
				return res, err
			}
			if _, err := tx.Exec(ctx, `
				insert into observation (entity_id, source_id, record_id, kind, observed_at, payload, confidence, norm_version)
				values ($1, $2, $3, $4, $5, $6, $7, $8)
				on conflict (record_id, entity_id, kind, norm_version) do nothing`,
				entityID, sourceID, r.id, ob.Kind, ob.ObservedAt, ob.Payload, ob.Confidence, nv); err != nil {
				_ = tx.Rollback(ctx)
				return res, err
			}
			res.Observations++
		}
		if _, err := tx.Exec(ctx, `update record set norm_version = $2 where id = $1`, r.id, nv); err != nil {
			_ = tx.Rollback(ctx)
			return res, err
		}
		if err := tx.Commit(ctx); err != nil {
			return res, err
		}
		res.Records++
	}
	return res, nil
}

type BlobReader interface {
	Get(ctx context.Context, rel, wantHash string) ([]byte, error)
}

type BlobWriter interface {
	Put(ctx context.Context, body []byte) (path string, hash string, size int, err error)
}

// Cursor returns the stored cursor for a source.
func (s *Store) Cursor(ctx context.Context, sourceID string) ([]byte, error) {
	var cur []byte
	err := s.Pool.QueryRow(ctx, `select cursor from cursor_state where source_id = $1`, sourceID).Scan(&cur)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, ErrNotFound
	}
	return cur, err
}

func (s *Store) CountObservations(ctx context.Context, sourceID string) (int, error) {
	var n int
	err := s.Pool.QueryRow(ctx, `select count(*) from observation where source_id = $1`, sourceID).Scan(&n)
	return n, err
}

func (s *Store) ObservationKinds(ctx context.Context, sourceID string) ([]string, error) {
	rows, err := s.Pool.Query(ctx,
		`select distinct kind from observation where source_id = $1 order by kind`, sourceID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var kinds []string
	for rows.Next() {
		var k string
		if err := rows.Scan(&k); err != nil {
			return nil, err
		}
		kinds = append(kinds, k)
	}
	return kinds, rows.Err()
}
