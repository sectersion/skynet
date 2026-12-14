package main

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"log"
	"net/http"
	"os"
	"os/signal"
	"path/filepath"
	"strings"
	"syscall"
	"time"

	"github.com/sectersion/skynet/internal/blob"
	"github.com/sectersion/skynet/internal/connector"
	"github.com/sectersion/skynet/internal/ingest"
	"github.com/sectersion/skynet/internal/jobs"
	"github.com/sectersion/skynet/internal/normalize"
	"github.com/sectersion/skynet/internal/store"
	"github.com/sectersion/skynet/internal/ui"
	"github.com/sectersion/skynet/internal/web"
)

func main() {
	log.SetFlags(log.LstdFlags | log.LUTC)
	if len(os.Args) < 2 {
		usage()
		os.Exit(2)
	}
	cmd := os.Args[1]
	args := os.Args[2:]

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	var err error
	switch cmd {
	case "migrate":
		err = withStore(ctx, func(s *store.Store) error { return s.Migrate(ctx) })
		if err == nil {
			log.Println("migrations applied")
		}
	case "serve":
		err = serve(ctx)
	case "source-add":
		err = sourceAdd(ctx, args)
	case "sources":
		err = listSources(ctx)
	case "job-add":
		err = jobAdd(ctx, args)
	case "run":
		err = runOnce(ctx, args)
	case "worker":
		err = worker(ctx, args)
	case "replay":
		err = replay(ctx, args)
	case "stats":
		err = showStats(ctx, args)
	case "diffs":
		err = showDiffs(ctx, args)
	default:
		usage()
		os.Exit(2)
	}
	if err != nil {
		log.Fatalf("%s: %v", cmd, err)
	}
}

func usage() {
	fmt.Fprint(os.Stderr, `usage: skynetd <command> [flags]

  migrate                  apply schema migrations
  serve                    run the ingest API (:8080)
  source-add               register a connector instance, prints its token
  sources                  list registered sources and cursor ages
  job-add                  enqueue one connector run for a source
  worker                   claim and execute connector runs until stopped
  run -source <id>         execute one connector run inline (no queue)
  replay -source <id>      re-normalize archived records under current versions
  stats -source <id>       record and observation counts by kind
  diffs [-limit N]         recent page change sets, heaviest first

environment: DATABASE_URL, SKYNET_SECRET, SKYNET_BLOB_DIR, SKYNET_INGEST_URL,
             SKYNET_STATE_DIR, SKYNET_CONNECTORS_DIR, SKYNET_ADDR
`)
}

type config struct {
	DatabaseURL   string
	Secret        string
	BlobDir       string
	IngestURL     string
	StateDir      string
	ConnectorsDir string
	Addr          string
}

func loadConfig() (config, error) {
	c := config{
		DatabaseURL:   env("DATABASE_URL", "postgres://skynet:skynet@127.0.0.1:5432/skynet?sslmode=disable"),
		Secret:        env("SKYNET_SECRET", "dev-secret-change-me"),
		BlobDir:       env("SKYNET_BLOB_DIR", "./data/blobs"),
		IngestURL:     env("SKYNET_INGEST_URL", "http://127.0.0.1:8080"),
		StateDir:      env("SKYNET_STATE_DIR", "./data/connectors"),
		ConnectorsDir: env("SKYNET_CONNECTORS_DIR", "./connectors"),
		Addr:          env("SKYNET_ADDR", "127.0.0.1:8080"),
	}
	if c.DatabaseURL == "" {
		return c, errors.New("DATABASE_URL required")
	}
	// Connectors run with their own working directory, so every path that outlives
	// the process must be absolute before it is handed to one.
	for _, p := range []*string{&c.BlobDir, &c.StateDir, &c.ConnectorsDir} {
		abs, err := filepath.Abs(*p)
		if err != nil {
			return c, err
		}
		*p = abs
	}
	return c, nil
}

func env(key, def string) string {
	if v, ok := os.LookupEnv(key); ok {
		return v
	}
	return def
}

func withStore(ctx context.Context, fn func(*store.Store) error) error {
	cfg, err := loadConfig()
	if err != nil {
		return err
	}
	s, err := store.Open(ctx, cfg.DatabaseURL)
	if err != nil {
		return err
	}
	defer s.Close()
	return fn(s)
}

func serve(ctx context.Context) error {
	cfg, err := loadConfig()
	if err != nil {
		return err
	}
	s, err := store.Open(ctx, cfg.DatabaseURL)
	if err != nil {
		return err
	}
	defer s.Close()
	blobs, err := blob.Open(cfg.BlobDir)
	if err != nil {
		return err
	}

	mux := http.NewServeMux()
	mux.Handle("POST /v1/ingest", &ingest.Handler{
		Store:  s,
		Blobs:  blobs,
		Norm:   normalize.NewRegistry(),
		Secret: cfg.Secret,
	})
	uiServer, err := ui.New(s)
	if err != nil {
		return err
	}
	uiServer.Mount(mux)

	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, r *http.Request) {
		if err := s.Pool.Ping(r.Context()); err != nil {
			w.WriteHeader(http.StatusServiceUnavailable)
			fmt.Fprint(w, "db unavailable")
			return
		}
		w.Header().Set("Content-Type", "application/json")
		fmt.Fprint(w, `{"status":"ok"}`)
	})

	srv := &http.Server{Addr: cfg.Addr, Handler: mux, ReadHeaderTimeout: 10 * time.Second}
	go func() {
		<-ctx.Done()
		shutdownCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = srv.Shutdown(shutdownCtx)
	}()
	log.Printf("listening on %s (ingest at /v1/ingest, ui at /), blobs at %s", cfg.Addr, cfg.BlobDir)
	if err := srv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
		return err
	}
	return nil
}

func sourceAdd(ctx context.Context, args []string) error {
	fs := flag.NewFlagSet("source-add", flag.ExitOnError)
	id := fs.String("id", "", "source id, e.g. git:acme/skynet-core")
	kind := fs.String("connector", "git", "connector slug")
	configJSON := fs.String("config", "{}", "source config json")
	if err := fs.Parse(args); err != nil {
		return err
	}
	if *id == "" {
		return errors.New("-id required")
	}
	token := randomToken()
	return withStore(ctx, func(s *store.Store) error {
		if err := s.CreateSource(ctx, *id, *kind, []byte(*configJSON), token); err != nil {
			return err
		}
		fmt.Printf("source %s registered\nSKYNET_TOKEN=%s\n", *id, token)
		return nil
	})
}

func listSources(ctx context.Context) error {
	return withStore(ctx, func(s *store.Store) error {
		rows, err := s.Pool.Query(ctx, `
			select s.id, s.connector, s.status, coalesce(s.last_run_at, to_timestamp(0)),
			       coalesce((select count(*) from record r where r.source_id = s.id), 0)
			from source s order by s.id`)
		if err != nil {
			return err
		}
		defer rows.Close()
		for rows.Next() {
			var id, kind, status string
			var last time.Time
			var records int
			if err := rows.Scan(&id, &kind, &status, &last, &records); err != nil {
				return err
			}
			fmt.Printf("%-32s %-8s %-8s records=%-6d last_run=%s\n", id, kind, status, records, last.UTC().Format(time.RFC3339))
		}
		return rows.Err()
	})
}

func jobAdd(ctx context.Context, args []string) error {
	fs := flag.NewFlagSet("job-add", flag.ExitOnError)
	source := fs.String("source", "", "source id")
	priority := fs.Int("priority", 0, "higher runs first")
	if err := fs.Parse(args); err != nil {
		return err
	}
	if *source == "" {
		return errors.New("-source required")
	}
	return withStore(ctx, func(s *store.Store) error {
		q := jobs.New(s.Pool)
		id, created, err := q.Enqueue(ctx, "connector.run", source, "poll:"+*source, *priority, nil)
		if err != nil {
			return err
		}
		if !created {
			fmt.Println("a run for this source is already queued or running")
			return nil
		}
		fmt.Printf("queued job %d for %s\n", id, *source)
		return nil
	})
}

func runOnce(ctx context.Context, args []string) error {
	fs := flag.NewFlagSet("run", flag.ExitOnError)
	source := fs.String("source", "", "source id")
	if err := fs.Parse(args); err != nil {
		return err
	}
	if *source == "" {
		return errors.New("-source required")
	}
	cfg, err := loadConfig()
	if err != nil {
		return err
	}
	var result connector.Result
	err = withStore(ctx, func(s *store.Store) error {
		src, err := s.SourceByID(ctx, *source)
		if err != nil {
			return err
		}
		runID := "run_" + randomToken()[:16]
		if err := s.StartRun(ctx, runID, src.ID); err != nil {
			return err
		}
		runner := &connector.Runner{
			ConnectorsDir: cfg.ConnectorsDir,
			IngestURL:     cfg.IngestURL,
			Secret:        cfg.Secret,
			StateDir:      cfg.StateDir,
			CursorFunc:    func(ctx context.Context) ([]byte, error) { return s.Cursor(ctx, src.ID) },
		}
		res, runErr := runner.Run(ctx, src, runID)
		result = res
		msg := ""
		if runErr != nil {
			msg = runErr.Error()
		}
		if err := s.FinishRun(ctx, runID, res.Stats, msg); err != nil {
			return err
		}
		return runErr
	})
	if len(result.Stats) > 0 {
		fmt.Printf("stats: %s\n", string(result.Stats))
	}
	return err
}

func worker(ctx context.Context, args []string) error {
	fs := flag.NewFlagSet("worker", flag.ExitOnError)
	once := fs.Bool("once", false, "process one job and exit")
	if err := fs.Parse(args); err != nil {
		return err
	}
	cfg, err := loadConfig()
	if err != nil {
		return err
	}
	s, err := store.Open(ctx, cfg.DatabaseURL)
	if err != nil {
		return err
	}
	defer s.Close()
	blobs, err := blob.Open(cfg.BlobDir)
	if err != nil {
		return err
	}
	proc := &web.Processor{Store: s, Blobs: blobs}
	q := jobs.New(s.Pool)
	runner := &connector.Runner{
		ConnectorsDir: cfg.ConnectorsDir,
		IngestURL:     cfg.IngestURL,
		Secret:        cfg.Secret,
		StateDir:      cfg.StateDir,
		CursorFunc:    func(ctx context.Context) ([]byte, error) { return nil, nil },
	}

	lastReap := time.Now()
	for {
		if ctx.Err() != nil {
			return nil
		}
		if time.Since(lastReap) > 30*time.Second {
			if n, err := q.Reap(ctx); err == nil && n > 0 {
				log.Printf("requeued %d expired lease(s)", n)
			}
			lastReap = time.Now()
		}

		job, err := q.Claim(ctx, []string{"connector.run", "diff.page"}, 10*time.Minute)
		if errors.Is(err, jobs.ErrEmpty) {
			if *once {
				return nil
			}
			select {
			case <-ctx.Done():
				return nil
			case <-time.After(2 * time.Second):
			}
			continue
		}
		if err != nil {
			return err
		}
		if err := process(ctx, s, q, runner, proc, job); err != nil {
			log.Printf("job %d failed: %v", job.ID, err)
		}
		if *once {
			return nil
		}
	}
}

func process(ctx context.Context, s *store.Store, q *jobs.Queue, runner *connector.Runner, proc *web.Processor, job jobs.Job) error {
	if job.Kind == "diff.page" {
		return processDiff(ctx, q, proc, job)
	}
	if job.SourceID == nil {
		_ = q.Fail(ctx, job.ID, errors.New("connector.run job without source"))
		return errors.New("job has no source")
	}
	src, err := s.SourceByID(ctx, *job.SourceID)
	if err != nil {
		_ = q.Fail(ctx, job.ID, err)
		return err
	}
	runID := fmt.Sprintf("run_%d_%s", job.ID, randomToken()[:8])
	if err := s.StartRun(ctx, runID, src.ID); err != nil {
		_ = q.Fail(ctx, job.ID, err)
		return err
	}
	runner.CursorFunc = func(ctx context.Context) ([]byte, error) { return s.Cursor(ctx, src.ID) }
	res, runErr := runner.Run(ctx, src, runID)
	msg := ""
	if runErr != nil {
		msg = runErr.Error()
	}
	if err := s.FinishRun(ctx, runID, res.Stats, msg); err != nil {
		log.Printf("finish run %s: %v", runID, err)
	}
	if runErr != nil {
		_ = q.Fail(ctx, job.ID, runErr)
		return runErr
	}
	if err := q.Complete(ctx, job.ID); err != nil {
		return err
	}
	log.Printf("source %s run %s ok: %s", src.ID, runID, string(res.Stats))

	// Schedule the next poll for this source. The dedupe key only blocks while a
	// job for it is live, so this re-arms after completion.
	if interval := pollInterval(src.Config); interval > 0 {
		_, _, err := q.Enqueue(ctx, "connector.run", &src.ID, "poll:"+src.ID, 0, nil)
		if err == nil {
			_, _ = s.Pool.Exec(ctx, `update job set run_at = now() + $2::interval
				where dedupe_key = $1 and state = 'queued'`,
				"poll:"+src.ID, fmt.Sprintf("%d seconds", int(interval.Seconds())))
		}
	}
	return nil
}

func processDiff(ctx context.Context, q *jobs.Queue, proc *web.Processor, job jobs.Job) error {
	var payload struct {
		RecordID int64 `json:"record_id"`
	}
	if err := json.Unmarshal(job.Payload, &payload); err != nil {
		_ = q.Fail(ctx, job.ID, err)
		return err
	}
	res, err := proc.ProcessRecord(ctx, payload.RecordID)
	if err != nil {
		_ = q.Fail(ctx, job.ID, err)
		return err
	}
	if err := q.Complete(ctx, job.ID); err != nil {
		return err
	}
	switch {
	case res.Baseline:
		log.Printf("page %s: baseline (%d blocks)", res.URL, res.SnapshotID)
	case res.ChangeSet != nil:
		log.Printf("page %s: %s", res.URL, res.ChangeSet.Summary)
	default:
		log.Printf("page %s: no stable change", res.URL)
	}
	return nil
}

func showDiffs(ctx context.Context, args []string) error {
	fs := flag.NewFlagSet("diffs", flag.ExitOnError)
	limit := fs.Int("limit", 20, "how many change sets to show")
	if err := fs.Parse(args); err != nil {
		return err
	}
	return withStore(ctx, func(s *store.Store) error {
		rows, err := s.RecentChangeSets(ctx, *limit)
		if err != nil {
			return err
		}
		if len(rows) == 0 {
			fmt.Println("no change sets yet")
			return nil
		}
		for _, row := range rows {
			var name string
			_ = s.Pool.QueryRow(ctx, `select canonical_name from entity where id = $1`, row.EntityID).Scan(&name)
			fmt.Printf("%s  %-40s sig=%.2f  %s\n",
				row.DetectedAt.UTC().Format("2006-01-02 15:04"), name, row.Significance, row.Summary)
		}
		return nil
	})
}

func pollInterval(config []byte) time.Duration {
	var c struct {
		IntervalS int `json:"interval_s"`
	}
	if err := json.Unmarshal(config, &c); err != nil {
		return 5 * time.Minute
	}
	if c.IntervalS == 0 {
		return 5 * time.Minute
	}
	return time.Duration(c.IntervalS) * time.Second
}

func replay(ctx context.Context, args []string) error {
	fs := flag.NewFlagSet("replay", flag.ExitOnError)
	source := fs.String("source", "", "source id")
	if err := fs.Parse(args); err != nil {
		return err
	}
	if *source == "" {
		return errors.New("-source required")
	}
	cfg, err := loadConfig()
	if err != nil {
		return err
	}
	blobs, err := blob.Open(cfg.BlobDir)
	if err != nil {
		return err
	}
	return withStore(ctx, func(s *store.Store) error {
		res, err := s.Replay(ctx, *source, blobs, normalize.NewRegistry())
		if err != nil {
			return err
		}
		fmt.Printf("replayed %d record(s), skipped %d, wrote %d observation(s)\n",
			res.Records, res.Skipped, res.Observations)
		return nil
	})
}

func showStats(ctx context.Context, args []string) error {
	fs := flag.NewFlagSet("stats", flag.ExitOnError)
	source := fs.String("source", "", "source id (all sources when empty)")
	if err := fs.Parse(args); err != nil {
		return err
	}
	return withStore(ctx, func(s *store.Store) error {
		src := *source
		fmt.Println("records by kind:")
		rows, err := s.Pool.Query(ctx, `
			select kind, count(*) from record
			where ($1 = '' or source_id = $1) group by kind order by 2 desc`, src)
		if err != nil {
			return err
		}
		for rows.Next() {
			var kind string
			var n int
			if err := rows.Scan(&kind, &n); err != nil {
				rows.Close()
				return err
			}
			fmt.Printf("  %-28s %d\n", kind, n)
		}
		rows.Close()
		fmt.Println("observations by kind:")
		rows, err = s.Pool.Query(ctx, `
			select kind, count(*) from observation
			where ($1 = '' or source_id = $1) group by kind order by 2 desc`, src)
		if err != nil {
			return err
		}
		defer rows.Close()
		for rows.Next() {
			var kind string
			var n int
			if err := rows.Scan(&kind, &n); err != nil {
				return err
			}
			fmt.Printf("  %-28s %d\n", kind, n)
		}
		return rows.Err()
	})
}

func randomToken() string {
	buf := make([]byte, 24)
	if _, err := rand.Read(buf); err != nil {
		panic(err)
	}
	return strings.TrimRight(hex.EncodeToString(buf), "=")
}
