package jobs_test

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/sectersion/skynet/internal/jobs"
	"github.com/sectersion/skynet/internal/store"
	"github.com/sectersion/skynet/internal/testutil"
)

func newQueue(t *testing.T) (*store.Store, *jobs.Queue) {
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
	for _, id := range []string{"git:a", "git:b"} {
		if err := s.CreateSource(ctx, id, "git", nil, "tok"); err != nil {
			t.Fatal(err)
		}
	}
	return s, jobs.New(s.Pool)
}

func TestDedupeBlocksOnlyWhileLive(t *testing.T) {
	ctx := context.Background()
	_, q := newQueue(t)
	src := "git:a"

	_, created, err := q.Enqueue(ctx, "connector.run", &src, "poll:"+src, 0, nil)
	if err != nil || !created {
		t.Fatalf("first enqueue created=%v err=%v", created, err)
	}
	id2, created, err := q.Enqueue(ctx, "connector.run", &src, "poll:"+src, 0, nil)
	if err != nil {
		t.Fatal(err)
	}
	if created || id2 != 0 {
		t.Fatalf("duplicate should be refused while live, got id=%d created=%v", id2, created)
	}

	job, err := q.Claim(ctx, []string{"connector.run"}, time.Minute)
	if err != nil {
		t.Fatalf("claim: %v", err)
	}
	if err := q.Complete(ctx, job.ID); err != nil {
		t.Fatal(err)
	}
	// Finished history must not block the next poll.
	if _, created, err := q.Enqueue(ctx, "connector.run", &src, "poll:"+src, 0, nil); err != nil || !created {
		t.Fatalf("re-enqueue after completion created=%v err=%v", created, err)
	}
}

func TestOneRunningJobPerSource(t *testing.T) {
	ctx := context.Background()
	_, q := newQueue(t)
	a, b := "git:a", "git:b"
	if _, _, err := q.Enqueue(ctx, "connector.run", &a, "poll:"+a, 0, nil); err != nil {
		t.Fatal(err)
	}
	if _, _, err := q.Enqueue(ctx, "connector.run", &b, "poll:"+b, 0, nil); err != nil {
		t.Fatal(err)
	}
	if _, _, err := q.Enqueue(ctx, "connector.run", &a, "backfill:"+a, 5, nil); err != nil {
		t.Fatal(err)
	}

	first, err := q.Claim(ctx, []string{"connector.run"}, time.Minute)
	if err != nil {
		t.Fatalf("claim 1: %v", err)
	}
	secondJob, err := q.Claim(ctx, []string{"connector.run"}, time.Minute)
	if err != nil {
		t.Fatalf("claim 2: %v", err)
	}
	if first.SourceID == nil || secondJob.SourceID == nil {
		t.Fatal("jobs should carry their source")
	}
	if *first.SourceID == *secondJob.SourceID {
		t.Fatalf("same source claimed twice: %s", *first.SourceID)
	}
	// The third job is for the busy source, so nothing else is claimable.
	if _, err := q.Claim(ctx, []string{"connector.run"}, time.Minute); !errors.Is(err, jobs.ErrEmpty) {
		t.Fatalf("expected empty queue for busy source, got %v", err)
	}
}

func TestExpiredLeaseIsRequeued(t *testing.T) {
	ctx := context.Background()
	s, q := newQueue(t)
	src := "git:a"
	if _, _, err := q.Enqueue(ctx, "connector.run", &src, "poll:"+src, 0, nil); err != nil {
		t.Fatal(err)
	}
	job, err := q.Claim(ctx, []string{"connector.run"}, time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := s.Pool.Exec(ctx,
		`update job set lease_until = now() - interval '1 second' where id = $1`, job.ID); err != nil {
		t.Fatal(err)
	}
	n, err := q.Reap(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if n != 1 {
		t.Fatalf("reaped %d, want 1", n)
	}
	again, err := q.Claim(ctx, []string{"connector.run"}, time.Minute)
	if err != nil {
		t.Fatalf("claim after reap: %v", err)
	}
	if again.ID != job.ID || again.Attempts != 2 {
		t.Fatalf("reaped job should return with attempts=2, got id=%d attempts=%d", again.ID, again.Attempts)
	}
}

func TestFailuresBackoffThenGiveUp(t *testing.T) {
	ctx := context.Background()
	s, q := newQueue(t)
	src := "git:a"
	if _, _, err := q.Enqueue(ctx, "connector.run", &src, "poll:"+src, 0, nil); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Pool.Exec(ctx, `update job set max_attempts = 2`); err != nil {
		t.Fatal(err)
	}

	for attempt := 1; attempt <= 2; attempt++ {
		job, err := q.Claim(ctx, []string{"connector.run"}, time.Minute)
		if err != nil {
			t.Fatalf("claim attempt %d: %v", attempt, err)
		}
		if err := q.Fail(ctx, job.ID, errors.New("boom")); err != nil {
			t.Fatal(err)
		}
		// Backoff pushes the job into the future, so it is not immediately claimable.
		if _, err := q.Claim(ctx, []string{"connector.run"}, time.Minute); !errors.Is(err, jobs.ErrEmpty) {
			t.Fatalf("attempt %d: job should be delayed, got %v", attempt, err)
		}
		if _, err := s.Pool.Exec(ctx, `update job set run_at = now() where state = 'queued'`); err != nil {
			t.Fatal(err)
		}
	}

	var state string
	var attempts int
	if err := s.Pool.QueryRow(ctx, `select state, attempts from job limit 1`).Scan(&state, &attempts); err != nil {
		t.Fatal(err)
	}
	if state != "failed" || attempts != 2 {
		t.Fatalf("state=%s attempts=%d, want failed/2", state, attempts)
	}
}
