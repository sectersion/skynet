package jobs

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

// Queue is a durable Postgres job queue: rows are claimed with SKIP LOCKED,
// leased with a deadline, and retried with exponential backoff. Because jobs are
// rows, they can be enqueued in the same transaction as the state change that
// justifies them, which no external broker can offer.
type Queue struct {
	pool *pgxpool.Pool
}

func New(pool *pgxpool.Pool) *Queue { return &Queue{pool: pool} }

type Job struct {
	ID          int64
	Kind        string
	SourceID    *string
	Priority    int
	Payload     []byte
	Attempts    int
	MaxAttempts int
}

// Enqueue inserts a job. dedupeKey may be empty; when set, a repeat insert is a no-op.
func (q *Queue) Enqueue(ctx context.Context, kind string, sourceID *string, dedupeKey string, priority int, payload []byte) (int64, bool, error) {
	if len(payload) == 0 {
		payload = []byte("{}")
	}
	var key *string
	if dedupeKey != "" {
		key = &dedupeKey
	}
	var id int64
	err := q.pool.QueryRow(ctx, `
		insert into job (kind, source_id, dedupe_key, priority, payload)
		values ($1, $2, $3, $4, $5)
		on conflict (dedupe_key) where dedupe_key is not null and state in ('queued', 'running') do nothing
		returning id`, kind, sourceID, key, priority, payload).Scan(&id)
	if errors.Is(err, pgx.ErrNoRows) {
		return 0, false, nil
	}
	if err != nil {
		return 0, false, fmt.Errorf("enqueue %s: %w", kind, err)
	}
	return id, true, nil
}

// Claim leases the next runnable job for the given kinds. One running job per source
// is enforced here, which is what keeps a source from overlapping itself.
func (q *Queue) Claim(ctx context.Context, kinds []string, lease time.Duration) (Job, error) {
	var job Job
	err := q.pool.QueryRow(ctx, `
		with candidate as (
			select j.id
			from job j
			where j.state = 'queued'
			  and j.run_at <= now()
			  and j.kind = any($1)
			  and not exists (
				select 1 from job r
				where r.state = 'running'
				  and r.source_id is not null
				  and r.source_id = j.source_id)
			order by j.priority desc, j.run_at asc, j.id asc
			for update skip locked
			limit 1
		)
		update job set state = 'running',
		               attempts = attempts + 1,
		               lease_until = now() + $2::interval,
		               updated_at = now()
		from candidate
		where job.id = candidate.id
		returning job.id, job.kind, job.source_id, job.priority, job.payload, job.attempts, job.max_attempts`,
		kinds, fmt.Sprintf("%d seconds", int(lease.Seconds()))).
		Scan(&job.ID, &job.Kind, &job.SourceID, &job.Priority, &job.Payload, &job.Attempts, &job.MaxAttempts)
	if errors.Is(err, pgx.ErrNoRows) {
		return Job{}, ErrEmpty
	}
	return job, err
}

var ErrEmpty = errors.New("queue empty")

// Complete marks a job done.
func (q *Queue) Complete(ctx context.Context, id int64) error {
	_, err := q.pool.Exec(ctx,
		`update job set state = 'done', lease_until = null, updated_at = now() where id = $1`, id)
	return err
}

// Fail records an error and reschedules with exponential backoff until max_attempts.
func (q *Queue) Fail(ctx context.Context, id int64, cause error) error {
	_, err := q.pool.Exec(ctx, `
		update job set
			state = case when attempts >= max_attempts then 'failed' else 'queued' end,
			last_error = $2,
			lease_until = null,
			run_at = case when attempts >= max_attempts then run_at
			              else now() + make_interval(secs => least(900, power(2, attempts) * 15)) end,
			updated_at = now()
		where id = $1`, id, cause.Error())
	return err
}

// Reap requeues jobs whose lease expired (crashed worker, killed process).
func (q *Queue) Reap(ctx context.Context) (int, error) {
	tag, err := q.pool.Exec(ctx, `
		update job set state = case when attempts >= max_attempts then 'failed' else 'queued' end,
		               lease_until = null,
		               last_error = coalesce(last_error, 'lease expired'),
		               updated_at = now()
		where state = 'running' and lease_until is not null and lease_until < now()
		  and attempts < max_attempts`)
	if err != nil {
		return 0, err
	}
	tag2, err := q.pool.Exec(ctx, `
		update job set state = 'failed', lease_until = null, updated_at = now(),
		               last_error = coalesce(last_error, 'lease expired')
		where state = 'running' and lease_until is not null and lease_until < now()
		  and attempts >= max_attempts`)
	if err != nil {
		return 0, err
	}
	return int(tag.RowsAffected() + tag2.RowsAffected()), nil
}

// Stats returns counts by state, used by the health page and by tests.
func (q *Queue) Stats(ctx context.Context) (map[string]int, error) {
	rows, err := q.pool.Query(ctx, `select state, count(*) from job group by state`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := map[string]int{}
	for rows.Next() {
		var state string
		var n int
		if err := rows.Scan(&state, &n); err != nil {
			return nil, err
		}
		out[state] = n
	}
	return out, rows.Err()
}
