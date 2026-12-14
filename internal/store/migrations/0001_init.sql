-- 0001_init.sql — M1 core schema.
-- One write path: ingest writes records + observations + cursor in a single transaction.
-- One durable queue: job rows, claimed with SKIP LOCKED, leased, and retried with backoff.

create table source (
  id          text primary key,
  connector   text not null,
  config      jsonb not null default '{}'::jsonb,
  token_hash  text not null,
  status      text not null default 'active',
  created_at  timestamptz not null default now(),
  last_run_at timestamptz
);

create table run (
  id          text primary key,
  source_id   text not null references source(id) on delete cascade,
  started_at  timestamptz not null default now(),
  finished_at timestamptz,
  stats       jsonb not null default '{}'::jsonb,
  error       text
);

create index run_source_idx on run (source_id, started_at desc);

-- One raw fetched artifact. external_id is the connector's stable idempotency key.
create table record (
  id           bigserial primary key,
  source_id    text not null references source(id) on delete cascade,
  external_id  text not null,
  kind         text not null,
  fetched_at   timestamptz not null,
  content_hash text not null,
  blob_path    text not null,
  run_id       text references run(id) on delete set null,
  size_bytes   int not null,
  norm_version int,
  created_at   timestamptz not null default now(),
  unique (source_id, external_id)
);

create index record_kind_idx on record (kind, created_at desc);
create index record_hash_idx on record (content_hash);

create table entity (
  id             bigserial primary key,
  kind           text not null,
  canonical_name text not null,
  status         text not null default 'unclaimed',
  created_at     timestamptz not null default now()
);

create table identifier (
  id         bigserial primary key,
  entity_id  bigint not null references entity(id) on delete cascade,
  scheme     text not null,
  value      text not null,
  strength   text not null default 'strong',
  first_seen timestamptz not null default now(),
  unique (scheme, value)
);

create table observation (
  id           bigserial primary key,
  entity_id    bigint not null references entity(id) on delete cascade,
  source_id    text not null references source(id) on delete cascade,
  record_id    bigint not null references record(id) on delete cascade,
  kind         text not null,
  observed_at  timestamptz not null,
  payload      jsonb not null default '{}'::jsonb,
  confidence   real not null default 1.0,
  norm_version int not null,
  created_at   timestamptz not null default now(),
  unique (record_id, entity_id, kind, norm_version)
);

create index observation_entity_idx on observation (entity_id, observed_at desc);
create index observation_kind_idx on observation (kind, observed_at desc);

-- Cursor is advanced in the same transaction as the records it accounts for.
create table cursor_state (
  source_id  text primary key references source(id) on delete cascade,
  cursor     jsonb not null default '{}'::jsonb,
  updated_at timestamptz not null default now()
);

create table job (
  id           bigserial primary key,
  kind         text not null,
  source_id    text references source(id) on delete cascade,
  dedupe_key   text,
  priority     int not null default 0,
  payload      jsonb not null default '{}'::jsonb,
  state        text not null default 'queued' check (state in ('queued','running','done','failed')),
  attempts     int not null default 0,
  max_attempts int not null default 5,
  run_at       timestamptz not null default now(),
  lease_until  timestamptz,
  last_error   text,
  created_at   timestamptz not null default now(),
  updated_at   timestamptz not null default now()
);

create index job_claim_idx on job (priority desc, run_at, id) where state = 'queued';
-- Dedupe only blocks a duplicate while the job is still live; finished history may repeat.
create unique index job_active_dedupe on job (dedupe_key)
  where dedupe_key is not null and state in ('queued', 'running');
create index job_running_idx on job (source_id) where state = 'running';
