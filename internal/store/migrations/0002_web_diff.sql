-- 0002_web_diff.sql — snapshots and change sets for page watching.
-- A snapshot is the normalized view of one page at one time; a change set is the
-- diff between two snapshots of the same target. Snapshots keep block hashes and
-- short text excerpts, never whole documents (the raw body is in the blob archive).

create table snapshot (
  id             bigserial primary key,
  entity_id      bigint not null references entity(id) on delete cascade,
  record_id      bigint not null references record(id) on delete cascade,
  observed_at    timestamptz not null,
  structure_hash text not null,
  block_count    int not null,
  blocks         jsonb not null,
  assets         jsonb not null default '[]'::jsonb,
  created_at     timestamptz not null default now(),
  unique (record_id)
);

create index snapshot_entity_idx on snapshot (entity_id, observed_at desc);

create table change_set (
  id            bigserial primary key,
  entity_id     bigint not null references entity(id) on delete cascade,
  from_snapshot bigint references snapshot(id) on delete set null,
  to_snapshot   bigint not null references snapshot(id) on delete cascade,
  detected_at   timestamptz not null default now(),
  units         jsonb not null,
  significance  real not null default 0,
  summary       text not null default '',
  unique (to_snapshot)
);

create index change_set_entity_idx on change_set (entity_id, detected_at desc);
create index change_set_significance_idx on change_set (significance desc, detected_at desc);
