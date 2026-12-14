# skynet

A personal watch platform: it collects from public places (git remotes, websites, Discord), archives what it sees before it can disappear, and turns the stream into a log, a diff, a graph, and a signal.

Spec: [docs/spec.md](docs/spec.md). UI mockup: [docs/ui-mockup.html](docs/ui-mockup.html).

**Status: M1 + M2 + M3.** Ingest, the raw archive, the durable queue, versioned normalization, replay, the git connector, page watching with anchor-based diffing, and a server-rendered UI over all of it. Discord, the JS diff, and the graph are still spec.

## What M1 is

```
connector (python)          core (go)                    postgres
    │                          │                            │
    ├── poll refs ────────────▶│                            │
    ├── POST /v1/ingest ──────▶│  archive body (zstd, content-addressed)
    │   records + cursor       ├── normalize (versioned) ──▶ records, observations, entities
    │                          ├── advance cursor ──────────▶ cursor_state  (same transaction)
    └── exit                   └── queue: SKIP LOCKED, leases, backoff
```

M2 adds the other half of the pipeline:

```
web connector (python)            core (go)
  fetch page ──▶ normalize into blocks (anchor + content hash)
              ──▶ POST only when the structure hash changed
                                     │
                                     ├── ingest commits the record AND enqueues a diff job
                                     ├── differ compares two snapshots: added / removed /
                                     │   modified / moved units, weights, significance
                                     └── change_set row + page.changed observation
```

Four properties this code is built to keep:

1. **A record and its cursor commit together.** A crash cannot advance collection past data that was never stored.
2. **Acking means archived.** The ingest API writes the body to the content-addressed blob store before the row exists; a record without its raw payload is never accepted.
3. **Normalization is versioned and replayable.** `replay` re-derives observations under the current normalizer version and never mutates the old rows, so two resolutions can be diffed.
4. **The queue is rows, not a broker.** `SKIP LOCKED` claim, a lease, exponential backoff, one running job per source, and enqueue-in-the-same-transaction, which a Redis queue cannot offer.

## Run it

```bash
docker compose up -d postgres        # or point DATABASE_URL at any Postgres 16+
export DATABASE_URL=postgres://skynet:skynet@127.0.0.1:5432/skynet?sslmode=disable
export SKYNET_SECRET=$(openssl rand -hex 32)

make build
./bin/skynetd migrate
./bin/skynetd serve &                                    # ingest API on 127.0.0.1:8080
./bin/skynetd source-add -id git:acme/widget \
  -config '{"repos":["https://github.com/acme/widget.git"],"interval_s":300}'
./bin/skynetd source-add -id web:acme -connector web \
  -config '{"targets":["https://acme.example/pricing"],"interval_s":900}'
./bin/skynetd job-add -source git:acme/widget
./bin/skynetd worker                                     # claims connector runs and diff jobs
```

The UI is on the same listener as the ingest API: open <http://127.0.0.1:8080/>.

| Route | What it answers |
|---|---|
| `/` | every source's cursor age, records, last run and failure state, plus the queue and the latest observations |
| `/changes` | the change feed, newest first, one row per diff |
| `/changes/{id}` | the units behind one diff: added, removed, modified, moved, with before/after text |
| `/entities` | everything resolved, heaviest first |
| `/entities/{id}` | one repo, person, or page: identifiers and a timeline of facts about it |
| `/sources/{id}` | one source's runs, stats and last error |

Pages are server-rendered and read-only; `?theme=dark` pins the theme when you want it reproducible.

Inspect what landed:

```bash
./bin/skynetd sources
psql $DATABASE_URL -c "select kind, count(*) from observation group by 1 order by 2 desc"
psql $DATABASE_URL -c "select kind, count(*) from record group by 1"
./bin/skynetd replay -source git:acme/widget            # no-op until a normalizer version moves
./bin/skynetd diffs -limit 20                           # page change sets, newest first
```

## Layout

```
cmd/skynetd/            CLI: migrate, serve, source-add, job-add, worker, run, replay
internal/store/         pool, migrations, the single transactional ingest path
internal/blob/          content-addressed zstd archive, hash-verified reads
internal/jobs/          durable queue: claim, lease, backoff, reap
internal/ingest/        POST /v1/ingest: auth, idempotency, decode, hand off
internal/normalize/     versioned normalizers per record kind
internal/connector/     child-process runner: run token, config, cursor, state dir
internal/web/           page differ: block matching, significance, change sets
internal/ui/            server-rendered pages: overview, changes, entities, sources
connectors/git/         the git connector (python, stdlib only)
connectors/web/         the web connector (python, stdlib only)
docs/                   spec + UI mockup
```

## Connector contract

A connector is a folder with `connector.py` and a manifest. The core gives it:

| env | meaning |
|---|---|
| `SKYNET_SOURCE` | source id it is collecting for |
| `SKYNET_RUN_ID` | the run this execution belongs to |
| `SKYNET_TOKEN` | run token: valid for this source and run only |
| `SKYNET_INGEST_URL` | where to POST records |
| `SKYNET_CONFIG` | the source's config JSON |
| `SKYNET_CURSOR` | the stored cursor, opaque to the core |
| `SKYNET_STATE_DIR` | private scratch directory |

It posts `{"source","run_id","cursor","records":[{external_id,kind,fetched_at,body(base64)}]}`
and prints one JSON line of stats on stdout. It gets no database credentials and no
network access to anything but the sources it was pointed at. A connector that exits
non-zero fails its job, which is retried with backoff.

## Tests

```bash
go test ./...
```

The integration tests boot a real Postgres (`embedded-postgres`, downloaded once) and
two end-to-end tests drive the actual Python connectors:

- **git** against a real repo: initial import, an idle poll that must add nothing, a
  normal push, then a force-push that must be detected as `repo.history_rewritten`
  with the orphaned commit still present locally. The pin under
  `refs/skynet/seen/<sha>` is what stops the mirror garbage-collecting the evidence.
- **web** against a live page: the first fetch must be a baseline, an unchanged
  refetch must post nothing at all, and a changed page must produce a change set
  whose units carry before/after text. Ingest has to have scheduled the diff job in
  the same transaction as the record, so the test claims that job from the queue
  rather than calling the differ directly.

The UI test boots the same stack, seeds a page change and a commit, and requests
every route — so a broken query or a template typo fails the build rather than
the person.

## Next

The JS half of change detection: asset discovery from HTML and build manifests,
structural diffing of bundles by declaration, and the literal diff of URLs and
strings that makes a bundle change readable (spec §10.2). After that, Discord.
