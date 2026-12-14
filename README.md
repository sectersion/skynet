# skynet

A personal watch platform: it collects from public places (git remotes, websites, Discord), archives what it sees before it can disappear, and turns the stream into a log, a diff, a graph, and a signal.

Spec: [docs/spec.md](docs/spec.md). UI mockup: [docs/ui-mockup.html](docs/ui-mockup.html).

**Status: M1.** Ingest, the raw archive, the durable queue, versioned normalization, replay, and the git connector. Collection, diffing, the graph, and the UI are still spec.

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
./bin/skynetd job-add -source git:acme/widget
./bin/skynetd worker                                     # claims runs and executes the connector
```

Inspect what landed:

```bash
./bin/skynetd sources
psql $DATABASE_URL -c "select kind, count(*) from observation group by 1 order by 2 desc"
psql $DATABASE_URL -c "select kind, count(*) from record group by 1"
./bin/skynetd replay -source git:acme/widget            # no-op until a normalizer version moves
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
connectors/git/         the git connector (python, stdlib only)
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
the end-to-end test drives the actual Python connector against a real git repo:
initial import, an idle poll that must add nothing, a normal push, then a force-push
that must be detected as `repo.history_rewritten` with the orphaned commit still
present locally. That last assertion is the one that matters: the pin under
`refs/skynet/seen/<sha>` is what stops the mirror from garbage-collecting the evidence.

## Next

M2 finishes the git connector's budget and politeness rules and adds the website
scraper with the anchor-based diff (spec §10). The control plane is M4, deliberately
after there is real data for it to control.
