# skynet — Public-Data Watch Platform

**Status:** v0.9 draft — replaces v0.8. §10.1 (page diffing), the git/web connectors, and a first read-only UI (§15/16, subset) are implemented; §10.2 (JS) and everything after are still spec. Locks in Go core + Python connectors + Postgres queue (D1, D2, D6), with Redis as an additive later choice (D14). Discord scope is now everything the account can see (§9.1, D13), and the UI mockup lives at `docs/ui-mockup.html`.
**Owner:** Oliver
**Scope of this document:** what to build, why each piece exists, and where the sharp edges are. Recommendations come with their alternative; assumptions are `[A1]`…`[A9]` (§24); open questions are `OQ-1`…`OQ-8` (§23).

---

## 1. Summary

skynet continuously watches a declared set of public places — git repositories, websites and their code, Discord channels — captures everything it sees before it can disappear, and turns the stream into four products:

1. **A log.** Every message, commit, and page revision, searchable, with provenance.
2. **A diff.** Not "the page changed" but "this script block changed, this endpoint string appeared, this dependency was added, this commit was rewritten."
3. **A graph.** Accounts, servers, channels, repos and sites as one network — discovered outward from seeds by a bounded crawler, and connected by observable evidence: mutual follows, contributions to the same repo, shared orgs, mentions. Every edge carries a weighted strength and the reasons for it.
4. **A signal.** Standing watches that fire when something moves, and activity baselines that say when someone has gone quiet.

The system is personal, single-operator, and runs on one box. Adding seeds and steering the crawler happen in the same web UI that shows the results — the system is driven, not just read, and the control plane is designed with the assumption that a mis-click can burn a rate budget. See §16.

## 2. What this actually is

It is automated surveillance of public spaces — the operator's own words were "I would call it spying, but it's not really spying," and the honest framing is: *the collection is of public material, the aggregation is of individuals, and the aggregation is what makes it surveillance-shaped.*

That has consequences the spec must absorb rather than deny:

- **Capture at first sight.** Deletion, edits, history rewrites, and page changes are the primary events of interest, and they are irreversible upstream. Anything not captured when it was visible is gone. This drives §3.1, §8, §9.1, and the archive-first design.
- **Third parties are the subjects.** Most entities in the graph are people who did not consent and do not know. The mitigations are scope discipline (watched places, not a dragnet), retention controls, and a deletion path (§20). They are not a license, and this document does not pretend the ethical question is settled by them.
- **Every collection method carries its own risk.** Official APIs carry quota risk; scrapers carry breakage risk; the Discord self-bot carries account-termination risk (§9.2). None of these are hidden behind a generic "connector" abstraction — each is called out where it applies.

## 3. Design principles

1. **Raw first, forever.** Archive the payload byte-for-byte before parsing. Parsers, diff algorithms, and the resolver will all be rewritten; the archive is what makes that free. Replay is a first-class operation.
2. **Differences are the product.** A monitored thing that never changes produces one record, not a thousand. Storage and UI are optimized around change events, not polling events.
3. **Provenance on every fact.** Every claim in the UI links to the raw record and the run that produced it. An unexplainable correlation is a rumor.
4. **Connectors are hostile code.** A connector touches the internet and gets no DB access, a memory cap, a timeout, and an ingest token scoped to its own source.
5. **One operator, one Postgres.** Postgres is queue, index, graph, and full-text. No Redis, no Neo4j, no Qdrant, no Kubernetes — each is an operational surface paid for by attention that a personal system does not have.
6. **Collection is a budget, not a firehose.** Every upstream has a shared, enforced, observable rate budget. Politeness is a safety property: being banned is the failure mode that costs the most and is easiest to avoid.

## 4. Goals and non-goals

### Goals

- **G1.** A new source type is one self-contained connector folder plus a manifest — registered live, no core changes, no migration.
- **G2.** Zero-loss incremental collection: crash, reboot, or a week offline resumes from a cursor with no gaps and no duplicates.
- **G3.** Capture deletions and rewrites. A deleted Discord message, a force-pushed commit, or a replaced page is retained with a tombstone and a timestamp.
- **G4.** Answer "what changed here" for a page, a script, or a repo with a structured change set — added/removed/modified units, not a wall of text.
- **G5.** Answer "who is this, and who do they move with" across GitHub, Discord, and the web in one entity page plus a network view.
- **G6.** Detect quiet and spikes: per-entity activity baselines with deviation scoring, not just raw counts.
- **G7.** Run unattended for months on one box, with an honest health page naming every silently-broken collector.
- **G8.** Discover outward from seeds: expand the GitHub graph from a watched repo to its contributors, their orgs, and their follow relationships, and rank every discovered account by how strongly it connects to something already in scope.
- **G9.** Steer the whole system from a web UI: enrol a repo, org, site, guild or channel without editing a config file, and pause, re-scope, or delete it with the frontier and budget reacting immediately.
- **G10.** One big-data view over the whole machine — what is flowing, what is queued, what changed, and what the graph looks like right now — distinct from the health view that says what is broken.

### Non-goals

- **Not multi-user.** No accounts, roles, sharing, or per-user isolation (`[A9]`).
- **Not a crawler of the open web.** Discovery is bounded to the GitHub graph (§8.4): seeded, depth-capped, fan-out-capped, and budget-capped. There is no open-web crawl, and no crawl mode that runs without a seed the operator chose.
- **Not real-time.** 30s freshness on hot targets, minutes elsewhere. Sub-second latency is not a goal.
- **Not an ML platform.** LLM assistance is an optional enrichment stage that can be switched off without losing collection, diffing, or search.
- **Not a distribution tool.** No export of third-party data in bulk, no publishing. Per-entity and per-query export only.

## 5. Model

| Noun | Meaning |
|---|---|
| **Source** | A connector instance: which connector, which version, which config, which credentials |
| **Record** | One raw artifact fetched: a message batch, an HTML page, a git commit, a JS bundle. Content-addressed, immutable |
| **Observation** | A normalized fact from a record, attached to an entity, with `observed_at` (upstream time) and `fetched_at` |
| **Entity** | A thing observations are about: person, account, repo, site, page, message, channel, server, commit, event |
| **Edge** | A weighted, provenance-bearing relation between entities |
| **Change Set** | A structured diff for one monitored target across two points in time (§10) |
| **Watch** | A predicate over incoming observations with a delivery policy |
| **Run** | One connector execution: cursor in, cursor out, stats, errors |
| **Frontier** | The crawl's work queue: nodes to visit, with depth, priority, and the edge that discovered them |
| **Seed** | An operator-declared entry point — repo, org, user, site URL, guild/channel — with its own expansion policy and budget |
| **Profile link** | A URL an account publishes about itself (bio, custom status, per-guild bio); simultaneously an edge and a crawl seed |

Three structural consequences:

- **Records are the expensive thing to lose; everything else is rebuildable.** Budget archive integrity accordingly, and back up blobs before any other optimisation.
- **Observations are append-only.** Corrections arrive as new observations with a superseding pointer, never as updates. This is what lets a replay produce a diff instead of a mystery.
- **`observed_at` ≠ `fetched_at`.** Ordering and activity analysis use `observed_at` with a documented tiebreak; quarantine and freshness use `fetched_at`.

## 6. Architecture

```mermaid
flowchart TB
  subgraph src["Watched places"]
    R["git remotes"]
    W["websites + JS"]
    D["Discord channels"]
    X["future connectors"]
  end

  R --> CR
  W --> CR
  D --> CR
  X --> CR

  CR["Connectors<br/>sandboxed, budget-capped"] -->|"records + cursors"| ING

  ING["Ingest API<br/>idempotency, quota, scrub"] --> BL["Blob archive<br/>content-addressed"]
  ING --> PG[("Postgres<br/>records, observations, graph, queue")]

  PG --> DIF["Diff engine<br/>git / DOM / JS"]
  PG --> NORM["Normalizers<br/>versioned"]
  PG --> CRW["Crawler frontier<br/>depth + budget capped"]
  CRW -->|"new seeds, accounts"| CR
  DIF --> PG
  NORM --> RES["Resolver<br/>matches + review queue"]
  RES --> ANL["Analytics<br/>activity, graph, anomalies"]
  ANL --> PG

  PG --> QRY["Search + query"]
  PG --> WT["Watch evaluator"]
  WT --> NTF["Digest / instant"]
  QRY --> UI["UI<br/>big-data view, log, entity, graph"]
  UI -->|"seeds, policies, pauses"| SEED["Seed & crawler control<br/>audited, budget-checked"]
  SEED --> PG
  SEED --> CRW
```

One write path (gateway → archive + Postgres), one read path (search/query over Postgres), and one control path that mutates configuration rather than data. Features attach at the edges. The diff engine and analytics are consumers of records, never intermediaries in collection.

## 7. Connector contract

The contract is the modularity guarantee, so it is specified precisely.

### 7.1 Kinds

| Kind | Mode | Used for |
|---|---|---|
| `poller` | Incremental pull with cursor | GitHub API, RSS, any paged API |
| `git` | Ref poll + partial fetch | Any git remote: GitHub, GitLab, Gitea, self-hosted |
| `stream` | Long-lived connection with resume; live only, no history | Discord gateway |
| `scraper` | Fetch + extract + structural fingerprint | Websites, JS bundles, docs |
| `webhook` | Push with signature verification | GitHub events, if pushed instead of polled |

### 7.2 Folder shape

```
connectors/<slug>/
  manifest.yaml
  connector.py           # entrypoint
  config.schema.json     # validated before any run
  tests/golden/          # fixed input -> expected observations; run on every upgrade
```

### 7.3 Protocol

- **Core → connector:** `POST /run` `{config, cursor, budget, deadline}`; connector streams `record`, `progress`, and one terminal `result {cursor_out, stats}`.
- **Connector → core:** `POST /ingest` with record and observation batches. Never a DB connection.

Guarantees the core enforces and connectors must respect:

- **Idempotency** by `(source_id, external_id)`. Duplicates are counted no-ops.
- **Opaque cursors.** The core stores, replays after crash, and never interprets them.
- **Budget handed in, not discovered.** Running out of budget returns partial success with an advanced cursor, not an exception.
- **Kill-safe.** The core may terminate a run on timeout, revocation, or operator action; checkpointing is the connector's job.
- **Backfill is a mode, not a second connector.** `backfill` capability means the core can request a date range with a synthetic cursor, in resumable chunks at lower priority than scheduled runs.

### 7.4 Manifest

```yaml
slug: discord-user
version: 3
kind: stream
entrypoint: connector.py
capabilities: [incremental, backfill, live]
auth: {type: user_token, vault_ref: discord_selfbot}
budget:
  upstream: discord-api       # shared with every other Discord connector
  requests_per_minute: 180
  gateway_reconnects_per_hour: 6
limits: {max_runtime_s: 0, memory_mb: 512, cache_mb: 2048}
risk:
  tos: "user-account automation; account termination possible"
  account: "dedicated account, not primary"
```

`upstream` keys the budget by service, so three GitHub connectors cannot multiply an hourly allowance. `risk` is a first-class manifest field: the health page renders it, and the spec's §20 posture is visible at the point of configuration.

### 7.5 Isolation and versioning

Each run is a child process with no DB credentials, its own cache dir, memory cap, wall clock, and outbound network only. Ingest tokens are scoped per source. Manifest updates register live. **Normalizer versions are pinned per record**, so upgrading a connector never silently reinterprets history; a replay does that explicitly and produces a new version to diff.

## 8. GitHub: git watching and graph crawling

Two halves, deliberately separate. **Watching** (§8.1–8.3) is host-agnostic — anything speaking git, not just GitHub's API — and is strictly more capable than API watching because the API never shows you what was force-pushed away. **Crawling** (§8.4–8.5) is GitHub-API-specific and exists to *find* things worth watching: it expands outward from seeds through the graph of contributors, follows, and orgs, ranking as it goes.

### 8.1 Poll loop

1. **Ref snapshot.** `git ls-remote --heads --tags <url>` on a per-repo interval (30s hot, 15m cold `[A1]`). Cheap: one HTTP round trip, no objects.
2. **Ref diff.** Compare against the last snapshot: added refs, moved refs, deleted refs, tags created.
3. **Fetch only movement.** `git fetch --filter=blob:none --no-tags <url> <ref>` into a local bare mirror. Blobs arrive lazily, on demand, only for paths that actually changed.
4. **Commit walk.** `git rev-list old..new --reverse`, then per commit `git diff-tree --name-status` for paths, and `git cat-file` for the changed blobs of interest (default: text files under a size cap `[A2]`).
5. **Store.** Commit metadata as an observation; changed blobs as content-addressed records; the diff as a change set (§10.3).

### 8.2 Rewrite and deletion detection

- **Non-fast-forward ref moves** are `history_rewritten` events carrying the orphaned commit ids. This is the highest-signal event the git connector produces and should be surfaced prominently, not buried.
- **Retention against upstream GC:** every observed commit id is pinned under a local synthetic ref `refs/skynet/seen/<sha>`. Upstream force-pushing or deleting a branch then cannot make the objects disappear locally. Without this, the mirror garbage-collects exactly the evidence that matters.
- **Repo deletion / visibility change:** `ls-remote` failure or 404 is a `repo_unreachable` event with a tombstone; a repo flipping public→private is recorded, not interpreted.
- **History surgery inside a repo** (rebase, tag move, commit amend) is captured through the same non-fast-forward path, so no separate logic is needed.

### 8.3 Derived signals

Beyond raw diffs, the git stage derives observations that are cheap and disproportionately useful: dependency changes (`package.json`, lockfiles, `Cargo.toml`, `go.mod`), CI config changes, license changes, large binary additions, new top-level directories, tag/release cadence, and commit-time patterns per author.

**Budget note:** a first clone of a large repo is expensive. Default to a partial, depth-limited mirror plus a declared "interesting paths" filter, with full history as an explicit backfill. Without that, one big repository can consume an afternoon of bandwidth on a Pi.

### 8.4 The crawler: a bounded frontier

Watching answers "what changed in places I declared". Crawling answers "who else is connected to the places I declared" — and without it the profile graph only ever contains accounts typed in by hand, which defeats the point of a graph.

**Frontier model.** Work items are `(node_kind, node_key, depth, priority, discovered_via)`. `discovered_via` is the edge that produced the item, so every crawled account carries the reason it was crawled and the UI can always answer "why is this person in here".

**Seeds:** declared by the operator in the UI (§16.1) — repos, orgs, users, site URLs, guilds and channels — plus discovered nodes promoted past a priority threshold. Each seed carries its own policy: how deep it may expand, its cadence, and whether it is watch-only (monitored, never expanded). Expansion rules:

| Node | Expands to | Endpoint |
|---|---|---|
| repo | contributors, forks (sampled), owner, topics | `/repos/{r}/contributors`, `/repos/{r}/forks` |
| user | owned repos, org memberships, followers/following (sampled), recent public events | `/users/{u}/repos`, `/users/{u}/orgs`, `/users/{u}/followers`, `/users/{u}/events` |
| org | public repos, public members | `/orgs/{o}/repos`, `/orgs/{o}/public_members` |

**The caps are the design.** Unbounded expansion from any real seed reaches half of GitHub. Defaults: depth ≤ 3 `[A10]`, ≤ 50 follows sampled per user (chosen by interaction evidence, never alphabetically), ≤ 3 repos expanded per user, and a global ceiling on tracked accounts (default 5,000). Everything a cap refuses is *recorded as refused* with the reason, so the graph's shape is explainable — "not crawled: depth 4", not "never seen".

**Priority** decides what gets fetched when the budget is tight: seed proximity first, then interaction evidence (contributed to a watched repo outranks followed a watched person), then recency, then novelty. The frontier is a Postgres table with an index, so it pauses and resumes cleanly.

**Conditional requests are the budget's real lever.** GitHub charges rate limit for successful responses, not for `304 Not Modified`, and every entity fetch stores its `ETag`. Re-crawling a known node is free when nothing changed, which is what makes a standing crawl over thousands of accounts affordable on one personal token.

### 8.5 Budget allocation

A personal token gives roughly 5,000 requests/hour `[A11]`, and three workloads compete for it. The split is enforced rather than hoped for:

| Workload | Share | Why |
|---|---|---|
| Monitoring (watched repos/users) | 50% | Freshness is the product |
| Crawl frontier | 35% | Discovery is worthless if it starves monitoring |
| Backfill / repair | 15% | Bursts when a new repo or org is enrolled |

The split is adaptive but one-directional: monitoring may borrow from crawl, never the reverse. When the hourly budget is exhausted the crawl pauses at a checkpoint and resumes in the next window; a monitoring run that runs out returns partial success and reschedules. Burn rate against limit is on the health page, because a crawler that quietly eats the token is exactly what breaks monitoring first.

## 9. Discord message logging

### 9.1 What gets logged

- **Messages:** content, author, channel, timestamps, embeds, attachments (metadata + hash), reference/reply target, mentions, reactions (aggregated), thread parent.
- **Edits:** every `MESSAGE_UPDATE` stores the previous and new content — one row per revision, so the edit history is a query rather than text that was overwritten in place.
- **Deletes:** `MESSAGE_DELETE` stores a tombstone referencing the last-known content. Because capture is at first sight, the deleted content is already archived; the tombstone is what makes the deletion itself visible.
- **Structure:** channel create/update/delete, guild member join/leave/role change, thread lifecycle. Voice-state changes are recorded as presence/activity intervals for §14, not as messages.
- **No backdating.** Collection begins when a channel is enrolled: messages are logged as they are sent and nothing before enrolment exists. Enrolment creates a forward-only cursor at the current head of the channel.
- **Gap fill, not history.** After a disconnect, the connector walks forward from the last message id it saw, bounded to messages *newer than the disconnection* and capped at a short window (§23 OQ-2). This is not backdating — those messages were sent now — and it is the difference between losing a three-minute outage and losing an hour of a conversation.

**Scope:** the connector watches everything the account can see — every guild the account is a member of and every channel it can read, including DMs the operator chooses to include `[A13]`. There is no allowlist, because the operator controls the account and the point is completeness. Joining a guild therefore enrols it automatically at the next event, with a forward-only cursor from that moment. The only per-channel control is **mute**, and muting is filtered at normalisation rather than at capture, so a muted channel's messages are still archived and can be un-muted retroactively.

Other filters: author ignore list, minimum length, and an attachment policy (§14), so that scale does not silently consume the disk.

**Volume:** at the stated ceiling of ~1,000 messages/day, this subsystem is not a storage problem — roughly 1 MB/day of text, a few hundred MB a year with indexes and revisions `[A4]`. It is a pacing and gap-fill problem (§9.2), which is why the connector is built to resume rather than to ingest fast.

### 9.2 Self-bot: the constraint with teeth

The servers in scope do not permit bot applications, so collection runs on a **user token** over the gateway. That is user-account automation, it violates Discord's terms, and the realistic enforcement outcome is termination of that account. This is not a design detail to bury; the system should be built to survive it rather than pretend it cannot happen.

Design consequences, all of which are also the least-risky behaviour:

- **Dedicated account, never the operator's primary.** The manifest names it; enrolment refuses a token whose account owns any watched server.
- **Read-only, absolutely.** No sending, editing, reacting, joining, leaving, friend requests, or DM initiation. A monitoring account that only reads is both the least abusive and the least likely to be reported.
- **One gateway connection, strict resume.** Persist `session_id` and `seq`; resume rather than re-identify; no reconnect storms. Backoff doubles on repeated closes and caps at 15 minutes.
- **Margin on rate limits.** User-token routes share buckets; the connector targets 60% of any observed limit and honours `Retry-After` exactly. No parallel REST hammering during gap fill.
- **No member-list scraping at scale.** Guild member lists are fetched once for the entities actually needed, not mirrored wholesale.
- **Presence only if required** (§14). Presence is a high-volume stream with the weakest justification of anything here.

**If the account dies anyway:** the archive is the asset. A replacement token resumes live collection against existing state and gap-fills the outage window, so a ban costs the ban window, not the history. That resilience property is worth engineering on day one, because it turns a termination from a data-loss event into a resume event. If history before enrolment is ever genuinely required, Discord's own data export is the only legitimate source — a manual import, never a crawl.

### 9.3 Profile harvesting and the link graph

Discord exposes more than messages, and the profile fields are the cheapest cross-platform bridge in the system:

- **Bio ("About me")** text and every URL inside it, extracted as `profile_link` observations with the account as subject.
- **Custom status** text, link-extracted the same way.
- **Per-guild member profiles:** server-specific bio, nickname, roles, join date — often the only place an account reveals an affiliation.
- **Avatar and banner hashes**, feeding §12.1's `co_appearance` matching. An alt rarely changes its avatar.
- **Account metadata:** creation date from the snowflake id, plus public badges and flags. Creation date is the single best discriminator between an aged account and a throwaway.

What a selfbot does *not* get: the `connections` list (linked Steam, Spotify, GitHub accounts) is private and is not exposed for other users. So the bridge is built from what people choose to publish — which is also the more interesting data, because a bio link is a deliberate public statement.

**The link graph, and why it compounds.** Every extracted URL becomes:

1. a `profile_link` edge to a `site`/`page` entity, which gives §12.4 another feature — two accounts sharing the same personal domain is stronger evidence than a shared avatar;
2. a **crawler seed** for the website connector (§10.1), so a Discord bio reaches a personal site, whose links reach a blog, whose blogroll reaches more accounts;
3. for aggregator domains (`linktr.ee`, `solo.to`, `beacons.ai` and friends), a page fetch that expands into the full link set behind them — frequently five more bridges hidden behind one URL;
4. for `discord.gg` invites, an **invite resolution** call yielding guild id, name, icon hash and approximate member count: a discovery signal for a guild nobody named anywhere, obtained without joining it.

**Guardrails.** Shorteners are resolved once and cached; expansions inherit §8.4's depth and fan-out caps, so one profile link cannot drag the crawler across the open web; every extracted link records the record it came from, so "why is this site in scope" always has an answer; and invite resolution records a discovery, it never auto-enrols a guild (§16.1).

## 10. Change detection and diffing

The "figure out what changed" requirement, generalized. Every monitored target produces **change sets** with the same shape, so the UI, watches, and notifier treat a page edit, a JS change, and a commit identically.

```
change_set(
  target, from_snapshot, to_snapshot, detected_at,
  units[],            -- added / removed / modified, with a stable key each
  significance,       -- 0..1, from heuristics, explained
  summary,            -- deterministic text, optional LLM prose
  evidence[]          -- record ids and byte ranges
)
```

### 10.1 Website diffing

1. **Fetch** (respecting robots, identified UA, per-host pacing — enforced by the shared fetch layer, not by each scraper).
2. **Archive** raw bytes as a record, content-addressed, deduped.
3. **Normalize** before diffing: strip volatile values — nonces, CSRF tokens, session ids, cache-busting query params, hashed asset filenames, ad and analytics slots, relative timestamps, randomized element ids.
4. **Segment** into blocks keyed by stable anchors (DOM path + nearest stable text + role), not by absolute position, so a block that moved is reported as moved, not as delete+add.
5. **Diff** with anchor matching plus a similarity fallback; classify each block added / removed / modified; attach snippets and significance.

### 10.2 Code and JS diffing

The requirement "watch websites for when their code changes and figure out what changed" needs more than HTML diffs:

- **Asset discovery:** `<script>`, `<link>`, module imports, sourcemaps, and a `manifest.json`/webpack runtime scan to find chunk URLs that never appear in HTML.
- **Fetch and hash** each asset; store as a record only when the hash is new (content-addressing means unchanged bundles cost nothing).
- **Structural JS diff** for changed bundles: pretty-print, split into top-level declarations and function bodies, hash each, diff by hash — then report `3 functions changed, 1 added, 1 removed` with the changed units, not a byte-level delta.
- **Literal diff:** string literals and URL/path-like tokens compared as sets, because *that* is where the interesting facts live — new API endpoints, new hostnames, new feature flags, changed error strings, changed auth flows.
- **Sourcemap bonus:** when sourcemaps are present, map changes to original file and line, which turns opaque bundle noise into "the checkout flow changed".
- **Significance:** script changes, new endpoints, pricing/policy text, and auth-related strings rank high; ad slots, analytics, tracking pixels, and minor copy rank near zero.

### 10.3 Git diffing

Change sets per ref move: commits added/removed, files added/modified/deleted, dependency manifest deltas, and (for rewrites) the orphaned commit set. Same units/evidence structure as above, so a commit and a page edit both land in one change feed.

### 10.4 Explanation

Deterministic summary always (counts, paths, literal deltas). Optional LLM prose in the enrichment stage (§18) for natural-language pages where the mechanical diff is unreadable to a human in a hurry. The diff is the source of truth; the prose is a convenience and is labelled as such.

## 11. Normalization

Connectors emit observations; the core owns their shape.

```json
{
  "source_id": "src_dc_1",
  "record_external_id": "msg_8844123",
  "record_kind": "discord.message",
  "observed_at": "2026-12-13T18:04:11.221Z",
  "observations": [
    {"entity": {"kind": "account", "identifier": {"scheme": "discord.user_id", "value": "1182..."}},
     "kind": "message.authored",
     "payload": {"channel_id": "...", "guild_id": "...", "length": 84, "reply_to": null},
     "confidence": 1.0},
    {"entity": {"kind": "person", "identifier": {"scheme": "discord.user_id", "value": "1182..."}},
     "kind": "presence.session",
     "payload": {"status": "online", "until": "2026-12-13T19:41:00Z"},
     "confidence": 0.9}
  ]
}
```

Rules: unknown identifiers mint an unresolved entity (never dropped); payloads are validated JSONB per `record_kind`; normalizers are versioned code in the core and replay writes a new observation version rather than mutating the old one.

## 12. Profiles, correlation, and the network graph

### 12.1 Identity resolution

| Strength | Examples | Behaviour |
|---|---|---|
| Strong | `github.user_id`, `discord.user_id`, `email`, `domain` | Auto-link on exact match |
| Medium | `github.login`, `handle`, `url`, `avatar_hash` | Auto-link above τ_high, else candidate |
| Weak | `display_name`, `bio text`, `time zone`, `join date proximity` | Scoring features only, never a link alone |

Pipeline: candidate generation (shared identifier, shared avatar hash, handle similarity, same link in profiles) → scoring (identifier overlap, co-occurrence evidence, embedding similarity of bios, join-pattern proximity) → decision `auto` / `review` / `ignore`. **Merges are reversible**: evidence recorded, split restores both entities with observations intact, and operator decisions are stored as labelled examples. Silent false merges are the failure that poisons everything downstream.

### 12.2 Edges worth building

Derived from observations with provenance and weight, never hand-entered:

| Edge | Derived from |
|---|---|
| `co_member` | two accounts in the same guild |
| `co_channel` | two accounts active in the same channel within a window |
| `mentioned` / `replied_to` | message references, @mentions |
| `co_mentioned` | both named in the same record |
| `contributed` | commit authorship on a repo |
| `cross_platform` | accepted identity match (§12.1) |
| `co_appearance` | same avatar hash, same link, same bio string |
| `shares_host` | pages linking to the same host/asset |
| `profile_link` | a URL an account publishes about itself (§9.3) — simultaneously an edge and a seed |

### 12.3 Graph analytics

On a schedule, over a windowed snapshot of the edge set: connected components, degree and weighted-degree centrality, label-propagation communities (cheap, good enough, no external graph DB — `[A5]`), ego-network extraction per entity, and time-windowed subgraphs ("who was active together in November"). Nothing here needs a graph database; at 5k accounts and a few hundred thousand edges, Postgres is faster than the network round trip to a second service.

The high-value anomaly queries, which are why the graph exists:

- accounts appearing in multiple watched servers within a short window;
- new accounts whose neighbours are all old accounts (an alt);
- pairs whose co-activity jumps sharply against baseline;
- clusters sharing an avatar or link but no identity match (a family of alts).

### 12.4 Connection strength: the heuristic, made explicit

The canonical case is worth stating as a rule, because it is the requirement: **A owns a repo, B contributes to it, and they follow each other.** That is public evidence of a relationship, and the system should assert it with reasons rather than store three unrelated rows and let the operator do the arithmetic.

Every account pair gets a `connection` edge whose score is a weighted sum of individually inspectable features:

| Feature | Weight | Why it means something |
|---|---|---|
| Mutual follow | high | Deliberate and reciprocal; cheap to fake, seldom faked |
| One-way follow | low | Real intent, but extremely common |
| B contributed commits or PRs to A's repo | high, log-scaled by count | Sustained shared work is the strongest public signal there is |
| Co-member of the same org | medium | Shared affiliation, sometimes just shared employer |
| Co-contributor on some third repo | low | Shared ecosystem, not necessarily a relationship |
| Mentioned or replied to each other | medium | Direct interaction |
| Activity overlap in the same guild/channel | low, medium if repeated | Proximity, not relationship |
| Same avatar hash or same link in bio | medium (and a match candidate for §12.1) | Identity or imitation; both are interesting |
| Repeated co-activity in the same short window | low | Schedule similarity |

**Scoring:** weighted sum in log-odds space, calibrated to 0..1 and bucketed `weak / moderate / strong`. Weights live in a config file, not in code, so tuning is a config change and every historical edge can be recomputed and diffed against the previous version.

**Explainability is mandatory.** Each edge stores its top three contributing features with raw counts and the record ids behind them. The UI reads "strong: mutual follow, 14 commits to acme/widget, same org" — never a bare number. A score without its reasons is a rumor with a decimal point.

**Feedback loop, staged.** Accepted and rejected matches plus operator-marked edges become labelled examples. The scorer starts deterministic and only becomes fitted once there are enough labels to justify it. Do not start with a model; start with a feature table and an audit trail, because a wrong score you can read is debuggable and a wrong score from a model is not.

## 13. Activity tracking

- **Buckets** per entity per hour and per day, by observation kind (messages, commits, page appearances).
- **Baselines** via EWMA with weekday seasonality, so "normal for a Tuesday" is not treated as a spike.
- **Deviation scoring** (robust z-score against the baseline) drives `activity_spike`, `went_quiet` (no activity in N hours versus a proven-active baseline), and `activity_shift` (time-of-day distribution moves, which is often the earliest visible signal of an account changing hands or moving time zones).
- **Presence intervals** (Discord) are stored as sessions with start/end/state, so online-hours inference and "who is awake" views come from data, not guesses. Presence is opt-in per source because it is the highest-volume, lowest-value stream here.
- **First-seen / last-seen** per entity per source, which answers most "is this new?" questions without any query work.

## 14. Storage

**Postgres 17 + `pgvector` + FTS**, one box (`[A5]`). Blobs on local disk, content-addressed, outside Postgres.

```sql
source(id, slug, connector, version, config jsonb, risk jsonb, status, created_at)
run(id, source_id, cursor_in, cursor_out, started_at, finished_at, stats jsonb, error)
record(id, source_id, external_id, fetched_at, media_type, content_hash, blob_path, run_id, norm_version, search tsvector)
  unique (source_id, external_id)

entity(id, kind, canonical_name, status, created_at, merged_into)
identifier(id, entity_id, scheme, value, strength, first_seen)
  unique (scheme, value) where strength = 'strong'
observation(id, entity_id, source_id, record_id, kind, observed_at, payload jsonb, confidence, supersedes)
edge(id, src, dst, relation, weight, confidence, window_start, window_end, record_id)
candidate(id, a_entity, b_entity, score, features jsonb, status)

crawl_node(id, kind, key, depth, priority, discovered_via jsonb, status, refused_reason, first_seen, last_fetched, etag)
connection(id, a_entity, b_entity, score, bucket, features jsonb, computed_at, weight_version)

seed(id, kind, key, source_id, policy jsonb, depth, expand, priority, quiet_hours, created_by, created_at)
profile_link(id, account_entity, url, host, extracted_from_record, first_seen)
operator_action(id, at, action, target, before jsonb, after jsonb, projected_budget jsonb)

snapshot(id, target_id, observed_at, structure_hash, blocks jsonb, record_id)
change_set(id, target_id, from_snapshot, to_snapshot, units jsonb, significance, summary, detected_at)

message(id, channel_id, guild_id, author_id, posted_at, edited_at, deleted_at, content, reply_to, attachment_meta jsonb)
message_revision(id, message_id, revision_no, content, edited_at)

watch(id, name, spec jsonb, cadence, channel, enabled, last_fired_at)
alert(id, watch_id, dedupe_key, fired_at, payload jsonb, delivered_at)
```

**Blob policy by content class** (this is the knob that decides whether the disk lasts):

| Class | Default |
|---|---|
| Git objects | Keep all, never prune (evidence value is highest) |
| Page snapshots | Keep every distinct hash; unchanged polls store nothing |
| Message text | Keep (small) |
| Attachments | Metadata + hash always; bytes only for watched entities or under a size cap `[A6]` |
| Video/large binaries | Hash and link only, unless explicitly promoted |

**Retention:** observations and messages indefinitely (they are small — `[A7]`); blobs per class with a one-command report of bytes per source so deletion is a decision rather than an accident; a **purge-by-entity** command that removes entity, observations, edges, identifiers, attributable blobs, and leaves a tombstone.

**Sizing at the stated scale** `[A4]`: 1,000 Discord messages/day is ~1 MB/day of text; git mirrors dominate (a monorepo can be 100 MB–2 GB of objects); page snapshots cost one copy per distinct hash, never per poll; attachments are the wildcard, which is why the attachment policy exists. A modest target set lands in single-digit GB in year one, and the disk argument is almost entirely about which repositories and attachments are in scope.

## 15. Search and query

1. **Log view** — filter by source, entity, channel, repo, date range; the daily driver for "what happened yesterday".
2. **Hybrid search** — FTS for terms, `pgvector` for meaning, recency and watch affinity as boosts, fused by reciprocal rank (score arithmetic across incomparable scales is a trap).
3. **Change feed** — change sets ordered by significance and time, filterable by target and by kind of change (rewrite, code, text, dependency).
4. **Structured escape hatch** — read-only SQL over `v_observation`, `v_entity`, `v_edge`, `v_change_set`. Personal systems always outgrow their UI; the view layer is the pressure valve.
5. **Entity page** — the performance contract: identity, aliases, identifiers, merge/split history, timeline, neighbours, per-source contribution counts, activity sparkline, all under 1s at 10k observations / 100 edges / 50 aliases.

## 16. UI: control plane and read surfaces

The UI is not a viewer with a settings page bolted on. Adding seeds and steering crawlers is the primary ongoing operation, and it is the one place where a single action can spend a rate budget or reshape the graph. So the control plane gets the same rigour as ingest: previews before commit, audit trails after, and an explicit cost next to every button.

### 16.1 Control plane (write)

**Seeds.** One form accepts a repo URL, an org, a user profile, a site URL, a guild id, or a channel id; kind is inferred where unambiguous and confirmed where not. Before commit the form shows:

- what will be fetched first and how often,
- the **estimated request cost per hour** against the budget (`[A11]`), and what it displaces,
- what will be created in the graph (accounts, repos, sites) if it expands.

Adding twenty site targets at 60s must visibly read "≈1,900 req/hr of 5,000 — monitoring drops to 30-minute freshness". A control plane that lets you commit before showing that is a control plane that teaches you about rate limits the hard way.

Per-seed policy: depth (inherit or override), cadence, priority, expand-vs-watch-only, and per-seed quiet hours (a site that publishes never needs to be polled at 03:00).

**Crawler control.** Global: pause/resume, depth, fan-out, account ceiling, concurrency, and the 50/35/15 budget split as explicit sliders rather than a config file. Per seed: pause, requeue, force re-expand, delete. Active actions take effect at the next tick, and the UI says so rather than implying instantaneity.

**Frontier inspector.** Queued, in-flight, and refused, filterable by seed and kind, each row showing `discovered_via` and, for refusals, the cap that refused it. "Why is this account here?" is one click, and the answer is a chain of records rather than a shrug. The same view is where a discovery can be promoted to a full seed (a bio link that turns out to be someone's real site is exactly this case).

**Discord scope.** Nothing to enrol: the connector watches every guild and channel the account can see (§9.1). The control plane lists them instead — member guilds, per-channel message rate, last message seen, mute state — and the operator's only write action is muting a channel or a whole guild. New guilds appear in the list automatically when the account joins. Invite resolution (§9.3) is recorded as a discovery precisely because enrolment is already automatic once the account is actually in the guild.

**Safety on writes.** Destructive actions confirm with the concrete count of what will be removed ("delete seed and its 412 archived records?"). Every control action writes an `operator_action` row with before/after state, so a bad click is a diff, not a mystery. No action can push an upstream over its budget without displaying the projected burn first.

### 16.2 Big-data view (read)

One screen for the whole machine, refreshed every few seconds, answering "what is this system doing right now" — deliberately distinct from the health page, which answers "what is broken".

- **Flow:** records/s and observations/s by source, ingest→index lag, queue depth, frontier size.
- **Graph:** tracked accounts against the ceiling, edges by relation, connection-strength distribution, largest communities.
- **Targets:** per-seed last-change age, quiet targets (no change in X), failing targets.
- **Live tail:** the last N observations streaming in, filterable by kind and source. A readable firehose, not a log scroll.
- **Change feed:** change sets ordered by significance (§10) — the actual daily driver.
- **Budget:** requests used per upstream this hour against limit, split by workload, with the projection to end-of-hour.

### 16.3 Read surfaces

Inbox (what's new since last visit, grouped by watch and target with a "why" line), entity page (§15.5), graph explorer (force-directed over a filtered subgraph, edge types toggleable, "explain this edge" everywhere), watches, and health (per connector: last run, cursor age, records/run trend, error rate, budget burn, risk banner, structure-change flags; plus blob bytes by class and Postgres size).

### 16.4 Interaction model

Server-rendered with partial updates — forms, validation, and audit are native to the server, and an SPA would only add client state to keep in sync with a Postgres that is changing underneath. The one client-side concession is the graph canvas and the live tail, both of which are small, isolated, and replaceable.

## 17. Watches and alerting

```yaml
name: "acme site code changes"
match:
  target_kind: site
  change_unit: code        # code | text | dependency | rewrite
  min_significance: 0.6
delivery:
  mode: digest             # digest | instant
  cadence: hourly
  channel: ntfy
  quiet_hours: "22:00-07:00 America/Chicago"
```

Supported clauses: new observation of kind K on entity E; new change set on target T above significance S with unit type U; new edge of relation R touching E (including a new `profile_link`); a `connection` crossing into `strong`; new entity matching a saved search; activity deviation above/below a threshold. Deliberately unsupported: arbitrary expression trees and cross-observation joins — correctness needs a planner, and a wrong planner erodes trust in every alert.

Delivery: digest bucketing per cadence with dedupe keys of `(watch, target, unit)` so one noisy source contributes one line, not forty. Instant is opt-in per watch with a global ceiling (default 20/hour `[A8]`). Every alert carries its evidence chain; an alert that cannot explain itself is a bug in skynet.

## 18. Enrichment (optional, pluggable, off the critical path)

- **Embeddings** for messages, bios, page blocks and diffs — local CPU model first, so cost stays zero and data stays on-box.
- **LLM prose summaries** of change sets and long threads, clearly labelled as prose.
- **Mention and link extraction** turning prose into entities and edges (this is how an article becomes graph structure).
- **LLM match proposals** into the review queue, never auto-accepted.

Every processor declares model, version, and cost; failures are logged and skipped; outputs are tagged so a replay can rewrite them. Turning enrichment entirely off must leave collection, diffing, search, and alerting intact.

## 19. Failure modes

| Failure | Behaviour |
|---|---|
| Discord token invalidated / account banned | Source `auth_failed`, one loud alert, other sources unaffected; replacement token resumes live and gap-fills the outage window |
| Gateway disconnect | Resume with session+seq; gap backfilled via REST; no duplicate messages (idempotent by message id) |
| Site layout changes | Extraction yield drops → `structure_changed` with the failing selector; nothing bad stored |
| JS bundle renamed/obfuscated | Asset discovery falls back to manifest/runtime scan; unmatched bundles flagged, not silently ignored |
| Rate limit hit | Budget drains, partial success, backoff; health shows burn rate against limit |
| Crawl starves monitoring | Enforced 50/35/15 split; monitoring borrows from crawl, never the reverse |
| Crawler runaway (fan-out explosion) | Depth, per-node fan-out, and global account caps refuse the items and record the refusal reason |
| Git host unreachable | Cursor holds, retry with jitter, `repo_unreachable` after N consecutive failures |
| Upstream force-push | Non-fast-forward detection, orphaned commits pinned locally, `history_rewritten` alert |
| Postgres down | Connectors buffer to their local cap; core refuses runs rather than losing cursors |
| Blob write fails | Record rejected atomically — a record without its raw payload never enters the system |
| Resolver regression | Replay writes a new resolution version; old version readable for diffing |
| Alert storm | Global instant ceiling; excess folds into the next digest |
| Disk pressure | Warn 80%, stop attachment bytes 85%, stop enrichment 90%, never silently delete evidence |
| Operator absent two weeks | Cursors resume; backlog collapses into one digest summary |
| Operator adds many seeds at once | Budget preview warns before commit; registration ramps over ticks rather than firing the whole new set in one window |
| Bad control-plane action | `operator_action` records before/after; the action is reversible from its own audit row |

## 20. Security, privacy, and posture

**Credentials.** Per-source secrets in an age/SOPS-encrypted vault, injected per run, never logged, redacted from archived payloads at the ingest boundary (headers, cookies, query strings, tokens). A leaked archive is the realistic breach for a personal system; scrubbing at the boundary is the cheapest real mitigation.

**Access.** Loopback or tailnet only. Single operator token. Full-disk encryption assumed `[A9]`.

**Data hygiene.** Retention defaults per content class (§14), visible in one place; `purge-by-entity` with tombstone; a `scope.md` per source recording why it is watched and what may be stored — cheap, and it is what keeps scope from eroding into a dragnet; per-entity and per-query export only, never bulk third-party dumps.

**Per-source posture, stated rather than assumed:**

| Source | Posture and risk |
|---|---|
| Git remotes | Public repos over git protocol — host-agnostic, low risk, polite polling intervals |
| Websites | Public pages only; `robots.txt` enforced by the shared fetcher; identified UA; no auth-walled or paywalled content; no bot-protection bypass |
| Discord | **User-account automation (self-bot).** Violates Discord ToS; realistic outcome is account termination. Dedicated account, read-only, strict rate margins, resume-first (§9.2) |
| GitHub API | Personal token, official endpoints, quota shared per upstream |

**On the subjects.** The system aggregates public information about private individuals. Lawful in many places, a settled question in none. The mitigations are §20's scope discipline, retention, and deletion; this document makes the tradeoff visible rather than resolving it, because the operator is the one who carries it.

## 21. Decisions

| # | Decision | Recommendation | Alternative |
|---|---|---|---|
| D1 | Core language | Go — static binary, concurrency for gateway/workers, mature Postgres driver | TypeScript (shares with UI), Rust (perf not yet needed) |
| D2 | Connector language | Python — fastest for scraping and parsing; HTTP contract keeps other languages possible | Same as core |
| D3 | Discord auth | Dedicated self-bot account, read-only, resume-first | Official bot (requires server admin rights the operator doesn't have) |
| D4 | Git strategy | Partial mirror + synthetic `refs/skynet/seen/*` pins | API-only watching (loses rewrites and deletions) |
| D5 | Store | Postgres + pgvector + FTS | Postgres + Neo4j + Qdrant (three stores to operate forever) |
| D6 | Job queue | Postgres `SKIP LOCKED` + advisory locks, enqueued in the same transaction as the state change | Redis (asynq/BullMQ): faster, but a dual write that can lose a job on a crash between stores |
| D14 | Redis | Add later, and only for what Postgres does badly: shared rate-limit buckets, live-tail fan-out, hot caches. Never for the durable job queue | Redis from day one (a second store to back up, and the queue's transactional guarantee is gone) |
| D7 | UI | Server-rendered | SPA |
| D8 | Diff engine | Own anchor-based DOM/JS diff + git diff-tree | Headless browser + visual diff (heavier, noisier, worse for code) |
| D9 | GitHub discovery | Bounded frontier crawl (depth ≤3, 5k accounts), conditional requests, 50/35/15 budget split | Watch-only (graph contains only accounts entered by hand) |
| D10 | Discord history | Live-only from enrolment, bounded gap fill after disconnects, no backdating | Full history walk (rate-limit bound, and out of scope by operator decision) |
| D11 | Control plane | Same server-rendered app as the read surfaces, with budget previews and an audit trail | Separate admin tool (two deployments, no shared validation) |
| D12 | Profile links | Harvest public bio/custom-status/per-guild links; treat them as edges and as crawl seeds | Ignore profiles (loses the cheapest cross-platform bridge) |
| D13 | Discord scope | Everything the account can see; mute is a normalisation filter, not a capture filter | Channel allowlist (incomplete by default, and the operator controls the account) |

## 22. Milestones

| # | Deliverable | Exit criteria |
|---|---|---|
| M0 | Spec; D1–D12 closed | Decisions recorded |
| M1 | Ingest, archive, cursors, replay, schema | A test connector stores 10k records twice: zero duplicates, correct cursors, byte-identical replay |
| M2 | Git connector | A watched repo's new commits, files, and dependency changes appear as change sets; a force-push is detected and the orphaned commits survive locally |
| M3 | GitHub crawler | From one seed repo, the frontier discovers contributors and their orgs; every node records `discovered_via`; a 500-node re-crawl costs <10% of the hourly budget thanks to `ETag` |
| M4 | Control plane | A seed is added from the UI and registered live; the budget preview appears before commit; pausing the crawler stops frontier growth within one tick while monitoring continues at full rate |
| M5 | Log view + entity page + FTS | Yesterday's messages and commits are browsable and searchable with provenance |
| M6 | Big-data view | Flow, frontier, graph, and live tail all readable on one screen; the numbers agree with the health page |
| M7 | Website scraper + HTML diff | A seeded page edit produces units, snippets, and a significance score; a layout shuffle produces "moved", not delete+add |
| M8 | JS diff | A bundle change reports changed functions and new endpoint literals |
| M9 | Discord self-bot | 7 days of one channel captured live through a restart and a reconnect with zero loss; the disconnect gap is filled; edits and deletes appear as revisions and tombstones; nothing before enrolment exists |
| M10 | Profile harvest + link graph | A bio link becomes a site entity and a crawl seed; aggregator expansion finds the links behind it; two accounts sharing a domain score `strong` with the shared link named |
| M11 | Resolver + connection scoring + graph | The operator's own example resolves to a `strong` edge named by its features — mutual follow, contributions to A's repo, shared org — and the merge is reversible |
| M12 | Activity baselines + watches + digest | A quiet account and a spike are both detected; one digest with explained items |
| M13 | Enrichment: embeddings, hybrid search, diff prose | Semantic search beats keyword on a 20-query eval set; diff prose off/on changes nothing structural |

## 23. Open questions

- **OQ-1.** How many guilds and channels does the account already sit in, and what is the real messages/day once everything is watched? ~1,000/day was the earlier estimate; watching everything can raise it by an order of magnitude, which changes the attachment policy and the disk math, not the capture design.
- **OQ-2.** Gap-fill window after a disconnect: five minutes, an hour, or “until it would count as history”? The wider the bound, the more the live-only decision erodes.
- **OQ-3.** Which git remotes are the seeds, and how far should the crawl expand from them — contributors only, or contributors plus their orgs and their follows? The second is a much larger graph and a much more interesting one.
- **OQ-4.** Which sites matter, how many, and at what interval? 200 sites at 60s is a different system from 20 at 15m.
- **OQ-5.** Is presence tracking required, or is message metadata enough? It is the riskiest stream to collect and the easiest to cut.
- **OQ-6.** Where does this run — this Pi, a VPS, or Pi collector plus VPS for the UI? Decides blob locality and whether a 1 TB disk is available.
- **OQ-7.** Retention intent for messages and page snapshots, in months, for third-party material.
- **OQ-8.** Is LLM enrichment in v1? If yes, local model or API — the data-egress question follows immediately.
- **OQ-9.** Is 5,000 tracked accounts the right ceiling, or do you want the graph wider even at reduced per-account freshness? This is the one number that sets the crawl's ambition against its budget.
- **OQ-10.** Should a `discord.gg` invite found in a bio be allowed to auto-enrol that guild, or only surface it as a discovery for you to accept in the control plane? Auto-enrolment is how a graph grows without being asked to.
- **OQ-11.** Which big-data view metrics do you actually look at daily, versus once? The default set is efficient; a wrong set is a dashboard you stop opening.

## 24. Assumption index

| # | Assumption | Breaks if wrong |
|---|---|---|
| A1 | 30s hot / 15m cold git polling | §8.1 intervals, host politeness |
| A2 | Text blobs under 2 MB are the interesting ones | §8.1 storage, §14 blob policy |
| A3 | ≤4 concurrent connector runs on the box | §7 scheduling, memory sizing |
| A4 | ~1k Discord messages/day; ≤10M observations; ≤5k crawled accounts; single-digit GB of blobs in year one | §9.1 volume, §14 sizing, crawl ceiling |
| A5 | Postgres fits; no external graph or vector DB needed | D5 |
| A6 | Attachments are the dominant storage cost | §14 blob policy, disk sizing |
| A7 | Message text and observations are small relative to blobs | §14 retention |
| A8 | 20 instant notifications/hour is a sane ceiling | §17 delivery |
| A9 | One operator, full-disk encryption, no sharing | §4 non-goals, §20 |
| A10 | Crawl depth ≤3, ≤50 follows sampled per user, ≤3 repos expanded per user | §8.4 frontier caps |
| A11 | Personal GitHub token ≈5,000 requests/hour | §8.5 budget split |
| A12 | Discord collection is live-only; no history before enrolment exists | §9.1, §14 retention, M9 |
| A13 | The account sits in enough guilds that watching all of them is the right default; DMs excluded unless opted in | §9.1 scope, §14 sizing |
| A14 | Seeds are entered by hand through the UI, never auto-enrolled (except the OQ-10 decision) | §8.4, §16.1 |
