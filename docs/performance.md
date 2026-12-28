# Performance and tuning

The [breaking-release performance review](performance-review-2026-11-08.md)
identifies remaining opportunities, including owned command preparation,
bounded cache reads and database-side event selection/counting. It includes an
isolated allocation probe; proposed throughput improvements remain unmeasured.

What limits command throughput in skilj, what has been measured, and the
knobs you can turn. Design background: [docs/architecture.md](architecture.md)
§58-§63.

The [disjoint consistency boundaries investigation](disjoint-consistency-boundaries.md)
examines alternatives to the context lock, their correctness obligations, and
the durable measurements still needed for issue #158.
The [Docker PostgreSQL follow-up](dcb158-postgres-experiment.md) adds measured
UUID/concurrency controls, commit-ordered batch streaming, key-affine batching,
linger, tag interning and indexed used-tag discovery. Its prototype rates are
not measurements of a replacement production command path.

## The one ceiling that matters

skilj is a DCB event store: every accepted command must be checked against
the events that share its consistency tags, and its events get gapless
sequence numbers. To make that safe, commands for the **same bounded
context** are serialized through one row lock. Different bounded contexts
never contend with each other.

Consequences:

- Throughput is per bounded context, not per process. Splitting unrelated
  tenants or domains into separate bounded contexts is the biggest lever you
  have - a properly multi-tenant deployment mostly sidesteps the lock.
- Concurrent commands to one bounded context are *group-committed*: callers
  queue, one becomes the batch leader, takes the lock once, decides and
  persists every queued command inside it, and commits once. The busier the
  context, the larger the batches, so the lock's cost is amortized.

## Measured numbers

`skilj/tests/command_throughput.rs` is the benchmark (`#[ignore]`d; run it with
`cargo test --release -p skilj --test command_throughput -- --ignored
--nocapture`). It sends 800 commands per scenario through `POST
/v1/commands/trigger` on the in-process router (no network) into one bounded
context, from 1, 8, 32 or 80 concurrent callers, and reads the command
batcher's own `debug` events to report batch size, lock wait and where the
time inside the lock goes. Four workloads: **spread** (every command on its
own account, so `decide()` sees an empty history), **hot** (every command on
one account, whose history grows as the run goes), **hot-snap** (hot, but
deciding from a snapshot, docs/architecture.md §19) and **hot-none** (hot, but
an uncapped deposit whose query reads nothing, docs/architecture.md §201).

Measured on a 22-core development machine against the embedded Postgres 18,
shared with other work - the load average moved between 6 and 15 during the
runs, so the absolute rates moved by up to 2x between rounds. The test harness's
Postgres runs with fsync off, so these figures leave out the cost of
flushing each commit to disk. With fsync on, on a disk where one fsync takes
about 2.4 ms, spread with one caller ran at about 150 commands/s instead of
290, and with 80 callers at 1,600-1,900 instead of about 2,050
(docs/architecture.md §226). Per-command time
inside the lock is the steadier figure. After the fix in docs/architecture.md
§178:

| workload | callers | commands/s | p50 | mean batch | in lock per command |
|---|---|---|---|---|---|
| spread | 1 | 70-230 | 4-15 ms | 1 | ~0.6-1.4 ms (persist 0.4-1 ms) |
| spread | 8 | 410-790 | 9-19 ms | 2-3 | ~0.9-1.7 ms |
| spread | 32 | 580-850 | 36-54 ms | 10-11 | ~0.9-1.4 ms |
| spread | 80 | 480-800 | 95-160 ms | 19-30 | ~0.8-1.7 ms |
| hot | 1 | 36-54 | 15-23 ms | 1 | ~2.8-4.4 ms |
| hot | 8 | ~100 | 70-76 ms | 2 | ~4.8-5 ms |
| hot | 32 | 107-116 | 263-270 ms | 11-12 | ~4.7-5.2 ms |
| hot | 80 | 80-130 | 0.6-1.1 s | 30-32 | ~4.6-8.4 ms |

What the profile says:

- Group commit works: at 80 callers a batch holds 20-40 commands, and the
  final commit drops to a few microseconds per command.
- **Spread** was dominated, before §178, by a re-check query under the lock
  that started at the account's last event instead of where the command's
  read ended - for a new account, at the start of history. It cost 0.8-6.6 ms
  per command and grew with the bounded context's size, even with one caller.
  Now it only runs when something was committed since the read, and covers
  just that: 0 with one caller, 0.2-1 ms under concurrency. What remains is
  `persist` - per-command savepoint, command and event inserts, ~0.5-0.8 ms.
- Before the lock, a bounded context with more events than the event cache
  holds (1000 by default) used to freshen the cache on every command, only
  to miss and read Postgres anyway: 0.5-7 ms per command, growing with
  callers. It now goes straight to Postgres, which raised spread
  throughput by roughly a quarter in one back-to-back run
  (docs/architecture.md §187). The table above predates that.
- **hot-snap**, the hot workload deciding from a `Balance` snapshot
  (§19), reads only the events since the snapshot, usually from the event
  cache (§188): 216-221 commands/s with one caller, 260-340 from 8 callers
  up, against 48-134 for plain hot. Through a snapshot item in the query
  (§202), the same workload ran at 323-330 with one caller and 453-606
  from 8 up, against 267-423 on the old path in the same session.
- **hot-none**, a deposit with no cap whose `decide()` needs no history
  (`QueryItemMapping::nothing()`, §201), reads nothing and never conflicts:
  411-515 commands/s with one caller and 2,500-5,000 from 8 up, on the same
  hot account, faster than spread. A command that checks only its payload
  should say so.
- Tag reads go through `event_tags` since docs/architecture.md §210, and
  the GIN index on `events.tags` is gone. Back to back, spread went from 89
  to 404 commands/s with one caller and from 791 to 3,100 with 80: its read
  of a new account's (empty) history took 8.7-43 ms through GIN's pending
  list, and 0.5-7.5 ms now. The table above predates it.
- **Hot** is bounded by the account's history, which every command carries
  into the lock and folds: `decide` takes ~1 ms even with nothing new to
  re-check, and the consistency boundary is computed over the same history
  in `persist`. This grows with the account's event count. The lever is a
  `Snapshot` for such keys (§19), not the batcher.

Older figures, from the `skilj-helpdesk` showcase app (4-minute ramp steps,
commit `0d9c409`): ~45 commands/s at 20 workers, ~58/s at 80, for one shared
bounded context. A different application's commands, a networked client and
another machine - not comparable with the in-process figures above.

## Several bounded contexts at once

Bounded contexts never share a row lock, but they do share PostgreSQL's
notify lock: every transaction that queued a `NOTIFY` takes it at commit,
database-wide, and holds it until its commit record is flushed. So skilj
sends its `skilj_events` notifications after the write commits, from one
task per instance that sends whatever has queued up in one statement
(docs/architecture.md §278). `command_throughput`'s `multi` workload
measures several bounded contexts writing at once: spread deposits into
`SKILJ_BENCH_CONTEXTS` (8) bounded contexts, each served by its own
instance on one database.

```sh
SKILJ_BENCH_WORKLOADS=multi SKILJ_BENCH_REQUIRE_DURABLE=1 \
  cargo test --release -p skilj --test command_throughput -- --ignored --nocapture
```

Against durable PostgreSQL 17.11 in Docker on a 22-core development
machine, 800 commands per bounded context, 3 alternating trials of 2
rounds each, against the commit before §278. The two comparisons ran in
different sessions of a shared machine, so compare within a column pair,
not across:

| bounded contexts x callers | before §278 | `NOTIFY` in the write transaction | before §278 | `NOTIFY` after commit |
|---|---|---|---|---|
| 8 x 1 | 448-482 commands/s | 391-406 | 380-459 | 652-714 |
| 8 x 8 | 1,627-1,704 | 1,415-1,474 | 1,256-1,463 | 1,590-1,724 |

Inside the write transaction, commit time per command tripled (about 5
ms to 15.5 ms with one caller per bounded context): each commit waited
for the others' while holding its own sequence row. One bounded context
alone did not show it (spread, 1 caller: 137-147 before, 152-162 with the
`NOTIFY` in the transaction).

## With a network round trip

The figures above talk to Postgres in-process, where a round trip costs
almost nothing, so they hide what each statement under the batch lock
costs a deployment whose database is across a network.
`SKILJ_BENCH_LATENCY_MS` puts a TCP proxy between skilj and Postgres that
adds that round trip, and `SKILJ_BENCH_INSTANCES` runs several instances
on the one bounded context:

```sh
SKILJ_BENCH_LATENCY_MS=1 SKILJ_BENCH_INSTANCES=3 SKILJ_BENCH_COMMANDS=400 \
  cargo test --release -p skilj --test command_throughput -- --ignored --nocapture
```

At +1 ms, 400 commands per scenario, commands/s, two rounds each, before
docs/architecture.md §196 (main) and after it (a batch decided and
written as a set, five fewer round trips per command, and no
`test_before_acquire` ping):

| workload | callers | before, 1 instance | after, 1 instance | before, 3 instances | after, 3 instances |
|---|---|---|---|---|---|
| spread | 1 | 21-23 | 38-44 | 20-21 | 38-39 |
| spread | 80 | 72-77 | 365-487 | 93-96 | 435-471 |
| hot | 80 | 54-56 | 136-155 | 50-51 | 127-135 |
| hot-snap | 80 | 59 | 153-163 | 55 | 114-147 |

Before, writing a batch cost about one round trip per statement per
command under the lock, so a batch's lock hold grew with its size. After,
it is a fixed handful per batch. A single caller's command takes about
25 ms at +1 ms, against about 45 before; `skilj/tests/command_round_trips.rs`
lists the statements one command sends. With the batch this cheap, one
instance comes close to the bounded context's ceiling, and three add
little.

## Batches from one caller

A caller with one command in flight is held back by its own round trip. The
batch routes (GraphQL `submitCommands`, `POST /v1/commands/trigger/batch`,
`POST /v1/events/external/batch`) take up to `max_items_per_batch` (100)
items per call and decide them in the order given (docs/architecture.md
§227). `SKILJ_BENCH_BATCH=100` adds those rows to the benchmark. Against
Postgres with fsync on (about 2.4 ms per fsync), commands/s:

| workload | 1 caller, one at a time | 80 callers, one at a time | 1 caller, 100 a call |
|---|---|---|---|
| spread | 139-148 | 1,909-2,105 | 2,786-2,830 |
| hot | 62-67 | 103-135 | 169-170 |
| hot-snap | 125-136 | 391-410 | 571-648 |
| hot-none | 147-150 | 2,230-2,879 | 4,031-4,883 |

When your commands must be decided in order, send them in a batch rather
than one by one. When order doesn't matter, concurrent single calls get
most of the same gain. Hot keys gain the least: every item after the first
is decided again under the lock.

## Async projection catch-up

`skilj-core/tests/projection_catch_up_throughput.rs` (`#[ignore]`d; `cargo test
--release -p skilj-core --test projection_catch_up_throughput -- --ignored
--nocapture`) times how fast async projections catch up on 5000 committed
events. Catch-up folds 100 events per transaction and reads and writes each
projection's keys once per chunk (docs/architecture.md §182). On the same
machine as above:

| projections | events/s (before §182) | events/s |
|---|---|---|
| one, a single key | ~1,340 | ~69,000 |
| one, 500 keys | ~1,270 | ~36,000 |
| four (two of each) | ~470 | ~16,000 |

A projection with `PARTITION_COUNT > 1` (4 here) reads and writes each key
once per partition per tick (docs/architecture.md §197): ~3,700-4,300 events/s
before, ~49,000-53,000 after.

## Snapshot catch-up

`skilj-core/tests/snapshot_catch_up_throughput.rs` (`#[ignore]`d; `cargo test
--release -p skilj-core --test snapshot_catch_up_throughput -- --ignored
--nocapture`) times how fast a `Snapshot` catches up on 5000 committed events.
Like projection catch-up, it folds 100 events per transaction and reads and
writes each row once per chunk; a row reset by a `Snapshot::VERSION` bump is
refolded from its history with one read for every such row in the chunk
(docs/architecture.md §197). On the same machine:

| snapshot | events/s (before §197) | events/s |
|---|---|---|
| one tag value | ~1,600 | ~74,000-79,000 |
| 500 tag values | ~1,000 | ~41,000-45,000 |
| 500 tag values, `PARTITION_COUNT` 4 | ~1,600 | ~52,000 |
| 500 tag values, refolded after a `VERSION` bump | ~750 | ~37,000 |

The refold reads the reset rows' histories through `event_tags` (docs/architecture.md
§198), which keeps each tag value's events in sequence order.

## The deadline poll

Every instance polls every bounded context's due deadlines every 500 ms
(`deadline_poll_interval`). Its predicate, `pending` or a stale `firing` claim,
is implied by `deadlines_claimable`'s (`status IN ('pending', 'firing')`), so
the poll reads through that index; the `deadlines_due` index it replaced
covered `pending` only, and the poll scanned the table, including 30 days of
resolved deadlines (docs/architecture.md §256). Measured on PostgreSQL 17 with
300,000 resolved and 305 pending or firing rows:

| index | plan | buffers | time per tick |
|---|---|---|---|
| `deadlines_due` | parallel sequential scan | 1,970 | 19.8 ms |
| `deadlines_claimable` | index scan | 59 | 0.05 ms |

With the poll's own `LIMIT 1000` above the number due, PostgreSQL 15, 17 and 18
all choose a bitmap scan on `deadlines_claimable` plus a sort; the test
`deadline_poll_uses_deadlines_claimable` checks the plan on every CI major.

## What a co-resident application loses

skilj is meant to share the application's own Postgres (docs/architecture.md
§2.2), so the number for a deployment decision is what the application's own
workload gives up. `skilj/tests/coresident_pgbench.rs` (`#[ignore]`d; `cargo
test --release -p skilj --test coresident_pgbench -- --ignored --nocapture`,
`SKILJ_BENCH_SECONDS` per phase, default 30) runs `pgbench`'s default
TPC-B-like script (`-c 8 -j 4`, scale 10) with its tables in skilj's own
database: twice alone, then next to a running `Skilj` under each load below,
then alone again after `Skilj::shutdown`. Commands are the same `Deposit` as
above, through the in-process router.

Two runs on the same machine and embedded Postgres 18 as above (load average
7-11). Two identical alone runs differed by up to 7% in TPS, so treat
anything smaller as noise:

| next to pgbench | skilj commands/s | pgbench TPS | pgbench p50 | pgbench p99 |
|---|---|---|---|---|
| alone (baseline) | - | ~9,000 | 0.85 ms | 1.4 ms |
| skilj running, no commands | - | 0 to -1% | +0-1% | -0-2% |
| spread, paced at 100/s | 100 | -3 to -5.5% | +1.5-4.5% | +17% |
| spread, paced at 250/s | 250 | -8% | +8-9% | +10-12% |
| spread, 8 callers flat out | ~540 | -18 to -20% | +22-25% | +20-25% |
| spread, 32 callers flat out | ~630 | -29 to -32% | +32-38% | +190-220% |
| hot, 8 callers flat out | ~46 | -13 to -15% | +15-17% | +15-20% |

What it says:

- An idle `Skilj` costs nothing measurable. Its background loops (projection
  catch-up, deadlines, cross-instance listener) don't take a share worth
  noticing from the application.
- A spread command costs the neighbour about as much as 3 pgbench
  transactions, at 100/s and flat out alike: per command, skilj reads the
  command's tag history before the lock, then writes the command, its events
  and their tags. Budget for that: a bounded context taking 250 commands/s
  takes ~8% off an application doing 9,000 TPS on the same server.
- Flat out with 32 callers, the neighbour's p99 roughly triples while
  skilj's own throughput barely moves from 8 callers. More concurrent callers
  add contention, not commands. Size the pool and the callers for the rate
  you need, not for the most the lock can take.
- A hot key is ~10x as expensive per command (~27 pgbench transactions):
  every command reads and folds the key's whole history, which grows. This
  is the case a `Snapshot` (docs/architecture.md §19) is for.

These numbers are for one machine where pgbench and skilj share the CPU as
well as Postgres. On a server where Postgres has its own cores, the CPU part
of the cost goes away and the I/O part (WAL, commits) remains.

## Comparing two commits

The numbers above are one-off investigations. `scripts/bench/compare.mjs`
repeats a representative part of them on two commits under the same
conditions, so a change can be measured against the commit before it
(issue #190). It is informational: nothing blocks on its deltas.

```sh
DATABASE_URL=postgres://postgres:postgres@localhost:5432/postgres \
  node scripts/bench/compare.mjs --baseline origin/main --candidate HEAD --trials 3
```

`DATABASE_URL` should point at a dedicated, disposable server: each
benchmark drops and recreates a database of its own on it before every run,
so trials never see each other's data. Without it the script refuses to run
unless given `--allow-embedded`; an embedded server is not durable, and
`--require-durable` (which CI passes) fails any run whose server does not
report `fsync`, `synchronous_commit` and `full_page_writes` on.

What it runs in `commits` mode by default (`DEFAULT_BENCHMARKS.commits`, 9 fast Postgres-only benchmarks, 2 rounds per run after each benchmark's own warm-up; [docs/architecture.md §288](architecture.md#issue-277-weekly-defaults)):

| benchmark | scenarios | what it measures |
|---|---|---|
| `command_throughput` | `spread/8w`, `ind-hot/8w`, `hot/8w`, `hot-snap/8w` | 8 concurrent callers through `POST /v1/commands/trigger` on the in-process router (no network): independent tags with empty and with growing histories, one shared hot tag, and the hot tag decided from a snapshot |
| `command_options` | `spread-idem/8w`, `spread-blind/8w`, `spread-sync/8w` | `spread-idem` (unique `Idempotency-Key` header, or per-item `idempotencyKey` with `SKILJ_BENCH_BATCH`), `spread-blind` (isolated section-205 `BlindErasure::Keep` blind-tag context without `SensitiveField` or `KeyService`), and `spread-sync` (isolated context with keyed `SyncBalance` synchronous projection) via `command_throughput` (`SKILJ_BENCH_WORKLOADS=spread-idem,spread-blind,spread-sync`, `SKILJ_BENCH_WORKERS=8`) |
| `inbound_throughput` | `external/1p`, `external/8p`, `trigger/1p`, `trigger/8p` | the two single-message endpoints a broker bridge calls, one message in flight per partition, 1 and 8 partitions (`SKILJ_BENCH_KINDS=external,trigger`; the binary also supports `external-batch`, `SKILJ_BENCH_BATCH`, `SKILJ_BENCH_MESSAGES`, and `SKILJ_BENCH_REQUIRE_DURABLE=1`, docs/architecture.md §285) |
| `inbound_batch` | `external-batch/1p`, `external-batch/8p` | uniform `POST /v1/events/external/batch` ingestion with `stopAtFirstFailure: true` and per-item `dedupe` cursors via `inbound_throughput` (`SKILJ_BENCH_KINDS=external-batch`, default `SKILJ_BENCH_BATCH=10`, default `SKILJ_BENCH_MESSAGES=400`; messages must be a positive multiple of 8 and batch size must divide `messages / 8`) |
| `projection_catch_up_throughput` | `total`, `per-account`, `both`, `partitioned` | catching four projection shapes up on 5,000 committed events, back to back with no background task (`SKILJ_BENCH_SCENARIOS=total,per-account,both,partitioned`; the binary also supports `partitioned-2i`, `partitioned-4i`, `SKILJ_BENCH_EVENTS`, and `SKILJ_BENCH_REQUIRE_DURABLE=1`, docs/architecture.md §286) |
| `projection_instances` | `partitioned`, `partitioned-2i`, `partitioned-4i` | single-pool vs 2-pool and 4-pool concurrent advisory-lock catch-up on `Partitioned` (`PARTITION_COUNT = 4`) via `projection_catch_up_throughput` (`SKILJ_BENCH_SCENARIOS=partitioned,partitioned-2i,partitioned-4i`, `SKILJ_BENCH_EVENTS`, `SKILJ_BENCH_REQUIRE_DURABLE=1`) |
| `graphql_bench` | `submit-command/1c`, `submit-command/8c`, `projection/1c`, `projection/8c`, `entities/1c`, `entities/8c` | in-process `POST /graphql` (`submitCommand`, `projection`, `_entities`) on `Skilj::graphql_router()` across 4 federated bounded contexts x 8 command types (`32` total) and keyed sync `BenchBalance` with non-superadmin Role JWTs (`SKILJ_BENCH_KINDS`, `SKILJ_BENCH_REQUESTS`, `SKILJ_BENCH_ENTITIES_BATCH`, `SKILJ_BENCH_REQUIRE_DURABLE=1`) |
| `agent_bench` | `tools-list/1c`, `tools-list/8c`, `tools-call/1c`, `tools-call/8c` | in-process `POST /v1/mcp` on `Skilj::agent_router()` across 4 bounded contexts x 8 `agent_callable` command types (`32` tools total) with a non-superadmin Role JWT; requires `--features mcp` (`features: ['mcp']` in `compare.mjs`, `SKILJ_BENCH_KINDS`, `SKILJ_BENCH_REQUESTS`, `SKILJ_BENCH_REQUIRE_DURABLE=1`) |
| `cross_context_route_bench` | `single-200`, `concurrent-4x200`, `single-event-tick` | `db::catch_up_cross_context_route` single-route, 4-route concurrent, and single-event tick guard |

How a comparison runs:

1. Both commits are checked out as git worktrees (sharing the root's
   `Cargo.lock` when there is one) and their benchmark binaries are built
   with `--release`. Build time is reported, never mixed into a
   measurement; the same commit twice is built once.
2. Every trial runs each benchmark once per commit, alternating which
   commit goes first, so warm caches and runner drift fall on both.
3. Each benchmark writes one JSON line per scenario through
   `skilj_test_support::bench` (`SKILJ_BENCH_RECORD`): its benchmark
   version, settings, raw latency samples in microseconds, elapsed time,
   and the benchmark process's peak resident memory (`VmHWM`, Linux only;
   `null` elsewhere). Postgres runs in its own process and its memory is
   recorded as not measured rather than estimated. A final `complete`
   line carries the server's version and settings.
4. A run fails the comparison when it exits non-zero, prints `skipping:`,
   has no `complete` line, misses a scenario or a round, or completed fewer
   operations than it meant to. A recorded benchmark panics rather than
   skip.
5. `summary.json` and `summary.md` give, per scenario and commit, the
   median of the trials' throughputs (each the median of its rounds), their
   range and coefficient of variation, median p50/p99 latencies, and the
   delta between the medians. A scenario is called **slower** or
   **faster** only with at least 3 trials, when every candidate trial is
   below (or above) every baseline trial, and when the medians differ by
   at least 10% and by twice the noisier side's coefficient of variation;
   otherwise it is "within noise" or "insufficient trials". Separate
   ranges alone are not enough: with 3 trials a side, chance alone
   separates them for 1 scenario in 20, so a commit compared with itself
   would usually get a verdict somewhere among a dozen scenarios. Benchmarks whose versions differ between the two
   commits are reported as non-comparable, and the script exits 2.

Each benchmark has a `BENCH_VERSION`; raise it when what a scenario measures
changes, so an old commit's numbers are not compared with the new ones. A
commit from before these records existed cannot be a baseline: its runs
write nothing, which fails the comparison.

To check that the report can see a regression at all, slow the candidate
down by a known amount. Where the delay lands decides whether it shows:

- `SKILJ_BENCH_SLOWDOWN_US` adds at least that many microseconds to every
  measured request, before skilj handles it, and to every event a
  projection folds. It shows in the inbound and projection scenarios. The
  8-caller command scenarios absorb it: they are bound by the bounded
  context's lock, and a caller delayed outside the lock just queues less.
- `SKILJ_BENCH_LATENCY_MS` (command_throughput's existing network
  round trip, above) delays every Postgres round trip, including those
  under the lock, and shows in every command scenario.

```sh
node scripts/bench/compare.mjs --baseline HEAD --candidate HEAD \
  --candidate-env SKILJ_BENCH_SLOWDOWN_US=1000 --candidate-env SKILJ_BENCH_LATENCY_MS=2
```

On a 2-vCPU machine against Postgres 16 with durable settings (3 trials, 1
round, 400 commands), 1 ms of `SKILJ_BENCH_SLOWDOWN_US` was reported as
slower for `external/1p`, `trigger/1p`, `trigger/8p` and all four projection
scenarios, and as within noise for `external/8p` and the command scenarios;
2 ms of `SKILJ_BENCH_LATENCY_MS` was reported as slower for all four command
scenarios (-51% to -78%). The same commit against itself varied by up to 36%
(coefficient of variation) per scenario there, which is the noise a verdict
has to clear.

`.github/workflows/benchmarks.yml` runs the same comparison weekly, main
against main as it was 7 days earlier (clamped to the floor commit
`2542be3a176b4a41d6a7fdea72837103b9107e3c`, i.e., `2542be3a`, when
`inputs.baseline` is empty and the 7-day commit is an ancestor of `2542be3a`,
so weekly runs never select a pre-#277 baseline missing the promoted
benchmarks), and on manual dispatch with any two commits (explicit
`inputs.baseline` and pre-floor candidates stay untouched), a trial count and
extra candidate environment. It runs against a Postgres 19.0 container (the
Debian image; the tag pins the minor) with fixed, durable settings, caps each
benchmark run at 20 minutes and the job at 150, and keeps raw records, logs
and summaries as an artifact for 30 days. Until issue #262 that container was
Postgres 17.6: weekly results from before the switch are not comparable with
later ones. Shared runners are noisy: before any threshold is proposed, the
same commit's spread over several weekly runs needs to be known.

Other options: `--rounds`, `--commands`, `--benchmarks`, `--baseline-env`,
`--out` and `--binaries` (prebuilt binaries, which `compare.test.mjs` uses);
`node scripts/bench/compare.mjs --help` lists them.

`DEFAULT_BENCHMARKS.commits` promotes the nine fast, stable Postgres-only
benchmarks listed in the weekly default table above (`command_throughput`,
`command_options`, `inbound_throughput`, `inbound_batch`,
`projection_catch_up_throughput`, `projection_instances`, `graphql_bench`,
`agent_bench`, and `cross_context_route_bench`), while
`DEFAULT_BENCHMARKS.servers` (`command_throughput`, `inbound_throughput`,
`projection_catch_up_throughput`, and `tag_read_bench`) stays unchanged.
Before promotion, all six newly promoted presets were measured over 3 trials
(`--rounds 2 --require-durable`) against a durable `postgres:19` container
(`fsync=on`, `synchronous_commit=on`, `full_page_writes=on`,
`shared_buffers=512MB`, `max_connections=200`); every benchmark completed well
within the ~2-minute (`120.0 s`) candidate 3-trial wall-clock budget with
scenario CV <= 36% and median CV <= 20%:

| promoted weekly default | candidate 3-trial wall | candidate 3-trial elapsed | scenario CV range (median) |
|---|---|---|---|
| `command_options` | 84.8 s | 21.1 s | 0.5%..3.9% (median 1.9%) |
| `inbound_batch` | 12.6 s | 2.4 s | 0.3%..2.5% (median 1.4%) |
| `projection_instances` | 46.9 s | 2.9 s | 2.3%..5.3% (median 3.2%) |
| `graphql_bench` | 50.9 s | 29.9 s | 0.6%..7.0% (median 2.8%) |
| `agent_bench` | 46.8 s | 30.4 s | 0.2%..3.2% (median 2.1%) |
| `cross_context_route_bench` | 47.2 s | 7.0 s | 1.1%..3.4% (median 1.9%) |

The remaining eight heavier, artificial-latency, multi-socket, large-history,
or non-Postgres container presets stay opt-in via `--benchmarks`:

| opt-in benchmark | scenarios | notes |
|---|---|---|
| `command_batch` | `spread/1w/8c`, `spread/8w/8c`, `ind-hot/1w/8c`, `ind-hot/8w/8c`, `hot/1w/8c`, `hot/8w/8c`, `hot-snap/1w/8c`, `hot-snap/8w/8c` | `POST /v1/commands/trigger/batch` via `command_throughput` (`SKILJ_BENCH_WORKLOADS=spread,ind-hot,hot,hot-snap`, `SKILJ_BENCH_WORKERS=0`, `SKILJ_BENCH_BATCH=8`) |
| `command_instances` | `spread/8w`, `ind-hot/8w`, `hot/8w`, `hot-snap/8w` | 2 instances with +1 ms simulated Postgres round-trip latency via `command_throughput` (`SKILJ_BENCH_WORKLOADS=spread,ind-hot,hot,hot-snap`, `SKILJ_BENCH_WORKERS=8`, `SKILJ_BENCH_INSTANCES=2`, `SKILJ_BENCH_LATENCY_MS=1`) |
| `command_multi` | `multi/8bc/1w`, `multi/8bc/8w` | 8 concurrent bounded contexts sharing database-wide `NOTIFY` via `command_throughput` (`SKILJ_BENCH_WORKLOADS=multi`) |
| `peer_notify_bench` | `peer-0sub`, `peer-1sub`, `peer-4sub` | writer `POST /v1/commands/trigger` throughput alongside connected peer `Skilj` instances listening on `skilj_events` with 0, 1, or 4 live `graphql-transport-ws` `allEvents` subscribers (`SKILJ_BENCH_PEERS`, `SKILJ_BENCH_SUBSCRIBERS`, `SKILJ_BENCH_COMMANDS`, `SKILJ_BENCH_REQUIRE_DURABLE=1`) |
| `tag_read_bench` | `tags/short`, `tags/short-2-customers`, `tags/hot`, `tags/hot-after`, `tags/short-after`, `items/short`, `items/hot-latest`, `items/hot-latest-all`, `items/hot-after` | 1,000,000-event (or 100,000-event in server mode) tag and item lookup scans; default in `servers` mode and opt-in in `commits` mode |
| `blob_storage_bench` | `get-32mib`, `put-32mib` | 32 MiB compressible `PostgresBlobStore` reads and writes |
| `temporal_ack_bench` | `page-50`, `page-1` | `skilj_temporal::poll_once` against `temporal-test-server` (non-Postgres) |
| `kafka_commit_bench` | `batched-4p`, `single-off` | `skilj_kafka::run_inbound_until_with` against KRaft Kafka in Docker (non-Postgres) |

Container benchmarks for `skilj-amqp`, `skilj-nats`, and `skilj-blob-s3` (S3)
are intentionally omitted/deferred: `inbound_throughput` and `inbound_batch`
together with `kafka_commit_bench` and `cross_context_route_bench` already
cover SkilJ's inbound HTTP/Postgres surface, shared `skilj-bridge` HTTP
batching, and cross-context routing without maintaining additional non-weekly
Docker-only harnesses or unpinned broker tags (such as
`apache/artemis:latest-alpine`), while S3 object-store container benchmarking
remains deferred because it requires MinIO or S3Mock.

`temporal_ack_bench` and `kafka_commit_bench` do not use Postgres: in
`commits` mode `compare.mjs` skips the `DATABASE_URL` requirement when no
selected benchmark uses Postgres and omits durability checks on their runs,
while in `servers` mode selecting either non-Postgres benchmark is rejected.
`blob_storage_bench` and `cross_context_route_bench` use Postgres and remain
eligible in both modes.

## Comparing two Postgres servers

The same script compares the current checkout on two Postgres servers
instead of two commits (issue #208), for instance a major upgrade:

```sh
node scripts/bench/compare.mjs --baseline-image postgres:18.6-alpine \
  --candidate-image postgres:19-alpine --trials 3
```

With two images it starts both servers itself, from local images only
(`docker run --pull never`: a missing image fails before anything starts,
and nothing is ever pulled), each in its own container on a port of
127.0.0.1, and removes both containers when the comparison ends: on success,
on failure, and on SIGINT or SIGTERM to the script (Ctrl-C, `kill`, a CI
timeout), which also stops the benchmark that is running. A signal during
the build, before any server starts, ends the script as usual; one that
cannot be handled (`kill -9`) leaves the containers, named
`skilj-bench-<side>-<timestamp>`, to `docker rm -f`. Both run for the whole comparison; the idle one uses no
CPU to speak of. Instead of images it takes two servers the caller runs, from
`SKILJ_BENCH_BASELINE_URL` and `SKILJ_BENCH_CANDIDATE_URL` (the environment,
so passwords stay out of the process list). Those must be dedicated
servers, and the role a superuser for the WAL figures (it creates
`pg_walinspect`); without one those figures are reported as not measured.
Set the same `wal_keep_size` on both, large enough that a scenario's WAL
survives the next checkpoint (the started servers use 4 GB). The script
refuses two URLs for the same server and database, and two servers that
report the same `server_version_num` unless given `--allow-same-version`.

The benchmark binaries are built once, from the checkout as it is (no
worktree), before any server starts, and every run of both sides uses them.
Every trial runs `command_throughput`, `inbound_throughput`,
`projection_catch_up_throughput` and `tag_read_bench` on both servers,
alternating which goes first, as above; each run's records must be complete
and durable, as `--require-durable` asks. `--run-timeout` defaults to 60
minutes here.

The started servers get identical settings: `fsync`, `synchronous_commit`
and `full_page_writes` on, `shared_buffers=512MB`, `max_connections=200`,
`wal_keep_size=4GB`, and the settings whose defaults changed between 18
and 19 pinned to one value on both: `jit=off`, `default_toast_compression=lz4`,
`io_method=worker` and 3 I/O workers (`io_workers` on 18, `io_min_workers`
= `io_max_workers` on 19; `--io-workers` changes the count). After every
run the script compares the settings the benchmark's `complete` record
reports with the other server's (`jit`, `default_toast_compression`,
`io_method`, the effective I/O worker count, `shared_buffers`,
`max_connections`, `wal_level`, `wal_compression`, `wal_keep_size`) and
fails, naming the setting and both values, when one differs, or when a
durable setting is off. With URLs that check is the only guarantee.

Each recorded scenario also carries the server's statistics, which
`SKILJ_BENCH_SERVER_STATS=1` turns on in `skilj_test_support::bench`:

- the WAL the scenario wrote: bytes between its first WAL position and its
  flushed end, and from `pg_walinspect`'s `pg_get_wal_stats` over that
  range the records, record bytes and full-page-image (FPI) bytes, per
  appended event where the scenario appends events (command and inbound
  scenarios) and per operation otherwise, labelled "no events appended";
- heap fetches through `event_tag_refs_lookup` (`idx_tup_fetch`, which
  counts the heap visits of index-only and plain index scans, not those of
  a bitmap scan), beside the index's scans, so a 0 with no scans reads as
  "index not used"; the events appended (rows inserted into `events`, which
  counts a rolled-back insert's rows too) and the vacuums of `event_tag_refs`
  during the scenario. Counters are those of the benchmark's own
  bounded-context schemas;
- whether a client of another database (not named `skilj-bench`, the
  `PGAPPNAME` the script gives every benchmark run) was connected at the
  scenario's start, at its end or after the settle (`outside_activity`):
  WAL and `pg_stat_lock` are server-wide, so such a scenario's figures
  include someone else's work, and the summary lists it. This detector is
  a sample, not a guarantee: a session that comes and goes between the
  samples is not seen, and a URL that sets its own `application_name`
  overrides `PGAPPNAME`, so the benchmark's own admin connection would be
  flagged too. With started servers nothing else connects.

Postgres publishes an idle pooled connection's statistics only about 10
seconds after its last transaction, so with statistics on each benchmark
waits an idle settle (`SKILJ_BENCH_STATS_SETTLE_MS`, 11000) after its
warm-up and setup (`projection_catch_up_throughput` after each scenario's
seed), before the scenario's window opens, and again after the scenario
before reading the counters. The WAL range ends when the scenario does;
the WAL written during the settle (background work) is reported apart.
`tag_read_bench` measures its reads on a connection of its own, which
flushes its statistics at once (`pg_stat_force_next_flush`), and settles
once, after writing its history. None of these waits happen without
`SKILJ_BENCH_SERVER_STATS=1`: plain benchmark runs and two-commit
comparisons are timed as before.

The sequence row: every `command_throughput` scenario records, from the
batcher's `command batch leader lock phases` event, the time of the
sequence row's `SELECT ... FOR UPDATE` statement per batch leader (its
sum per command, p50 and p99 per leader). It is a client-side statement
time, one round trip plus the wait for the row lock, not the server's lock
wait alone; the whole leader acquisition (pool checkout, `BEGIN`, the
bounded context's row lock and this statement) is shown beside it. It is
measured on both servers in the timed runs, and its sum per command gets a
verdict under the rules above (**longer** or **shorter**). As a
supplement, every trial ends with a lock pass: one untimed
`command_throughput` round per server with `PGOPTIONS='-c
deadlock_timeout=1ms'` and `SKILJ_BENCH_LOCK_PASS=1`, which reads
`pg_stat_lock`'s waits and wait time for `transactionid` (row locks) and
`tuple` on both sides of each scenario. `pg_stat_lock` only counts a wait
longer than the waiting session's `deadlock_timeout`, hence the 1 ms; the
script checks the benchmark's sessions reported it. These are server-wide
row-lock waits, not attributed to a row, reported with median and range and
no verdict, and as "not measured" on a server without `pg_stat_lock`
(before 19), never as 0. `--no-lock-pass` skips it.

Options for this mode: `--baseline-label`/`--candidate-label` (default the
image or the URL without its password), `--io-workers`, `--tag-events`
(`tag_read_bench`'s history size, `SKILJ_BENCH_EVENTS`, default 1,000,000),
`--no-lock-pass` and `--allow-same-version`. The summary adds the servers
(image, image id and digest, or URL) and the settings each reported.

`.github/workflows/benchmarks.yml` runs this mode on manual dispatch with
`mode` set to `servers`, never on the weekly schedule. It compares the
dispatched ref on two Docker Hub images, which the job pulls first because
the script never pulls: by default `postgres:18.6-alpine` and
`postgres:19.0-alpine` (alpine, as in the 18-vs-19 run below, while the
two-commit job uses the Debian image) with `--tag-events 100000`. Its
inputs are `baseline_image`, `candidate_image`, `tag_events` and `trials`;
the commits and `candidate_env`, which would give one server's runs an
environment the other's lack, fail the job, as the image inputs and
`tag_events` do in the two-commit mode. It runs in a job of its own,
capped at 240 minutes. On the laptop of the 18-vs-19 run a trial took about
24 minutes: about 10 of them fixed statistics settles, about 14
machine-dependent work (seeding, the 100,000-event history, the measured
windows, the lock pass). The time on a runner is estimated, not measured:
the cap assumes the runner is at most 3 to 4 times slower than the laptop
on the machine-dependent part, which includes fsync-bound and disk-bound
writes. A timeout is the signal to lower `trials` or `tag_events`. The
summary lands in the job summary and the `bench-compare-servers-*`
artifact. A shared 4-vCPU runner's numbers are not comparable with the
laptop run's summary.

## PostgreSQL 18 and 19

`docs/benchmarks/postgres-18-vs-19/` holds a comparison of PostgreSQL 18.6
and 19.0 (issue #208): one build, 3 trials of 2 rounds, on a laptop (Intel
Core Ultra 9 185H, 22 logical CPUs, 15 GiB, WSL2), with the settings above
pinned on both, `tag_read_bench` on a 100,000-event history (its README
says why). The directory keeps only the report (`summary.md`), the
environment and that README; the run's raw records, logs and plans were not
kept, and the README gives the command that writes them again. That machine
is noisy: within the run a scenario's throughput varied by 1% to 30%
between trials (median about 8%), and a 1-trial calibration run made an
hour earlier, not kept but summarised in the README, disagreed with it. Per
measure:

- **Throughput and latency: inconclusive on this machine.** The 3-trial run
  found 19.0 faster under the verdict rules in four scenarios
  (`external/8p` +41%, and the projection catch-up's `per-account` +36%,
  `both` +20% and `partitioned` +56%) and within noise in the other 17.
  The 1-trial run gets no verdict under those rules, so it shows no
  difference either way; what it does show is drift: 18.6's own throughput
  in those scenarios was about 25% higher there than in the 3-trial run, and
  its medians had 19.0 11% to 17% slower in the projection scenarios and in
  three of the four inbound ones. Differences of that size between runs of
  the same server mean the four verdicts are not taken as a result: they
  say neither that 19.0 is faster nor that it is not. The `tag_read_bench`
  reads were within noise in all nine rows.
- **WAL per appended event: no measurable difference.** The medians are
  within 1.1% of each other in the four command scenarios and in
  `trigger/1p` and `trigger/8p` (for example `hot/8w` 1,968 bytes per event
  on 18.6, 1,950 on 19.0; `spread/8w` 2,790 and 2,804), and within 3% in the
  other two inbound ones: `external/1p` 948 and 972 (+2.5%), `external/8p`
  1,063 and 1,041 (-2.1%). One 19.0 trial of `external/1p` wrote 3,243
  bytes per event, 40% of it full-page images, because a checkpoint fell
  inside that short window. Full-page images were 0
  in most scenario windows on both; they appear only when a checkpoint falls
  inside the window, so the FPI share at these scenario lengths says when
  checkpoints happened, not how the majors differ. The events counted are
  the rows inserted into `events` (`n_tup_ins`, which includes rows of a
  rolled-back insert); the run's raw records (not kept) showed them equal
  to the operations, one event each, in every command and inbound scenario
  and round, so none was rolled back.
- **Heap fetches through `event_tag_refs_lookup`: fewer on 19.0 where the
  history is not yet vacuumed.** Every read of `event_tag_refs` here is an
  index-only scan on both majors (the `auto_explain` plans the README
  summarises). In `hot/8w`, which re-reads
  one growing, unvacuumed history, 19.0 fetched 337 heap tuples per command
  (322 to 355) against 18.6's 396 (396 to 396), 15% fewer with separate
  ranges, and the 1-trial calibration run gave the same (338 and 396). That fits
  what a planning experiment for the issue showed: on 19.0 a first
  index-only scan set visibility-map bits that let later scans skip the
  heap, where 18.6 fetched the same rows every time until a vacuum. It is a
  counter, not a timing, so the machine's noise doesn't touch it. The index's scans were the same on
  both. `ind-hot/8w` (49.7 and 49.3) shows no difference, `hot-snap/8w`
  (10.3 and 6.5, overlapping ranges) none that is measurable, and
  `tag_read_bench`, which reads a vacuumed history, fetched nothing on
  either: it measures the vacuumed case, not the visibility map's effect.
- **The sequence row's `SELECT ... FOR UPDATE` statement time: no
  measurable difference.** This is the batcher's client-side statement
  time per batch leader, one round trip plus the wait for the row lock.
  Its medians were lower on 19.0 in all four command scenarios (`hot/8w`
  2,002 µs per command on 18.6, 1,453 on 19.0), but 18.6's trials spread so
  widely that every scenario is within noise.
- **Row-lock waits in `pg_stat_lock` (19.0 only, no comparison):** in one
  lock-pass round of 800 commands from 8 callers, 103 to 197
  `transactionid` waits longer than 1 ms per scenario (median of 3), adding
  up to 315 to 672 ms; `hot/8w` 134 waits (113 to 134), 672 ms (505 to
  888). No `tuple` waits. These are server-wide, not attributed to the
  sequence row; 18.6 has no `pg_stat_lock`, so they are not measured there.

For the follow-ups the issue names, the results support filing none of
them: nothing here measures table bloat or a table rewrite, so they say
nothing for or against REPACK (CONCURRENTLY) guidance (the heap fetches above
are a matter of vacuum and the visibility map, on both majors); the reads'
plans are the same index-only scans on both majors, which gives
`pg_plan_advice` nothing to fix; and no benchmark here exercises NOTIFY, so
per-context NOTIFY channels are neither supported nor ruled out.

### PostgreSQL 19's tag trigger

On PostgreSQL 19 the tag-index trigger resolves every tag id in one
`INSERT ... ON CONFLICT DO SELECT` instead of two statements
(docs/architecture.md §268). It is kept for that, not for being faster
(owner's decision), and this measures its effect, no more. On 19.0
(`postgres:19-alpine`, the WSL2 laptop above, 2026-12-12), with the tables
and the two shipped function bodies set up by hand in one schema: one `DO`
block of 2,000 single-event inserts in one transaction, two tags each (one
the dictionary has, and a new one every fourth event), against a dictionary
of 1,000 or 50,000 tags with fresh statistics. One warm-up, then three
timed rounds; the 15-18 function and the 19 one alternated, in two passes.
Milliseconds per 2,000 appends:

| tags in the dictionary | function | pass 1 | pass 2 | median |
|---:|---|---|---|---:|
| 1,000 | 15-18 | 391, 350, 346 | 379, 400, 359 | 369 |
| 1,000 | 19 | 242, 262, 251 | 474, 266, 243 | 257 |
| 50,000 | 15-18 | 365, 337, 324 | 331, 404, 357 | 347 |
| 50,000 | 19 | 270, 258, 269 | 262, 356, 243 | 265 |

The 19 function's median is 31% and 24% lower: about 128 µs per append
against 185 µs, and 133 µs against 174 µs. But rounds of one function vary
by up to 25% within this run, the 19 function had rounds of 474 and 356 ms,
and this machine drifts by about 25% between runs (above), so the size of
the difference is not a result. What the run shows is the order: every
15-18 round was slower than every 19 round but those two. The planning experiment for
the issue, on the same machine and server, gave 25% to 35%. WAL per append,
three rounds each after a checkpoint: 842, 871 and 869 bytes with the 15-18
function and 843, 873 and 875 with the 19 one at 1,000 tags; 848, 869, 871
and 849, 871, 877 at 50,000. The 19 function writes a few bytes more (the
sequence's record every 32 identity values, since every tag calls `nextval`),
under 1%. After the runs every event had both its references, and each
reference the dictionary row of one of its event's tags.

Both function bodies measured here were changed afterwards to expand a
statement's tags once (docs/architecture.md §270); that section has single
appends measured again with the new bodies on 18.6 and 19.0.

## Knobs

All on `SkiljBuilder`:

| method | default | what it does |
|---|---|---|
| `command_batch_max_size(n)` | 256 | Most commands one lock acquisition processes. Larger amortizes more; smaller shortens each lock hold and limits how many commands one failed batch takes down with it. If more than `n` are queued, the same leader keeps processing follow-up batches until the queue is empty. |
| `command_batch_max_concurrent_leaders(n)` | half of the pool's `max_connections` (min 1) | Caps batch leaders running at once across all bounded contexts. Each leader pins one connection for its batch while still needing others for reads; without a cap, many busy bounded contexts can leave the pool full of leaders waiting on each other. |
| `command_batch_idle_in_transaction_timeout(d)` | 30s | Postgres kills a leader whose transaction sits idle *between statements* longer than this, releasing the lock. A backstop for genuinely stuck leaders, not a throughput knob. The lock wait itself is not covered. |
| `pool_options(...)` | sqlx default (10 connections, 30s acquire timeout) | See "Sizing the connection pool" below. `build()` refuses fewer than 2 connections. |
| `statement_cache_capacity(n)` | the database URL's `statement-cache-capacity`, else 100 | Prepared statements each connection keeps. See "Sizing the statement cache" below. |
| `slow_command_read_warning(d)` | 250 ms | Warns, at most once a minute per command type, when a command's read before the lock (snapshot rows and history) takes longer. The warning says how many events were read: many means narrow the read with a consistency query, a snapshot item or `nothing()`; few means the time went to waiting for the pool or Postgres. `no_slow_command_read_warning()` turns it off. docs/architecture.md §203. |
| `slow_command_decide_warning(d)` | 10 ms | Warns, at most once a minute per command type, when one `decide()` takes longer, before the lock or again under it after a conflict (`under_lock`), where every other command in the bounded context waits for it. `no_slow_command_decide_warning()` turns it off. docs/architecture.md §203. |

## Sizing the connection pool

Every `Skilj` instance has one pool. What skilj itself takes from it
(docs/architecture.md §186):

| holder | connections |
|---|---|
| cross-instance listener | 1, for the process's lifetime |
| command batch leaders | one each; at most `command_batch_max_concurrent_leaders`, default half the pool |
| cross-context route ticks | one each; at most half the pool |
| parked-delivery retries | one each; at most half the pool |
| background ticks (projection catch-up, snapshots, deadlines, retention, scheduler) | one per bounded context being worked on, up to 16 per loop |
| concurrent index builds (startup, `migrate`, the `concurrent_indexes` task) | one, taken from the pool and detached, while a build runs |
| GraphQL/REST reads | one per request in flight |

Nothing that holds a lock waits for a second connection, so any pool of 2
or more is correct; a pool of 1 is refused, because the listener takes it
whole. The size decides latency:

- Start from the bounded contexts that take commands at the same time:
  each busy one wants a leader. Give the pool about twice that (leaders
  need their reads too), plus the request concurrency you expect, plus 1
  for the listener. sqlx's default of 10 suits a handful of busy bounded
  contexts.
- Background ticks queue behind requests on the pool. With many bounded
  contexts, a pool well under 16 makes catch-up and deadlines slower,
  not wrong.
- skilj's default pool (`skilj::default_pool_options()`) doesn't ping a
  connection when it is taken from the pool, which sqlx otherwise does:
  most statements before the batch lock go straight to the pool, so the
  ping cost a round trip each - about 10 ms per command at 1 ms to
  Postgres. Options given to `pool_options(...)` are used as given, so
  start from `default_pool_options()` to keep that. The cost: after a
  database restart or failover, each idle pooled connection fails one
  statement before it is replaced (docs/architecture.md §196).
- The limit that matters is the database's. Instances times
  `max_connections`, plus everything else connected, must stay under
  Postgres' `max_connections`. Postgres throughput peaks at a small
  multiple of *its* cores, so past that more connections add waiting, not
  work (docs/architecture.md §184: more callers added contention, not
  commands).
  Size from the database server, never from the application host's cores.
- `acquire_timeout` (default 30s) is how long a request waits for a
  connection before failing with "the server's database connections are
  all busy". Lower it to fail fast; it doesn't add capacity.

## Client connection buffers

Pool width also multiplies **application** memory. SQLx 0.9 grows a
connection's send/receive buffers for large binds and results and retains
capacity for reuse. Large projection-state rows and command batches can
therefore leave many pooled connections with large buffers after requests
finish. This is separate from Postgres backend memory, prepared statements
and skilj's bounded event caches. Reducing the event-cache window does not
reclaim SQLx buffers. Foreground traffic stopping does not mean the system
is idle: routes and projection catch-up may still grow and read state rows.

SQLx documents [`Connection::shrink_buffers()`](https://docs.rs/sqlx/0.9.0/sqlx/trait.Connection.html#tymethod.shrink_buffers)
for releasing excess capacity where possible. It also cautions that frequent
shrinking can cause allocator thrashing and fragmentation. Dropped rows,
live connection allocations, and process RSS measure different things:
the allocator may retain freed pages, and a receive allocation may remain
referenced until a subsequent read. Neither a high RSS plateau nor a fall
after shrinking alone establishes an unreachable-object leak.

Start by sizing the pool for useful concurrency, bounding projection states,
and observing background catch-up. `idle_timeout` and `max_lifetime` can
eventually retire eligible connections but replace sockets and their prepared
statements. Idle retirement is constrained by `min_connections`, and polling
may prevent the idle timeout. Neither setting is an immediate RSS bound.

### Opt-in hook experiment

The existing `SkiljBuilder::pool_options` accepts SQLx hooks. For example:

```rust
use sqlx::Connection;
use std::time::Duration;

let options = skilj::default_pool_options()
    .max_connections(10)
    .before_acquire(|connection, metadata| Box::pin(async move {
        if metadata.idle_for >= Duration::from_secs(60) {
            connection.shrink_buffers();
        }
        Ok(true)
    }));
let builder = skilj::Skilj::builder("postgres://localhost/skilj")
    .pool_options(options);
```

This is an experiment, with an illustrative 60-second threshold. It runs
when a previously idle connection is acquired again, **not** while it sits
idle; it can leave an entirely quiet pool untouched. Background polling can
also rotate through every connection before the threshold. It keeps the
socket and prepared statements, but cannot promise a lower RSS. Start from
`default_pool_options()` to preserve skilj's disabled acquire ping. Combine
other `before_acquire` logic in the same closure: a second registration
replaces the first. The builder method's rustdoc compiles this example.

An `after_release` hook can also call `shrink_buffers()` before returning
`Ok(true)` to keep the connection. Returning `Ok(false)` closes it. That
hook's `idle_for` is always zero; testing it for idleness cannot implement
the policy above. Shrinking on every release can cause repeated buffer
growth under continuous large-state workloads. Also, a release is not
necessarily a fully consumed operation: cancelled streams and dropped
transactions require protocol cleanup. An operation-aware experiment should
finish/drain its queries, drop rows, commit or roll back, and then shrink
the connection it actually used. Acquiring an arbitrary connection after a
large batch can shrink a different socket. SQLx exposes no public buffer-size
metric for a simple capacity-threshold hook.

The [reproducible comparison](benchmarks/connection-buffers/README.md)
uses SQLx alone, holds sockets across two load/idle cycles, and compares
retention, shrinking at a known large-operation boundary, and shrinking
after every query. It records live requested allocation bytes separately
from RSS, successful query rate, p95/p99 latency and connection churn.
It does not measure accepted-command throughput or projection catch-up.
There is no default shrinking policy: any production policy still needs
application measurements of accepted commands/s, p95/p99 latency, live
allocations, RSS and replacement rate over repeated load/idle cycles,
including background routes, catch-up, cancellation and rollback. Large
batch completion and projection catch-up boundaries are candidates for
such an experiment; their live rows and transactions must end first.

## Sizing the statement cache

sqlx prepares every statement skilj sends and keeps up to
`statement_cache_capacity` of them per connection, least recently used
out. Each bounded context's SQL names its own schema, so each one brings
its own statements: the command path alone sends 14-20 distinct ones per
bounded context, plus about 15 shared by all. A statement that isn't
cached costs an extra round trip to prepare, and one more to close the
statement it evicts. Measured with `skilj/tests/statement_cache.rs`
(`#[ignore]`d; 1,600 deposits from 8 callers spread over the bounded
contexts, each on its own account, embedded Postgres on the same host,
two rounds; docs/architecture.md §193):

| bounded contexts | capacity 100 (default) | 400 | 1,600 |
|---|---|---|---|
| 1 | 716-883 cmd/s | 732-884 | 760-968 |
| 8 | 977-1,491 | 1,032-1,462 | 1,001-1,474 |
| 32 | 673-994 | 935-1,257 | 897-1,215 |
| 64 | 523-771 | 472-859 | 741-975 |

Up to 8 bounded contexts the default is enough. At 32, 100 cost a quarter
of the throughput; at 64, 400 wasn't enough either. With Postgres on
another host each round trip is longer, so a miss costs more than here.

- **Size it at about 20 per bounded context that takes traffic at the same
  time, plus 20** - more than the command path's 14-20, for the read
  paths (GraphQL queries, projections, subscriptions) that add their own.
- **It costs Postgres memory**: each cached statement took about 18 KB in
  the server process (960 statements, 17.4 MB, after one execution each),
  per connection. 1,000 statements on a 20-connection pool is roughly
  350 MB per skilj instance, on top of Postgres' own `work_mem` budget.
- Set it with `SkiljBuilder::statement_cache_capacity(n)`, or with
  `statement-cache-capacity=n` in the database URL. The builder wins when
  both are set.
- `build()` logs a warning when the capacity is under 10 per active
  bounded context, where the benchmark lost throughput. It can't know
  which bounded contexts are busy together, so a deployment with many
  quiet ones can leave it.

## Deployment settings

Settings outside skilj that change how it performs (docs/architecture.md
§192).

**Postgres.**

- Size the pool from the database server (above). Instances times
  `max_connections`, plus everything else connected, must stay under
  Postgres' own `max_connections`.
- `random_page_cost`: skilj's hot queries don't depend on it. With 500,000
  events, the plans for the tag reads (one tag, several tags, a tag after a
  position, and a tag matching 10% of the events) and for the paged
  per-type read were the same at the default 4 and at 1.1: GIN bitmap
  scans and the primary-key or `events_by_type` index throughout. That was
  before tag reads moved to `event_tags` (architecture §210), whose
  statements read the events by primary key from an array, leaving the
  planner no join to choose; not re-checked since. Lowering
  it on SSD or NVMe storage is the usual advice for other queries, and
  does skilj no harm.

**Kafka producer (`skilj-kafka` outbound).** The producer is yours to
configure; `run_outbound` produces one record at a time and waits for it
before the next (docs/architecture.md §169), so:

- **Set `linger.ms=0`.** librdkafka's default of 5 ms is spent waiting for
  a second record that never comes, on every event. Measured with
  `producer_settings_throughput` (`skilj-kafka/tests/kafka_bridge.rs`,
  `#[ignore]`d; 500 events of ~600 bytes through `produce_once`, local
  broker, two rounds):

  | producer settings | events/s per mapping |
  |---|---|
  | librdkafka defaults (`linger.ms=5`) | 165-168 |
  | `linger.ms=0` | 2,113-2,138 |
  | `enable.idempotence` + `lz4`, `linger.ms=5` | 141-160 |
  | `enable.idempotence` + `lz4` + `linger.ms=0` | 1,802-2,141 |

  To go past one mapping's rate, split the event type across partitioned
  mappings (`OutboundMapping::partition`).
- `enable.idempotence=true` stops librdkafka's own retries from writing a
  record twice. It doesn't cover a record the bridge produces again after
  its acknowledgement to skilj failed, so delivery to Kafka stays
  at-least-once, and consumers must tolerate duplicates.
- `compression.type`: each batch is one record, so compression works one
  payload at a time. `lz4`, `snappy` and `gzip` are built in. `zstd` needs
  rdkafka's `zstd` feature in your own `Cargo.toml`; without it, creating
  the producer fails.

### The global allocator

skilj's libraries never set a `#[global_allocator]`: that choice belongs to
the binary. skilj-demo's server and the template's server set jemalloc
([`tikv-jemallocator`](https://crates.io/crates/tikv-jemallocator)), except
on MSVC, where it doesn't build. An application that serves skilj from its
own binary should do the same:

```toml
[target.'cfg(not(target_env = "msvc"))'.dependencies]
tikv-jemallocator = "0.8"
```

```rust
#[cfg(not(target_env = "msvc"))]
#[global_allocator]
static GLOBAL: tikv_jemallocator::Jemalloc = tikv_jemallocator::Jemalloc;
```

The reason is cross-thread freeing. Tokio's work-stealing scheduler moves
tasks between worker threads, so a request body, its decoded payload, the
events read for its consistency check and its response are often freed on
a different thread from the one that allocated them. glibc's malloc keeps
only a small thread cache (7 entries per size class). Steady cross-thread
traffic overflows that cache on the freeing thread and empties it on the
allocating thread. Both threads then fall through to the owning arena and
contend for its lock, and glibc also coalesces freed chunks while it holds
that lock. musl's malloc, which the template's `FROM scratch` image links,
does no better. jemalloc and mimalloc serve small allocations from slabs of
fixed-size slots, with per-thread caches, so they have nothing to coalesce.

Dial9 reported this for an allocation-heavy Tokio service
([*If you use Tokio, you should override the default allocator*](https://dial9-rs.github.io/blog/allocator-contention-in-a-tokio-service/),
2026-12-03). With values allocated on one thread and dropped on another,
glibc handled about 2.5× fewer requests per second than jemalloc or
mimalloc. Switching the service to jemalloc halved its median serialization
latency and cut its p99 by about 40%. Those numbers are theirs. Nobody has
measured skilj with each allocator yet. A command's path is JSON decoding,
schema validation and building `serde_json::Value` trees, so it makes many
small allocations of the same kind.

Choosing jemalloc over mimalloc is arbitrary: in the post the two are
within about 10% of each other. Before switching an existing deployment,
check a CPU flame graph for the share of samples with
`malloc|free|realloc|calloc` on the stack. The share understates the cost,
because a thread waiting on an arena lock is descheduled and doesn't
appear in a CPU profile. If you can't change the allocator, raising
glibc's thread cache with `GLIBC_TUNABLES=glibc.malloc.tcache_count=...` is
an untested alternative.

jemalloc fixes the page size when it is built: it takes that of the
machine that builds it. A binary built where pages are 4 KiB, as on most
x86-64 and arm64 machines and under `docker buildx` emulation, refuses to
start on a kernel with larger pages, such as an arm64 one with 16 KiB or
64 KiB pages, printing `<jemalloc>: Unsupported system page size`. Building
with `JEMALLOC_SYS_WITH_LG_PAGE=16` in the environment makes a binary that
runs on 4, 16 and 64 KiB pages, at some memory cost on the smaller ones.
The template's Dockerfile doesn't set it.

## Observing it

- OpenTelemetry histogram `skilj.command_batch.size` (per bounded context) - the
  lasting instrument. Batches stuck at size 1 under load mean callers are not
  queueing behind the lock; very large ones mean the lock is the bottleneck.
- `RUST_LOG=skilj_core=debug` logs, per batch: `command batch leader lock
  wait`, `command batch leader lock phases`, `command batch committed`
  (size) and `command batch phase timing` (decide / sequence / persist /
  commit microseconds). Off at the default `info` level. `command batch
  leader lock phases` only splits what `command batch leader lock wait`
  measures: pool checkout and `BEGIN` (`begin_us`), the bounded context's
  row lock (`context_lock_us`) and the sequence row's `SELECT ... FOR
  UPDATE` (`sequence_statement_us`, timed on the client: one round trip
  plus the wait for the row lock).

## Failure behavior worth knowing

- A batch whose lock acquisition or final commit fails fails every command in
  it. Followers receive `BatchFailed { code, message }` (HTTP 500) with the
  original error's code; the leader gets the original typed error. Retry is
  safe when you supplied an idempotency key.
- If a client disconnects while its request is the batch leader, commands
  still queued behind it are failed with a retryable `BatchFailed` rather than
  left hanging; the next request elects a fresh leader.
- A single command failing inside a batch (decider error, event-type not
  registered) only fails that command; the rest commit.
