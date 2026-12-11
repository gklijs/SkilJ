# PostgreSQL 18.6 and 19.0, compared on skilj's benchmarks

Issue #208. One build of skilj (commit `c09203a` with the issue's change
uncommitted in the tree) on two servers started from local images, with
identical durable and pinned settings (docs/performance.md, "Comparing two
Postgres servers"). What the numbers mean for skilj is in
docs/performance.md, "PostgreSQL 18 and 19".

The command:

```sh
node scripts/bench/compare.mjs --baseline-image postgres:18.6-alpine \
  --candidate-image postgres:19-alpine --trials 3 --tag-events 100000 \
  --target-dir target --out target/bench-compare/pg18-vs-pg19
```

`--target-dir target` only reused an existing build; it changes nothing
measured. `--tag-events 100000` gave `tag_read_bench` a history of 100,000
events rather than its default 1,000,000: on this checkout writing that
history in one `INSERT ... SELECT` grows much faster than linearly with its
size (50,000 events in about 10 s, 100,000 in 155 s, 1,000,000 still running
after 27 minutes on 18.6, when it was stopped), so the default would not fit
a comparison. The reads are measured on the smaller history; the hot account
has 10,000 events instead of 100,000.

## Files

- `summary.md`: the report: per scenario and server, the median throughput
  of the 3 trials (each the median of its 2 rounds), its range and
  coefficient of variation, latency percentiles and the verdict; the server
  statistics; the sequence-row statement time; the lock pass; outside
  activity (none); the servers and the settings each reported. Baseline is
  18.6, candidate 19.0.
- `environment.txt`: the machine, Docker, the images with their ids and
  digests, rustc and the commit.

Only these two are kept. The run's raw records (one JSON line per scenario
and round, with every latency sample), the benchmarks' logs, the report as
JSON, the plans captured with `auto_explain` and the 1-trial calibration
run were not checked in. The command above writes the records, logs and
both reports again, under `target/bench-compare/pg18-vs-pg19` as `raw/`,
`logs/`, `summary.json` and `summary.md`; `environment.txt` gives the
images' ids and digests to run it on the same servers, and `--trials 1`
instead of `--trials 3` repeats the calibration run. "The plans of the
reads" below says how the plans were captured. What the calibration run and
the plans showed is summarised here.

## The machine and its noise

A laptop: Intel Core Ultra 9 185H (22 logical CPUs), 15 GiB of memory,
Windows with WSL2 (kernel 6.18), Docker 29.6 inside WSL2, both servers'
data on the WSL2 virtual disk. It was otherwise idle during the runs, but
WSL2 shares the CPU and the disk with Windows, and the CPU's clock varies
with temperature and power.

Within the 3-trial run the coefficient of variation of a scenario's
throughput across trials was between 1% and 30% (median about 8%, over both
servers' 21 scenarios in `summary.md`). Between runs it was worse.

The calibration run was made first, with the same command and `--trials 1`,
about an hour before the 3-trial run. With one trial it gets no verdict
under the report's rules (they need 3 trials), so it is not evidence that
19.0 is slower or faster; it is evidence of drift. 18.6's own throughput in
the projection catch-up scenarios and in `external/1p`, `external/8p` and
`trigger/1p` fell by about 25% from that run to the 3-trial one (18% to 35%
by scenario; `partitioned` from 15,709 to 10,382 events/s, `external/8p`
from 257 to 167 messages/s). Its medians had 19.0 11% to 17% *slower* in
the four projection scenarios and in three of the four inbound ones
(`external/1p` -17%, `external/8p` -13%, `trigger/1p` -16%; `trigger/8p`
-1%), where the 3-trial run found it 20% to 56% faster in the projection
scenarios and 22% to 41% faster in those three inbound ones. The
`**faster**` verdicts in `summary.md` follow the report's rules within one
run; with a server's own throughput moving that much between runs they are
not taken as a result, and docs/performance.md calls throughput and latency
inconclusive on this machine.

The counters (heap fetches, WAL, index scans) don't depend on the machine's
speed and agreed across the two runs: in `hot/8w` the calibration run
counted 396 heap fetches per command on 18.6 and 338 on 19.0, against 396
and 337 (median of 3) in the 3-trial run.

## What is measured, and how

- Throughput and latency, as in a two-commit comparison.
- The WAL each scenario wrote, from `pg_walinspect` over the scenario's own
  WAL range: bytes, records and full-page-image (FPI) bytes, per appended
  event for the command and inbound scenarios, per operation otherwise.
- Heap fetches through `event_tag_refs_lookup` (`idx_tup_fetch`) with the
  index's scans. The plans of these reads (below) show every read of
  `event_tag_refs` the benchmarks measure is an index-only scan on both
  servers, which `idx_tup_fetch` counts. `tag_read_bench` reads a history
  it vacuumed first, so its heap fetches are 0 on both: it measures the
  vacuumed case, not the visibility map's effect. `command_throughput`
  reads histories that are being written and not yet vacuumed, which is
  where heap fetches show.
- The sequence row: the time of the sequence row's `SELECT ... FOR UPDATE`
  statement per batch leader, from the batcher's `command batch leader lock
  phases` event, in every timed `command_throughput` run on both servers.
  It is a client-side statement time: one round trip plus the wait for the
  row lock, not a server-side lock wait. The whole leader acquisition, which
  adds the pool checkout, `BEGIN` and the bounded context's row lock, is
  shown beside it.
- `pg_stat_lock` (19 only): after each trial's timed runs, one untimed
  `command_throughput` round per server with `deadlock_timeout=1ms`, whose
  `transactionid` and `tuple` waits are server-wide row-lock waits, not
  attributed to a row. 18.6 has no `pg_stat_lock`: reported as not
  measured, never as 0.
- Outside activity: whether a client of another database was connected at
  a scenario's start, end or after its settle. A sample, not a guarantee;
  with servers the script started, nothing else connects, and no scenario
  was flagged.

## The plans of the reads

The plans were captured on two throwaway servers from the same images,
started with `-c shared_preload_libraries=auto_explain -c
auto_explain.log_min_duration=0 -c auto_explain.log_analyze=on -c
auto_explain.log_buffers=on -c jit=off`, so every statement skilj issued
was logged with its `EXPLAIN (ANALYZE, BUFFERS)` plan. On each, the
benchmarks ran from this checkout, `tag_read_bench` with
`SKILJ_BENCH_EVENTS=50000` (a vacuumed history), then `command_throughput`
with `SKILJ_BENCH_WORKLOADS=hot SKILJ_BENCH_WORKERS=8 SKILJ_BENCH_ROUNDS=1`;
the servers' logs hold the plans.

The scans of `event_tag_refs` were the same on 18.6 and 19.0. Every read of
it in `command_throughput` was an index-only scan on
`event_tag_refs_lookup` on both majors (1,869 on 18.6, 1,907 on 19.0), so
`idx_tup_fetch` counts its heap fetches; there was no bitmap scan, whose
heap reads `idx_tup_fetch` would miss. In `tag_read_bench` the measured
reads were index-only scans too (forward and backward); its 11 plain index
scans and one sequential scan of `event_tag_refs` came from its erasure and
rotation statements, which are not recorded as scenarios. The history
`tag_read_bench` reads was vacuumed (`Heap Fetches: 0`);
`command_throughput`'s `hot` scenario reads an unvacuumed, growing history,
whose index-only scans did fetch the heap.
