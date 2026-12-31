//! Machine-readable records for the `#[ignore]`d benchmarks
//! (`command_throughput`, `inbound_throughput`,
//! `projection_catch_up_throughput`, `tag_read_bench`), which
//! `scripts/bench/compare.mjs` collects to compare two commits, or one
//! commit on two Postgres servers (docs/performance.md, "Comparing two
//! commits" and "Comparing two Postgres servers").
//!
//! Nothing here changes a benchmark unless the environment asks for it:
//!
//! - `SKILJ_BENCH_RECORD=<file>` appends one JSON line per measured
//!   scenario, and one `complete` line once the benchmark finished, to
//!   `<file>`. A recorded benchmark cannot skip: [`Recorder::skip`]
//!   panics instead, so a missing database fails the run rather than
//!   producing an empty one.
//! - `SKILJ_BENCH_ROUNDS=<n>` sets how many measured rounds a benchmark
//!   runs ([`rounds`]).
//! - `SKILJ_BENCH_SLOWDOWN_US=<n>` adds a fixed delay of at least `n`
//!   microseconds inside every measured operation ([`slowdown`],
//!   [`slowdown_blocking`]). It exists to show that a known slowdown is
//!   visible in a comparison, never to model anything real. It lands
//!   before skilj handles a request, so a scenario bound by the bounded
//!   context's lock absorbs it; `command_throughput`'s
//!   `SKILJ_BENCH_LATENCY_MS` delays Postgres round trips instead.
//! - `SKILJ_BENCH_SERVER_STATS=1` makes [`ServerStats::from_env`] return
//!   a collector of per-scenario server statistics: the WAL a scenario
//!   wrote (with its full-page images, through `pg_walinspect`), heap
//!   fetches through `event_tag_refs_lookup`, the events appended and
//!   vacuums, read around each measured scenario. Reading the counters
//!   needs an idle wait after the scenario (`SKILJ_BENCH_STATS_SETTLE_MS`,
//!   11000 by default), so it is off unless asked for: without it no
//!   benchmark waits at all.
//! - `SKILJ_BENCH_LOCK_PASS=1`, with the above, also reads
//!   `pg_stat_lock`'s row-lock waits (PostgreSQL 19 and later) on both
//!   sides of each scenario; `compare.mjs`'s lock pass sets it, with
//!   `PGOPTIONS='-c deadlock_timeout=1ms'` so short waits are counted.
//!
//! [`FORMAT`] is the layout of a record. Each benchmark carries a version
//! of its own as well, which it raises when what a scenario measures
//! changes; the comparison refuses to compare records of different
//! versions.
//!
//! The lines are written by hand rather than through `serde_json`: a new
//! dependency here would change the workspace lock that the CGA panic
//! analysis pins (the tracked `Cargo.lock`). The benchmarks build
//! their settings with `serde_json` themselves and pass the JSON text.

use std::io::Write as _;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Mutex, OnceLock};
use std::time::Duration;

/// The layout of a record line. Raised when a field changes meaning or
/// goes away; adding a field does not raise it.
pub const FORMAT: u32 = 1;

/// One measured scenario, as [`Recorder::scenario`] writes it.
pub struct Scenario<'a> {
    /// Stable identity of the scenario within its benchmark, e.g.
    /// `hot/8w` - what the comparison groups by.
    pub name: String,
    /// The measured round it belongs to, from 1.
    pub round: usize,
    /// What one operation is: `command`, `message`, `event`.
    pub unit: &'static str,
    /// Operations the scenario completed.
    pub operations: usize,
    /// Operations it was meant to complete; the comparison fails a
    /// record whose count differs.
    pub expected_operations: usize,
    /// Wall-clock time of the whole scenario.
    pub elapsed: Duration,
    /// Raw per-operation (or per-call) latencies, in any order. Empty
    /// when the scenario has no per-operation latency.
    pub samples: &'a [Duration],
    /// The settings the scenario ran with (workers, batch, partitions,
    /// projections, ...), as the text of a JSON object.
    pub settings: String,
    /// More top-level fields of the record, each a name and the text of
    /// a JSON value: `server` from [`ServerStats::end`], or a
    /// benchmark's own measures (`command_throughput`'s
    /// `sequence_statement`). A name must not be one of the fields above.
    pub extra: Vec<(&'static str, String)>,
}

/// Writes one benchmark's records to `SKILJ_BENCH_RECORD`, when set.
pub struct Recorder {
    benchmark: &'static str,
    version: u32,
    file: Option<Mutex<std::fs::File>>,
    scenarios: AtomicUsize,
}

impl Recorder {
    /// A recorder for `benchmark` at `version`, writing to
    /// `SKILJ_BENCH_RECORD` if that is set and to nowhere otherwise.
    pub fn from_env(benchmark: &'static str, version: u32) -> Self {
        let file = std::env::var_os("SKILJ_BENCH_RECORD").map(|path| {
            let file = std::fs::OpenOptions::new()
                .create(true)
                .append(true)
                .open(&path)
                .unwrap_or_else(|e| panic!("SKILJ_BENCH_RECORD={path:?}: {e}"));
            Mutex::new(file)
        });
        Self {
            benchmark,
            version,
            file,
            scenarios: AtomicUsize::new(0),
        }
    }

    /// Whether records are being written.
    pub fn is_recording(&self) -> bool {
        self.file.is_some()
    }

    /// Reports that the benchmark cannot run: prints the `skipping:`
    /// line the test suites use, or panics when recording, since a
    /// recorded run that skipped would compare as nothing at all.
    pub fn skip(&self, reason: &str) {
        assert!(
            !self.is_recording(),
            "{}: a recorded benchmark cannot skip: {reason}",
            self.benchmark
        );
        eprintln!("skipping: {reason}");
    }

    /// Records one measured scenario.
    pub fn scenario(&self, scenario: Scenario<'_>) {
        if !self.is_recording() {
            return;
        }
        self.scenarios.fetch_add(1, Ordering::Relaxed);
        let samples: Vec<String> = scenario
            .samples
            .iter()
            .map(|sample| micros(sample).to_string())
            .collect();
        let extra: String = scenario
            .extra
            .iter()
            .map(|(name, value)| format!(",{}:{value}", json_string(name)))
            .collect();
        self.write(format!(
            "{{\"format\":{FORMAT},\"kind\":\"scenario\",\"benchmark\":{},\"benchmark_version\":{},\
             \"scenario\":{},\"round\":{},\"unit\":{},\"operations\":{},\"expected_operations\":{},\
             \"elapsed_us\":{},\"samples_us\":[{}],\"settings\":{},\"slowdown_us\":{},\"peak_rss_kb\":{}{extra}}}",
            json_string(self.benchmark),
            self.version,
            json_string(&scenario.name),
            scenario.round,
            json_string(scenario.unit),
            scenario.operations,
            scenario.expected_operations,
            micros(&scenario.elapsed),
            samples.join(","),
            scenario.settings,
            json_number(slowdown_duration().map(|d| micros(&d))),
            json_number(peak_rss_kb()),
        ));
    }

    /// Records that the benchmark finished, with `environment`, the text
    /// of a JSON object: what it knows about where it ran (Postgres
    /// settings, for one). The comparison treats a run without this line
    /// as failed.
    pub fn complete(&self, environment: String) {
        if !self.is_recording() {
            return;
        }
        self.write(format!(
            "{{\"format\":{FORMAT},\"kind\":\"complete\",\"benchmark\":{},\"benchmark_version\":{},\
             \"scenarios\":{},\"environment\":{environment},\"peak_rss_kb\":{}}}",
            json_string(self.benchmark),
            self.version,
            self.scenarios.load(Ordering::Relaxed),
            json_number(peak_rss_kb()),
        ));
    }

    fn write(&self, mut line: String) {
        let Some(file) = &self.file else { return };
        let mut file = file.lock().unwrap_or_else(|e| e.into_inner());
        line.push('\n');
        file.write_all(line.as_bytes())
            .and_then(|()| file.flush())
            .expect("writing a benchmark record");
    }
}

/// `value` as a JSON string literal.
pub fn json_string(value: &str) -> String {
    let mut out = String::with_capacity(value.len() + 2);
    out.push('"');
    for c in value.chars() {
        match c {
            '"' => out.push_str("\\\""),
            '\\' => out.push_str("\\\\"),
            c if u32::from(c) < 0x20 => out.push_str(&format!("\\u{:04x}", u32::from(c))),
            c => out.push(c),
        }
    }
    out.push('"');
    out
}

fn json_number(value: Option<u64>) -> String {
    value.map_or_else(|| "null".to_string(), |n| n.to_string())
}

fn micros(duration: &Duration) -> u64 {
    u64::try_from(duration.as_micros()).unwrap_or(u64::MAX)
}

/// `SKILJ_BENCH_ROUNDS`, or `default`.
pub fn rounds(default: usize) -> usize {
    match std::env::var("SKILJ_BENCH_ROUNDS") {
        Ok(value) => value
            .parse()
            .ok()
            .filter(|&n| n > 0)
            .unwrap_or_else(|| panic!("SKILJ_BENCH_ROUNDS={value:?}")),
        Err(_) => default,
    }
}

fn slowdown_duration() -> Option<Duration> {
    static SLOWDOWN: OnceLock<Option<Duration>> = OnceLock::new();
    *SLOWDOWN.get_or_init(|| {
        let value = std::env::var("SKILJ_BENCH_SLOWDOWN_US").ok()?;
        let us: u64 = value
            .parse()
            .unwrap_or_else(|_| panic!("SKILJ_BENCH_SLOWDOWN_US={value:?}"));
        (us > 0).then(|| Duration::from_micros(us))
    })
}

/// Waits `SKILJ_BENCH_SLOWDOWN_US`, if set; returns at once otherwise.
/// Call it inside a measured operation. Tokio's timer rounds the wait up
/// to its millisecond resolution.
pub async fn slowdown() {
    if let Some(delay) = slowdown_duration() {
        tokio::time::sleep(delay).await;
    }
}

/// [`slowdown`] for code that cannot await: blocks the calling thread.
pub fn slowdown_blocking() {
    if let Some(delay) = slowdown_duration() {
        std::thread::sleep(delay);
    }
}

/// The server settings a measurement depends on, as the text of a JSON
/// object for a [`Recorder::complete`] environment: the version and the
/// durability settings, which an embedded or tuned-down server changes,
/// and the settings whose defaults differ between PostgreSQL majors (JIT,
/// TOAST compression, the I/O workers), whichever of them the server has.
/// Values are `pg_settings.setting` as the pool's session sees them, in
/// the setting's own unit (`deadlock_timeout` in ms, `shared_buffers` in
/// 8 kB pages): `deadlock_timeout` and `application_name` therefore show
/// what `PGOPTIONS` and `PGAPPNAME` gave the benchmark's connections.
pub async fn postgres_settings(pool: &sqlx::PgPool) -> String {
    let settings: Vec<(String, String)> = sqlx::query_as(
        "SELECT name, setting FROM pg_settings WHERE name IN \
         ('fsync', 'synchronous_commit', 'full_page_writes', 'server_version', \
          'server_version_num', 'shared_buffers', 'max_connections', 'wal_level', \
          'jit', 'default_toast_compression', 'io_method', 'io_workers', \
          'io_min_workers', 'io_max_workers', 'deadlock_timeout', 'autovacuum', \
          'wal_compression', 'wal_keep_size', 'application_name') ORDER BY name",
    )
    .fetch_all(pool)
    .await
    .expect("reading pg_settings");
    let fields: Vec<String> = settings
        .iter()
        .map(|(name, value)| format!("{}:{}", json_string(name), json_string(value)))
        .collect();
    format!("{{{}}}", fields.join(","))
}

/// The `application_name` `compare.mjs` gives every benchmark connection
/// (through `PGAPPNAME`, which sqlx reads), so [`ServerStats`] can tell the
/// benchmark's own sessions in other databases - `database_url`'s admin
/// connection - from someone else's.
pub const APPLICATION_NAME: &str = "skilj-bench";

/// Whether `name` is set to `1`.
fn env_flag(name: &str) -> bool {
    std::env::var(name).as_deref() == Ok("1")
}

/// Per-scenario statistics of the benchmark's server, read around each
/// measured scenario when `SKILJ_BENCH_SERVER_STATS=1`
/// (docs/performance.md, "Comparing two Postgres servers"):
///
/// - WAL: bytes between the scenario's first and last WAL position, and
///   from `pg_walinspect`'s `pg_get_wal_stats` over that range its
///   records, record bytes and full-page-image bytes. The range ends
///   when the scenario does, so the settle wait's WAL is not in it; it is
///   reported apart as `settle_wal_bytes`. `null`, with the reason, when
///   the extension cannot be created (not a superuser) or the range is no
///   longer on disk.
/// - Heap fetches (`idx_tup_fetch`) and scans (`idx_scan`) of
///   `event_tag_refs_lookup`, events appended (`n_tup_ins` of `events`)
///   and vacuums of `event_tag_refs`, all in the bounded-context schemas
///   the scenario names, so other databases and contexts don't count.
///   `n_tup_ins` counts the rows of a rolled-back insert too, so
///   `appended_events` is the rows inserted, and a scenario whose
///   appends roll back has its per-event figures spread over more
///   events than it kept.
/// - Whether a client backend of another database, not named
///   [`APPLICATION_NAME`], was connected at the scenario's start, end or
///   after the settle (`outside_activity`): WAL and `pg_stat_lock` are
///   server-wide. A sample, not a guarantee: a session that comes and
///   goes between the samples is not seen.
/// - With `SKILJ_BENCH_LOCK_PASS=1`, `pg_stat_lock`'s waits and wait time
///   for `transactionid` (row locks), `tuple` and all lock types; `null`
///   where the view doesn't exist (before PostgreSQL 19).
///
/// The statistics views only show what a backend has flushed, which an
/// idle pooled connection does about 10 s after its last transaction, so
/// [`ServerStats::end`] waits `SKILJ_BENCH_STATS_SETTLE_MS` (11000) before
/// reading them, and a benchmark calls [`ServerStats::settle`] after any
/// setup or warm-up before a scenario's [`ServerStats::begin`].
pub struct ServerStats {
    pool: sqlx::PgPool,
    walinspect: Result<(), String>,
    lock: LockSource,
    settle: Duration,
}

/// Where `pg_stat_lock` figures come from, if anywhere.
enum LockSource {
    /// Not a lock pass: not read.
    NotRead,
    /// A lock pass on a server without the view; the reason.
    Missing(String),
    /// A lock pass on a server with `pg_stat_lock`.
    View,
}

/// What [`ServerStats::begin`] saw: where the scenario starts.
pub struct Snapshot {
    schemas: Vec<String>,
    lsn: String,
    counters: Counters,
    outside: bool,
}

/// Cumulative counters, read before and after a scenario.
#[derive(Clone, Copy, Debug, Default, PartialEq)]
struct Counters {
    heap_fetches: i64,
    index_scans: i64,
    appended: i64,
    vacuums: i64,
    lock: Option<LockCounters>,
}

/// `pg_stat_lock`'s waits and wait time (ms) for the lock types reported.
#[derive(Clone, Copy, Debug, Default, PartialEq)]
struct LockCounters {
    transactionid: (i64, f64),
    tuple: (i64, f64),
    all: (i64, f64),
}

impl LockCounters {
    fn minus(self, before: Self) -> Self {
        let d = |a: (i64, f64), b: (i64, f64)| (a.0 - b.0, a.1 - b.1);
        Self {
            transactionid: d(self.transactionid, before.transactionid),
            tuple: d(self.tuple, before.tuple),
            all: d(self.all, before.all),
        }
    }
}

/// `pg_get_wal_stats` summed over a scenario's WAL range.
#[derive(Clone, Copy, Debug, Default, PartialEq)]
struct WalStats {
    records: i64,
    record_bytes: i64,
    fpi_bytes: i64,
    combined_bytes: i64,
}

/// How the counters were made visible before they were read.
#[derive(Clone, Copy, Debug, PartialEq)]
enum Settle {
    /// An idle wait of this long.
    Idle(Duration),
    /// The measuring connection flushed its statistics, then this pause.
    Connection(Duration),
}

/// One scenario's server statistics, as [`ServerStats::end`] reports them.
#[derive(Debug, PartialEq)]
struct ServerDelta {
    operations: usize,
    wal_bytes: i64,
    wal: Result<WalStats, String>,
    settle: Settle,
    settle_wal_bytes: i64,
    counters: Counters,
    lock: Result<Option<LockCounters>, String>,
    outside_activity: bool,
}

/// `value` as a JSON number with at most three decimals, `null` when not
/// finite.
fn json_f64(value: f64) -> String {
    if value.is_finite() {
        let text = format!("{value:.3}");
        let text = text.trim_end_matches('0').trim_end_matches('.');
        if text.is_empty() || text == "-" || text == "-0" {
            "0".to_string()
        } else {
            text.to_string()
        }
    } else {
        "null".to_string()
    }
}

impl ServerDelta {
    /// The text of the record's `server` object.
    fn to_json(&self) -> String {
        let per = |value: i64, count: i64| json_f64(value as f64 / count as f64);
        let operations = i64::try_from(self.operations.max(1)).unwrap_or(i64::MAX);
        let (wal, wal_error) = match &self.wal {
            Ok(w) => (
                format!(
                    "{{\"records\":{},\"record_bytes\":{},\"fpi_bytes\":{},\"combined_bytes\":{}}}",
                    w.records, w.record_bytes, w.fpi_bytes, w.combined_bytes
                ),
                "null".to_string(),
            ),
            Err(e) => ("null".to_string(), json_string(e)),
        };
        let fpi = self.wal.as_ref().ok().map(|w| w.fpi_bytes);
        let fpi_share = self
            .wal
            .as_ref()
            .ok()
            .filter(|w| w.combined_bytes > 0)
            .map_or_else(
                || "null".to_string(),
                |w| json_f64(w.fpi_bytes as f64 / w.combined_bytes as f64),
            );
        let appended = self.counters.appended;
        let (per_event, per_event_reason) = if appended > 0 {
            (
                format!(
                    "{{\"wal_bytes\":{},\"fpi_bytes\":{}}}",
                    per(self.wal_bytes, appended),
                    fpi.map_or_else(|| "null".to_string(), |f| per(f, appended))
                ),
                "null".to_string(),
            )
        } else {
            ("null".to_string(), json_string("no events appended"))
        };
        let per_operation = format!(
            "{{\"wal_bytes\":{},\"fpi_bytes\":{},\"heap_fetches\":{}}}",
            per(self.wal_bytes, operations),
            fpi.map_or_else(|| "null".to_string(), |f| per(f, operations)),
            per(self.counters.heap_fetches, operations),
        );
        let (lock, lock_reason) = match &self.lock {
            Ok(Some(l)) => {
                let pair = |(waits, ms): (i64, f64)| {
                    format!("{{\"waits\":{waits},\"wait_time_ms\":{}}}", json_f64(ms))
                };
                (
                    format!(
                        "{{\"transactionid\":{},\"tuple\":{},\"all\":{}}}",
                        pair(l.transactionid),
                        pair(l.tuple),
                        pair(l.all)
                    ),
                    "null".to_string(),
                )
            }
            Ok(None) => ("null".to_string(), json_string("not read: no lock pass")),
            Err(e) => ("null".to_string(), json_string(e)),
        };
        let (settle, settle_ms) = match self.settle {
            Settle::Idle(d) => ("idle", d.as_millis()),
            Settle::Connection(d) => ("connection", d.as_millis()),
        };
        format!(
            "{{\"wal_bytes\":{},\"wal\":{wal},\"wal_error\":{wal_error},\"fpi_share\":{fpi_share},\
             \"settle\":{},\"settle_ms\":{settle_ms},\"settle_wal_bytes\":{},\
             \"appended_events\":{appended},\"per_event\":{per_event},\
             \"per_event_reason\":{per_event_reason},\"operations\":{},\
             \"per_operation\":{per_operation},\"heap_fetches\":{},\"index_scans\":{},\
             \"vacuums\":{},\"outside_activity\":{},\"lock\":{lock},\"lock_reason\":{lock_reason}}}",
            self.wal_bytes,
            json_string(settle),
            self.settle_wal_bytes,
            self.operations,
            self.counters.heap_fetches,
            self.counters.index_scans,
            self.counters.vacuums,
            self.outside_activity,
        )
    }
}

impl ServerStats {
    /// A collector on `pool`, the benchmark's own database, when
    /// `SKILJ_BENCH_SERVER_STATS=1`; [`None`] otherwise, and then the
    /// benchmark neither reads statistics nor waits for them. Creates
    /// `pg_walinspect` in the database if it can.
    pub async fn from_env(pool: &sqlx::PgPool) -> Option<Self> {
        if !env_flag("SKILJ_BENCH_SERVER_STATS") {
            return None;
        }
        let settle = match std::env::var("SKILJ_BENCH_STATS_SETTLE_MS") {
            Ok(value) => Duration::from_millis(
                value
                    .parse()
                    .unwrap_or_else(|_| panic!("SKILJ_BENCH_STATS_SETTLE_MS={value:?}")),
            ),
            Err(_) => Duration::from_secs(11),
        };
        Some(Self::connect(pool, settle, env_flag("SKILJ_BENCH_LOCK_PASS")).await)
    }

    /// A collector on `pool` that settles for `settle` and reads
    /// `pg_stat_lock` when `lock_pass`: [`ServerStats::from_env`] without
    /// the environment, which the tests use.
    async fn connect(pool: &sqlx::PgPool, settle: Duration, lock_pass: bool) -> Self {
        let walinspect = sqlx::query("CREATE EXTENSION IF NOT EXISTS pg_walinspect")
            .execute(pool)
            .await
            .map(|_| ())
            .map_err(|e| format!("pg_walinspect unavailable: {e}"));
        let lock = if !lock_pass {
            LockSource::NotRead
        } else {
            let (exists, version): (bool, String) = sqlx::query_as(
                "SELECT to_regclass('pg_catalog.pg_stat_lock') IS NOT NULL, \
                 current_setting('server_version')",
            )
            .fetch_one(pool)
            .await
            .expect("checking for pg_stat_lock");
            if exists {
                LockSource::View
            } else {
                LockSource::Missing(format!("not measured: no pg_stat_lock on {version}"))
            }
        };
        Self {
            pool: pool.clone(),
            walinspect,
            lock,
            settle,
        }
    }

    /// Waits the idle settle, so what came before (warm-up, setup) is
    /// flushed into the statistics views before the next
    /// [`ServerStats::begin`].
    pub async fn settle(&self) {
        tokio::time::sleep(self.settle).await;
    }

    /// Where a scenario starts. Call it after a settle, right before the
    /// measured work. `schemas` are the bounded contexts' schema names
    /// (`bc_<name>`, unquoted) the scenario works in.
    pub async fn begin(&self, schemas: Vec<String>) -> Snapshot {
        let lsn: String = sqlx::query_scalar("SELECT pg_current_wal_lsn()::text")
            .fetch_one(&self.pool)
            .await
            .expect("reading the WAL position");
        let counters = self.counters(&schemas).await;
        let outside = self.outside_activity().await;
        Snapshot {
            schemas,
            lsn,
            counters,
            outside,
        }
    }

    /// The `server` object of a scenario that started at `begin` and has
    /// just ended, `operations` long: reads the WAL position at once,
    /// waits the idle settle, then reads the counters.
    pub async fn end(&self, begin: Snapshot, operations: usize) -> String {
        self.finish(begin, operations, None).await
    }

    /// [`ServerStats::end`] for a scenario that ran its measured work on
    /// the one connection of `measuring`: instead of the idle settle, that
    /// connection flushes its statistics (`pg_stat_force_next_flush`) and
    /// the counters are read 1.5 s later.
    pub async fn end_flushing(
        &self,
        begin: Snapshot,
        operations: usize,
        measuring: &sqlx::PgPool,
    ) -> String {
        self.finish(begin, operations, Some(measuring)).await
    }

    async fn finish(
        &self,
        begin: Snapshot,
        operations: usize,
        measuring: Option<&sqlx::PgPool>,
    ) -> String {
        self.delta(begin, operations, measuring).await.to_json()
    }

    /// What [`ServerStats::finish`] reports, before it becomes JSON.
    async fn delta(
        &self,
        begin: Snapshot,
        operations: usize,
        measuring: Option<&sqlx::PgPool>,
    ) -> ServerDelta {
        let end_lsn: String = sqlx::query_scalar("SELECT pg_current_wal_flush_lsn()::text")
            .fetch_one(&self.pool)
            .await
            .expect("reading the WAL flush position");
        let mut outside = begin.outside || self.outside_activity().await;
        let settle = match measuring {
            None => {
                self.settle().await;
                Settle::Idle(self.settle)
            }
            Some(measuring) => {
                for statement in ["SELECT pg_stat_force_next_flush()", "SELECT 1"] {
                    sqlx::query(statement)
                        .execute(measuring)
                        .await
                        .expect("flushing the measuring connection's statistics");
                }
                let pause = Duration::from_millis(1500);
                tokio::time::sleep(pause).await;
                Settle::Connection(pause)
            }
        };
        let settled_lsn: String = sqlx::query_scalar("SELECT pg_current_wal_lsn()::text")
            .fetch_one(&self.pool)
            .await
            .expect("reading the WAL position");
        let after = self.counters(&begin.schemas).await;
        outside |= self.outside_activity().await;
        let wal_bytes = self.lsn_diff(&end_lsn, &begin.lsn).await;
        let settle_wal_bytes = self.lsn_diff(&settled_lsn, &end_lsn).await;
        let wal = match &self.walinspect {
            Err(e) => Err(e.clone()),
            Ok(()) if wal_bytes <= 0 => Ok(WalStats::default()),
            Ok(()) => sqlx::query_as::<_, (i64, i64, i64, i64)>(
                "SELECT coalesce(sum(count), 0)::int8, coalesce(sum(record_size), 0)::int8, \
                 coalesce(sum(fpi_size), 0)::int8, coalesce(sum(combined_size), 0)::int8 \
                 FROM pg_get_wal_stats($1::pg_lsn, $2::pg_lsn)",
            )
            .bind(&begin.lsn)
            .bind(&end_lsn)
            .fetch_one(&self.pool)
            .await
            .map(
                |(records, record_bytes, fpi_bytes, combined_bytes)| WalStats {
                    records,
                    record_bytes,
                    fpi_bytes,
                    combined_bytes,
                },
            )
            .map_err(|e| format!("pg_get_wal_stats: {e}")),
        };
        let lock = match &self.lock {
            LockSource::NotRead => Ok(None),
            LockSource::Missing(reason) => Err(reason.clone()),
            LockSource::View => match (after.lock, begin.counters.lock) {
                (Some(a), Some(b)) => Ok(Some(a.minus(b))),
                _ => Err("pg_stat_lock could not be read".to_string()),
            },
        };
        let b = begin.counters;
        ServerDelta {
            operations,
            wal_bytes,
            wal,
            settle,
            settle_wal_bytes,
            counters: Counters {
                heap_fetches: after.heap_fetches - b.heap_fetches,
                index_scans: after.index_scans - b.index_scans,
                appended: after.appended - b.appended,
                vacuums: after.vacuums - b.vacuums,
                lock: None,
            },
            lock,
            outside_activity: outside,
        }
    }

    async fn lsn_diff(&self, to: &str, from: &str) -> i64 {
        sqlx::query_scalar("SELECT pg_wal_lsn_diff($1::pg_lsn, $2::pg_lsn)::int8")
            .bind(to)
            .bind(from)
            .fetch_one(&self.pool)
            .await
            .expect("measuring a WAL range")
    }

    async fn counters(&self, schemas: &[String]) -> Counters {
        let (heap_fetches, index_scans): (i64, i64) = sqlx::query_as(
            "SELECT coalesce(sum(idx_tup_fetch), 0)::int8, coalesce(sum(idx_scan), 0)::int8 \
             FROM pg_stat_all_indexes \
             WHERE indexrelname = 'event_tag_refs_lookup' AND schemaname = ANY($1)",
        )
        .bind(schemas)
        .fetch_one(&self.pool)
        .await
        .expect("reading index statistics");
        let (appended, vacuums): (i64, i64) = sqlx::query_as(
            "SELECT coalesce(sum(n_tup_ins) FILTER (WHERE relname = 'events'), 0)::int8, \
             coalesce(sum(vacuum_count + autovacuum_count) \
                FILTER (WHERE relname = 'event_tag_refs'), 0)::int8 \
             FROM pg_stat_all_tables WHERE schemaname = ANY($1)",
        )
        .bind(schemas)
        .fetch_one(&self.pool)
        .await
        .expect("reading table statistics");
        let lock = match self.lock {
            LockSource::View => {
                let row: (i64, f64, i64, f64, i64, f64) = sqlx::query_as(
                    "SELECT \
                     coalesce(sum(waits) FILTER (WHERE locktype = 'transactionid'), 0)::int8, \
                     coalesce(sum(wait_time) FILTER (WHERE locktype = 'transactionid'), 0)::float8, \
                     coalesce(sum(waits) FILTER (WHERE locktype = 'tuple'), 0)::int8, \
                     coalesce(sum(wait_time) FILTER (WHERE locktype = 'tuple'), 0)::float8, \
                     coalesce(sum(waits), 0)::int8, coalesce(sum(wait_time), 0)::float8 \
                     FROM pg_stat_lock",
                )
                .fetch_one(&self.pool)
                .await
                .expect("reading pg_stat_lock");
                Some(LockCounters {
                    transactionid: (row.0, row.1),
                    tuple: (row.2, row.3),
                    all: (row.4, row.5),
                })
            }
            _ => None,
        };
        Counters {
            heap_fetches,
            index_scans,
            appended,
            vacuums,
            lock,
        }
    }

    /// Whether a client backend of another database is connected that is
    /// not the benchmark's own ([`APPLICATION_NAME`]). `IS DISTINCT FROM`
    /// counts a backend whose database or name this role may not see
    /// (`NULL`) as someone else's. A URL that sets its own
    /// `application_name` overrides `PGAPPNAME`, and then the benchmark's
    /// own admin connection counts too.
    async fn outside_activity(&self) -> bool {
        sqlx::query_scalar(
            "SELECT count(*) > 0 FROM pg_stat_activity \
             WHERE backend_type = 'client backend' \
             AND datname IS DISTINCT FROM current_database() \
             AND application_name IS DISTINCT FROM $1",
        )
        .bind(APPLICATION_NAME)
        .fetch_one(&self.pool)
        .await
        .expect("reading pg_stat_activity")
    }
}

/// The benchmark process's own peak resident memory so far (`VmHWM`), in
/// KiB - not the database's, which runs in its own process. [`None`]
/// where `/proc/self/status` doesn't exist (anything but Linux).
pub fn peak_rss_kb() -> Option<u64> {
    let status = std::fs::read_to_string("/proc/self/status").ok()?;
    status
        .lines()
        .find_map(|line| line.strip_prefix("VmHWM:"))?
        .trim()
        .strip_suffix("kB")?
        .trim()
        .parse()
        .ok()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn records_scenarios_and_completion_as_json_lines() {
        let path = std::env::temp_dir().join(format!("skilj-bench-{}.jsonl", std::process::id()));
        let _ = std::fs::remove_file(&path);
        let recorder = Recorder {
            benchmark: "example",
            version: 3,
            file: Some(Mutex::new(
                std::fs::OpenOptions::new()
                    .create(true)
                    .append(true)
                    .open(&path)
                    .unwrap(),
            )),
            scenarios: AtomicUsize::new(0),
        };
        recorder.scenario(Scenario {
            name: "one/1w".to_string(),
            round: 1,
            unit: "command",
            operations: 2,
            expected_operations: 2,
            elapsed: Duration::from_millis(3),
            samples: &[Duration::from_micros(1500), Duration::from_micros(1400)],
            settings: r#"{"workers":1}"#.to_string(),
            extra: vec![("server", r#"{"wal_bytes":1}"#.to_string())],
        });
        recorder.complete(r#"{"postgres":{}}"#.to_string());
        let text = std::fs::read_to_string(&path).unwrap();
        std::fs::remove_file(&path).unwrap();
        let lines: Vec<&str> = text.lines().collect();
        assert_eq!(lines.len(), 2);
        assert!(
            lines[0].starts_with(
                r#"{"format":1,"kind":"scenario","benchmark":"example","benchmark_version":3,"scenario":"one/1w","round":1,"unit":"command","operations":2,"expected_operations":2,"elapsed_us":3000,"samples_us":[1500,1400],"settings":{"workers":1},"slowdown_us":null,"peak_rss_kb":"#
            ),
            "{}",
            lines[0]
        );
        assert!(
            lines[0].ends_with(r#","server":{"wal_bytes":1}}"#),
            "{}",
            lines[0]
        );
        assert!(
            lines[1].starts_with(
                r#"{"format":1,"kind":"complete","benchmark":"example","benchmark_version":3,"scenarios":1,"environment":{"postgres":{}},"peak_rss_kb":"#
            ),
            "{}",
            lines[1]
        );
    }

    fn delta() -> ServerDelta {
        ServerDelta {
            operations: 100,
            wal_bytes: 200_000,
            wal: Ok(WalStats {
                records: 1000,
                record_bytes: 120_000,
                fpi_bytes: 60_000,
                combined_bytes: 180_000,
            }),
            settle: Settle::Idle(Duration::from_secs(11)),
            settle_wal_bytes: 512,
            counters: Counters {
                heap_fetches: 50,
                index_scans: 10,
                appended: 400,
                vacuums: 0,
                lock: None,
            },
            lock: Ok(None),
            outside_activity: false,
        }
    }

    #[test]
    fn server_stats_per_event_and_per_operation() {
        assert_eq!(
            delta().to_json(),
            r#"{"wal_bytes":200000,"wal":{"records":1000,"record_bytes":120000,"fpi_bytes":60000,"combined_bytes":180000},"wal_error":null,"fpi_share":0.333,"settle":"idle","settle_ms":11000,"settle_wal_bytes":512,"appended_events":400,"per_event":{"wal_bytes":500,"fpi_bytes":150},"per_event_reason":null,"operations":100,"per_operation":{"wal_bytes":2000,"fpi_bytes":600,"heap_fetches":0.5},"heap_fetches":50,"index_scans":10,"vacuums":0,"outside_activity":false,"lock":null,"lock_reason":"not read: no lock pass"}"#
        );
    }

    #[test]
    fn server_stats_null_cases_say_why() {
        let mut d = delta();
        d.counters.appended = 0;
        d.wal = Err("pg_walinspect unavailable: permission denied".to_string());
        d.lock = Err("not measured: no pg_stat_lock on 18.6".to_string());
        d.settle = Settle::Connection(Duration::from_millis(1500));
        d.outside_activity = true;
        let json = d.to_json();
        for part in [
            r#""wal":null,"wal_error":"pg_walinspect unavailable: permission denied","fpi_share":null"#,
            r#""settle":"connection","settle_ms":1500"#,
            r#""per_event":null,"per_event_reason":"no events appended""#,
            r#""per_operation":{"wal_bytes":2000,"fpi_bytes":null,"heap_fetches":0.5}"#,
            r#""outside_activity":true"#,
            r#""lock":null,"lock_reason":"not measured: no pg_stat_lock on 18.6""#,
        ] {
            assert!(json.contains(part), "{part} not in {json}");
        }
    }

    #[test]
    fn server_stats_lock_deltas() {
        let before = LockCounters {
            transactionid: (2, 10.0),
            tuple: (1, 1.0),
            all: (4, 12.0),
        };
        let after = LockCounters {
            transactionid: (7, 25.5),
            tuple: (1, 1.0),
            all: (9, 27.5),
        };
        let mut d = delta();
        d.lock = Ok(Some(after.minus(before)));
        assert!(d.to_json().ends_with(
            r#""lock":{"transactionid":{"waits":5,"wait_time_ms":15.5},"tuple":{"waits":0,"wait_time_ms":0},"all":{"waits":5,"wait_time_ms":15.5}},"lock_reason":null}"#
        ));
    }

    #[test]
    fn formats_json_floats() {
        assert_eq!(json_f64(2.0), "2");
        assert_eq!(json_f64(0.3333), "0.333");
        assert_eq!(json_f64(-0.0001), "0");
        assert_eq!(json_f64(f64::NAN), "null");
    }

    #[test]
    fn escapes_json_strings() {
        assert_eq!(json_string(r#"a"b\c"#), r#""a\"b\\c""#);
        assert_eq!(json_string("tab\there"), r#""tab\u0009here""#);
        assert_eq!(json_string("16.15 (Ubuntu)"), r#""16.15 (Ubuntu)""#);
    }

    /// Runs `statement` on `pool`.
    async fn run(pool: &sqlx::PgPool, statement: &'static str) {
        sqlx::query(statement)
            .execute(pool)
            .await
            .unwrap_or_else(|e| panic!("{statement}: {e}"));
    }

    /// The statistics SQL itself, against a real server: the WAL range,
    /// `pg_walinspect`, the per-schema counters, `pg_stat_activity` and
    /// `pg_stat_lock`, which no other test runs (the benchmarks that use
    /// it are `#[ignore]`d). Skips, with the `skipping:` line CI fails
    /// on, only when there is no server (docs/architecture.md §166).
    #[tokio::test]
    async fn server_stats_read_a_real_server() {
        let Some(url) = crate::database_url("skilj_test_support_bench").await else {
            return;
        };
        let admin = sqlx::postgres::PgPoolOptions::new()
            .max_connections(2)
            .connect(&url)
            .await
            .unwrap();
        // The measured work runs on one connection, as `end_flushing`
        // expects, so flushing that connection makes its counts visible.
        let measuring = sqlx::postgres::PgPoolOptions::new()
            .max_connections(1)
            .connect(&url)
            .await
            .unwrap();
        run(&admin, "DROP SCHEMA IF EXISTS bc_stats_test CASCADE").await;
        run(&admin, "CREATE SCHEMA bc_stats_test").await;
        run(
            &admin,
            "CREATE TABLE bc_stats_test.events (id int8 PRIMARY KEY, payload text NOT NULL)",
        )
        .await;
        run(
            &admin,
            "CREATE TABLE bc_stats_test.event_tag_refs \
             (tag text NOT NULL, event_id int8 NOT NULL, note text)",
        )
        .await;
        run(
            &admin,
            "CREATE INDEX event_tag_refs_lookup ON bc_stats_test.event_tag_refs (tag, event_id)",
        )
        .await;
        let server_version: i32 =
            sqlx::query_scalar("SELECT current_setting('server_version_num')::int4")
                .fetch_one(&admin)
                .await
                .unwrap();
        let schemas = vec!["bc_stats_test".to_string()];

        // A scenario that appends 50 events and reads them back through
        // the index's heap, with the lock pass on.
        let stats = ServerStats::connect(&admin, Duration::from_millis(200), true).await;
        let begin = stats.begin(schemas.clone()).await;
        run(
            &measuring,
            "INSERT INTO bc_stats_test.events \
             SELECT i, repeat('x', 200) FROM generate_series(1, 50) i",
        )
        .await;
        run(
            &measuring,
            "INSERT INTO bc_stats_test.event_tag_refs \
             SELECT 'account', i, 'n' FROM generate_series(1, 50) i",
        )
        .await;
        // `note` is not in the index, so the read fetches from the heap.
        for statement in [
            "SET enable_seqscan = off",
            "SET enable_bitmapscan = off",
            "SET enable_indexonlyscan = off",
        ] {
            run(&measuring, statement).await;
        }
        let notes: Vec<String> = sqlx::query_scalar(
            "SELECT note FROM bc_stats_test.event_tag_refs WHERE tag = 'account' AND event_id <= 10",
        )
        .fetch_all(&measuring)
        .await
        .unwrap();
        assert_eq!(notes.len(), 10);
        let delta = stats.delta(begin, 50, Some(&measuring)).await;

        assert!(delta.wal_bytes > 0, "{delta:?}");
        assert_eq!(delta.counters.appended, 50, "{delta:?}");
        assert!(delta.counters.index_scans >= 1, "{delta:?}");
        assert!(delta.counters.heap_fetches >= 10, "{delta:?}");
        assert_eq!(delta.counters.vacuums, 0, "{delta:?}");
        assert_eq!(
            delta.settle,
            Settle::Connection(Duration::from_millis(1500))
        );
        match (&stats.walinspect, &delta.wal) {
            (Ok(()), Ok(wal)) => {
                assert!(wal.records > 0 && wal.combined_bytes > 0, "{delta:?}");
            }
            // Not a superuser: the reason is recorded instead.
            (Err(_), Err(reason)) => assert!(reason.contains("pg_walinspect"), "{reason}"),
            _ => panic!("pg_get_wal_stats failed on a server with pg_walinspect: {delta:?}"),
        }
        let json = delta.to_json();
        assert!(json.starts_with(&format!("{{\"wal_bytes\":{},", delta.wal_bytes)));
        assert!(json.contains("\"appended_events\":50,\"per_event\":{\"wal_bytes\":"));
        assert!(json.contains("\"per_event_reason\":null,\"operations\":50,"));
        assert!(json.contains("\"settle\":\"connection\",\"settle_ms\":1500,"));
        // `pg_stat_lock` exists from PostgreSQL 19; before it the lock
        // figures are null with the reason.
        if server_version >= 190_000 {
            assert!(matches!(delta.lock, Ok(Some(_))), "{delta:?}");
            assert!(json.contains("\"lock\":{\"transactionid\":{\"waits\":"));
            assert!(json.ends_with("\"lock_reason\":null}"), "{json}");
        } else {
            assert!(
                matches!(&delta.lock, Err(reason) if reason.starts_with("not measured: no pg_stat_lock on ")),
                "{delta:?}"
            );
            assert!(
                json.contains("\"lock\":null,\"lock_reason\":\"not measured: no pg_stat_lock on ")
            );
        }

        // A scenario that appends nothing, with the idle settle and no
        // lock pass.
        let stats = ServerStats::connect(&admin, Duration::from_millis(200), false).await;
        let begin = stats.begin(schemas).await;
        let count: i64 = sqlx::query_scalar("SELECT count(*) FROM bc_stats_test.events")
            .fetch_one(&measuring)
            .await
            .unwrap();
        assert_eq!(count, 50);
        let delta = stats.delta(begin, 1, None).await;
        assert_eq!(delta.counters.appended, 0, "{delta:?}");
        assert_eq!(delta.lock, Ok(None));
        assert_eq!(delta.settle, Settle::Idle(Duration::from_millis(200)));
        let json = delta.to_json();
        assert!(json.contains("\"per_event\":null,\"per_event_reason\":\"no events appended\","));
        assert!(json.contains("\"per_operation\":{\"wal_bytes\":"));
        assert!(json.ends_with("\"lock\":null,\"lock_reason\":\"not read: no lock pass\"}"));
        assert!(json.contains("\"outside_activity\":"));
    }

    #[test]
    #[cfg(target_os = "linux")]
    fn reads_this_process_peak_memory() {
        assert!(peak_rss_kb().unwrap() > 0);
    }
}
