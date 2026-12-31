//! Async projection catch-up benchmark for issue #52 and #277 - not a
//! test, so `#[ignore]`d. Run with:
//!
//! ```sh
//! cargo test --release -p skilj-core --test projection_catch_up_throughput -- --ignored --nocapture
//! ```
//!
//! (`DATABASE_URL` to run against a server of your own, otherwise the
//! embedded one.) Each scenario commits `SKILJ_BENCH_EVENTS` (default
//! 5000) events into a fresh bounded context first, then registers its
//! async projections and times `db::catch_up_bounded_context` - called
//! back to back, as the background task would with no idle wait - until
//! every projection has caught up. The scenarios:
//!
//! - **total**: one key for the whole bounded context, so every event
//!   folds into the same row;
//! - **per-account**: keyed by the event's account, `ACCOUNTS` of them;
//! - **both**: the two above, plus a copy of each - four projections
//!   walked by the same tick;
//! - **partitioned**: per-account, with `PARTITION_COUNT` 4, single pool;
//! - **partitioned-2i**: `Partitioned` driven concurrently across 2 pools;
//! - **partitioned-4i**: `Partitioned` driven concurrently across 4 pools.
//!
//! See docs/architecture.md §182, §197, and §286 for the numbers.
//!
//! `SKILJ_BENCH_SCENARIOS` selects a comma-separated subset of
//! `total,per-account,both,partitioned,partitioned-2i,partitioned-4i`
//! (all six when unset). `SKILJ_BENCH_EVENTS` overrides the event count
//! (default 5000; must be a positive multiple of `ACCOUNTS`).
//! `SKILJ_BENCH_REQUIRE_DURABLE=1` refuses skipped database setup and
//! requires `fsync`, `synchronous_commit`, and `full_page_writes` to be
//! `on`.
//!
//! `SKILJ_BENCH_RECORD`, `SKILJ_BENCH_ROUNDS` and
//! `SKILJ_BENCH_SLOWDOWN_US` are `skilj_test_support::bench`'s; the
//! slowdown is added to every event a projection folds
//! (docs/performance.md, "Comparing two commits"). So is
//! `SKILJ_BENCH_SERVER_STATS`: the server's statistics per scenario, with
//! an idle settle after each scenario's seed and setup, before its
//! catch-up is timed, and after the catch-up ("Comparing two Postgres
//! servers").
#![expect(
    clippy::unwrap_used,
    reason = "integration test helpers; allow-unwrap-in-tests skips only #[test] fns and #[cfg(test)] modules"
)]

use jiff::Timestamp;
use skilj_core::bootstrap::ContextCreator;
use skilj_core::db::{self, Pool};
use skilj_core::event_store::{
    BoundedContext, BoundedContextStatus, Event, EventOrigin, EventType,
};
use skilj_core::plugin::ProjectionDispatcher;
use skilj_core::projections::Projection;
use skilj_core::shared::{generate_token_id, Metadata};
use skilj_test_support::bench;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

/// Default events per scenario unless `SKILJ_BENCH_EVENTS` overrides it.
const DEFAULT_EVENTS: i64 = 5000;
/// Distinct accounts the per-account projections are keyed by.
const ACCOUNTS: i64 = 500;
/// Partition count used by `Partitioned`.
const PARTITION_COUNT: u32 = 4;
/// Maximum wall-clock wait for a multi-instance partitioned catch-up run.
const MULTI_INSTANCE_TIMEOUT: Duration = Duration::from_secs(120);
/// Raised when what a scenario measures changes, so
/// `scripts/bench/compare.mjs` stops comparing it with an older commit's.
const BENCH_VERSION: u32 = 1;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum ScenarioKind {
    Total,
    PerAccount,
    Both,
    Partitioned,
    Partitioned2i,
    Partitioned4i,
}

impl ScenarioKind {
    const ALL: [Self; 6] = [
        Self::Total,
        Self::PerAccount,
        Self::Both,
        Self::Partitioned,
        Self::Partitioned2i,
        Self::Partitioned4i,
    ];

    fn name(self) -> &'static str {
        match self {
            Self::Total => "total",
            Self::PerAccount => "per-account",
            Self::Both => "both",
            Self::Partitioned => "partitioned",
            Self::Partitioned2i => "partitioned-2i",
            Self::Partitioned4i => "partitioned-4i",
        }
    }

    fn instances(self) -> usize {
        match self {
            Self::Partitioned2i => 2,
            Self::Partitioned4i => 4,
            _ => 1,
        }
    }

    fn projections(self) -> &'static [&'static str] {
        match self {
            Self::Total => &["Total"],
            Self::PerAccount => &["PerAccount"],
            Self::Both => &["Total", "TotalCopy", "PerAccount", "PerAccountCopy"],
            Self::Partitioned | Self::Partitioned2i | Self::Partitioned4i => &["Partitioned"],
        }
    }
}

fn parse_scenarios_env() -> Vec<ScenarioKind> {
    let raw = match std::env::var("SKILJ_BENCH_SCENARIOS") {
        Ok(value) => value,
        Err(std::env::VarError::NotPresent) => return ScenarioKind::ALL.to_vec(),
        Err(err) => panic!("SKILJ_BENCH_SCENARIOS: {err}"),
    };
    let mut requested = Vec::new();
    for token in raw.split(',') {
        let kind = match token {
            "total" => ScenarioKind::Total,
            "per-account" => ScenarioKind::PerAccount,
            "both" => ScenarioKind::Both,
            "partitioned" => ScenarioKind::Partitioned,
            "partitioned-2i" => ScenarioKind::Partitioned2i,
            "partitioned-4i" => ScenarioKind::Partitioned4i,
            other => panic!("invalid SKILJ_BENCH_SCENARIOS entry {other:?} in {raw:?}"),
        };
        if !requested.contains(&kind) {
            requested.push(kind);
        }
    }
    assert!(
        !requested.is_empty(),
        "SKILJ_BENCH_SCENARIOS must select at least one scenario"
    );
    ScenarioKind::ALL
        .into_iter()
        .filter(|kind| requested.contains(kind))
        .collect()
}

fn parse_events_env() -> i64 {
    let events = match std::env::var("SKILJ_BENCH_EVENTS") {
        Ok(raw) => raw
            .parse::<i64>()
            .unwrap_or_else(|err| panic!("SKILJ_BENCH_EVENTS={raw:?}: {err}")),
        Err(std::env::VarError::NotPresent) => DEFAULT_EVENTS,
        Err(err) => panic!("SKILJ_BENCH_EVENTS: {err}"),
    };
    assert!(
        events >= ACCOUNTS && events % ACCOUNTS == 0,
        "SKILJ_BENCH_EVENTS ({events}) must be a positive multiple of {ACCOUNTS}"
    );
    events
}

fn fnv1a_partition(key: &str, partition_count: u32) -> u32 {
    const FNV_OFFSET_BASIS: u64 = 0xcbf29ce484222325;
    const FNV_PRIME: u64 = 0x100000001b3;
    let mut hash = FNV_OFFSET_BASIS;
    for byte in key.as_bytes() {
        hash ^= u64::from(*byte);
        hash = hash.wrapping_mul(FNV_PRIME);
    }
    (hash % u64::from(partition_count)) as u32
}

fn new_account_counters() -> Box<[AtomicUsize; ACCOUNTS as usize]> {
    Box::new(std::array::from_fn(|_| AtomicUsize::new(0)))
}

struct BenchDispatcher {
    total_folds: AtomicUsize,
    total_copy_folds: AtomicUsize,
    per_account_folds: Box<[AtomicUsize; ACCOUNTS as usize]>,
    per_account_copy_folds: Box<[AtomicUsize; ACCOUNTS as usize]>,
    partitioned_folds: Box<[AtomicUsize; ACCOUNTS as usize]>,
}

impl BenchDispatcher {
    fn new() -> Self {
        Self {
            total_folds: AtomicUsize::new(0),
            total_copy_folds: AtomicUsize::new(0),
            per_account_folds: new_account_counters(),
            per_account_copy_folds: new_account_counters(),
            partitioned_folds: new_account_counters(),
        }
    }

    fn account_index(key: &str) -> usize {
        let index: usize = key
            .strip_prefix('a')
            .and_then(|rest| rest.parse().ok())
            .unwrap_or_else(|| panic!("unexpected account projection key {key:?}"));
        assert!(
            index < ACCOUNTS as usize,
            "account projection key {key:?} out of bounds"
        );
        index
    }

    fn total_count(&self, projection_name: &str) -> usize {
        match projection_name {
            "Total" => self.total_folds.load(Ordering::Acquire),
            "TotalCopy" => self.total_copy_folds.load(Ordering::Acquire),
            other => panic!("unexpected total projection {other:?}"),
        }
    }

    fn account_count(&self, projection_name: &str, index: usize) -> usize {
        match projection_name {
            "PerAccount" => self.per_account_folds[index].load(Ordering::Acquire),
            "PerAccountCopy" => self.per_account_copy_folds[index].load(Ordering::Acquire),
            "Partitioned" => self.partitioned_folds[index].load(Ordering::Acquire),
            other => panic!("unexpected account projection {other:?}"),
        }
    }
}

impl ProjectionDispatcher for BenchDispatcher {
    fn keys(&self, _bc: &str, projection_name: &str, event: &Event) -> Option<Vec<String>> {
        match projection_name {
            "Total" | "TotalCopy" => Some(vec![String::new()]),
            "PerAccount" | "PerAccountCopy" | "Partitioned" => {
                let payload: serde_json::Value = serde_json::from_str(&event.payload).ok()?;
                Some(vec![payload["account"].as_str()?.to_string()])
            }
            _ => None,
        }
    }

    fn project(
        &self,
        _bc: &str,
        projection_name: &str,
        state_json: &str,
        event: &Event,
        key: &str,
    ) -> Option<skilj_core::error::Result<String>> {
        self.default_state(_bc, projection_name)?;
        // `SKILJ_BENCH_SLOWDOWN_US`: a known delay a comparison must show.
        bench::slowdown_blocking();
        match projection_name {
            "Total" => {
                assert_eq!(key, "", "Total projection key must be empty");
                self.total_folds.fetch_add(1, Ordering::Relaxed);
            }
            "TotalCopy" => {
                assert_eq!(key, "", "TotalCopy projection key must be empty");
                self.total_copy_folds.fetch_add(1, Ordering::Relaxed);
            }
            "PerAccount" => {
                self.per_account_folds[Self::account_index(key)].fetch_add(1, Ordering::Relaxed);
            }
            "PerAccountCopy" => {
                self.per_account_copy_folds[Self::account_index(key)]
                    .fetch_add(1, Ordering::Relaxed);
            }
            "Partitioned" => {
                self.partitioned_folds[Self::account_index(key)].fetch_add(1, Ordering::Relaxed);
            }
            _ => return None,
        }
        let current: i64 = state_json.parse().unwrap_or(0);
        let payload: serde_json::Value =
            serde_json::from_str(&event.payload).expect("bench payload is JSON");
        let amount = payload["amount"].as_i64().unwrap_or(0);
        Some(Ok((current + amount).to_string()))
    }

    fn default_state(&self, _bc: &str, projection_name: &str) -> Option<String> {
        matches!(
            projection_name,
            "Total" | "TotalCopy" | "PerAccount" | "PerAccountCopy" | "Partitioned"
        )
        .then(|| "0".to_string())
    }

    fn partition_count(&self, _bc: &str, projection_name: &str) -> Option<u32> {
        (projection_name == "Partitioned").then_some(PARTITION_COUNT)
    }

    fn owner_tag_key(&self, bc: &str, projection_name: &str) -> Option<Option<&'static str>> {
        self.default_state(bc, projection_name).map(|_| None)
    }

    fn requires_capability(&self, bc: &str, projection_name: &str) -> Option<Option<&'static str>> {
        self.default_state(bc, projection_name).map(|_| None)
    }
}

fn runtime() -> &'static tokio::runtime::Runtime {
    static RUNTIME: std::sync::OnceLock<tokio::runtime::Runtime> = std::sync::OnceLock::new();
    RUNTIME.get_or_init(|| tokio::runtime::Runtime::new().expect("tokio runtime"))
}

async fn setup_pools(
    max_instances: usize,
    require_durable: bool,
) -> Option<(Vec<Pool>, serde_json::Value)> {
    let Some(url) = skilj_test_support::database_url("skilj_projection_catch_up_throughput").await
    else {
        assert!(
            !require_durable,
            "durable benchmark requires a working database; it cannot skip"
        );
        eprintln!("skipping: no Postgres available");
        return None;
    };
    let first_pool = match db::connect(&url).await {
        Ok(pool) => pool,
        Err(e) => {
            assert!(
                !require_durable,
                "durable benchmark requires a working database; it cannot skip: {e}"
            );
            eprintln!("skipping: connecting to the test database failed: {e}");
            return None;
        }
    };
    let settings: serde_json::Value =
        serde_json::from_str(&bench::postgres_settings(&first_pool).await).unwrap();
    if require_durable {
        for name in ["fsync", "synchronous_commit", "full_page_writes"] {
            assert_eq!(settings[name], "on", "durable benchmark requires {name}=on");
        }
    }
    db::migrate(&first_pool)
        .await
        .expect("a migration failing is the code under test failing, never a skip");
    let mut pools = Vec::with_capacity(max_instances);
    pools.push(first_pool);
    for idx in 1..max_instances {
        let pool = db::connect(&url)
            .await
            .unwrap_or_else(|e| panic!("connecting pool {idx} to test database failed: {e}"));
        pools.push(pool);
    }
    Some((pools, settings))
}

fn now() -> jiff::Timestamp {
    Timestamp::now()
        .round(
            jiff::TimestampRound::new()
                .smallest(jiff::Unit::Microsecond)
                .mode(jiff::RoundMode::Trunc),
        )
        .unwrap()
}

async fn seed(pool: &Pool, events: i64) -> (BoundedContext, EventType) {
    let bc = BoundedContext {
        name: format!("bench_{}", generate_token_id()),
        status: BoundedContextStatus::Active,
        created_at: now(),
        created_by: ContextCreator::SystemCreator,
        template: None,
    };
    db::insert_bounded_context(pool, &bc).await.unwrap();
    let et = EventType {
        bounded_context: bc.clone(),
        name: "Deposited".to_string(),
        schema: r#"{"properties":{"account":{"type":"string"},"amount":{"type":"number"}}}"#
            .to_string(),
        schema_version: 1,
        tag_mappings: Vec::new(),
        owner_tag_key: None,
        sensitive_fields: Vec::new(),
        private_fields: Vec::new(),
        blob_fields: Vec::new(),
        external_creation_allowed: true,
        direct_creation_allowed: true,
        system_triggered_allowed: false,
        system_triggered_schedule: None,
        missed_occurrence_policy: None,
        schedule_position: None,
        last_fired_at: None,
        event_read_allowed: true,
    };
    db::upsert_event_type(pool, &et).await.unwrap();

    let mut tx = pool.begin().await.unwrap();
    for i in 0..events {
        let sequence = db::next_sequence(&mut *tx, &bc.name).await.unwrap();
        let event = Event {
            bounded_context: bc.clone(),
            event_type: et.clone(),
            payload: format!(r#"{{"account":"a{}","amount":1}}"#, i % ACCOUNTS),
            metadata: Metadata {
                r#type: et.name.clone(),
                version: 1,
                client_id: "bench".to_string(),
                created_at: now(),
                correlation_id: None,
                causation_id: None,
            },
            sequence,
            tags: Vec::new(),
            encryption_keys: Vec::new(),
            origin: EventOrigin::DirectlyCreated,
        };
        db::insert_event(&mut *tx, &event, None).await.unwrap();
    }
    skilj_core::db::commit(tx).await.unwrap();
    (bc, et)
}

async fn verify_exact_once_folding(
    pool: &Pool,
    bc_name: &str,
    projections: &[&str],
    events: i64,
    dispatcher: &BenchDispatcher,
) {
    let account_keys: Vec<String> = (0..ACCOUNTS).map(|k| format!("a{k}")).collect();
    let expected_account_state = (events / ACCOUNTS).to_string();
    let expected_account_folds = (events / ACCOUNTS) as usize;
    let expected_total_state = events.to_string();

    for &name in projections {
        if name.starts_with("Total") {
            let root_keys = [String::new()];
            let rows = db::get_projection_states_and_owners(pool, bc_name, name, &root_keys)
                .await
                .unwrap();
            let row = rows
                .get("")
                .unwrap_or_else(|| panic!("{name} missing root key row"));
            assert_eq!(row.state, expected_total_state, "{name} root state");
            assert_eq!(row.as_of_sequence, events - 1, "{name} as_of_sequence");
            assert_eq!(
                dispatcher.total_count(name),
                events as usize,
                "{name} exact-once fold count"
            );
        } else {
            let rows = db::get_projection_states_and_owners(pool, bc_name, name, &account_keys)
                .await
                .unwrap();
            let mut partition_counts = [0usize; PARTITION_COUNT as usize];
            for k in 0..ACCOUNTS {
                let idx = k as usize;
                let key = &account_keys[idx];
                let row = rows
                    .get(key)
                    .unwrap_or_else(|| panic!("{name} missing row for key {key}"));
                assert_eq!(row.state, expected_account_state, "{name} state for {key}");
                assert_eq!(
                    row.as_of_sequence,
                    events - ACCOUNTS + k,
                    "{name} as_of_sequence for {key}"
                );
                assert_eq!(
                    dispatcher.account_count(name, idx),
                    expected_account_folds,
                    "{name} exact-once fold count for {key}"
                );
                if name == "Partitioned" {
                    partition_counts[fnv1a_partition(key, PARTITION_COUNT) as usize] += 1;
                }
            }
            if name == "Partitioned" {
                for (partition, &count) in partition_counts.iter().enumerate() {
                    assert!(
                        count > 0,
                        "Partitioned FNV-1a partition {partition} had zero keys among a0..a{}",
                        ACCOUNTS - 1
                    );
                }
            }
        }
    }
}

async fn scenario(
    recorder: &bench::Recorder,
    round: usize,
    pools: &[Pool],
    server: Option<&bench::ServerStats>,
    kind: ScenarioKind,
    events: i64,
) {
    let label = kind.name();
    let projections = kind.projections();
    let instances = kind.instances();
    let primary_pool = &pools[0];
    let (bc, et) = seed(primary_pool, events).await;
    for name in projections {
        db::upsert_projection(
            primary_pool,
            &Projection {
                bounded_context: bc.clone(),
                name: name.to_string(),
                schema: r#"{"properties":{}}"#.to_string(),
                schema_version: 1,
                consumed_event_types: vec![et.clone()],
                sync: false,
                caught_up_to: None,
                owner_tag_key: None,
                requires_capability: None,
            },
        )
        .await
        .unwrap();
    }
    let latest = db::latest_sequence(primary_pool, &bc.name).await.unwrap();
    assert_eq!(latest, Some(events - 1));

    // The seed's and setup's statistics flushed before this scenario's
    // window opens.
    let server_begin = match server {
        Some(server) => {
            server.settle().await;
            Some(server.begin(vec![format!("bc_{}", bc.name)]).await)
        }
        None => None,
    };

    let dispatcher = Arc::new(BenchDispatcher::new());
    let started = Instant::now();
    let ticks = if instances == 1 {
        let mut ticks = 0usize;
        loop {
            db::catch_up_bounded_context(primary_pool, &bc.name, dispatcher.as_ref())
                .await
                .unwrap();
            ticks += 1;
            let mut done = true;
            for name in projections {
                let projection = db::get_projection(primary_pool, &bc.name, name)
                    .await
                    .unwrap()
                    .unwrap();
                done &= projection.caught_up_to == latest;
            }
            if done {
                break;
            }
        }
        ticks
    } else {
        assert_eq!(projections, &["Partitioned"]);
        let done = Arc::new(AtomicBool::new(false));
        let mut join_set = tokio::task::JoinSet::new();
        for pool_ref in pools.iter().take(instances) {
            let pool_i = pool_ref.clone();
            let bc_name = bc.name.clone();
            let dispatcher = Arc::clone(&dispatcher);
            let done = Arc::clone(&done);
            join_set.spawn(async move {
                let mut worker_ticks = 0usize;
                while !done.load(Ordering::Acquire) {
                    db::catch_up_bounded_context(&pool_i, &bc_name, dispatcher.as_ref())
                        .await
                        .unwrap();
                    worker_ticks += 1;
                    let projection = db::get_projection(&pool_i, &bc_name, "Partitioned")
                        .await
                        .unwrap()
                        .unwrap();
                    if projection.caught_up_to == latest {
                        done.store(true, Ordering::Release);
                        break;
                    }
                }
                worker_ticks
            });
        }
        tokio::time::timeout(MULTI_INSTANCE_TIMEOUT, async {
            let mut total_ticks = 0usize;
            while let Some(res) = join_set.join_next().await {
                total_ticks += res.expect("multi-instance catch-up worker panicked");
            }
            total_ticks
        })
        .await
        .expect("multi-instance partitioned catch-up timed out after 120s")
    };
    let elapsed = started.elapsed();
    let server = match (server, server_begin) {
        (Some(server), Some(begin)) => Some(server.end(begin, events as usize).await),
        _ => None,
    };

    verify_exact_once_folding(primary_pool, &bc.name, projections, events, &dispatcher).await;

    println!(
        "{label:<14} projections={} instances={} events={events} ticks={ticks} elapsed={:>7.0} ms  \
         {:>6.0} events/s",
        projections.len(),
        instances,
        elapsed.as_secs_f64() * 1000.0,
        events as f64 / elapsed.as_secs_f64(),
    );
    let settings = if instances > 1 {
        serde_json::json!({
            "projections": projections,
            "events": events,
            "accounts": ACCOUNTS,
            "ticks": ticks,
            "instances": instances,
        })
    } else {
        serde_json::json!({
            "projections": projections,
            "events": events,
            "accounts": ACCOUNTS,
            "ticks": ticks,
        })
    };
    recorder.scenario(bench::Scenario {
        name: label.to_string(),
        round,
        unit: "event",
        // Every projection asserted above folded every event once.
        operations: events as usize,
        expected_operations: events as usize,
        elapsed,
        // One catch-up per scenario: its time is the only sample.
        samples: &[elapsed],
        settings: settings.to_string(),
        extra: server
            .map(|server| ("server", server))
            .into_iter()
            .collect(),
    });
}

#[test]
#[ignore = "benchmark - run explicitly, see the module doc comment"]
fn async_projection_catch_up_throughput() {
    let recorder = bench::Recorder::from_env("projection_catch_up_throughput", BENCH_VERSION);
    let scenarios = parse_scenarios_env();
    let events = parse_events_env();
    let require_durable = std::env::var("SKILJ_BENCH_REQUIRE_DURABLE").as_deref() == Ok("1");
    let max_instances = scenarios.iter().map(|s| s.instances()).max().unwrap_or(1);

    runtime().block_on(async {
        let Some((pools, postgres_settings)) = setup_pools(max_instances, require_durable).await
        else {
            recorder.skip("no Postgres available");
            return;
        };
        let rounds = bench::rounds(2);
        let server = bench::ServerStats::from_env(&pools[0]).await;
        let server = server.as_ref();
        for round in 1..=rounds {
            for &kind in &scenarios {
                scenario(&recorder, round, &pools, server, kind, events).await;
            }
        }
        recorder.complete(
            serde_json::json!({
                "postgres": postgres_settings,
                "rounds": rounds,
                "require_durable": require_durable,
                "warmup": "none: each scenario seeds a fresh bounded context; the first round warms caches",
                "boundary": "db::catch_up_bounded_context called back to back, no background task",
            })
            .to_string(),
        );
    });
}
