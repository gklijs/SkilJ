//! Async projection catch-up benchmark for issue #52 - not a
//! test, so `#[ignore]`d. Run with:
//!
//! ```sh
//! cargo test --release -p skilj-core --test projection_catch_up_throughput -- --ignored --nocapture
//! ```
//!
//! (`DATABASE_URL` to run against a server of your own, otherwise the
//! embedded one.) Each scenario commits `EVENTS` events into a fresh
//! bounded context first, then registers its async projections and times
//! `db::catch_up_bounded_context` - called back to back, as the background
//! task would with no idle wait - until every projection has caught up.
//! The projections:
//!
//! - **total**: one key for the whole bounded context, so every event
//!   folds into the same row;
//! - **per-account**: keyed by the event's account, `ACCOUNTS` of them;
//! - **both**: the two above, plus a copy of each - four projections
//!   walked by the same tick;
//! - **partitioned**: per-account, with `PARTITION_COUNT` 4.
//!
//! See docs/architecture.md §182 and §197 for the numbers.
//!
//! `SKILJ_BENCH_RECORD`, `SKILJ_BENCH_ROUNDS` and
//! `SKILJ_BENCH_SLOWDOWN_US` are `skilj_test_support::bench`'s; the
//! slowdown is added to every event a projection folds
//! (docs/performance.md, "Comparing two commits"). So is
//! `SKILJ_BENCH_SERVER_STATS`: the server's statistics per scenario, with
//! an idle settle after each scenario's seed and setup, before its
//! catch-up is timed, and after the catch-up ("Comparing two Postgres
//! servers").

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
use std::time::Instant;

/// Events per scenario.
const EVENTS: i64 = 5000;
/// Distinct accounts the per-account projections are keyed by.
const ACCOUNTS: i64 = 500;
/// Raised when what a scenario measures changes, so
/// `scripts/bench/compare.mjs` stops comparing it with an older commit's.
const BENCH_VERSION: u32 = 1;

struct BenchDispatcher;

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
        _key: &str,
    ) -> Option<skilj_core::error::Result<String>> {
        self.default_state(_bc, projection_name)?;
        // `SKILJ_BENCH_SLOWDOWN_US`: a known delay a comparison must show.
        bench::slowdown_blocking();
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
        (projection_name == "Partitioned").then_some(4)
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

async fn pool() -> Option<Pool> {
    let url = skilj_test_support::database_url("skilj_projection_catch_up_throughput").await?;
    let pool = match db::connect(&url).await {
        Ok(pool) => pool,
        Err(e) => {
            eprintln!("skipping: connecting to the test database failed: {e}");
            return None;
        }
    };
    db::migrate(&pool)
        .await
        .expect("a migration failing is the code under test failing, never a skip");
    Some(pool)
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

async fn seed(pool: &Pool) -> (BoundedContext, EventType) {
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
    for i in 0..EVENTS {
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

async fn scenario(
    recorder: &bench::Recorder,
    round: usize,
    pool: &Pool,
    server: Option<&bench::ServerStats>,
    label: &str,
    projections: &[&str],
) {
    let (bc, et) = seed(pool).await;
    for name in projections {
        db::upsert_projection(
            pool,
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
    let latest = db::latest_sequence(pool, &bc.name).await.unwrap();
    // The seed's and setup's statistics flushed before this scenario's
    // window opens.
    let server_begin = match server {
        Some(server) => {
            server.settle().await;
            Some(server.begin(vec![format!("bc_{}", bc.name)]).await)
        }
        None => None,
    };

    let started = Instant::now();
    let mut ticks = 0;
    loop {
        db::catch_up_bounded_context(pool, &bc.name, &BenchDispatcher)
            .await
            .unwrap();
        ticks += 1;
        let mut done = true;
        for name in projections {
            let projection = db::get_projection(pool, &bc.name, name)
                .await
                .unwrap()
                .unwrap();
            done &= projection.caught_up_to == latest;
        }
        if done {
            break;
        }
    }
    let elapsed = started.elapsed();
    let server = match (server, server_begin) {
        (Some(server), Some(begin)) => Some(server.end(begin, EVENTS as usize).await),
        _ => None,
    };

    for name in projections {
        let expected = if name.starts_with("Total") {
            EVENTS
        } else {
            EVENTS / ACCOUNTS
        };
        let key = if name.starts_with("Total") { "" } else { "a0" };
        assert_eq!(
            db::get_projection_state(pool, &bc.name, name, key)
                .await
                .unwrap(),
            Some(expected.to_string()),
            "{name} folded every event exactly once"
        );
    }
    println!(
        "{label:<12} projections={} events={EVENTS} ticks={ticks} elapsed={:>7.0} ms  \
         {:>6.0} events/s",
        projections.len(),
        elapsed.as_secs_f64() * 1000.0,
        EVENTS as f64 / elapsed.as_secs_f64(),
    );
    recorder.scenario(bench::Scenario {
        name: label.to_string(),
        round,
        unit: "event",
        // Every projection asserted above folded every event once.
        operations: EVENTS as usize,
        expected_operations: EVENTS as usize,
        elapsed,
        // One catch-up per scenario: its time is the only sample.
        samples: &[elapsed],
        settings: serde_json::json!({
            "projections": projections,
            "events": EVENTS,
            "accounts": ACCOUNTS,
            "ticks": ticks,
        })
        .to_string(),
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
    runtime().block_on(async {
        let Some(pool) = pool().await else {
            recorder.skip("no Postgres available");
            return;
        };
        let rounds = bench::rounds(2);
        let server = bench::ServerStats::from_env(&pool).await;
        let server = server.as_ref();
        for round in 1..=rounds {
            let r = &recorder;
            scenario(r, round, &pool, server, "total", &["Total"]).await;
            scenario(r, round, &pool, server, "per-account", &["PerAccount"]).await;
            scenario(
                r,
                round,
                &pool,
                server,
                "both",
                &["Total", "TotalCopy", "PerAccount", "PerAccountCopy"],
            )
            .await;
            scenario(r, round, &pool, server, "partitioned", &["Partitioned"]).await;
        }
        recorder.complete(serde_json::json!({
            "postgres": serde_json::from_str::<serde_json::Value>(&bench::postgres_settings(&pool).await).unwrap(),
            "rounds": rounds,
            "warmup": "none: each scenario seeds a fresh bounded context; the first round warms caches",
            "boundary": "db::catch_up_bounded_context called back to back, no background task",
        }).to_string());
    });
}
