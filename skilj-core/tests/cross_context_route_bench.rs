//! Standalone benchmark comparing `db::catch_up_cross_context_route`
//! throughput between the baseline and candidate binaries (issue #276 part 4).
//!
//! Run explicitly with:
//! `cargo test --release -p skilj-core --test cross_context_route_bench bench_single_route_200_event_backlog --exact --ignored --nocapture`
//! `cargo test --release -p skilj-core --test cross_context_route_bench bench_concurrent_4_routes_200_events --exact --ignored --nocapture`
//! `cargo test --release -p skilj-core --test cross_context_route_bench bench_single_event_per_tick_guard --exact --ignored --nocapture`

use std::time::{Duration, Instant};

use jiff::{Timestamp, TimestampRound, Unit};
use skilj_core::bootstrap::ContextCreator;
use skilj_core::db::{self, PgPoolOptions, Pool};
use skilj_core::event_cache::EventCache;
use skilj_core::event_store::{
    BoundedContext, BoundedContextStatus, CommandType, Event, EventBroadcaster, EventOrigin,
    EventType,
};
use skilj_core::plugin::{
    CommandDispatcher, CrossContextRouteDispatcher, CrossContextRouteInfo,
    CrossContextRouteStartFrom, ProjectionDispatcher, SnapshotDispatcher,
};
use skilj_core::shared::{
    generate_token_id, CommandDecision, EventSpec, Metadata, QueryItemMapping, Tag, TagMapping,
};

const ROUTE_NAME: &str = "ShipToReserve";
const BACKLOG_EVENTS: usize = 200;
const CONCURRENT_PAIRS: usize = 4;
const WARMUP_ROUNDS: usize = 2;
const TIMED_ROUNDS: usize = 7;
const GUARD_WARMUP_TICKS: usize = 10;
const GUARD_TICKS_PER_ROUND: usize = 50;

struct BenchCommandDispatcher;

impl CommandDispatcher for BenchCommandDispatcher {
    fn dispatch(
        &self,
        _bounded_context: &str,
        _command_type: &str,
        payload: &str,
        _matching_events: &[Event],
    ) -> Option<skilj_core::error::Result<CommandDecision>> {
        Some(Ok(CommandDecision::Accepted {
            events: vec![EventSpec {
                event_type: "StockReserved".to_string(),
                payload: serde_json::from_str(payload).expect("benchmark payload is JSON"),
            }],
        }))
    }

    fn consistency_query(
        &self,
        _bounded_context: &str,
        _command_type: &str,
    ) -> Option<Vec<QueryItemMapping>> {
        Some(vec![QueryItemMapping {
            event_types: vec!["StockReserved".to_string()],
            tag_mappings: vec![TagMapping {
                key: "order".to_string(),
                field: "order_id".to_string(),
                blind: false,
            }],
            latest: None,
            snapshot: None,
        }])
    }

    fn required_role(&self, _: &str, _: &str) -> Option<Option<&'static str>> {
        Some(None)
    }

    fn snapshot_name(&self, _: &str, _: &str) -> Option<Option<&'static str>> {
        Some(None)
    }

    fn dispatch_from_snapshot(
        &self,
        _bounded_context: &str,
        _command_type: &str,
        _payload: &str,
        _snapshot_state_json: &str,
        _events_since_snapshot: &[Event],
        _context: &skilj_core::plugin::DecisionContext,
    ) -> Option<skilj_core::error::Result<CommandDecision>> {
        unreachable!("benchmark never opts into snapshot()")
    }
}

struct PassthroughRouteDispatcher {
    info: CrossContextRouteInfo,
}

impl CrossContextRouteDispatcher for PassthroughRouteDispatcher {
    fn routes(&self) -> Vec<CrossContextRouteInfo> {
        vec![self.info]
    }

    fn route(
        &self,
        route_name: &str,
        source_payload_json: &str,
    ) -> Option<Result<Option<String>, serde_json::Error>> {
        (route_name == self.info.name).then(|| Ok(Some(source_payload_json.to_string())))
    }
}

struct NoopProjectionDispatcher;

impl ProjectionDispatcher for NoopProjectionDispatcher {
    fn keys(&self, _: &str, _: &str, _: &Event) -> Option<Vec<String>> {
        None
    }
    fn project(
        &self,
        _: &str,
        _: &str,
        _: &str,
        _: &Event,
        _: &str,
    ) -> Option<skilj_core::error::Result<String>> {
        None
    }
    fn default_state(&self, _: &str, _: &str) -> Option<String> {
        None
    }
    fn owner_tag_key(&self, _: &str, _: &str) -> Option<Option<&'static str>> {
        None
    }
    fn requires_capability(&self, _: &str, _: &str) -> Option<Option<&'static str>> {
        None
    }
}

struct NoopSnapshotDispatcher;

impl SnapshotDispatcher for NoopSnapshotDispatcher {
    fn snapshot_names(&self, _: &str) -> Vec<&'static str> {
        Vec::new()
    }
    fn tag_key(&self, _: &str, _: &str) -> Option<&'static str> {
        None
    }
    fn owner_tag_key(&self, _: &str, _: &str) -> Option<Option<&'static str>> {
        None
    }
    fn version(&self, _: &str, _: &str) -> Option<u64> {
        None
    }
    fn fold(
        &self,
        _: &str,
        _: &str,
        _: &str,
        _: &Event,
    ) -> Option<skilj_core::error::Result<String>> {
        None
    }
    fn default_state(&self, _: &str, _: &str) -> Option<String> {
        None
    }
}

fn now_micros() -> Timestamp {
    Timestamp::now()
        .round(
            TimestampRound::new()
                .smallest(Unit::Microsecond)
                .mode(jiff::RoundMode::Trunc),
        )
        .expect("timestamp rounds to microseconds")
}

fn median_duration(mut samples: Vec<Duration>) -> Duration {
    assert!(!samples.is_empty());
    samples.sort();
    samples[samples.len() / 2]
}

fn events_per_sec(event_count: usize, elapsed: Duration) -> f64 {
    let secs = elapsed.as_secs_f64();
    assert!(secs > 0.0, "elapsed duration must be positive");
    (event_count as f64) / secs
}

async fn setup_pool(db_name: &str, max_connections: u32) -> Option<Pool> {
    let url = skilj_test_support::database_url(db_name).await?;
    let options = PgPoolOptions::new().max_connections(max_connections);
    let pool = match db::connect_with(&url, options).await {
        Ok(pool) => pool,
        Err(err) => {
            eprintln!("skipping: connecting to PostgreSQL failed: {err}");
            return None;
        }
    };
    db::migrate(&pool)
        .await
        .expect("a migration failing is the code under test failing, never a skip");
    Some(pool)
}

async fn seed_bounded_context(pool: &Pool, prefix: &str) -> BoundedContext {
    let bc = BoundedContext {
        name: format!("{prefix}_{}", generate_token_id()),
        status: BoundedContextStatus::Active,
        created_at: now_micros(),
        created_by: ContextCreator::SystemCreator,
        template: None,
    };
    db::insert_bounded_context(pool, &bc)
        .await
        .expect("inserting benchmark bounded context succeeds");
    bc
}

async fn seed_source_context(pool: &Pool) -> (BoundedContext, EventType) {
    let bc = seed_bounded_context(pool, "srcbench").await;
    let et = EventType {
        bounded_context: bc.clone(),
        name: "OrderShipped".to_string(),
        schema: r#"{"properties":{"order_id":{"type":"string"}}}"#.to_string(),
        schema_version: 1,
        tag_mappings: vec![TagMapping {
            key: "order".to_string(),
            field: "order_id".to_string(),
            blind: false,
        }],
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
    db::upsert_event_type(pool, &et)
        .await
        .expect("upserting source event type succeeds");
    (bc, et)
}

async fn seed_target_context(pool: &Pool) -> BoundedContext {
    let bc = seed_bounded_context(pool, "tgtbench").await;
    let ct = CommandType {
        bounded_context: bc.clone(),
        name: "ReserveStock".to_string(),
        schema: r#"{"properties":{"order_id":{"type":"string"}}}"#.to_string(),
        schema_version: 1,
        tag_mappings: vec![TagMapping {
            key: "order".to_string(),
            field: "order_id".to_string(),
            blind: false,
        }],
        owner_tag_key: None,
        sensitive_fields: Vec::new(),
        private_fields: Vec::new(),
        blob_fields: Vec::new(),
        rest_trigger_allowed: true,
    };
    db::upsert_command_type(pool, &ct)
        .await
        .expect("upserting target command type succeeds");
    let et = EventType {
        bounded_context: bc.clone(),
        name: "StockReserved".to_string(),
        schema: r#"{"properties":{"order_id":{"type":"string"}}}"#.to_string(),
        schema_version: 1,
        tag_mappings: vec![TagMapping {
            key: "order".to_string(),
            field: "order_id".to_string(),
            blind: false,
        }],
        owner_tag_key: None,
        sensitive_fields: Vec::new(),
        private_fields: Vec::new(),
        blob_fields: Vec::new(),
        external_creation_allowed: false,
        direct_creation_allowed: false,
        system_triggered_allowed: false,
        system_triggered_schedule: None,
        missed_occurrence_policy: None,
        schedule_position: None,
        last_fired_at: None,
        event_read_allowed: true,
    };
    db::upsert_event_type(pool, &et)
        .await
        .expect("upserting target event type succeeds");
    bc
}

async fn insert_order_shipped(pool: &Pool, bc: &BoundedContext, et: &EventType, order_id: &str) {
    let seq = db::next_sequence(pool, &bc.name)
        .await
        .expect("next sequence succeeds");
    let event = Event {
        bounded_context: bc.clone(),
        event_type: et.clone(),
        payload: format!(r#"{{"order_id":"{order_id}"}}"#),
        metadata: Metadata {
            r#type: et.name.clone(),
            version: et.schema_version,
            client_id: "bench-writer".to_string(),
            created_at: now_micros(),
            correlation_id: None,
            causation_id: None,
        },
        sequence: seq,
        tags: vec![Tag {
            key: "order".to_string(),
            value: Some(order_id.to_string()),
        }],
        encryption_keys: Vec::new(),
        origin: EventOrigin::DirectlyCreated,
    };
    db::insert_event(pool, &event, None)
        .await
        .expect("inserting benchmark event succeeds");
}

async fn seed_cursor_minus_one(pool: &Pool, source_bc: &BoundedContext) {
    let schema = format!("\"bc_{}\"", source_bc.name);
    sqlx::query(sqlx::AssertSqlSafe(format!(
        "INSERT INTO {schema}.cross_context_route_cursors \
         (route_name, last_dispatched_sequence, updated_at) \
         VALUES ($1, -1, $2) \
         ON CONFLICT (route_name) DO UPDATE SET \
         last_dispatched_sequence = -1, \
         updated_at = EXCLUDED.updated_at, \
         retry_attempt_count = 0, \
         retry_first_failed_at = NULL, \
         retry_next_attempt_at = NULL"
    )))
    .bind(ROUTE_NAME)
    .bind(jiff_sqlx::Timestamp::from(now_micros()))
    .execute(pool)
    .await
    .expect("seeding cursor at -1 succeeds");
}

fn route_info_for(source_bc: &BoundedContext, target_bc: &BoundedContext) -> CrossContextRouteInfo {
    CrossContextRouteInfo {
        name: ROUTE_NAME,
        source_bounded_context: Box::leak(source_bc.name.clone().into_boxed_str()),
        source_event_type: "OrderShipped",
        target_bounded_context: Box::leak(target_bc.name.clone().into_boxed_str()),
        target_command_type: "ReserveStock",
        start_from: CrossContextRouteStartFrom::Beginning,
    }
}

async fn count_commands(pool: &Pool, target_bc: &BoundedContext) -> i64 {
    let schema = format!("\"bc_{}\"", target_bc.name);
    sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
        "SELECT COUNT(*) FROM {schema}.commands"
    )))
    .fetch_one(pool)
    .await
    .expect("counting target commands succeeds")
}

#[test]
#[ignore = "benchmark run explicitly by skilj-proof comparing baseline vs candidate"]
fn bench_single_route_200_event_backlog() {
    let rt = tokio::runtime::Runtime::new().expect("tokio runtime builds");
    rt.block_on(async {
        let Some(pool) = setup_pool("skilj_core_route_bench_single", 8).await else {
            return;
        };
        let (source_bc, source_et) = seed_source_context(&pool).await;
        for i in 0..BACKLOG_EVENTS {
            insert_order_shipped(&pool, &source_bc, &source_et, &format!("order-{i}")).await;
        }
        let retry_policy = skilj_retry::RetryPolicy::default();

        for _ in 0..WARMUP_ROUNDS {
            let target_bc = seed_target_context(&pool).await;
            seed_cursor_minus_one(&pool, &source_bc).await;
            let route_info = route_info_for(&source_bc, &target_bc);
            let route_dispatcher = PassthroughRouteDispatcher { info: route_info };
            db::catch_up_cross_context_route(
                &pool,
                &route_info,
                &route_dispatcher,
                &BenchCommandDispatcher,
                &NoopProjectionDispatcher,
                &NoopSnapshotDispatcher,
                &EventBroadcaster::new(BACKLOG_EVENTS),
                &EventCache::new(1000),
                None,
                &retry_policy,
            )
            .await
            .expect("warmup catch-up succeeds");
            assert_eq!(
                count_commands(&pool, &target_bc).await,
                BACKLOG_EVENTS as i64
            );
        }

        let mut samples = Vec::with_capacity(TIMED_ROUNDS);
        for _ in 0..TIMED_ROUNDS {
            let target_bc = seed_target_context(&pool).await;
            seed_cursor_minus_one(&pool, &source_bc).await;
            let route_info = route_info_for(&source_bc, &target_bc);
            let route_dispatcher = PassthroughRouteDispatcher { info: route_info };
            let broadcaster = EventBroadcaster::new(BACKLOG_EVENTS);
            let event_cache = EventCache::new(1000);
            let start = Instant::now();
            db::catch_up_cross_context_route(
                &pool,
                &route_info,
                &route_dispatcher,
                &BenchCommandDispatcher,
                &NoopProjectionDispatcher,
                &NoopSnapshotDispatcher,
                &broadcaster,
                &event_cache,
                None,
                &retry_policy,
            )
            .await
            .expect("timed catch-up succeeds");
            let elapsed = start.elapsed();
            assert_eq!(
                count_commands(&pool, &target_bc).await,
                BACKLOG_EVENTS as i64
            );
            samples.push(elapsed);
        }

        let median = median_duration(samples);
        let rate = events_per_sec(BACKLOG_EVENTS, median);
        println!("BENCH single_route_200_events_per_s={rate:.3}");
    });
}

#[test]
#[ignore = "benchmark run explicitly by skilj-proof comparing baseline vs candidate"]
fn bench_concurrent_4_routes_200_events() {
    let rt = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(CONCURRENT_PAIRS)
        .enable_all()
        .build()
        .expect("multi-thread tokio runtime builds");
    rt.block_on(async {
        let Some(pool) = setup_pool("skilj_core_route_bench_concurrent_4", 8).await else {
            return;
        };
        let mut sources = Vec::with_capacity(CONCURRENT_PAIRS);
        for _ in 0..CONCURRENT_PAIRS {
            let (source_bc, source_et) = seed_source_context(&pool).await;
            for i in 0..BACKLOG_EVENTS {
                insert_order_shipped(&pool, &source_bc, &source_et, &format!("order-{i}")).await;
            }
            sources.push(source_bc);
        }

        let total_events = CONCURRENT_PAIRS * BACKLOG_EVENTS;
        let run_round = |pool: Pool, sources: Vec<BoundedContext>| async move {
            let mut pairs = Vec::with_capacity(CONCURRENT_PAIRS);
            for source_bc in &sources {
                let target_bc = seed_target_context(&pool).await;
                seed_cursor_minus_one(&pool, source_bc).await;
                let route_info = route_info_for(source_bc, &target_bc);
                pairs.push((target_bc, route_info));
            }
            let start = Instant::now();
            let handles: Vec<_> = pairs
                .iter()
                .map(|(_, route_info)| {
                    let pool = pool.clone();
                    let route_info = *route_info;
                    tokio::spawn(async move {
                        let route_dispatcher = PassthroughRouteDispatcher { info: route_info };
                        db::catch_up_cross_context_route(
                            &pool,
                            &route_info,
                            &route_dispatcher,
                            &BenchCommandDispatcher,
                            &NoopProjectionDispatcher,
                            &NoopSnapshotDispatcher,
                            &EventBroadcaster::new(BACKLOG_EVENTS),
                            &EventCache::new(1000),
                            None,
                            &skilj_retry::RetryPolicy::default(),
                        )
                        .await
                        .expect("concurrent route catch-up succeeds");
                    })
                })
                .collect();
            for handle in handles {
                handle.await.expect("concurrent route task joins cleanly");
            }
            let elapsed = start.elapsed();
            for (target_bc, _) in &pairs {
                assert_eq!(
                    count_commands(&pool, target_bc).await,
                    BACKLOG_EVENTS as i64
                );
            }
            elapsed
        };

        for _ in 0..WARMUP_ROUNDS {
            let _ = run_round(pool.clone(), sources.clone()).await;
        }
        let mut samples = Vec::with_capacity(TIMED_ROUNDS);
        for _ in 0..TIMED_ROUNDS {
            samples.push(run_round(pool.clone(), sources.clone()).await);
        }

        let median = median_duration(samples);
        let rate = events_per_sec(total_events, median);
        println!("BENCH concurrent_4_routes_events_per_s={rate:.3}");
    });
}

#[test]
#[ignore = "guard benchmark run explicitly by skilj-proof comparing baseline vs candidate"]
fn bench_single_event_per_tick_guard() {
    let rt = tokio::runtime::Runtime::new().expect("tokio runtime builds");
    rt.block_on(async {
        let Some(pool) = setup_pool("skilj_core_route_bench_single_event_guard", 8).await else {
            return;
        };
        let (source_bc, source_et) = seed_source_context(&pool).await;
        let target_bc = seed_target_context(&pool).await;
        seed_cursor_minus_one(&pool, &source_bc).await;
        let route_info = route_info_for(&source_bc, &target_bc);
        let route_dispatcher = PassthroughRouteDispatcher { info: route_info };
        let broadcaster = EventBroadcaster::new(64);
        let event_cache = EventCache::new(1000);
        let retry_policy = skilj_retry::RetryPolicy::default();

        let mut next_order = 0usize;
        for _ in 0..GUARD_WARMUP_TICKS {
            insert_order_shipped(
                &pool,
                &source_bc,
                &source_et,
                &format!("order-{next_order}"),
            )
            .await;
            next_order += 1;
            db::catch_up_cross_context_route(
                &pool,
                &route_info,
                &route_dispatcher,
                &BenchCommandDispatcher,
                &NoopProjectionDispatcher,
                &NoopSnapshotDispatcher,
                &broadcaster,
                &event_cache,
                None,
                &retry_policy,
            )
            .await
            .expect("warmup single-event tick succeeds");
        }

        let mut samples = Vec::with_capacity(TIMED_ROUNDS);
        for _ in 0..TIMED_ROUNDS {
            let mut round_elapsed = Duration::ZERO;
            for _ in 0..GUARD_TICKS_PER_ROUND {
                insert_order_shipped(
                    &pool,
                    &source_bc,
                    &source_et,
                    &format!("order-{next_order}"),
                )
                .await;
                next_order += 1;
                let start = Instant::now();
                db::catch_up_cross_context_route(
                    &pool,
                    &route_info,
                    &route_dispatcher,
                    &BenchCommandDispatcher,
                    &NoopProjectionDispatcher,
                    &NoopSnapshotDispatcher,
                    &broadcaster,
                    &event_cache,
                    None,
                    &retry_policy,
                )
                .await
                .expect("timed single-event tick succeeds");
                round_elapsed += start.elapsed();
            }
            samples.push(round_elapsed);
        }
        assert_eq!(count_commands(&pool, &target_bc).await, next_order as i64);

        let median = median_duration(samples);
        let rate = events_per_sec(GUARD_TICKS_PER_ROUND, median);
        println!("BENCH single_event_tick_guard_events_per_s={rate:.3}");
    });
}
