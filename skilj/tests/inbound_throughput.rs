//! Inbound throughput benchmark for issue #41 - not a test, so
//! `#[ignore]`d. Run with:
//!
//! ```sh
//! DATABASE_URL=postgres://... cargo test --release -p skilj \
//!     --test inbound_throughput -- --ignored --nocapture
//! ```
//!
//! It answers "how fast can a broker bridge feed skilj?" the way the
//! bridges call it today: `POST /v1/events/external` (with `dedupe`) and
//! `POST /v1/events/external/batch` (uniform batches with
//! `stopAtFirstFailure: true` and per-item `dedupe`), and
//! `POST /v1/commands/trigger` (with an `Idempotency-Key`), each awaited
//! before the next is sent - one message in flight per consumer - and
//! then with one message in flight per *partition* across several
//! partitions, which is the most concurrency a bridge can add without
//! breaking per-partition order (§39's dedupe watermark requires a
//! partition's messages in order; so does `decide()` for commands). The
//! requests go through `Skilj::rest_router()` in-process, so there is no
//! network latency: a real bridge is slower per message, which only makes
//! one-in-flight cost more. See docs/architecture.md §172 and §285 for
//! the numbers and what was concluded from them.
//!
//! `SKILJ_BENCH_MESSAGES` overrides the default message count per scenario
//! (400; must be a positive multiple of `PARTITIONS` so 1p and 8p record the
//! same message count), `SKILJ_BENCH_BATCH` sets the uniform batch size for
//! `external-batch` (default 10, up to
//! `skilj_core::command_batcher::DEFAULT_MAX_ITEMS_PER_BATCH`, and must
//! divide `SKILJ_BENCH_MESSAGES / PARTITIONS` when `external-batch` is
//! selected),
//! `SKILJ_BENCH_KINDS` selects a comma-separated subset of
//! `external,external-batch,trigger` (defaulting to all three when unset),
//! and `SKILJ_BENCH_REQUIRE_DURABLE=1` refuses skipped database setup and
//! requires `fsync`, `synchronous_commit`, and `full_page_writes` to be
//! on.
//!
//! `SKILJ_BENCH_RECORD`, `SKILJ_BENCH_ROUNDS` and
//! `SKILJ_BENCH_SLOWDOWN_US` are `skilj_test_support::bench`'s
//! (docs/performance.md, "Comparing two commits"), and so is
//! `SKILJ_BENCH_SERVER_STATS`: the server's statistics per recorded
//! scenario, with an idle settle after the warm-up and after each
//! recorded scenario ("Comparing two Postgres servers").
#![expect(
    clippy::unwrap_used,
    reason = "integration test helpers; allow-unwrap-in-tests skips only #[test] fns and #[cfg(test)] modules"
)]

use axum::body::Body;
use axum::http::{Request, StatusCode};
use http_body_util::BodyExt;
use jiff::Timestamp;
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};
use skilj::{CommandType, EventType, Skilj};
use skilj_core::access_control::{self, AccessLevel, Role, RoleAccessMapping, RoleStatus};
use skilj_core::bootstrap::ContextCreator;
use skilj_core::db::{self, Pool};
use skilj_core::event_store::{BoundedContext, BoundedContextStatus, Event};
use skilj_core::plugin::BoundedContextEvent;
use skilj_core::shared::{
    generate_token_id, generate_token_secret, CommandDecision, EventSpec, TagMapping,
};
use skilj_test_support::bench;
use std::time::{Duration, Instant};
use tower::ServiceExt;

/// Default messages per scenario, unless `SKILJ_BENCH_MESSAGES` overrides it.
const MESSAGES: usize = 400;
/// Default uniform batch size for `external-batch`, unless `SKILJ_BENCH_BATCH` overrides it.
const DEFAULT_BATCH: usize = 10;
/// Partitions in the concurrent scenarios.
const PARTITIONS: usize = 8;

/// Raised when what a scenario measures changes, so
/// `scripts/bench/compare.mjs` stops comparing it with an older commit's.
const BENCH_VERSION: u32 = 1;

/// Reads a whole-number environment setting, or returns `default` when unset.
fn env_setting(name: &str, default: usize) -> usize {
    std::env::var(name)
        .ok()
        .map(|value| value.parse().unwrap_or_else(|_| panic!("{name}={value:?}")))
        .unwrap_or(default)
}

/// Parses `SKILJ_BENCH_KINDS`, defaulting to all three kinds when unset.
fn selected_kinds() -> Vec<Kind> {
    let raw = match std::env::var("SKILJ_BENCH_KINDS") {
        Ok(value) => value,
        Err(std::env::VarError::NotPresent) => {
            return vec![Kind::External, Kind::ExternalBatch, Kind::Trigger]
        }
        Err(err) => panic!("SKILJ_BENCH_KINDS: {err}"),
    };
    let mut requested = Vec::new();
    for token in raw.split(',') {
        let kind = match token {
            "external" => Kind::External,
            "external-batch" => Kind::ExternalBatch,
            "trigger" => Kind::Trigger,
            other => panic!("invalid SKILJ_BENCH_KINDS entry {other:?} in {raw:?}"),
        };
        if !requested.contains(&kind) {
            requested.push(kind);
        }
    }
    assert!(
        !requested.is_empty(),
        "SKILJ_BENCH_KINDS must select at least one kind"
    );
    [Kind::External, Kind::ExternalBatch, Kind::Trigger]
        .into_iter()
        .filter(|kind| requested.contains(kind))
        .collect()
}

#[derive(Debug, Serialize, Deserialize, JsonSchema)]
struct OrderPlacedPayload {
    order_id: String,
}

struct OrderPlaced;

impl EventType for OrderPlaced {
    type Payload = OrderPlacedPayload;
    const NAME: &'static str = "OrderPlaced";
    fn external_creation_allowed() -> bool {
        true
    }
}

enum OrderEvent {
    #[allow(
        dead_code,
        reason = "the event enum's shape needs this variant; this test never reads its payload"
    )]
    OrderPlaced(OrderPlacedPayload),
}

impl BoundedContextEvent for OrderEvent {
    fn try_from_event(event: &Event) -> Option<Result<Self, serde_json::Error>> {
        match event.event_type.name.as_str() {
            "OrderPlaced" => {
                Some(serde_json::from_str(&event.payload).map(OrderEvent::OrderPlaced))
            }
            _ => None,
        }
    }
}

struct PlaceOrder;

impl CommandType for PlaceOrder {
    type Payload = OrderPlacedPayload;
    type Event = OrderEvent;
    const NAME: &'static str = "PlaceOrder";
    fn rest_trigger_allowed() -> bool {
        true
    }
    /// A consistency tag per order, as a real command would have - each
    /// decide reads the (empty) history of its own order.
    fn tag_mappings() -> Vec<TagMapping> {
        vec![TagMapping {
            key: "order".into(),
            field: "order_id".into(),
            blind: false,
        }]
    }
    fn decide(payload: &Self::Payload, _matching_events: &[Self::Event]) -> CommandDecision {
        CommandDecision::Accepted {
            events: vec![EventSpec {
                event_type: "OrderPlaced".to_string(),
                payload: serde_json::json!({ "order_id": payload.order_id }),
            }],
        }
    }
}

fn runtime() -> &'static tokio::runtime::Runtime {
    static RUNTIME: std::sync::OnceLock<tokio::runtime::Runtime> = std::sync::OnceLock::new();
    RUNTIME.get_or_init(|| tokio::runtime::Runtime::new().unwrap())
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

struct Setup {
    /// The bounded context's schema, for `bench::ServerStats`.
    schema: String,
    router: axum::Router,
    external_credential: String,
    command_credential: String,
}

async fn setup(database_url: String, pool: &Pool) -> Setup {
    let subject = format!("subject_{}", generate_token_id());
    let role = Role {
        identity_subject_key: None,
        id: generate_token_id(),
        external_subject: subject.clone(),
        name: "Reconciliation Role".to_string(),
        superadmin: false,
        status: RoleStatus::Active,
        created_at: now(),
        revoked_at: None,
    };
    db::insert_role(pool, &role).await.unwrap();
    let bc_name = format!("orders_{}", generate_token_id());
    let bc = BoundedContext {
        name: bc_name.clone(),
        status: BoundedContextStatus::Active,
        created_at: now(),
        created_by: ContextCreator::SystemCreator,
        template: None,
    };
    db::insert_bounded_context(pool, &bc).await.unwrap();
    let mapping = RoleAccessMapping {
        role,
        bounded_context: bc,
        level: AccessLevel::Admin,
        can_read_sensitive: false,
        scope: None,
        capabilities: Default::default(),
        delegable: Default::default(),
        status: RoleStatus::Active,
        created_at: now(),
        revoked_at: None,
    };
    db::insert_role_access_mapping(pool, &mapping)
        .await
        .unwrap();

    let (skilj, _) = Skilj::builder(database_url)
        .pool_options(db::PgPoolOptions::new().max_connections(20))
        .bounded_context(bc_name.clone())
        .event_type::<OrderPlaced>()
        .command_type::<PlaceOrder>()
        .reconciliation_role(subject)
        .build()
        .await
        .unwrap();

    let event_type = db::get_event_type(pool, &bc_name, "OrderPlaced")
        .await
        .unwrap()
        .unwrap();
    let external = access_control::create_external_event_token(
        &mapping,
        &event_type,
        generate_token_id(),
        generate_token_secret(),
        None,
        now(),
    )
    .unwrap();
    db::insert_external_event_token(pool, &external)
        .await
        .unwrap();
    let command_type = db::get_command_type(pool, &bc_name, "PlaceOrder")
        .await
        .unwrap()
        .unwrap();
    let command = access_control::create_command_token(
        &mapping,
        &command_type,
        generate_token_id(),
        generate_token_secret(),
        None,
        now(),
    )
    .unwrap();
    db::insert_command_token(pool, &command).await.unwrap();

    let router = skilj.rest_router();
    // The `Skilj` owns background tasks the router relies on.
    std::mem::forget(skilj);
    Setup {
        schema: format!("bc_{bc_name}"),
        router,
        external_credential: format!("{}.{}", external.id, external.secret),
        command_credential: format!("{}.{}", command.id, command.secret),
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Kind {
    External,
    ExternalBatch,
    Trigger,
}

impl Kind {
    fn name(self) -> &'static str {
        match self {
            Kind::External => "external",
            Kind::ExternalBatch => "external-batch",
            Kind::Trigger => "trigger",
        }
    }

    fn label(self) -> &'static str {
        match self {
            Kind::External => "external event",
            Kind::ExternalBatch => "external event batch",
            Kind::Trigger => "command trigger",
        }
    }
}

/// Sends one message the way a bridge does and returns its latency.
async fn send(setup: &Setup, kind: Kind, partition: usize, offset: usize, run: &str) -> Duration {
    let order_id = format!("{run}-{partition}-{offset}");
    let (uri, credential, body, key) = match kind {
        Kind::External => (
            "/v1/events/external",
            &setup.external_credential,
            serde_json::json!({
                "payload": { "order_id": order_id },
                "sourceContent": format!("kafka:{run}:{partition}:{offset}"),
                "dedupe": { "partitionKey": format!("{run}:{partition}"), "sequence": offset },
            }),
            None,
        ),
        Kind::ExternalBatch => unreachable!("external-batch uses send_external_batch"),
        Kind::Trigger => (
            "/v1/commands/trigger",
            &setup.command_credential,
            serde_json::json!({ "payload": { "order_id": order_id } }),
            Some(format!("{run}:{partition}:{offset}")),
        ),
    };
    let mut request = Request::builder()
        .method("POST")
        .uri(uri)
        .header("authorization", format!("Bearer {credential}"))
        .header("content-type", "application/json");
    if let Some(key) = key {
        request = request.header("Idempotency-Key", key);
    }
    let request = request.body(Body::from(body.to_string())).unwrap();
    let started = Instant::now();
    // `SKILJ_BENCH_SLOWDOWN_US`: a known delay a comparison must show.
    bench::slowdown().await;
    let response = setup.router.clone().oneshot(request).await.unwrap();
    let status = response.status();
    let bytes = response.into_body().collect().await.unwrap().to_bytes();
    assert!(
        status == StatusCode::OK || status == StatusCode::CREATED,
        "{uri}: {status} {}",
        String::from_utf8_lossy(&bytes)
    );
    started.elapsed()
}

/// Sends a uniform batch of external events with `stopAtFirstFailure: true`
/// and per-item `dedupe` cursors, returning the batch request's latency.
async fn send_external_batch(
    setup: &Setup,
    partition: usize,
    offsets: &[usize],
    run: &str,
) -> Duration {
    let events: Vec<_> = offsets
        .iter()
        .map(|offset| {
            let order_id = format!("{run}-{partition}-{offset}");
            serde_json::json!({
                "payload": { "order_id": order_id },
                "sourceContent": format!("kafka:{run}:{partition}:{offset}"),
                "dedupe": { "partitionKey": format!("{run}:{partition}"), "sequence": offset },
            })
        })
        .collect();
    let body = serde_json::json!({
        "events": events,
        "stopAtFirstFailure": true,
    });
    let request = Request::builder()
        .method("POST")
        .uri("/v1/events/external/batch")
        .header(
            "authorization",
            format!("Bearer {}", setup.external_credential),
        )
        .header("content-type", "application/json")
        .body(Body::from(body.to_string()))
        .unwrap();
    let started = Instant::now();
    // `SKILJ_BENCH_SLOWDOWN_US`: a known delay a comparison must show, once per HTTP request.
    bench::slowdown().await;
    let response = setup.router.clone().oneshot(request).await.unwrap();
    let status = response.status();
    let bytes = response.into_body().collect().await.unwrap().to_bytes();
    assert_eq!(
        status,
        StatusCode::OK,
        "/v1/events/external/batch: {status} {}",
        String::from_utf8_lossy(&bytes)
    );
    let body: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
    let outcomes = body["outcomes"].as_array().unwrap();
    assert_eq!(outcomes.len(), offsets.len(), "{body}");
    for outcome in outcomes {
        assert!(outcome["error"].is_null(), "{outcome}");
        assert_eq!(outcome["redelivered"], false, "{outcome}");
    }
    started.elapsed()
}

/// `messages` messages over `partitions` partitions, one request in flight
/// per partition. Prints throughput and latency percentiles, and records
/// them in `round` (`None`: the warm-up, not recorded).
#[allow(
    clippy::too_many_arguments,
    reason = "benchmark scenario runner passes configuration directly without extra wrapper struct"
)]
async fn scenario(
    recorder: &bench::Recorder,
    round: Option<usize>,
    setup: &Setup,
    server: Option<&bench::ServerStats>,
    kind: Kind,
    partitions: usize,
    messages: usize,
    batch: usize,
    label: &str,
) {
    let run = generate_token_id();
    let per_partition = messages / partitions;
    let server_begin = match (server, round) {
        (Some(server), Some(_)) => Some(server.begin(vec![setup.schema.clone()]).await),
        _ => None,
    };
    let started = Instant::now();
    let tasks = (0..partitions).map(|partition| {
        let run = run.clone();
        async move {
            let mut latencies = Vec::with_capacity(per_partition);
            if kind == Kind::ExternalBatch {
                let offsets: Vec<usize> = (0..per_partition).collect();
                for chunk in offsets.chunks(batch) {
                    let latency = send_external_batch(setup, partition, chunk, &run).await;
                    latencies.extend(std::iter::repeat_n(latency, chunk.len()));
                }
            } else {
                for offset in 0..per_partition {
                    latencies.push(send(setup, kind, partition, offset, &run).await);
                }
            }
            latencies
        }
    });
    let mut latencies: Vec<Duration> = futures_util::future::join_all(tasks)
        .await
        .into_iter()
        .flatten()
        .collect();
    let elapsed = started.elapsed();
    let server = match (server, server_begin) {
        (Some(server), Some(begin)) => Some(server.end(begin, latencies.len()).await),
        _ => None,
    };
    latencies.sort_unstable();
    let pct = |p: f64| latencies[((latencies.len() - 1) as f64 * p) as usize];
    println!(
        "{label:<44} {:>7.0} msg/s   p50 {:>6.1} ms   p99 {:>6.1} ms",
        latencies.len() as f64 / elapsed.as_secs_f64(),
        pct(0.50).as_secs_f64() * 1000.0,
        pct(0.99).as_secs_f64() * 1000.0,
    );
    if let Some(round) = round {
        let mut settings = serde_json::json!({
            "kind": kind.name(),
            "partitions": partitions,
            "messages": messages,
        });
        if kind == Kind::ExternalBatch {
            settings["batch_size"] = serde_json::json!(batch);
        }
        recorder.scenario(bench::Scenario {
            name: format!("{}/{partitions}p", kind.name()),
            round,
            unit: "message",
            operations: latencies.len(),
            expected_operations: per_partition * partitions,
            elapsed,
            samples: &latencies,
            settings: settings.to_string(),
            extra: server
                .map(|server| ("server", server))
                .into_iter()
                .collect(),
        });
    }
}

#[test]
#[ignore = "benchmark - run explicitly, see the module docs"]
fn inbound_throughput() {
    let recorder = bench::Recorder::from_env("inbound_throughput", BENCH_VERSION);
    let recorder = &recorder;
    let kinds = selected_kinds();
    let messages = env_setting("SKILJ_BENCH_MESSAGES", MESSAGES);
    assert!(
        messages >= PARTITIONS && messages.is_multiple_of(PARTITIONS),
        "SKILJ_BENCH_MESSAGES ({messages}) must be a positive multiple of {PARTITIONS} so 1p and {PARTITIONS}p record the same message count"
    );
    let batch = env_setting("SKILJ_BENCH_BATCH", DEFAULT_BATCH);
    let max_batch = skilj_core::command_batcher::DEFAULT_MAX_ITEMS_PER_BATCH;
    assert!(
        (1..=max_batch).contains(&batch),
        "SKILJ_BENCH_BATCH={batch} must be in 1..={max_batch}"
    );
    let per_partition = messages / PARTITIONS;
    if kinds.contains(&Kind::ExternalBatch) {
        assert!(
            per_partition.is_multiple_of(batch),
            "SKILJ_BENCH_BATCH ({batch}) must divide per-partition messages ({per_partition}) for uniform external-batch chunks"
        );
    }
    runtime().block_on(async {
        let Some(database_url) =
            skilj_test_support::database_url("skilj_inbound_throughput_bench").await
        else {
            assert_ne!(
                std::env::var("SKILJ_BENCH_REQUIRE_DURABLE").as_deref(),
                Ok("1"),
                "durable benchmark requires a working database; it cannot skip"
            );
            recorder.skip("no test database");
            return;
        };
        let pool = db::connect(&database_url).await.unwrap();
        let settings: serde_json::Value =
            serde_json::from_str(&bench::postgres_settings(&pool).await).unwrap();
        println!("Postgres settings: {settings}");
        if std::env::var("SKILJ_BENCH_REQUIRE_DURABLE").as_deref() == Ok("1") {
            for name in ["fsync", "synchronous_commit", "full_page_writes"] {
                assert_eq!(
                    settings[name], "on",
                    "durable benchmark requires {name}=on"
                );
            }
        }
        db::migrate(&pool).await.unwrap();
        let setup = setup(database_url, &pool).await;
        let server = bench::ServerStats::from_env(&pool).await;
        let server = server.as_ref();

        // Warm-up: caches, prepared statements, pool connections.
        for &kind in &kinds {
            let label = format!("(warm-up, {})", kind.name());
            scenario(
                recorder,
                None,
                &setup,
                None,
                kind,
                PARTITIONS,
                messages,
                batch,
                &label,
            )
            .await;
        }
        // Its statistics flushed before the first recorded scenario begins.
        if let Some(server) = server {
            server.settle().await;
        }

        let rounds = bench::rounds(2);
        for round in 1..=rounds {
            println!("--- round {round} ({messages} messages each) ---");
            let measured = Some(round);
            for &kind in &kinds {
                let single_label = format!("{}, 1 in flight", kind.label());
                scenario(
                    recorder,
                    measured,
                    &setup,
                    server,
                    kind,
                    1,
                    messages,
                    batch,
                    &single_label,
                )
                .await;
                let multi_label = format!("{}, {PARTITIONS} partitions in flight", kind.label());
                scenario(
                    recorder,
                    measured,
                    &setup,
                    server,
                    kind,
                    PARTITIONS,
                    messages,
                    batch,
                    &multi_label,
                )
                .await;
            }
        }
        recorder.complete(serde_json::json!({
            "postgres": settings,
            "rounds": rounds,
            "warmup": "one unrecorded scenario per selected kind, 8 partitions",
            "require_durable": std::env::var("SKILJ_BENCH_REQUIRE_DURABLE").as_deref() == Ok("1"),
            "boundary": "in-process POST /v1/events/external, /v1/events/external/batch, and /v1/commands/trigger on Skilj::rest_router(), no network",
        }).to_string());
    });
}
