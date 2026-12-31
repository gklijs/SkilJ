//! End-to-end proof of `skilj_kafka::produce_once`/`dispatch_inbound_message`
//! against a real, ephemeral Kafka broker (`testcontainers_modules::kafka`,
//! KRaft mode, no ZooKeeper - dev-dependency only, see this crate's own
//! Cargo.toml), neither mocked at the protocol level it matters for. The
//! skilj *side* is a small local mock server, the same "wire protocol
//! only, no real skilj crate" treatment `skilj-temporal/tests/temporal_bridge.rs`
//! already gives its own Temporal-facing half - skilj's own `GET
//! /v1/events/consume`/`POST /v1/events/consume/ack`/`POST
//! /v1/events/external`/`POST /v1/commands/trigger` contracts are each
//! already exhaustively tested against a real server elsewhere; this
//! crate's own job is proving it calls those contracts correctly with
//! real Kafka messages on the other end, not re-proving skilj's own
//! implementation of them.
//!
//! Needs a reachable Docker daemon - see CONTRIBUTING.md's own note on
//! the `DOCKER_HOST` quirk this can hit on WSL (`unset DOCKER_HOST`
//! before running these tests, if `docker version` doesn't already
//! work). Skips gracefully, the same tolerance every other
//! real-external-dependency test in this workspace already has, if
//! Docker isn't reachable at all.
#![expect(
    clippy::unwrap_used,
    reason = "integration test helpers; allow-unwrap-in-tests skips only #[test] fns and #[cfg(test)] modules"
)]

use axum::extract::State;
use axum::http::{HeaderMap, StatusCode};
use axum::routing::{get, post};
use axum::{Json, Router};
use rdkafka::admin::{AdminClient, AdminOptions, NewTopic, TopicReplication};
use rdkafka::consumer::{BaseConsumer, Consumer, StreamConsumer};
use rdkafka::error::KafkaError;
use rdkafka::producer::{FutureProducer, FutureRecord};
use rdkafka::{ClientConfig, Message, Offset, TopicPartitionList};
use serde_json::{json, Value};
use skilj_kafka::{
    dispatch_inbound_message, header_str, produce_once, run_inbound, run_inbound_until,
    run_outbound_until, InboundAction, InboundMapping, OutboundMapping,
};
use std::borrow::Cow;
use std::collections::{HashMap, VecDeque};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;
use testcontainers_modules::kafka::apache;
use testcontainers_modules::testcontainers::core::{ContainerPort, ExecCommand, WaitFor};
use testcontainers_modules::testcontainers::runners::AsyncRunner;
use testcontainers_modules::testcontainers::Image;

fn runtime() -> &'static tokio::runtime::Runtime {
    static RUNTIME: std::sync::OnceLock<tokio::runtime::Runtime> = std::sync::OnceLock::new();
    RUNTIME.get_or_init(|| {
        tokio::runtime::Runtime::new().expect("failed to build a tokio runtime for these tests")
    })
}

// --- provisioning: one shared, ephemeral Kafka container for the whole
// file, the same `OnceCell`-backed "provision once, every test reuses
// it" shape every embedded-Postgres-backed test suite in this workspace
// already uses (see e.g. `skilj-core/tests/submit_command.rs`'s own
// `TEST_DB`/`test_pool`) - one container per *test*, not per file, is
// what a first draft of this file did, and running three of them
// concurrently (`cargo test`'s own default parallelism) genuinely
// starved this sandbox's own Docker daemon (`OperationTimedOut` on
// topic creation, confirmed by testing - not assumed - across repeated
// runs). Each test still gets its own uniquely-named topic
// (`unique_topic`), so sharing one broker introduces no cross-test
// interference.

struct TestKafka {
    bootstrap_servers: String,
    // Never read directly - kept alive for as long as `TEST_KAFKA`
    // itself is, which is the whole test binary's lifetime. A static is
    // never dropped, so the container is removed by the watchdog
    // `provision_kafka` registers, not by this handle.
    _container: testcontainers_modules::testcontainers::ContainerAsync<ReachableKafka>,
}

static TEST_KAFKA: tokio::sync::OnceCell<Option<TestKafka>> = tokio::sync::OnceCell::const_new();

/// `None` (skip) if Docker isn't reachable here, the same tolerance this
/// workspace's own embedded-Postgres/ephemeral-Temporal tests already
/// have for their own external dependency.
async fn test_kafka() -> Option<&'static str> {
    TEST_KAFKA
        .get_or_init(provision_kafka)
        .await
        .as_ref()
        .map(|k| k.bootstrap_servers.as_str())
}

/// Where [`ReachableKafka`]'s container waits for its start script.
const KAFKA_START_SCRIPT: &str = "/tmp/skilj_kafka_start.sh";

/// `apache::Kafka`, except that the broker advertises the host this test
/// reaches it on. The module's own start script advertises `127.0.0.1`,
/// which from inside a container (CI's job container) is that container
/// itself, not the Docker host the mapped port is on: the bootstrap
/// connection succeeds and every connection to the advertised broker
/// after it fails. The container waits for a start script, as the
/// module's does, so `provision_kafka` can write it once
/// `get_host` and the mapped port are known.
#[derive(Debug, Clone, Default)]
struct ReachableKafka(apache::Kafka);

impl Image for ReachableKafka {
    fn name(&self) -> &str {
        self.0.name()
    }

    fn tag(&self) -> &str {
        self.0.tag()
    }

    fn ready_conditions(&self) -> Vec<WaitFor> {
        // Ready once the start script runs - waited for in `provision_kafka`.
        Vec::new()
    }

    fn entrypoint(&self) -> Option<&str> {
        Some("bash")
    }

    fn env_vars(
        &self,
    ) -> impl IntoIterator<Item = (impl Into<Cow<'_, str>>, impl Into<Cow<'_, str>>)> {
        self.0.env_vars()
    }

    fn cmd(&self) -> impl IntoIterator<Item = impl Into<Cow<'_, str>>> {
        [
            "-c".to_string(),
            format!(
                "while [ ! -f {KAFKA_START_SCRIPT} ]; do sleep 0.1; done; bash {KAFKA_START_SCRIPT}"
            ),
        ]
    }

    fn expose_ports(&self) -> &[ContainerPort] {
        self.0.expose_ports()
    }
}

async fn provision_kafka() -> Option<TestKafka> {
    let node = match ReachableKafka::default().start().await {
        Ok(node) => {
            skilj_test_support::remove_container_on_exit(node.id());
            node
        }
        Err(e) => {
            eprintln!(
                "skipping: starting the ephemeral Kafka container failed \
                 (no reachable Docker daemon, most likely - see CONTRIBUTING.md's \
                 own DOCKER_HOST note): {e}"
            );
            return None;
        }
    };
    let host = match node.get_host().await {
        Ok(host) => host,
        Err(e) => {
            eprintln!("skipping: getting the Kafka container's own host failed: {e}");
            return None;
        }
    };
    let port = match node.get_host_port_ipv4(apache::KAFKA_PORT).await {
        Ok(port) => port,
        Err(e) => {
            eprintln!("skipping: getting the Kafka container's own mapped port failed: {e}");
            return None;
        }
    };
    let bootstrap_servers = format!("{host}:{port}");
    let start_script = format!(
        "printf '%s\\n' 'export KAFKA_ADVERTISED_LISTENERS=PLAINTEXT://{bootstrap_servers},BROKER://localhost:9093' \
         'exec /etc/kafka/docker/run' > {KAFKA_START_SCRIPT}"
    );
    let started = node
        .exec(
            ExecCommand::new(["sh".to_string(), "-c".to_string(), start_script])
                .with_container_ready_conditions(vec![WaitFor::message_on_stdout(
                    "Kafka Server started",
                )]),
        )
        .await;
    if let Err(e) = started {
        eprintln!("skipping: starting Kafka in its container failed: {e}");
        return None;
    }
    Some(TestKafka {
        bootstrap_servers,
        _container: node,
    })
}

// --- mock skilj server: consume/ack (outbound), external/trigger (inbound) ---

/// One `POST /v1/commands/trigger` body this mock ever received,
/// paired with its own `Idempotency-Key` header.
type TriggerRequest = (Value, Option<String>);

#[derive(Clone, Default)]
struct MockSkiljState {
    /// How many batch calls (docs/architecture.md §227) this mock got.
    batch_calls: Arc<Mutex<usize>>,
    /// Keyed by bearer credential - simulates an `EventReadToken`'s own
    /// fixed scope, the same shape `skilj-temporal`'s own mock uses.
    queues: Arc<Mutex<std::collections::HashMap<String, VecDeque<Value>>>>,
    event_types: Arc<Mutex<std::collections::HashMap<String, String>>>,
    acked: Arc<Mutex<Vec<i64>>>,
    /// The highest sequence acknowledged so far per bearer credential -
    /// a lower one is refused with 409, the real server's own
    /// `acknowledgement_regresses` (a read cursor never moves backwards).
    ack_cursors: Arc<Mutex<HashMap<String, i64>>>,
    /// Every `POST /v1/events/external` body this mock ever received,
    /// in order - what the inbound `Record` tests assert against.
    external_requests: Arc<Mutex<Vec<Value>>>,
    /// In order - what the inbound `Trigger` tests assert against.
    trigger_requests: Arc<Mutex<Vec<TriggerRequest>>>,
    /// issue #21 - `POST /v1/events/external` returns a 500
    /// while this is `> 0`, decrementing it each time - the deterministic
    /// "the target keeps failing" trigger `an_inbound_message_parks_after_exhausting_retries`
    /// needs.
    fail_external_requests: Arc<Mutex<usize>>,
    /// How many `POST /v1/blobs/{boundedContext}` this mock received.
    blob_uploads: Arc<Mutex<usize>>,
    /// Same idea, for `POST /v1/events/consume/ack` -
    /// `an_outbound_event_is_skipped_after_exhausting_a_configured_retry_cap`'s
    /// own deterministic trigger.
    fail_acks: Arc<Mutex<usize>>,
    /// Same idea, for `POST /v1/commands/trigger`; the `Idempotency-Key`
    /// each refused attempt carried goes into `failed_trigger_keys`.
    fail_trigger_requests: Arc<Mutex<usize>>,
    failed_trigger_keys: Arc<Mutex<Vec<Option<String>>>>,
    /// `POST /v1/events/external` returns a 500 for a payload whose
    /// `orderId` is in here, for as long as it is - a message that keeps
    /// failing while others succeed.
    fail_order_ids: Arc<Mutex<std::collections::HashSet<String>>>,
    /// How many requests `fail_order_ids` refused.
    refused_order_requests: Arc<Mutex<usize>>,
    /// Notified whenever `fail_order_ids` refuses a request.
    order_refused: Arc<tokio::sync::Notify>,
    /// Every `POST /v1/parked-deliveries` body this mock ever received.
    parked_deliveries: Arc<Mutex<Vec<Value>>>,
    /// Permanent park refusal responses returned for `"o-unparkable"`.
    unparkable_reports: Arc<Mutex<Vec<Value>>>,
    /// Same idea again, for `POST /v1/parked-deliveries` itself - the
    /// report of a message that exhausted its retries also failing.
    fail_parked_reports: Arc<Mutex<usize>>,
}

async fn get_events_consume(
    State(state): State<MockSkiljState>,
    headers: HeaderMap,
) -> Json<Value> {
    let token = bearer_token(&headers);
    // issue #21 - peeks rather than drains, so a manual-ack
    // caller that fails to ack (`produce_once`'s own retry tests) gets
    // the identical still-unacked event(s) back on its next GET, the
    // real semantics `GET /v1/events/consume?mode=manual` has. Removal
    // happens only in `post_events_consume_ack` below, once an ack
    // actually succeeds - the same "only ack advances the cursor"
    // property the real server has.
    let events: Vec<Value> = state
        .queues
        .lock()
        .unwrap()
        .get(&token)
        .map(|q| q.iter().cloned().collect())
        .unwrap_or_default();
    let event_type_name = state
        .event_types
        .lock()
        .unwrap()
        .get(&token)
        .cloned()
        .unwrap_or_default();
    Json(json!({ "events": events, "eventTypeName": event_type_name }))
}

async fn post_events_consume_ack(
    State(state): State<MockSkiljState>,
    headers: HeaderMap,
    Json(body): Json<Value>,
) -> StatusCode {
    {
        let mut remaining = state.fail_acks.lock().unwrap();
        if *remaining > 0 {
            *remaining -= 1;
            return StatusCode::INTERNAL_SERVER_ERROR;
        }
    }
    let sequence = body["sequence"].as_i64().unwrap();
    let token = bearer_token(&headers);
    {
        let mut cursors = state.ack_cursors.lock().unwrap();
        if cursors.get(&token).is_some_and(|&cursor| sequence < cursor) {
            return StatusCode::CONFLICT;
        }
        cursors.insert(token.clone(), sequence);
    }
    state.acked.lock().unwrap().push(sequence);
    if let Some(q) = state.queues.lock().unwrap().get_mut(&token) {
        q.retain(|e| e["sequence"].as_i64().unwrap_or(i64::MIN) > sequence);
    }
    StatusCode::OK
}

async fn post_events_external(
    State(state): State<MockSkiljState>,
    Json(body): Json<Value>,
) -> (StatusCode, Json<Value>) {
    if body["payload"]["orderId"] == json!("o-too-large") {
        return (
            StatusCode::PAYLOAD_TOO_LARGE,
            Json(json!({ "code": "payload_too_large", "message": "too large" })),
        );
    }
    if body["payload"]["orderId"] == json!("o-unparkable") {
        return (
            StatusCode::CONFLICT,
            Json(json!({ "code": "bounded_context_archived", "message": "archived" })),
        );
    }
    {
        let mut remaining = state.fail_external_requests.lock().unwrap();
        if *remaining > 0 {
            *remaining -= 1;
            return (StatusCode::INTERNAL_SERVER_ERROR, Json(Value::Null));
        }
    }
    if body["payload"]["orderId"]
        .as_str()
        .is_some_and(|id| state.fail_order_ids.lock().unwrap().contains(id))
    {
        *state.refused_order_requests.lock().unwrap() += 1;
        state.order_refused.notify_waiters();
        return (StatusCode::INTERNAL_SERVER_ERROR, Json(Value::Null));
    }
    state.external_requests.lock().unwrap().push(body);
    (
        StatusCode::CREATED,
        Json(json!({ "sequence": 1, "redelivered": false })),
    )
}

async fn post_blob(State(state): State<MockSkiljState>) -> (StatusCode, Json<Value>) {
    *state.blob_uploads.lock().unwrap() += 1;
    (
        StatusCode::CREATED,
        Json(json!({ "$blob": "b1", "sha256": "ab", "size": 1, "media_type": "text/plain" })),
    )
}

async fn post_parked_deliveries(
    State(state): State<MockSkiljState>,
    Json(body): Json<Value>,
) -> (StatusCode, Json<Value>) {
    if body["request"]["payload"]["orderId"] == json!("o-unparkable") {
        state.unparkable_reports.lock().unwrap().push(body);
        return (
            StatusCode::CONFLICT,
            Json(json!({ "code": "bounded_context_archived", "message": "archived" })),
        );
    }
    {
        let mut remaining = state.fail_parked_reports.lock().unwrap();
        if *remaining > 0 {
            *remaining -= 1;
            return (StatusCode::INTERNAL_SERVER_ERROR, Json(json!({})));
        }
    }
    state.parked_deliveries.lock().unwrap().push(body);
    (StatusCode::CREATED, Json(json!({ "id": "parked-1" })))
}

async fn post_commands_trigger(
    State(state): State<MockSkiljState>,
    headers: HeaderMap,
    Json(body): Json<Value>,
) -> (StatusCode, Json<Value>) {
    let idempotency_key = headers
        .get("idempotency-key")
        .and_then(|v| v.to_str().ok())
        .map(str::to_string);
    {
        let mut remaining = state.fail_trigger_requests.lock().unwrap();
        if *remaining > 0 {
            *remaining -= 1;
            state
                .failed_trigger_keys
                .lock()
                .unwrap()
                .push(idempotency_key);
            return (StatusCode::INTERNAL_SERVER_ERROR, Json(Value::Null));
        }
    }
    state
        .trigger_requests
        .lock()
        .unwrap()
        .push((body, idempotency_key));
    (
        StatusCode::OK,
        Json(json!({ "accepted": true, "triggeredEventSequences": [1], "deduplicated": false })),
    )
}

fn enqueue(
    state: &MockSkiljState,
    token: &str,
    event_type: &str,
    events: impl Into<VecDeque<Value>>,
) {
    state
        .event_types
        .lock()
        .unwrap()
        .insert(token.to_string(), event_type.to_string());
    state
        .queues
        .lock()
        .unwrap()
        .insert(token.to_string(), events.into());
}

fn bearer_token(headers: &HeaderMap) -> String {
    headers
        .get("authorization")
        .unwrap()
        .to_str()
        .unwrap()
        .strip_prefix("Bearer ")
        .unwrap()
        .to_string()
}

/// docs/architecture.md §227's batch routes: each item through the single
/// route's handler, in order, its `idempotencyKey` as that route's header,
/// stopping at the first failure as `stopAtFirstFailure` asks.
async fn batch(state: &MockSkiljState, items: Vec<Value>, external: bool) -> Json<Value> {
    *state.batch_calls.lock().unwrap() += 1;
    let mut outcomes = Vec::new();
    let mut failed = false;
    for mut item in items {
        if failed {
            outcomes.push(
                json!({ "error": { "status": 409, "code": "not_processed", "message": "" } }),
            );
            continue;
        }
        let mut headers = HeaderMap::new();
        if let Some(Value::String(key)) = item
            .as_object_mut()
            .and_then(|o| o.remove("idempotencyKey"))
        {
            headers.insert("idempotency-key", key.parse().unwrap());
        }
        let (status, Json(answer)) = if external {
            post_events_external(State(state.clone()), Json(item)).await
        } else {
            post_commands_trigger(State(state.clone()), headers, Json(item)).await
        };
        if status.is_success() {
            outcomes.push(answer);
        } else {
            failed = true;
            outcomes.push(json!({ "error": { "status": status.as_u16(), "code": "mock_failure", "message": "" } }));
        }
    }
    Json(json!({ "outcomes": outcomes }))
}

async fn post_events_external_batch(
    State(state): State<MockSkiljState>,
    Json(body): Json<Value>,
) -> Json<Value> {
    assert_eq!(body["stopAtFirstFailure"], true);
    batch(
        &state,
        body["events"].as_array().cloned().unwrap_or_default(),
        true,
    )
    .await
}

async fn post_commands_trigger_batch(
    State(state): State<MockSkiljState>,
    Json(body): Json<Value>,
) -> Json<Value> {
    assert_eq!(body["stopAtFirstFailure"], true);
    batch(
        &state,
        body["commands"].as_array().cloned().unwrap_or_default(),
        false,
    )
    .await
}

async fn serve_mock_skilj(state: MockSkiljState) -> String {
    let app = Router::new()
        .route("/v1/events/consume", get(get_events_consume))
        .route("/v1/events/consume/ack", post(post_events_consume_ack))
        .route("/v1/events/external", post(post_events_external))
        .route("/v1/blobs/{bounded_context}", post(post_blob))
        .route("/v1/commands/trigger", post(post_commands_trigger))
        .route(
            "/v1/events/external/batch",
            post(post_events_external_batch),
        )
        .route(
            "/v1/commands/trigger/batch",
            post(post_commands_trigger_batch),
        )
        .route("/v1/parked-deliveries", post(post_parked_deliveries))
        .with_state(state);
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move {
        axum::serve(listener, app).await.unwrap();
    });
    format!("http://{addr}")
}

/// `consumer.recv()`, tolerating the transient `UnknownTopicOrPartition`
/// a subscription made *before* auto-topic-creation has finished
/// propagating can legitimately surface once or twice - a real consume
/// loop (`run_inbound`) would log an error like this and simply call
/// `recv()` again, not treat it as fatal, so this test helper does the
/// same rather than failing on the first transient hiccup within the
/// overall timeout.
async fn recv_within(
    consumer: &StreamConsumer,
    timeout: Duration,
) -> rdkafka::message::BorrowedMessage<'_> {
    let deadline = tokio::time::Instant::now() + timeout;
    loop {
        let remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
        assert!(
            remaining > Duration::ZERO,
            "no message received within {timeout:?}"
        );
        match tokio::time::timeout(remaining, consumer.recv()).await {
            Ok(Ok(msg)) => return msg,
            Ok(Err(e)) => eprintln!("transient consume error, retrying: {e}"),
            Err(_) => panic!("no message received within {timeout:?}"),
        }
    }
}

/// Explicitly creates `topic` (one partition, no replication - a
/// single-broker test container) and waits for the create to actually
/// land, rather than relying on the broker's own auto-topic-creation on
/// first produce/subscribe - auto-creation's own metadata-propagation
/// delay is real and variable (observed directly: a `produce_once`
/// call using the library's own recommended timeout hit
/// `MessageTimedOut` against a topic that had never been created before,
/// on a freshly-started container), and a real deployment would
/// pre-provision its own topics rather than lean on auto-creation
/// anyway - proactively creating it here is more realistic, not just
/// more convenient for the test.
async fn create_topic(bootstrap_servers: &str, topic: &str) {
    create_topic_with_partitions(bootstrap_servers, topic, 1).await;
}

/// [`create_topic`] with `partitions` partitions.
async fn create_topic_with_partitions(bootstrap_servers: &str, topic: &str, partitions: i32) {
    let admin: AdminClient<_> = ClientConfig::new()
        .set("bootstrap.servers", bootstrap_servers)
        .create()
        .unwrap();
    let new_topic = NewTopic::new(topic, partitions, TopicReplication::Fixed(1));
    // The library's own default admin timeout (~5s) is tight when
    // several of this file's own tests each start their own separate
    // container concurrently (`cargo test`'s default parallelism) in a
    // resource-constrained environment - a longer one here is cheap and
    // makes this real, worth doing regardless of how much of the
    // observed flakiness it alone accounts for.
    let opts = AdminOptions::new().operation_timeout(Some(Duration::from_secs(30)));
    // A freshly started container accepts connections before its broker
    // can serve admin requests, and under a full-workspace test run that
    // gap can outlast one timeout - every test's first create then failed
    // together with `OperationTimedOut`. Retry with backoff; a timed-out
    // attempt may still have been applied, so "already exists" is success.
    let mut backoff = Duration::from_millis(500);
    for attempt in 1..=6 {
        let outcome = match admin.create_topics([&new_topic], &opts).await {
            Ok(results) => match results.into_iter().next() {
                Some(Ok(_)) => return,
                Some(Err((_, rdkafka::types::RDKafkaErrorCode::TopicAlreadyExists))) => return,
                Some(Err((_, code))) => format!("{code:?}"),
                None => "no result for the topic".to_string(),
            },
            Err(e) => e.to_string(),
        };
        assert!(
            attempt < 6,
            "creating topic {topic} failed after {attempt} attempts: {outcome}"
        );
        eprintln!("creating topic {topic} failed (attempt {attempt}), retrying: {outcome}");
        tokio::time::sleep(backoff).await;
        backoff = (backoff * 2).min(Duration::from_secs(8));
    }
}

fn unique_topic(prefix: &str) -> String {
    static SEQ: AtomicU64 = AtomicU64::new(0);
    let seq = SEQ.fetch_add(1, Ordering::Relaxed);
    format!(
        "{prefix}-{}-{seq}",
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    )
}

/// Decodes a Kafka `__consumer_offsets` `OffsetCommitKey` (version 0 or 1).
/// Returns `(group_id, topic, partition)`, or `None` for `GroupMetadataKey`
/// (version 2) and any other key format.
fn decode_offset_commit_key(key: &[u8]) -> Option<(&str, &str, i32)> {
    if key.len() < 2 {
        return None;
    }
    let version = i16::from_be_bytes([key[0], key[1]]);
    if version != 0 && version != 1 {
        return None;
    }
    let mut pos = 2;
    let read_string = |pos: &mut usize| -> Option<&str> {
        let len_bytes = key.get(*pos..pos.checked_add(2)?)?;
        let len = i16::from_be_bytes([len_bytes[0], len_bytes[1]]);
        if len < 0 {
            return None;
        }
        *pos += 2;
        let end = pos.checked_add(len as usize)?;
        let value = std::str::from_utf8(key.get(*pos..end)?).ok()?;
        *pos = end;
        Some(value)
    };
    let group = read_string(&mut pos)?;
    let topic = read_string(&mut pos)?;
    let partition_bytes = key.get(pos..pos.checked_add(4)?)?;
    let partition = i32::from_be_bytes([
        partition_bytes[0],
        partition_bytes[1],
        partition_bytes[2],
        partition_bytes[3],
    ]);
    pos += 4;
    if pos != key.len() {
        return None;
    }
    Some((group, topic, partition))
}

/// Captures the current high watermark of every `__consumer_offsets` partition.
/// Returns an empty map if the internal topic does not exist yet.
async fn snapshot_consumer_offsets_watermarks(bootstrap_servers: &str) -> HashMap<i32, i64> {
    let bootstrap = bootstrap_servers.to_string();
    tokio::task::spawn_blocking(move || {
        let consumer: BaseConsumer = ClientConfig::new()
            .set("bootstrap.servers", &bootstrap)
            .set("group.id", unique_topic("offset-watermark-inspector"))
            .set("enable.auto.commit", "false")
            .set("allow.auto.create.topics", "false")
            .create()
            .expect("creating __consumer_offsets metadata inspector failed");
        let timeout = Duration::from_secs(10);
        let metadata = match consumer.fetch_metadata(Some("__consumer_offsets"), timeout) {
            Ok(m) => m,
            Err(_) => return HashMap::new(),
        };
        let Some(topic) = metadata
            .topics()
            .iter()
            .find(|t| t.name() == "__consumer_offsets")
        else {
            return HashMap::new();
        };
        if topic.error().is_some() || topic.partitions().is_empty() {
            return HashMap::new();
        }
        let mut watermarks = HashMap::new();
        for partition in topic.partitions() {
            let id = partition.id();
            if let Ok((_, high)) = consumer.fetch_watermarks("__consumer_offsets", id, timeout) {
                watermarks.insert(id, high);
            }
        }
        watermarks
    })
    .await
    .expect("snapshotting __consumer_offsets watermarks panicked")
}

/// Counts new non-tombstone `OffsetCommitKey` records for `(group_id, topic)`
/// written to `__consumer_offsets` after the `before` watermark snapshot.
async fn read_consumer_offsets_commit_count(
    bootstrap_servers: &str,
    group_id: &str,
    topic: &str,
    before: &HashMap<i32, i64>,
) -> usize {
    let bootstrap = bootstrap_servers.to_string();
    let before = before.clone();
    let ranges: Vec<(i32, i64, i64)> = tokio::task::spawn_blocking(move || {
        let inspector: BaseConsumer = ClientConfig::new()
            .set("bootstrap.servers", &bootstrap)
            .set("group.id", unique_topic("offset-range-inspector"))
            .set("enable.auto.commit", "false")
            .set("allow.auto.create.topics", "false")
            .create()
            .expect("creating __consumer_offsets range inspector failed");
        let timeout = Duration::from_secs(10);
        let metadata = match inspector.fetch_metadata(Some("__consumer_offsets"), timeout) {
            Ok(m) => m,
            Err(_) => return Vec::new(),
        };
        let Some(meta_topic) = metadata
            .topics()
            .iter()
            .find(|t| t.name() == "__consumer_offsets")
        else {
            return Vec::new();
        };
        if meta_topic.error().is_some() {
            return Vec::new();
        }
        let mut ranges = Vec::new();
        for partition in meta_topic.partitions() {
            let id = partition.id();
            let before_high = before.get(&id).copied().unwrap_or(0);
            if let Ok((low, high)) = inspector.fetch_watermarks("__consumer_offsets", id, timeout) {
                if high > before_high {
                    ranges.push((id, before_high.max(low), high));
                }
            }
        }
        ranges
    })
    .await
    .expect("inspecting __consumer_offsets ranges panicked");

    if ranges.is_empty() {
        return 0;
    }

    let reader: StreamConsumer = ClientConfig::new()
        .set("bootstrap.servers", bootstrap_servers)
        .set("group.id", unique_topic("offset-record-reader"))
        .set("enable.auto.commit", "false")
        .set("enable.partition.eof", "true")
        .set("allow.auto.create.topics", "false")
        .create()
        .expect("creating __consumer_offsets record reader failed");
    let mut tpl = TopicPartitionList::new();
    let mut remaining = HashMap::new();
    for (partition, start, high) in ranges {
        tpl.add_partition_offset("__consumer_offsets", partition, Offset::Offset(start))
            .unwrap();
        remaining.insert(partition, high);
    }
    reader.assign(&tpl).unwrap();

    let mut count = 0usize;
    let deadline = tokio::time::Instant::now() + Duration::from_secs(20);
    while !remaining.is_empty() {
        let left = deadline.saturating_duration_since(tokio::time::Instant::now());
        assert!(
            left > Duration::ZERO,
            "timed out scanning __consumer_offsets partitions: {remaining:?}"
        );
        match tokio::time::timeout(left, reader.recv()).await {
            Ok(Ok(msg)) => {
                let partition = msg.partition();
                let Some(&target_high) = remaining.get(&partition) else {
                    continue;
                };
                if msg.offset() < target_high
                    && msg.payload().is_some()
                    && msg.key().and_then(decode_offset_commit_key).is_some_and(
                        |(record_group, record_topic, _)| {
                            record_group == group_id && record_topic == topic
                        },
                    )
                {
                    count += 1;
                }
                if msg.offset() + 1 >= target_high {
                    remaining.remove(&partition);
                }
            }
            Ok(Err(KafkaError::PartitionEOF(partition))) => {
                remaining.remove(&partition);
            }
            Ok(Err(e)) => {
                eprintln!("transient __consumer_offsets read error, retrying: {e}");
            }
            Err(_) => {
                panic!("timed out scanning __consumer_offsets partitions: {remaining:?}");
            }
        }
    }
    count
}

/// Polls the broker-confirmed committed offsets for `expected` `(partition, offset)`
/// pairs until each reaches at least its expected offset, then asserts equality.
async fn wait_for_broker_committed_offsets(
    consumer: Arc<StreamConsumer>,
    topic: &str,
    expected: &[(i32, i64)],
    timeout: Duration,
) -> HashMap<i32, Offset> {
    let deadline = tokio::time::Instant::now() + timeout;
    let expected_map: HashMap<i32, i64> = expected.iter().copied().collect();
    let mut last_seen = HashMap::new();
    loop {
        let mut tpl = TopicPartitionList::new();
        for (partition, _) in expected {
            tpl.add_partition(topic, *partition);
        }
        let consumer_ref = consumer.clone();
        let fetched = tokio::task::spawn_blocking(move || {
            consumer_ref.committed_offsets(tpl, Duration::from_secs(2))
        })
        .await
        .expect("committed_offsets task panicked");
        if let Ok(list) = fetched {
            last_seen.clear();
            for elem in list.elements() {
                last_seen.insert(elem.partition(), elem.offset());
            }
            let ready = expected_map.iter().all(|(partition, target)| {
                matches!(last_seen.get(partition), Some(Offset::Offset(current)) if current >= target)
            });
            if ready {
                for (partition, target) in &expected_map {
                    assert_eq!(
                        last_seen.get(partition),
                        Some(&Offset::Offset(*target)),
                        "unexpected committed offset on {topic}:{partition}"
                    );
                }
                return last_seen;
            }
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "timed out waiting for broker committed offsets {expected_map:?} on {topic}; last seen {last_seen:?}"
        );
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
}

/// Waits until `fail_order_ids` has refused at least one request without missing a wakeup.
async fn wait_for_order_refusal(state: &MockSkiljState, timeout: Duration) {
    tokio::time::timeout(timeout, async {
        loop {
            let notified = state.order_refused.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();
            if *state.refused_order_requests.lock().unwrap() > 0 {
                return;
            }
            notified.await;
        }
    })
    .await
    .expect("timed out waiting for mock skilj to refuse a failing order");
}

fn delivered_order_ids(state: &MockSkiljState) -> Vec<String> {
    state
        .external_requests
        .lock()
        .unwrap()
        .iter()
        .map(|r| r["payload"]["orderId"].as_str().unwrap().to_string())
        .collect()
}

/// The outbound scenario: a skilj `OrderPlaced` event, tagged with a
/// real `order` DCB tag, gets produced to a real Kafka topic with that
/// tag's own value as the message key - proving `produce_once` actually
/// talks to Kafka correctly, not just that it builds the right internal
/// `FutureRecord` value. Consumed back with a real `StreamConsumer` to
/// verify the payload and key round-trip exactly, and the mock skilj
/// server's own `/consume/ack` was called with the right sequence only
/// *after* the produce succeeded.
#[test]
fn an_order_placed_event_is_produced_to_kafka_with_its_own_tag_as_the_key() {
    runtime().block_on(async {
        let Some(bootstrap_servers) = test_kafka().await else {
            return;
        };
        let topic = unique_topic("orders");
        create_topic(bootstrap_servers, &topic).await;

        let mock_state = MockSkiljState::default();
        let skilj_base_url = serve_mock_skilj(mock_state.clone()).await;

        let token = "read-token".to_string();
        enqueue(
            &mock_state,
            &token,
            "OrderPlaced",
            [json!({
                "sequence": 7,
                "eventType": "OrderPlaced",
                "payload": { "orderId": "o-42" },
                "tags": [{ "key": "order", "value": "o-42" }],
                "metadata": { "correlationId": "corr-42", "causationId": null },
            })],
        );

        let producer: FutureProducer = ClientConfig::new()
            .set("bootstrap.servers", bootstrap_servers)
            .set("message.timeout.ms", "10000")
            .create()
            .unwrap();
        let consumer: StreamConsumer = ClientConfig::new()
            .set("group.id", "test-group")
            .set("bootstrap.servers", bootstrap_servers)
            .set("session.timeout.ms", "6000")
            .set("enable.auto.commit", "false")
            .set("auto.offset.reset", "earliest")
            .create()
            .unwrap();
        consumer.subscribe(&[topic.as_str()]).unwrap();

        let mapping = OutboundMapping {
            event_type: "OrderPlaced".to_string(),
            credential: token,
            destination: topic.clone(),
            key_tag_key: Some("order".to_string()),
            partition: None,
        };
        let http = skilj_kafka::http_client();
        let retry_policy = skilj_retry::RetryPolicy::default();
        let mut retry_state = None;
        let served = produce_once(
            &http,
            &skilj_base_url,
            &producer,
            &mapping,
            &retry_policy,
            &mut retry_state,
        )
        .await
        .unwrap();
        assert_eq!(served, 1);

        let msg = recv_within(&consumer, Duration::from_secs(15)).await;
        assert_eq!(msg.key(), Some("o-42".as_bytes()));
        let payload: Value =
            serde_json::from_slice(msg.payload().expect("message must have a payload")).unwrap();
        assert_eq!(payload, json!({ "orderId": "o-42" }));
        // issue #18 - the event's own correlation_id round-trips
        // as a real Kafka header, distinct from `key` above (which is
        // derived from the unrelated `order` DCB tag). No causation_id
        // header at all - `causationId: null` on the consumed event
        // means nothing is sent, not an empty-string header.
        assert_eq!(
            header_str(msg.headers(), "Skilj-Correlation-Id"),
            Some("corr-42")
        );
        assert_eq!(header_str(msg.headers(), "Skilj-Causation-Id"), None);

        assert_eq!(
            mock_state.acked.lock().unwrap().as_slice(),
            &[7],
            "skilj must have been acked for sequence 7 after the real Kafka produce succeeded"
        );
    });
}

/// The inbound `Record` scenario: a real message produced to a real
/// Kafka topic, consumed back with a real `StreamConsumer`, and
/// dispatched through `dispatch_inbound_message` exactly as `run_inbound`
/// would - proving the `dedupe` partition key/sequence sent to skilj are
/// genuinely derived from this message's own real topic/partition/offset,
/// not synthesised.
#[test]
fn an_inbound_record_message_carries_its_own_real_partition_and_offset_as_dedupe() {
    runtime().block_on(async {
        let Some(bootstrap_servers) = test_kafka().await else {
            return;
        };
        let topic = unique_topic("orders-in");
        create_topic(bootstrap_servers, &topic).await;

        let mock_state = MockSkiljState::default();
        let skilj_base_url = serve_mock_skilj(mock_state.clone()).await;

        let producer: FutureProducer = ClientConfig::new()
            .set("bootstrap.servers", bootstrap_servers)
            .set("message.timeout.ms", "10000")
            .create()
            .unwrap();
        let consumer: StreamConsumer = ClientConfig::new()
            .set("group.id", "test-group-inbound")
            .set("bootstrap.servers", bootstrap_servers)
            .set("session.timeout.ms", "6000")
            .set("enable.auto.commit", "false")
            .set("auto.offset.reset", "earliest")
            .create()
            .unwrap();
        consumer.subscribe(&[topic.as_str()]).unwrap();

        producer
            .send(
                FutureRecord::to(&topic)
                    .payload(r#"{"orderId":"o-1"}"#)
                    .key("k"),
                Duration::from_secs(10),
            )
            .await
            .map_err(|(e, _)| e)
            .unwrap();

        let msg = recv_within(&consumer, Duration::from_secs(15)).await;

        let mapping = InboundMapping {
            blobs: None,
            credential: "external-token".to_string(),
            action: InboundAction::Record {
                event_type: "OrderPlaced".to_string(),
            },
        };
        let http = skilj_kafka::http_client();
        dispatch_inbound_message(
            &http,
            &skilj_base_url,
            &mapping,
            msg.topic(),
            msg.partition(),
            msg.offset(),
            msg.payload().unwrap(),
            None,
            None,
        )
        .await
        .unwrap();

        let requests = mock_state.external_requests.lock().unwrap();
        assert_eq!(requests.len(), 1);
        assert_eq!(requests[0]["payload"], json!({ "orderId": "o-1" }));
        assert_eq!(
            requests[0]["dedupe"]["partitionKey"],
            json!(format!("{topic}:{}", msg.partition()))
        );
        assert_eq!(requests[0]["dedupe"]["sequence"], json!(msg.offset()));
    });
}

/// issue #18 - the inbound half of the same round trip the
/// outbound test above already proves: a real Kafka message carrying
/// `Skilj-Correlation-Id`/`Skilj-Causation-Id` headers gets them
/// extracted (`header_str`) and forwarded as `correlationId`/`causationId`
/// on the `POST /v1/events/external` body `dispatch_inbound_message`
/// sends - not left for skilj to generate a fresh one, which is what
/// would happen if this bridge silently dropped them.
#[test]
fn an_inbound_record_message_forwards_its_own_correlation_and_causation_headers() {
    runtime().block_on(async {
        let Some(bootstrap_servers) = test_kafka().await else {
            return;
        };
        let topic = unique_topic("orders-in-correlated");
        create_topic(bootstrap_servers, &topic).await;

        let mock_state = MockSkiljState::default();
        let skilj_base_url = serve_mock_skilj(mock_state.clone()).await;

        let producer: FutureProducer = ClientConfig::new()
            .set("bootstrap.servers", bootstrap_servers)
            .set("message.timeout.ms", "10000")
            .create()
            .unwrap();
        let consumer: StreamConsumer = ClientConfig::new()
            .set("group.id", "test-group-inbound-correlated")
            .set("bootstrap.servers", bootstrap_servers)
            .set("session.timeout.ms", "6000")
            .set("enable.auto.commit", "false")
            .set("auto.offset.reset", "earliest")
            .create()
            .unwrap();
        consumer.subscribe(&[topic.as_str()]).unwrap();

        let headers = rdkafka::message::OwnedHeaders::new()
            .insert(rdkafka::message::Header {
                key: "Skilj-Correlation-Id",
                value: Some("upstream-corr-1"),
            })
            .insert(rdkafka::message::Header {
                key: "Skilj-Causation-Id",
                value: Some("upstream-cause-1"),
            });
        producer
            .send(
                FutureRecord::to(&topic)
                    .payload(r#"{"orderId":"o-2"}"#)
                    .key("k")
                    .headers(headers),
                Duration::from_secs(10),
            )
            .await
            .map_err(|(e, _)| e)
            .unwrap();

        let msg = recv_within(&consumer, Duration::from_secs(15)).await;
        let correlation_id = header_str(msg.headers(), "Skilj-Correlation-Id");
        let causation_id = header_str(msg.headers(), "Skilj-Causation-Id");

        let mapping = InboundMapping {
            blobs: None,
            credential: "external-token".to_string(),
            action: InboundAction::Record {
                event_type: "OrderPlaced".to_string(),
            },
        };
        let http = skilj_kafka::http_client();
        dispatch_inbound_message(
            &http,
            &skilj_base_url,
            &mapping,
            msg.topic(),
            msg.partition(),
            msg.offset(),
            msg.payload().unwrap(),
            correlation_id,
            causation_id,
        )
        .await
        .unwrap();

        let requests = mock_state.external_requests.lock().unwrap();
        assert_eq!(requests.len(), 1);
        assert_eq!(requests[0]["correlationId"], json!("upstream-corr-1"));
        assert_eq!(requests[0]["causationId"], json!("upstream-cause-1"));
    });
}

/// The inbound `Trigger` scenario: the same real message, this time
/// dispatched as a command trigger - proving `Idempotency-Key` is
/// derived from the identical real partition/offset, in the
/// `"{topic}:{partition}:{offset}"` shape [`docs/architecture.md` §40](../../docs/architecture.md#skilj-kafka-bridge)
/// documents.
#[test]
fn an_inbound_trigger_message_derives_its_idempotency_key_from_its_own_real_offset() {
    runtime().block_on(async {
        let Some(bootstrap_servers) = test_kafka().await else {
            return;
        };
        let topic = unique_topic("withdrawals-in");
        create_topic(bootstrap_servers, &topic).await;

        let mock_state = MockSkiljState::default();
        let skilj_base_url = serve_mock_skilj(mock_state.clone()).await;

        let producer: FutureProducer = ClientConfig::new()
            .set("bootstrap.servers", bootstrap_servers)
            .set("message.timeout.ms", "10000")
            .create()
            .unwrap();
        let consumer: StreamConsumer = ClientConfig::new()
            .set("group.id", "test-group-trigger")
            .set("bootstrap.servers", bootstrap_servers)
            .set("session.timeout.ms", "6000")
            .set("enable.auto.commit", "false")
            .set("auto.offset.reset", "earliest")
            .create()
            .unwrap();
        consumer.subscribe(&[topic.as_str()]).unwrap();

        producer
            .send(
                FutureRecord::to(&topic)
                    .payload(r#"{"amount":20}"#)
                    .key("k"),
                Duration::from_secs(10),
            )
            .await
            .map_err(|(e, _)| e)
            .unwrap();

        let msg = recv_within(&consumer, Duration::from_secs(15)).await;
        let expected_key = format!("{topic}:{}:{}", msg.partition(), msg.offset());

        let mapping = InboundMapping {
            blobs: None,
            credential: "command-token".to_string(),
            action: InboundAction::Trigger {
                command_type: "WithdrawMoney".to_string(),
            },
        };
        let http = skilj_kafka::http_client();
        dispatch_inbound_message(
            &http,
            &skilj_base_url,
            &mapping,
            msg.topic(),
            msg.partition(),
            msg.offset(),
            msg.payload().unwrap(),
            None,
            None,
        )
        .await
        .unwrap();

        let requests = mock_state.trigger_requests.lock().unwrap();
        assert_eq!(requests.len(), 1);
        assert_eq!(requests[0].0["payload"], json!({ "amount": 20 }));
        assert_eq!(requests[0].1.as_deref(), Some(expected_key.as_str()));
    });
}

/// issue #21 - a message that keeps failing to dispatch is
/// retried with backoff (the mock's own `fail_external_requests` toggle
/// makes `POST /v1/events/external` fail exactly twice), then reported
/// to skilj's own `POST /v1/parked-deliveries` and the offset committed
/// anyway once `retry_policy` (`max_attempts: 2`) exhausts - `run_inbound`
/// itself, not `dispatch_inbound_message` directly, since the retry loop
/// lives there.
#[test]
fn an_inbound_message_parks_and_reports_after_exhausting_retries() {
    runtime().block_on(async {
        let Some(bootstrap_servers) = test_kafka().await else {
            return;
        };
        let topic = unique_topic("orders-in-parking");
        create_topic(bootstrap_servers, &topic).await;

        let mock_state = MockSkiljState::default();
        *mock_state.fail_external_requests.lock().unwrap() = 2;
        let skilj_base_url = serve_mock_skilj(mock_state.clone()).await;

        let producer: FutureProducer = ClientConfig::new()
            .set("bootstrap.servers", bootstrap_servers)
            .set("message.timeout.ms", "10000")
            .create()
            .unwrap();
        let consumer: StreamConsumer = ClientConfig::new()
            .set("group.id", "test-group-parking")
            .set("bootstrap.servers", bootstrap_servers)
            .set("session.timeout.ms", "6000")
            .set("enable.auto.commit", "false")
            .set("auto.offset.reset", "earliest")
            .create()
            .unwrap();
        consumer.subscribe(&[topic.as_str()]).unwrap();

        producer
            .send(
                FutureRecord::to(&topic)
                    .payload(r#"{"orderId":"o-parked"}"#)
                    .key("k"),
                Duration::from_secs(10),
            )
            .await
            .map_err(|(e, _)| e)
            .unwrap();

        let mut mappings = HashMap::new();
        mappings.insert(
            topic.clone(),
            InboundMapping {
                blobs: None,
                credential: "external-token".to_string(),
                action: InboundAction::Record {
                    event_type: "OrderPlaced".to_string(),
                },
            },
        );

        let http = skilj_kafka::http_client();
        let retry_policy = skilj_retry::RetryPolicy::bounded(
            Duration::from_millis(10),
            1.0,
            Duration::from_millis(10),
            2,
        );
        tokio::spawn(async move {
            run_inbound(&consumer, &http, &skilj_base_url, &mappings, &retry_policy).await;
        });

        // 20s budget, not 5s - a brand-new consumer group's first
        // `recv()` blocks on a real partition-assignment rebalance
        // first, the identical latency `recv_within`'s own 15s timeout
        // elsewhere in this file already exists to tolerate; this test
        // waits on that *plus* two full retry-policy attempts on top.
        let mut parked = None;
        for _ in 0..200 {
            tokio::time::sleep(Duration::from_millis(100)).await;
            let reports = mock_state.parked_deliveries.lock().unwrap();
            if let Some(p) = reports.first() {
                parked = Some(p.clone());
                break;
            }
        }
        let parked =
            parked.expect("run_inbound must have reported a parked delivery within the timeout");
        assert_eq!(parked["source"], json!("kafka-inbound"));
        assert_eq!(parked["kind"], json!("external_event"));
        assert_eq!(parked["attemptCount"], json!(2));
        assert_eq!(
            parked["request"]["payload"],
            json!({ "orderId": "o-parked" })
        );
        assert_eq!(
            mock_state.external_requests.lock().unwrap().len(),
            0,
            "every attempt failed, so a real event must never have been created"
        );
    });
}

/// docs/architecture.md §239: a message's marked fields are uploaded once,
/// however many attempts it takes, and it parks holding the reference,
/// since `retryParkedDelivery` replays the request without the bridge.
#[test]
fn a_parked_message_holds_the_reference_its_one_upload_answered() {
    runtime().block_on(async {
        let Some(bootstrap_servers) = test_kafka().await else {
            return;
        };
        let topic = unique_topic("orders-in-blobs");
        create_topic(bootstrap_servers, &topic).await;
        let mock_state = MockSkiljState::default();
        *mock_state.fail_external_requests.lock().unwrap() = 2;
        let skilj_base_url = serve_mock_skilj(mock_state.clone()).await;
        let producer: FutureProducer = ClientConfig::new()
            .set("bootstrap.servers", bootstrap_servers)
            .set("message.timeout.ms", "10000")
            .create()
            .unwrap();
        let consumer: StreamConsumer = ClientConfig::new()
            .set("group.id", "test-group-blobs")
            .set("bootstrap.servers", bootstrap_servers)
            .set("session.timeout.ms", "6000")
            .set("enable.auto.commit", "false")
            .set("auto.offset.reset", "earliest")
            .create()
            .unwrap();
        consumer.subscribe(&[topic.as_str()]).unwrap();
        producer
            .send(
                FutureRecord::to(&topic)
                    .payload(r#"{"orderId":"o-blob","document":"the bytes"}"#)
                    .key("k"),
                Duration::from_secs(10),
            )
            .await
            .map_err(|(e, _)| e)
            .unwrap();
        let mut mappings = HashMap::new();
        mappings.insert(
            topic.clone(),
            InboundMapping {
                blobs: Some(skilj_bridge::InboundBlobs {
                    bounded_context: "orders".to_string(),
                    fields: vec![skilj_bridge::InboundBlobField {
                        field: "document".to_string(),
                        media_type: "text/plain".to_string(),
                        subject: None,
                    }],
                }),
                credential: "external-token".to_string(),
                action: InboundAction::Record {
                    event_type: "OrderPlaced".to_string(),
                },
            },
        );
        let http = skilj_kafka::http_client();
        let retry_policy = skilj_retry::RetryPolicy::bounded(
            Duration::from_millis(10),
            1.0,
            Duration::from_millis(10),
            2,
        );
        tokio::spawn(async move {
            run_inbound(&consumer, &http, &skilj_base_url, &mappings, &retry_policy).await;
        });
        let mut parked = None;
        for _ in 0..200 {
            tokio::time::sleep(Duration::from_millis(100)).await;
            if let Some(p) = mock_state.parked_deliveries.lock().unwrap().first() {
                parked = Some(p.clone());
                break;
            }
        }
        let parked = parked.expect("a parked delivery within the timeout");
        assert_eq!(parked["attemptCount"], json!(2));
        assert_eq!(
            parked["request"]["payload"]["document"]["$blob"],
            json!("b1")
        );
        assert_eq!(parked["request"]["payload"]["orderId"], json!("o-blob"));
        assert_eq!(*mock_state.blob_uploads.lock().unwrap(), 1);
    });
}

/// docs/architecture.md §238: a message skilj refuses as too large is moved
/// past, once and without a retry, and isn't parked: it could never be
/// stored, so the message after it goes through.
#[test]
fn an_inbound_message_too_large_to_store_is_moved_past_and_not_parked() {
    runtime().block_on(async {
        let Some(bootstrap_servers) = test_kafka().await else {
            return;
        };
        let topic = unique_topic("orders-in-too-large");
        create_topic(bootstrap_servers, &topic).await;
        let mock_state = MockSkiljState::default();
        let skilj_base_url = serve_mock_skilj(mock_state.clone()).await;
        let producer: FutureProducer = ClientConfig::new()
            .set("bootstrap.servers", bootstrap_servers)
            .set("message.timeout.ms", "10000")
            .create()
            .unwrap();
        let consumer: StreamConsumer = ClientConfig::new()
            .set("group.id", "test-group-too-large")
            .set("bootstrap.servers", bootstrap_servers)
            .set("session.timeout.ms", "6000")
            .set("enable.auto.commit", "false")
            .set("auto.offset.reset", "earliest")
            .create()
            .unwrap();
        consumer.subscribe(&[topic.as_str()]).unwrap();
        for order in ["o-too-large", "o-after"] {
            producer
                .send(
                    FutureRecord::to(&topic)
                        .payload(&json!({ "orderId": order }).to_string())
                        .key("k"),
                    Duration::from_secs(10),
                )
                .await
                .map_err(|(e, _)| e)
                .unwrap();
        }
        let mut mappings = HashMap::new();
        mappings.insert(
            topic.clone(),
            InboundMapping {
                blobs: None,
                credential: "external-token".to_string(),
                action: InboundAction::Record {
                    event_type: "OrderPlaced".to_string(),
                },
            },
        );
        let http = skilj_kafka::http_client();
        // A policy that would park at once, if this were retried at all.
        let retry_policy = skilj_retry::RetryPolicy::bounded(
            Duration::from_millis(10),
            1.0,
            Duration::from_millis(10),
            1,
        );
        tokio::spawn(async move {
            run_inbound(&consumer, &http, &skilj_base_url, &mappings, &retry_policy).await;
        });
        let mut through = false;
        for _ in 0..200 {
            tokio::time::sleep(Duration::from_millis(100)).await;
            if !mock_state.external_requests.lock().unwrap().is_empty() {
                through = true;
                break;
            }
        }
        assert!(through, "the message after the refused one must go through");
        assert_eq!(
            mock_state.external_requests.lock().unwrap()[0]["payload"]["orderId"],
            json!("o-after")
        );
        assert!(mock_state.parked_deliveries.lock().unwrap().is_empty());
    });
}

/// The `Trigger` counterpart: the parked report carries the
/// `Idempotency-Key` the failing attempts were sent with, so
/// `retryParkedDelivery` can redrive under it and dedupe against an
/// attempt that committed without the bridge hearing back.
#[test]
fn a_parked_trigger_message_reports_the_idempotency_key_it_was_sent_with() {
    runtime().block_on(async {
        let Some(bootstrap_servers) = test_kafka().await else {
            return;
        };
        let topic = unique_topic("trigger-in-parking");
        create_topic(bootstrap_servers, &topic).await;

        let mock_state = MockSkiljState::default();
        *mock_state.fail_trigger_requests.lock().unwrap() = 2;
        let skilj_base_url = serve_mock_skilj(mock_state.clone()).await;

        let producer: FutureProducer = ClientConfig::new()
            .set("bootstrap.servers", bootstrap_servers)
            .set("message.timeout.ms", "10000")
            .create()
            .unwrap();
        let consumer: StreamConsumer = ClientConfig::new()
            .set("group.id", "test-group-trigger-parking")
            .set("bootstrap.servers", bootstrap_servers)
            .set("session.timeout.ms", "6000")
            .set("enable.auto.commit", "false")
            .set("auto.offset.reset", "earliest")
            .create()
            .unwrap();
        consumer.subscribe(&[topic.as_str()]).unwrap();
        producer
            .send(
                FutureRecord::to(&topic).payload(r#"{"amount":5}"#).key("k"),
                Duration::from_secs(10),
            )
            .await
            .map_err(|(e, _)| e)
            .unwrap();

        let mut mappings = HashMap::new();
        mappings.insert(
            topic.clone(),
            InboundMapping {
                blobs: None,
                credential: "command-token".to_string(),
                action: InboundAction::Trigger {
                    command_type: "Deposit".to_string(),
                },
            },
        );
        let http = skilj_kafka::http_client();
        let retry_policy = skilj_retry::RetryPolicy::bounded(
            Duration::from_millis(10),
            1.0,
            Duration::from_millis(10),
            2,
        );
        tokio::spawn(async move {
            run_inbound(&consumer, &http, &skilj_base_url, &mappings, &retry_policy).await;
        });

        // See `an_inbound_message_parks_and_reports_after_exhausting_retries`
        // for the 20s budget.
        let mut parked = None;
        for _ in 0..200 {
            tokio::time::sleep(Duration::from_millis(100)).await;
            if let Some(p) = mock_state.parked_deliveries.lock().unwrap().first() {
                parked = Some(p.clone());
                break;
            }
        }
        let parked =
            parked.expect("run_inbound must have reported a parked delivery within the timeout");
        assert_eq!(parked["kind"], json!("command_trigger"));
        let sent = mock_state.failed_trigger_keys.lock().unwrap().clone();
        assert_eq!(sent.len(), 2);
        let sent_key = sent[0]
            .clone()
            .expect("a Trigger request always carries a key");
        assert_eq!(sent[1].as_deref(), Some(sent_key.as_str()));
        assert!(sent_key.starts_with(&format!("{topic}:")), "{sent_key}");
        assert_eq!(parked["idempotencyKey"], json!(sent_key));
        assert!(parked["request"].get("idempotencyKey").is_none());
    });
}

/// issue #21 - the outbound direction's own shape: unlike
/// inbound, exhausting a *configured* `retry_policy` (default is
/// `RetryPolicy::unbounded` - this test opts into a bounded one
/// specifically to exercise the cap) skips the event instead of parking
/// it - acknowledged to skilj without ever successfully producing it, no
/// `POST /v1/parked-deliveries` call at all. `fail_acks` (not a produce
/// failure) is this test's own deterministic trigger - see this
/// function's own note on why that still exercises the real skip path
/// even though the event *is* re-produced to Kafka on each retry (an
/// existing, pre-issue-#21 property of retrying a combined produce+ack
/// step as one unit, not something this pass changes).
#[test]
fn an_outbound_event_is_skipped_after_exhausting_a_configured_retry_cap() {
    runtime().block_on(async {
        let Some(bootstrap_servers) = test_kafka().await else {
            return;
        };
        let topic = unique_topic("orders-out-skip");
        create_topic(bootstrap_servers, &topic).await;

        let mock_state = MockSkiljState::default();
        *mock_state.fail_acks.lock().unwrap() = 2;
        let skilj_base_url = serve_mock_skilj(mock_state.clone()).await;

        let token = "read-token-skip".to_string();
        enqueue(
            &mock_state,
            &token,
            "OrderPlaced",
            [json!({
                "sequence": 7,
                "eventType": "OrderPlaced",
                "payload": { "orderId": "o-skip" },
                "tags": [{ "key": "order", "value": "o-skip" }],
                "metadata": { "correlationId": null, "causationId": null },
            })],
        );

        let producer: FutureProducer = ClientConfig::new()
            .set("bootstrap.servers", bootstrap_servers)
            .set("message.timeout.ms", "10000")
            .create()
            .unwrap();

        let mapping = OutboundMapping {
            event_type: "OrderPlaced".to_string(),
            credential: token,
            destination: topic.clone(),
            key_tag_key: Some("order".to_string()),
            partition: None,
        };
        let http = skilj_kafka::http_client();
        let retry_policy = skilj_retry::RetryPolicy::bounded(
            Duration::from_millis(10),
            1.0,
            Duration::from_millis(10),
            2,
        );
        let mut retry_state = None;

        // Cycle 1: produce succeeds, ack fails (1/2 of the fail budget) -
        // not yet exhausted, so this cycle stops here without skipping.
        let served = produce_once(
            &http,
            &skilj_base_url,
            &producer,
            &mapping,
            &retry_policy,
            &mut retry_state,
        )
        .await
        .unwrap();
        assert_eq!(served, 0);
        assert!(retry_state.is_some());
        assert!(mock_state.acked.lock().unwrap().is_empty());

        tokio::time::sleep(Duration::from_millis(20)).await;

        // Cycle 2: backoff has elapsed - produce succeeds again, ack
        // fails again (2/2), which exhausts `max_attempts: 2`. The event
        // is skipped: acknowledged directly, without a 3rd produce.
        let served = produce_once(
            &http,
            &skilj_base_url,
            &producer,
            &mapping,
            &retry_policy,
            &mut retry_state,
        )
        .await
        .unwrap();
        assert_eq!(
            served, 0,
            "a skipped event is not counted as served - it was never actually delivered"
        );
        assert!(retry_state.is_none());
        assert_eq!(mock_state.acked.lock().unwrap().as_slice(), &[7]);
        assert!(
            mock_state.parked_deliveries.lock().unwrap().is_empty(),
            "outbound gives up by skipping, never by parking"
        );
    });
}

/// issue #25's investigation (docs/architecture.md §54) - real
/// partitioning proof against a real Kafka broker: two `OutboundMapping`s
/// for the same `EventType`, different `credential`s (simulating two
/// independent `EventReadToken`s, each seeing the identical stream - the
/// mock server's own `enqueue` keys by token), same `partition_count`,
/// different `partition_index`. Each gets a single `produce_once` call
/// over its own full six-event queue. The union of what actually lands
/// in Kafka across both must be exactly those six keys, no duplicates
/// (double-publish) and no gaps (lost delivery) - and every one of the
/// six sequences must be acknowledged on *both* tokens regardless of
/// which one actually produced it, proving a partition-skip still
/// advances that instance's own cursor rather than leaving it stuck.
#[test]
fn two_partitioned_mappings_together_produce_every_key_exactly_once() {
    runtime().block_on(async {
        let Some(bootstrap_servers) = test_kafka().await else {
            return;
        };
        let topic = unique_topic("orders-partitioned");
        create_topic(bootstrap_servers, &topic).await;

        let mock_state = MockSkiljState::default();
        let skilj_base_url = serve_mock_skilj(mock_state.clone()).await;

        let order_ids = ["o-1", "o-2", "o-3", "o-4", "o-5", "o-6"];
        let events: Vec<Value> = order_ids
            .iter()
            .enumerate()
            .map(|(i, order_id)| {
                json!({
                    "sequence": i as i64,
                    "eventType": "OrderPlaced",
                    "payload": { "orderId": order_id },
                    "tags": [{ "key": "order", "value": order_id }],
                    "metadata": { "correlationId": null, "causationId": null },
                })
            })
            .collect();

        let token_0 = "read-token-partition-0".to_string();
        let token_1 = "read-token-partition-1".to_string();
        enqueue(&mock_state, &token_0, "OrderPlaced", events.clone());
        enqueue(&mock_state, &token_1, "OrderPlaced", events);

        let producer: FutureProducer = ClientConfig::new()
            .set("bootstrap.servers", bootstrap_servers)
            .set("message.timeout.ms", "10000")
            .create()
            .unwrap();
        let consumer: StreamConsumer = ClientConfig::new()
            .set("group.id", "test-group")
            .set("bootstrap.servers", bootstrap_servers)
            .set("session.timeout.ms", "6000")
            .set("enable.auto.commit", "false")
            .set("auto.offset.reset", "earliest")
            .create()
            .unwrap();
        consumer.subscribe(&[topic.as_str()]).unwrap();

        let http = skilj_kafka::http_client();
        let retry_policy = skilj_retry::RetryPolicy::default();

        for (token, partition_index) in [(token_0.clone(), 0u32), (token_1.clone(), 1u32)] {
            let mapping = OutboundMapping {
                event_type: "OrderPlaced".to_string(),
                credential: token,
                destination: topic.clone(),
                key_tag_key: Some("order".to_string()),
                partition: Some((partition_index, 2)),
            };
            let mut retry_state = None;
            produce_once(
                &http,
                &skilj_base_url,
                &producer,
                &mapping,
                &retry_policy,
                &mut retry_state,
            )
            .await
            .unwrap();
        }

        let mut received_keys = std::collections::HashSet::new();
        for _ in 0..order_ids.len() {
            let msg = recv_within(&consumer, Duration::from_secs(15)).await;
            let key =
                String::from_utf8(msg.key().expect("message must have a key").to_vec()).unwrap();
            assert!(
                received_keys.insert(key.clone()),
                "key {key} was produced more than once - double-publish across partitions"
            );
        }
        assert_eq!(
            received_keys,
            order_ids.iter().map(|s| s.to_string()).collect(),
            "every key must be produced exactly once across both partitions"
        );

        // Every sequence acknowledged on *both* tokens - a partition-skip
        // still advances this instance's own cursor, it just never
        // produces to Kafka.
        // issue #40: each instance acknowledges its whole page -
        // owned events and partition skips alike - with one call for the
        // last sequence, which moves its cursor past every one of them.
        let last = order_ids.len() as i64 - 1;
        assert_eq!(
            mock_state.acked.lock().unwrap().as_slice(),
            &[last, last],
            "each instance's cursor must pass every sequence, owned by its partition or not"
        );
    });
}

/// issue #39: a partitioned mapping must never acknowledge an
/// event this instance doesn't own *past* an owned one it hasn't
/// produced yet. The read cursor is a single position, so that ack
/// would move it beyond the owned event - and if producing that event
/// then fails, the next `consume` starts after it and it is never
/// fetched again. Here the owned event's own payload is larger than the
/// producer's `message.max.bytes`, a deterministic produce failure, and
/// the not-owned event behind it must stay unacknowledged.
#[test]
fn a_failed_owned_event_is_never_acknowledged_past_by_a_partition_skip() {
    runtime().block_on(async {
        let Some(bootstrap_servers) = test_kafka().await else {
            return;
        };
        let topic = unique_topic("orders-partition-fail");
        create_topic(bootstrap_servers, &topic).await;

        let mock_state = MockSkiljState::default();
        let skilj_base_url = serve_mock_skilj(mock_state.clone()).await;

        let partition = Some((0u32, 2u32));
        let candidates: Vec<String> = (0..64).map(|i| format!("o-{i}")).collect();
        let owned_key = candidates
            .iter()
            .find(|k| skilj_bridge::owns_partition(partition, Some(k)))
            .unwrap();
        let other_key = candidates
            .iter()
            .find(|k| !skilj_bridge::owns_partition(partition, Some(k)))
            .unwrap();
        let event = |sequence: i64, order_id: &str, payload: Value| {
            json!({
                "sequence": sequence,
                "eventType": "OrderPlaced",
                "payload": payload,
                "tags": [{ "key": "order", "value": order_id }],
                "metadata": { "correlationId": null, "causationId": null },
            })
        };
        let token = "read-token-partition-fail".to_string();
        enqueue(
            &mock_state,
            &token,
            "OrderPlaced",
            vec![
                event(1, owned_key, json!({ "padding": "x".repeat(10_000) })),
                event(2, other_key, json!({ "orderId": other_key })),
            ],
        );

        let producer: FutureProducer = ClientConfig::new()
            .set("bootstrap.servers", bootstrap_servers)
            .set("message.timeout.ms", "10000")
            .set("message.max.bytes", "2000")
            .create()
            .unwrap();
        let mapping = OutboundMapping {
            event_type: "OrderPlaced".to_string(),
            credential: token,
            destination: topic,
            key_tag_key: Some("order".to_string()),
            partition,
        };
        let http = skilj_kafka::http_client();
        let retry_policy = skilj_retry::RetryPolicy::default();
        let mut retry_state = None;

        let served = produce_once(
            &http,
            &skilj_base_url,
            &producer,
            &mapping,
            &retry_policy,
            &mut retry_state,
        )
        .await
        .unwrap();

        assert_eq!(served, 0);
        assert!(
            retry_state.is_some(),
            "the failed produce must be retried, not skipped"
        );
        assert!(
            mock_state.acked.lock().unwrap().is_empty(),
            "nothing may be acknowledged past the owned event that failed to produce"
        );
    });
}

/// docs/architecture.md §97: Kafka offsets are cumulative - committing a
/// later message's offset commits every earlier one in its partition. So
/// when a message exhausts its retries and its park report fails too
/// (skilj still unreachable), the bridge must not move on: the next
/// message succeeding would commit past it, and it would be neither
/// processed nor parked - lost. Here the first message fails, its report
/// fails twice, and the second message would succeed.
#[test]
fn a_message_whose_park_report_fails_is_never_committed_past() {
    runtime().block_on(async {
        let Some(bootstrap_servers) = test_kafka().await else {
            return;
        };
        let topic = unique_topic("orders-in-report-fails");
        create_topic(bootstrap_servers, &topic).await;

        let mock_state = MockSkiljState::default();
        *mock_state.fail_external_requests.lock().unwrap() = 2;
        *mock_state.fail_parked_reports.lock().unwrap() = 2;
        let skilj_base_url = serve_mock_skilj(mock_state.clone()).await;

        let producer: FutureProducer = ClientConfig::new()
            .set("bootstrap.servers", bootstrap_servers)
            .set("message.timeout.ms", "10000")
            .create()
            .unwrap();
        for order in ["o-first", "o-second"] {
            producer
                .send(
                    FutureRecord::to(&topic)
                        .payload(&format!(r#"{{"orderId":"{order}"}}"#))
                        .key("k"),
                    Duration::from_secs(10),
                )
                .await
                .map_err(|(e, _)| e)
                .unwrap();
        }
        let consumer: StreamConsumer = ClientConfig::new()
            .set("group.id", "test-group-report-fails")
            .set("bootstrap.servers", bootstrap_servers)
            .set("session.timeout.ms", "6000")
            .set("enable.auto.commit", "false")
            .set("auto.offset.reset", "earliest")
            .create()
            .unwrap();
        consumer.subscribe(&[topic.as_str()]).unwrap();

        let mut mappings = HashMap::new();
        mappings.insert(
            topic.clone(),
            InboundMapping {
                blobs: None,
                credential: "external-token".to_string(),
                action: InboundAction::Record {
                    event_type: "OrderPlaced".to_string(),
                },
            },
        );
        let http = skilj_kafka::http_client();
        let retry_policy = skilj_retry::RetryPolicy::bounded(
            Duration::from_millis(10),
            1.0,
            Duration::from_millis(10),
            2,
        );
        tokio::spawn(async move {
            run_inbound(&consumer, &http, &skilj_base_url, &mappings, &retry_policy).await;
        });

        // Wait until the second message has been delivered.
        for _ in 0..200 {
            tokio::time::sleep(Duration::from_millis(100)).await;
            if !mock_state.external_requests.lock().unwrap().is_empty() {
                break;
            }
        }
        let delivered: Vec<Value> = mock_state.external_requests.lock().unwrap().clone();
        assert_eq!(delivered.len(), 1, "the second message was never delivered");
        assert_eq!(delivered[0]["payload"], json!({ "orderId": "o-second" }));

        // By then the first must have been parked - reported once the
        // report endpoint recovered, before the bridge moved on.
        let parked: Vec<Value> = mock_state.parked_deliveries.lock().unwrap().clone();
        assert_eq!(
            parked.len(),
            1,
            "the first message was skipped without being parked"
        );
        assert_eq!(
            parked[0]["request"]["payload"],
            json!({ "orderId": "o-first" })
        );
    });
}

/// docs/architecture.md §174 (issue #60): partitions are
/// dispatched concurrently, one message in flight each. A message that
/// keeps failing holds up only the messages behind it in its own
/// partition: the other partition's message is delivered meanwhile, and
/// its own successor only once it has gone through.
#[test]
fn a_failing_message_holds_up_only_its_own_partition() {
    runtime().block_on(async {
        let Some(bootstrap_servers) = test_kafka().await else {
            return;
        };
        let topic = unique_topic("orders-in-partitions");
        create_topic_with_partitions(bootstrap_servers, &topic, 2).await;

        let mock_state = MockSkiljState::default();
        mock_state
            .fail_order_ids
            .lock()
            .unwrap()
            .insert("o-stuck".to_string());
        let skilj_base_url = serve_mock_skilj(mock_state.clone()).await;

        let producer: FutureProducer = ClientConfig::new()
            .set("bootstrap.servers", bootstrap_servers)
            .set("message.timeout.ms", "10000")
            .create()
            .unwrap();
        let produce = |order: &'static str, partition: i32| {
            let producer = producer.clone();
            let topic = topic.clone();
            async move {
                producer
                    .send(
                        FutureRecord::to(&topic)
                            .payload(&format!(r#"{{"orderId":"{order}"}}"#))
                            .key("k")
                            .partition(partition),
                        Duration::from_secs(10),
                    )
                    .await
                    .map_err(|(e, _)| e)
                    .unwrap();
            }
        };
        produce("o-stuck", 0).await;
        produce("o-behind", 0).await;
        let consumer: StreamConsumer = ClientConfig::new()
            .set("group.id", "test-group-partitions")
            .set("bootstrap.servers", bootstrap_servers)
            .set("session.timeout.ms", "6000")
            .set("enable.auto.commit", "false")
            .set("auto.offset.reset", "earliest")
            .create()
            .unwrap();
        consumer.subscribe(&[topic.as_str()]).unwrap();

        let mut mappings = HashMap::new();
        mappings.insert(
            topic.clone(),
            InboundMapping {
                blobs: None,
                credential: "external-token".to_string(),
                action: InboundAction::Record {
                    event_type: "OrderPlaced".to_string(),
                },
            },
        );
        let http = skilj_kafka::http_client();
        // Never parks within this test.
        let retry_policy = skilj_retry::RetryPolicy::bounded(
            Duration::from_millis(20),
            1.0,
            Duration::from_millis(20),
            100_000,
        );
        tokio::spawn(async move {
            run_inbound(&consumer, &http, &skilj_base_url, &mappings, &retry_policy).await;
        });

        // Only once the stuck message is failing does the other partition
        // get a message - so it can't have been received first.
        // See `an_inbound_message_parks_and_reports_after_exhausting_retries`
        // for the 20s budget.
        for _ in 0..200 {
            if *mock_state.refused_order_requests.lock().unwrap() > 0 {
                break;
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
        assert!(*mock_state.refused_order_requests.lock().unwrap() > 0);
        produce("o-free", 1).await;

        let delivered = |state: &MockSkiljState| -> Vec<String> {
            state
                .external_requests
                .lock()
                .unwrap()
                .iter()
                .map(|r| r["payload"]["orderId"].as_str().unwrap().to_string())
                .collect()
        };
        for _ in 0..100 {
            if !delivered(&mock_state).is_empty() {
                break;
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
        assert_eq!(delivered(&mock_state), ["o-free"]);
        // Give partition 0 time to run ahead if it wrongly would.
        tokio::time::sleep(Duration::from_millis(500)).await;
        assert_eq!(delivered(&mock_state), ["o-free"]);

        mock_state.fail_order_ids.lock().unwrap().clear();
        for _ in 0..100 {
            if delivered(&mock_state).len() == 3 {
                break;
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
        assert_eq!(delivered(&mock_state), ["o-free", "o-stuck", "o-behind"]);
        assert!(mock_state.parked_deliveries.lock().unwrap().is_empty());
    });
}

/// docs/architecture.md §174: a partition with more than
/// `INBOUND_PARTITION_BUFFER` messages waiting behind a failing one is
/// paused, and resumed once they drain. Every message still reaches skilj
/// exactly once, in offset order - pausing drops what librdkafka had
/// prefetched for the partition, and resuming must fetch again from the
/// first message not yet received, neither skipping nor repeating any.
#[test]
fn a_paused_partition_resumes_without_skipping_or_repeating_messages() {
    runtime().block_on(async {
        let Some(bootstrap_servers) = test_kafka().await else {
            return;
        };
        let topic = unique_topic("orders-in-paused");
        create_topic(bootstrap_servers, &topic).await;

        let mock_state = MockSkiljState::default();
        mock_state
            .fail_order_ids
            .lock()
            .unwrap()
            .insert("o-0".to_string());
        let skilj_base_url = serve_mock_skilj(mock_state.clone()).await;

        let producer: FutureProducer = ClientConfig::new()
            .set("bootstrap.servers", bootstrap_servers)
            .set("message.timeout.ms", "10000")
            .create()
            .unwrap();
        let count = 3 * skilj_kafka::INBOUND_PARTITION_BUFFER;
        let expected: Vec<String> = (0..count).map(|i| format!("o-{i}")).collect();
        for order in &expected {
            producer
                .send(
                    FutureRecord::to(&topic)
                        .payload(&format!(r#"{{"orderId":"{order}"}}"#))
                        .key("k"),
                    Duration::from_secs(10),
                )
                .await
                .map_err(|(e, _)| e)
                .unwrap();
        }
        let consumer: StreamConsumer = ClientConfig::new()
            .set("group.id", "test-group-paused")
            .set("bootstrap.servers", bootstrap_servers)
            .set("session.timeout.ms", "6000")
            .set("enable.auto.commit", "false")
            .set("auto.offset.reset", "earliest")
            .create()
            .unwrap();
        consumer.subscribe(&[topic.as_str()]).unwrap();

        let mut mappings = HashMap::new();
        mappings.insert(
            topic.clone(),
            InboundMapping {
                blobs: None,
                credential: "external-token".to_string(),
                action: InboundAction::Record {
                    event_type: "OrderPlaced".to_string(),
                },
            },
        );
        let http = skilj_kafka::http_client();
        let retry_policy = skilj_retry::RetryPolicy::bounded(
            Duration::from_millis(20),
            1.0,
            Duration::from_millis(20),
            100_000,
        );
        tokio::spawn(async move {
            run_inbound(&consumer, &http, &skilj_base_url, &mappings, &retry_policy).await;
        });

        for _ in 0..200 {
            if *mock_state.refused_order_requests.lock().unwrap() > 0 {
                break;
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
        assert!(*mock_state.refused_order_requests.lock().unwrap() > 0);
        // Long enough for the rest to be fetched and the partition paused.
        tokio::time::sleep(Duration::from_secs(1)).await;
        assert!(mock_state.external_requests.lock().unwrap().is_empty());

        mock_state.fail_order_ids.lock().unwrap().clear();
        let delivered = |state: &MockSkiljState| -> Vec<String> {
            state
                .external_requests
                .lock()
                .unwrap()
                .iter()
                .map(|r| r["payload"]["orderId"].as_str().unwrap().to_string())
                .collect()
        };
        for _ in 0..200 {
            if delivered(&mock_state).len() >= count {
                break;
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
        // Anything repeated would have arrived by now as well.
        tokio::time::sleep(Duration::from_millis(500)).await;
        assert_eq!(delivered(&mock_state), expected);
        // The backlog went in batches (docs/architecture.md §227).
        assert!(*mock_state.batch_calls.lock().unwrap() > 0);
    });
}

/// docs/architecture.md §227: a backlog goes to skilj in batches. A
/// message failing in the middle of one stops it there - nothing after it
/// lands - is retried on its own until it succeeds, and the rest follow
/// in order: every message exactly once, in offset order.
#[test]
fn a_message_failing_mid_batch_keeps_its_partitions_order() {
    runtime().block_on(async {
        let Some(bootstrap_servers) = test_kafka().await else {
            return;
        };
        let topic = unique_topic("orders-in-batched");
        create_topic(bootstrap_servers, &topic).await;

        let mock_state = MockSkiljState::default();
        let skilj_base_url = serve_mock_skilj(mock_state.clone()).await;
        let producer: FutureProducer = ClientConfig::new()
            .set("bootstrap.servers", bootstrap_servers)
            .set("message.timeout.ms", "10000")
            .create()
            .unwrap();
        let expected: Vec<String> = (0..40).map(|i| format!("o-{i}")).collect();
        for order in &expected {
            producer
                .send(
                    FutureRecord::to(&topic)
                        .payload(&format!(r#"{{"orderId":"{order}"}}"#))
                        .key("k"),
                    Duration::from_secs(10),
                )
                .await
                .map_err(|(e, _)| e)
                .unwrap();
        }
        mock_state
            .fail_order_ids
            .lock()
            .unwrap()
            .insert("o-20".to_string());

        let consumer: StreamConsumer = ClientConfig::new()
            .set("group.id", "test-group-batched")
            .set("bootstrap.servers", bootstrap_servers)
            .set("session.timeout.ms", "6000")
            .set("enable.auto.commit", "false")
            .set("auto.offset.reset", "earliest")
            .create()
            .unwrap();
        consumer.subscribe(&[topic.as_str()]).unwrap();
        let mut mappings = HashMap::new();
        mappings.insert(
            topic.clone(),
            InboundMapping {
                blobs: None,
                credential: "external-token".to_string(),
                action: InboundAction::Record {
                    event_type: "OrderPlaced".to_string(),
                },
            },
        );
        let http = skilj_kafka::http_client();
        let retry_policy = skilj_retry::RetryPolicy::bounded(
            Duration::from_millis(20),
            1.0,
            Duration::from_millis(20),
            100_000,
        );
        // A linger, so the first messages already form a batch.
        let batching = skilj_kafka::InboundBatching {
            max_items: 16,
            linger: Duration::from_millis(500),
        };
        tokio::spawn(async move {
            skilj_kafka::run_inbound_until_with(
                &consumer,
                &http,
                &skilj_base_url,
                &mappings,
                &retry_policy,
                batching,
                std::future::pending(),
            )
            .await;
        });

        let delivered = |state: &MockSkiljState| -> Vec<String> {
            state
                .external_requests
                .lock()
                .unwrap()
                .iter()
                .map(|r| r["payload"]["orderId"].as_str().unwrap().to_string())
                .collect()
        };
        for _ in 0..200 {
            if *mock_state.refused_order_requests.lock().unwrap() > 2 {
                break;
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
        // o-20 keeps failing: nothing after it has landed.
        assert_eq!(delivered(&mock_state), expected[..20].to_vec());

        mock_state.fail_order_ids.lock().unwrap().clear();
        for _ in 0..200 {
            if delivered(&mock_state).len() >= expected.len() {
                break;
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
        tokio::time::sleep(Duration::from_millis(500)).await;
        assert_eq!(delivered(&mock_state), expected);
        assert!(*mock_state.batch_calls.lock().unwrap() > 0);
    });
}

/// `run_outbound_until`/`run_inbound_until` return once asked
/// (docs/architecture.md §129): the outbound loop produces and acks the
/// event it was served, then - idle, with a 60 s poll interval ahead of it
/// - stops at once; the inbound loop, waiting for a message, stops too.
#[test]
fn the_run_loops_stop_when_asked() {
    runtime().block_on(async {
        let Some(bootstrap_servers) = test_kafka().await else {
            return;
        };
        let topic = unique_topic("orders-stop");
        create_topic(bootstrap_servers, &topic).await;
        let mock_state = MockSkiljState::default();
        let skilj_base_url = serve_mock_skilj(mock_state.clone()).await;
        enqueue(
            &mock_state,
            "read-token",
            "OrderPlaced",
            [json!({
                "sequence": 9,
                "eventType": "OrderPlaced",
                "payload": { "orderId": "o-9" },
                "tags": [],
                "metadata": { "correlationId": null, "causationId": null },
            })],
        );
        let producer: FutureProducer = ClientConfig::new()
            .set("bootstrap.servers", bootstrap_servers)
            .set("message.timeout.ms", "10000")
            .create()
            .unwrap();
        let mappings = vec![OutboundMapping {
            event_type: "OrderPlaced".to_string(),
            credential: "read-token".to_string(),
            destination: topic.clone(),
            key_tag_key: None,
            partition: None,
        }];
        let (stop_outbound, stopped) = tokio::sync::oneshot::channel::<()>();
        let outbound = tokio::spawn({
            let skilj_base_url = skilj_base_url.clone();
            async move {
                run_outbound_until(
                    &skilj_base_url,
                    &producer,
                    &mappings,
                    Duration::from_secs(60),
                    &skilj_retry::RetryPolicy::default(),
                    async {
                        let _ = stopped.await;
                    },
                )
                .await;
            }
        });
        for _ in 0..150 {
            if !mock_state.acked.lock().unwrap().is_empty() {
                break;
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
        assert_eq!(mock_state.acked.lock().unwrap().as_slice(), &[9]);
        stop_outbound.send(()).unwrap();
        tokio::time::timeout(Duration::from_secs(5), outbound)
            .await
            .expect("run_outbound_until must return once asked")
            .unwrap();

        let consumer: StreamConsumer = ClientConfig::new()
            .set("group.id", "test-group-stop")
            .set("bootstrap.servers", bootstrap_servers)
            .set("session.timeout.ms", "6000")
            .set("enable.auto.commit", "false")
            .set("auto.offset.reset", "latest")
            .create()
            .unwrap();
        consumer.subscribe(&[topic.as_str()]).unwrap();
        let (stop_inbound, stopped) = tokio::sync::oneshot::channel::<()>();
        let inbound = tokio::spawn(async move {
            run_inbound_until(
                &consumer,
                &skilj_kafka::http_client(),
                &skilj_base_url,
                &HashMap::new(),
                &skilj_retry::RetryPolicy::default(),
                async {
                    let _ = stopped.await;
                },
            )
            .await;
        });
        tokio::time::sleep(Duration::from_millis(500)).await;
        stop_inbound.send(()).unwrap();
        tokio::time::timeout(Duration::from_secs(5), inbound)
            .await
            .expect("run_inbound_until must return once asked")
            .unwrap();
    });
}

/// docs/architecture.md §144: a message that isn't JSON is parked on its
/// first failure - no retry can make it JSON - and the parked request
/// keeps its raw content, not a `null`.
#[test]
fn a_non_json_message_is_parked_at_once_with_its_raw_content() {
    runtime().block_on(async {
        let Some(bootstrap_servers) = test_kafka().await else {
            return;
        };
        let topic = unique_topic("orders-in-malformed");
        create_topic(bootstrap_servers, &topic).await;

        let mock_state = MockSkiljState::default();
        let skilj_base_url = serve_mock_skilj(mock_state.clone()).await;

        let producer: FutureProducer = ClientConfig::new()
            .set("bootstrap.servers", bootstrap_servers)
            .set("message.timeout.ms", "10000")
            .create()
            .unwrap();
        let consumer: StreamConsumer = ClientConfig::new()
            .set("group.id", "test-group-malformed")
            .set("bootstrap.servers", bootstrap_servers)
            .set("session.timeout.ms", "6000")
            .set("enable.auto.commit", "false")
            .set("auto.offset.reset", "earliest")
            .create()
            .unwrap();
        consumer.subscribe(&[topic.as_str()]).unwrap();

        producer
            .send(
                FutureRecord::to(&topic).payload("not json {").key("k"),
                Duration::from_secs(10),
            )
            .await
            .map_err(|(e, _)| e)
            .unwrap();

        let mut mappings = HashMap::new();
        mappings.insert(
            topic.clone(),
            InboundMapping {
                blobs: None,
                credential: "external-token".to_string(),
                action: InboundAction::Record {
                    event_type: "OrderPlaced".to_string(),
                },
            },
        );

        let http = skilj_kafka::http_client();
        // Retried, this would take 20 s and five attempts to park.
        let retry_policy = skilj_retry::RetryPolicy::bounded(
            Duration::from_secs(5),
            1.0,
            Duration::from_secs(5),
            5,
        );
        tokio::spawn(async move {
            run_inbound(&consumer, &http, &skilj_base_url, &mappings, &retry_policy).await;
        });

        let mut parked = None;
        for _ in 0..200 {
            tokio::time::sleep(Duration::from_millis(100)).await;
            if let Some(p) = mock_state.parked_deliveries.lock().unwrap().first() {
                parked = Some(p.clone());
                break;
            }
        }
        let parked = parked.expect("run_inbound must have parked the malformed message");
        assert_eq!(parked["attemptCount"], json!(1));
        assert_eq!(parked["request"]["payload"], json!("not json {"));
        assert!(mock_state.external_requests.lock().unwrap().is_empty());
    });
}

/// Benchmark, not a check (docs/architecture.md §192): `produce_once`
/// produces one record at a time and waits for it, so the producer's
/// `linger.ms` is paid on every event rather than amortized over a
/// batch. Runs 500 events, with a ~600-byte JSON payload, through
/// `produce_once` against the mock skilj server for each producer
/// configuration and prints events/s. Run it with
/// `cargo test --release -p skilj-kafka --test kafka_bridge
/// producer_settings_throughput -- --ignored --nocapture`.
#[test]
#[ignore = "benchmark; run explicitly"]
fn producer_settings_throughput() {
    runtime().block_on(async {
        let Some(bootstrap_servers) = test_kafka().await else {
            return;
        };
        let configs: &[(&str, &[(&str, &str)])] = &[
            ("librdkafka defaults (linger.ms=5)", &[]),
            ("linger.ms=0", &[("linger.ms", "0")]),
            (
                "idempotence + lz4 (linger.ms=5)",
                &[("enable.idempotence", "true"), ("compression.type", "lz4")],
            ),
            (
                "idempotence + lz4 + linger.ms=0",
                &[
                    ("enable.idempotence", "true"),
                    ("compression.type", "lz4"),
                    ("linger.ms", "0"),
                ],
            ),
        ];
        const EVENTS: i64 = 500;
        let filler = "x".repeat(500);
        for round in 1..=2 {
            for (name, settings) in configs {
                let topic = unique_topic("bench");
                create_topic(bootstrap_servers, &topic).await;
                let mock_state = MockSkiljState::default();
                let skilj_base_url = serve_mock_skilj(mock_state.clone()).await;
                let token = "read-token".to_string();
                let events: VecDeque<Value> = (1..=EVENTS)
                    .map(|sequence| {
                        json!({
                            "sequence": sequence,
                            "eventType": "OrderPlaced",
                            "payload": { "orderId": format!("o-{sequence}"), "note": filler },
                            "tags": [{ "key": "order", "value": format!("o-{}", sequence % 10) }],
                            "metadata": { "correlationId": null, "causationId": null },
                        })
                    })
                    .collect();
                enqueue(&mock_state, &token, "OrderPlaced", events);

                let mut config = ClientConfig::new();
                config
                    .set("bootstrap.servers", bootstrap_servers)
                    .set("message.timeout.ms", "10000");
                for (key, value) in *settings {
                    config.set(*key, *value);
                }
                let producer: FutureProducer = config.create().unwrap();
                let mapping = OutboundMapping {
                    event_type: "OrderPlaced".to_string(),
                    credential: token,
                    destination: topic,
                    key_tag_key: Some("order".to_string()),
                    partition: None,
                };
                let http = skilj_kafka::http_client();
                let retry_policy = skilj_retry::RetryPolicy::default();
                let mut retry_state = None;
                let started = std::time::Instant::now();
                let mut produced = 0;
                while produced < EVENTS as usize {
                    produced += produce_once(
                        &http,
                        &skilj_base_url,
                        &producer,
                        &mapping,
                        &retry_policy,
                        &mut retry_state,
                    )
                    .await
                    .unwrap();
                }
                let elapsed = started.elapsed();
                println!(
                    "round {round}: {name}: {EVENTS} events in {:.2}s, {:.0} events/s",
                    elapsed.as_secs_f64(),
                    EVENTS as f64 / elapsed.as_secs_f64()
                );
            }
        }
    });
}

#[test]
fn an_unparkable_inbound_message_is_moved_past_without_wedging_the_partition() {
    runtime().block_on(async {
        let Some(bootstrap_servers) = test_kafka().await else {
            return;
        };
        let topic = unique_topic("orders-in-unparkable");
        create_topic(bootstrap_servers, &topic).await;
        let mock_state = MockSkiljState::default();
        let skilj_base_url = serve_mock_skilj(mock_state.clone()).await;
        let producer: FutureProducer = ClientConfig::new()
            .set("bootstrap.servers", bootstrap_servers)
            .set("message.timeout.ms", "10000")
            .create()
            .unwrap();
        let consumer: StreamConsumer = ClientConfig::new()
            .set("group.id", "test-group-unparkable")
            .set("bootstrap.servers", bootstrap_servers)
            .set("session.timeout.ms", "6000")
            .set("enable.auto.commit", "false")
            .set("auto.offset.reset", "earliest")
            .create()
            .unwrap();
        consumer.subscribe(&[topic.as_str()]).unwrap();
        for order in ["o-unparkable", "o-after"] {
            producer
                .send(
                    FutureRecord::to(&topic)
                        .payload(&json!({ "orderId": order }).to_string())
                        .key("k"),
                    Duration::from_secs(10),
                )
                .await
                .map_err(|(e, _)| e)
                .unwrap();
        }
        let mut mappings = HashMap::new();
        mappings.insert(
            topic.clone(),
            InboundMapping {
                blobs: None,
                credential: "external-token".to_string(),
                action: InboundAction::Record {
                    event_type: "OrderPlaced".to_string(),
                },
            },
        );
        let http = skilj_kafka::http_client();
        let retry_policy = skilj_retry::RetryPolicy::bounded(
            Duration::from_millis(10),
            1.0,
            Duration::from_millis(10),
            2,
        );
        tokio::spawn(async move {
            run_inbound(&consumer, &http, &skilj_base_url, &mappings, &retry_policy).await;
        });
        let mut through = false;
        for _ in 0..200 {
            tokio::time::sleep(Duration::from_millis(100)).await;
            if !mock_state.external_requests.lock().unwrap().is_empty() {
                through = true;
                break;
            }
        }
        assert!(
            through,
            "the message after an unparkable refusal must go through"
        );
        assert_eq!(
            mock_state.external_requests.lock().unwrap()[0]["payload"]["orderId"],
            json!("o-after")
        );
        assert_eq!(mock_state.unparkable_reports.lock().unwrap().len(), 1);
        assert!(mock_state.parked_deliveries.lock().unwrap().is_empty());
    });
}

/// Issue #276 part 3: when the active `in_flight.next()` branch finishes a
/// 32-message single-partition batch, it must write one `__consumer_offsets`
/// commit record for offset 32 rather than one per message.
#[test]
fn a_completed_inbound_batch_writes_at_most_one_consumer_offsets_record() {
    runtime().block_on(async {
        let Some(bootstrap_servers) = test_kafka().await else {
            return;
        };
        let topic = unique_topic("orders-in-commit-once");
        let group_id = unique_topic("test-group-commit-once");
        create_topic(bootstrap_servers, &topic).await;

        let mock_state = MockSkiljState::default();
        let skilj_base_url = serve_mock_skilj(mock_state.clone()).await;

        let producer: FutureProducer = ClientConfig::new()
            .set("bootstrap.servers", bootstrap_servers)
            .set("message.timeout.ms", "10000")
            .set("linger.ms", "0")
            .create()
            .unwrap();
        let expected: Vec<String> = (0..32).map(|i| format!("o-{i}")).collect();
        for order in &expected {
            producer
                .send(
                    FutureRecord::to(&topic)
                        .payload(&json!({ "orderId": order }).to_string())
                        .key("k"),
                    Duration::from_secs(10),
                )
                .await
                .map_err(|(e, _)| e)
                .unwrap();
        }

        let before = snapshot_consumer_offsets_watermarks(bootstrap_servers).await;

        let consumer: Arc<StreamConsumer> = Arc::new(
            ClientConfig::new()
                .set("group.id", &group_id)
                .set("bootstrap.servers", bootstrap_servers)
                .set("session.timeout.ms", "6000")
                .set("enable.auto.commit", "false")
                .set("auto.offset.reset", "earliest")
                .create()
                .unwrap(),
        );
        consumer.subscribe(&[topic.as_str()]).unwrap();

        let mut mappings = HashMap::new();
        mappings.insert(
            topic.clone(),
            InboundMapping {
                blobs: None,
                credential: "external-token".to_string(),
                action: InboundAction::Record {
                    event_type: "OrderPlaced".to_string(),
                },
            },
        );
        let http = skilj_kafka::http_client();
        let retry_policy = skilj_retry::RetryPolicy::bounded(
            Duration::from_millis(20),
            1.0,
            Duration::from_millis(20),
            10,
        );
        let batching = skilj_kafka::InboundBatching {
            max_items: 32,
            linger: Duration::from_millis(500),
        };
        let (stop_tx, stop_rx) = tokio::sync::oneshot::channel::<()>();
        let task = tokio::spawn({
            let consumer = consumer.clone();
            async move {
                skilj_kafka::run_inbound_until_with(
                    &consumer,
                    &http,
                    &skilj_base_url,
                    &mappings,
                    &retry_policy,
                    batching,
                    async {
                        let _ = stop_rx.await;
                    },
                )
                .await;
            }
        });

        // Wait for broker-confirmed offset 32 while the loop is still active so
        // this exercises the active `in_flight.next()` branch rather than shutdown.
        wait_for_broker_committed_offsets(
            consumer.clone(),
            &topic,
            &[(0, 32)],
            Duration::from_secs(20),
        )
        .await;

        stop_tx.send(()).unwrap();
        tokio::time::timeout(Duration::from_secs(5), task)
            .await
            .expect("run_inbound_until_with must stop promptly")
            .unwrap();

        assert_eq!(delivered_order_ids(&mock_state), expected);
        assert_eq!(*mock_state.batch_calls.lock().unwrap(), 1);
        let commit_records =
            read_consumer_offsets_commit_count(bootstrap_servers, &group_id, &topic, &before).await;
        assert_eq!(
            commit_records, 1,
            "completed 32-message batch must write exactly one __consumer_offsets record"
        );
    });
}

/// Issue #276 part 3: when shutdown interrupts a batch with
/// `[Commit(0..7), Stopped(8)]`, the post-stop drain loop must write one
/// `__consumer_offsets` record at offset 8, never commit past `o-8`, and a
/// restarted consumer in the same group must replay exactly `[o-8..o-11]`.
#[test]
fn a_post_stop_drain_commits_highest_contiguous_offset_once_and_replays_stopped() {
    runtime().block_on(async {
        let Some(bootstrap_servers) = test_kafka().await else {
            return;
        };
        let topic = unique_topic("orders-in-drain-commit-once");
        let group_id = unique_topic("test-group-drain-commit-once");
        create_topic(bootstrap_servers, &topic).await;

        let mock_state = MockSkiljState::default();
        mock_state
            .fail_order_ids
            .lock()
            .unwrap()
            .insert("o-8".to_string());
        let skilj_base_url = serve_mock_skilj(mock_state.clone()).await;

        let producer: FutureProducer = ClientConfig::new()
            .set("bootstrap.servers", bootstrap_servers)
            .set("message.timeout.ms", "10000")
            .set("linger.ms", "0")
            .create()
            .unwrap();
        let expected: Vec<String> = (0..12).map(|i| format!("o-{i}")).collect();
        for order in &expected {
            producer
                .send(
                    FutureRecord::to(&topic)
                        .payload(&json!({ "orderId": order }).to_string())
                        .key("k"),
                    Duration::from_secs(10),
                )
                .await
                .map_err(|(e, _)| e)
                .unwrap();
        }

        let before = snapshot_consumer_offsets_watermarks(bootstrap_servers).await;

        let consumer1: Arc<StreamConsumer> = Arc::new(
            ClientConfig::new()
                .set("group.id", &group_id)
                .set("bootstrap.servers", bootstrap_servers)
                .set("session.timeout.ms", "6000")
                .set("enable.auto.commit", "false")
                .set("auto.offset.reset", "earliest")
                .create()
                .unwrap(),
        );
        consumer1.subscribe(&[topic.as_str()]).unwrap();

        let make_mappings = || {
            let mut mappings = HashMap::new();
            mappings.insert(
                topic.clone(),
                InboundMapping {
                    blobs: None,
                    credential: "external-token".to_string(),
                    action: InboundAction::Record {
                        event_type: "OrderPlaced".to_string(),
                    },
                },
            );
            mappings
        };
        let http = skilj_kafka::http_client();
        let retry_policy = skilj_retry::RetryPolicy::bounded(
            Duration::from_secs(5),
            1.0,
            Duration::from_secs(5),
            10,
        );
        let batching = skilj_kafka::InboundBatching {
            max_items: 12,
            linger: Duration::from_millis(500),
        };
        let (stop_tx, stop_rx) = tokio::sync::oneshot::channel::<()>();
        let task1 = tokio::spawn({
            let consumer = consumer1.clone();
            let skilj_base_url = skilj_base_url.clone();
            let mappings = make_mappings();
            let http = http.clone();
            async move {
                skilj_kafka::run_inbound_until_with(
                    &consumer,
                    &http,
                    &skilj_base_url,
                    &mappings,
                    &retry_policy,
                    batching,
                    async {
                        let _ = stop_rx.await;
                    },
                )
                .await;
            }
        });

        wait_for_order_refusal(&mock_state, Duration::from_secs(20)).await;
        stop_tx.send(()).unwrap();
        tokio::time::timeout(Duration::from_secs(5), task1)
            .await
            .expect("run_inbound_until_with must finish draining once stopped")
            .unwrap();

        wait_for_broker_committed_offsets(
            consumer1.clone(),
            &topic,
            &[(0, 8)],
            Duration::from_secs(20),
        )
        .await;
        assert_eq!(delivered_order_ids(&mock_state), expected[..8].to_vec());

        // Capture the drain commit count before consumer 2 commits offset 12,
        // and assert it last so the full replay check always runs on old code.
        let drain_commit_records =
            read_consumer_offsets_commit_count(bootstrap_servers, &group_id, &topic, &before).await;

        drop(consumer1);
        mock_state.fail_order_ids.lock().unwrap().clear();

        let consumer2: Arc<StreamConsumer> = Arc::new(
            ClientConfig::new()
                .set("group.id", &group_id)
                .set("bootstrap.servers", bootstrap_servers)
                .set("session.timeout.ms", "6000")
                .set("enable.auto.commit", "false")
                .set("auto.offset.reset", "latest")
                .create()
                .unwrap(),
        );
        consumer2.subscribe(&[topic.as_str()]).unwrap();

        let (stop2_tx, stop2_rx) = tokio::sync::oneshot::channel::<()>();
        let task2 = tokio::spawn({
            let consumer = consumer2.clone();
            let mappings = make_mappings();
            async move {
                skilj_kafka::run_inbound_until_with(
                    &consumer,
                    &http,
                    &skilj_base_url,
                    &mappings,
                    &retry_policy,
                    batching,
                    async {
                        let _ = stop2_rx.await;
                    },
                )
                .await;
            }
        });

        wait_for_broker_committed_offsets(
            consumer2.clone(),
            &topic,
            &[(0, 12)],
            Duration::from_secs(20),
        )
        .await;
        stop2_tx.send(()).unwrap();
        tokio::time::timeout(Duration::from_secs(5), task2)
            .await
            .expect("second consumer must stop promptly")
            .unwrap();

        assert_eq!(
            delivered_order_ids(&mock_state),
            expected,
            "restarted consumer must replay exactly o-8..o-11 after commit at offset 8"
        );
        assert_eq!(
            drain_commit_records, 1,
            "post-stop drain of [Commit(0..7), Stopped(8)] must write exactly one __consumer_offsets record"
        );
    });
}

/// Issue #276 part 3: when shutdown interrupts a batch whose very first
/// message (`o-0`) is `Handled::Stopped`, no offset commit may be written.
#[test]
fn a_post_stop_drain_with_first_message_stopped_writes_no_commit_record() {
    runtime().block_on(async {
        let Some(bootstrap_servers) = test_kafka().await else {
            return;
        };
        let topic = unique_topic("orders-in-leading-stopped");
        let group_id = unique_topic("test-group-leading-stopped");
        create_topic(bootstrap_servers, &topic).await;

        let mock_state = MockSkiljState::default();
        mock_state
            .fail_order_ids
            .lock()
            .unwrap()
            .insert("o-0".to_string());
        let skilj_base_url = serve_mock_skilj(mock_state.clone()).await;

        let producer: FutureProducer = ClientConfig::new()
            .set("bootstrap.servers", bootstrap_servers)
            .set("message.timeout.ms", "10000")
            .set("linger.ms", "0")
            .create()
            .unwrap();
        for i in 0..4 {
            producer
                .send(
                    FutureRecord::to(&topic)
                        .payload(&json!({ "orderId": format!("o-{i}") }).to_string())
                        .key("k"),
                    Duration::from_secs(10),
                )
                .await
                .map_err(|(e, _)| e)
                .unwrap();
        }

        let before = snapshot_consumer_offsets_watermarks(bootstrap_servers).await;

        let consumer: Arc<StreamConsumer> = Arc::new(
            ClientConfig::new()
                .set("group.id", &group_id)
                .set("bootstrap.servers", bootstrap_servers)
                .set("session.timeout.ms", "6000")
                .set("enable.auto.commit", "false")
                .set("auto.offset.reset", "earliest")
                .create()
                .unwrap(),
        );
        consumer.subscribe(&[topic.as_str()]).unwrap();

        let mut mappings = HashMap::new();
        mappings.insert(
            topic.clone(),
            InboundMapping {
                blobs: None,
                credential: "external-token".to_string(),
                action: InboundAction::Record {
                    event_type: "OrderPlaced".to_string(),
                },
            },
        );
        let http = skilj_kafka::http_client();
        let retry_policy = skilj_retry::RetryPolicy::bounded(
            Duration::from_secs(5),
            1.0,
            Duration::from_secs(5),
            10,
        );
        let batching = skilj_kafka::InboundBatching {
            max_items: 4,
            linger: Duration::from_millis(500),
        };
        let (stop_tx, stop_rx) = tokio::sync::oneshot::channel::<()>();
        let task = tokio::spawn({
            let consumer = consumer.clone();
            async move {
                skilj_kafka::run_inbound_until_with(
                    &consumer,
                    &http,
                    &skilj_base_url,
                    &mappings,
                    &retry_policy,
                    batching,
                    async {
                        let _ = stop_rx.await;
                    },
                )
                .await;
            }
        });

        wait_for_order_refusal(&mock_state, Duration::from_secs(20)).await;
        stop_tx.send(()).unwrap();
        tokio::time::timeout(Duration::from_secs(5), task)
            .await
            .expect("run_inbound_until_with must finish draining once stopped")
            .unwrap();

        tokio::time::sleep(Duration::from_millis(200)).await;

        let mut tpl = TopicPartitionList::new();
        tpl.add_partition(&topic, 0);
        let fetched = tokio::task::spawn_blocking({
            let consumer = consumer.clone();
            move || consumer.committed_offsets(tpl, Duration::from_secs(5))
        })
        .await
        .expect("committed_offsets task panicked")
        .expect("committed_offsets query failed");
        let committed = fetched
            .find_partition(&topic, 0)
            .expect("partition 0 must appear in committed_offsets result")
            .offset();
        assert_eq!(committed, Offset::Invalid);
        assert!(delivered_order_ids(&mock_state).is_empty());

        let commit_records =
            read_consumer_offsets_commit_count(bootstrap_servers, &group_id, &topic, &before).await;
        assert_eq!(commit_records, 0);
    });
}
