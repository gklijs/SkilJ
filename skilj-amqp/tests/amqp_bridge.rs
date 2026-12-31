//! End-to-end proof of `skilj_amqp::produce_once`/`dispatch_inbound_message`
//! against a real, ephemeral AMQP 1.0 broker (Apache ActiveMQ Artemis,
//! `apache/artemis:latest-alpine` - no dedicated `testcontainers-modules`
//! feature exists for any AMQP broker, so a plain `GenericImage` is
//! used directly), neither mocked at the protocol level it matters for.
//! The skilj *side* is a small local mock server, the identical "wire
//! protocol only, no real skilj crate" shape
//! `skilj-kafka/tests/kafka_bridge.rs`/`skilj-temporal/tests/temporal_bridge.rs`
//! already use - skilj's own wire contracts are each already
//! exhaustively tested elsewhere; this crate's own job is proving it
//! calls them correctly with real AMQP 1.0 deliveries on the other end.
//!
//! One shared, ephemeral broker for the whole file (`OnceCell`, the
//! identical shape `skilj-kafka/tests/kafka_bridge.rs`'s own `TEST_KAFKA`
//! already settled on after a first draft's one-container-per-test
//! version genuinely starved this sandbox's Docker daemon under
//! `cargo test`'s default parallelism - not repeating that mistake
//! here). Artemis started with `ANONYMOUS_LOGIN=true` - no credentials
//! needed, this bridge's own authentication story is a deployment
//! concern for whoever configures a real broker URL, not something
//! these tests need to exercise.
//!
//! Needs a reachable Docker daemon - see CONTRIBUTING.md's own note on
//! the `DOCKER_HOST` quirk this can hit on WSL. Skips gracefully, the
//! same tolerance every other real-external-dependency test in this
//! workspace already has, if Docker isn't reachable at all.
#![expect(
    clippy::unwrap_used,
    reason = "integration test helpers; allow-unwrap-in-tests skips only #[test] fns and #[cfg(test)] modules"
)]

use axum::extract::State;
use axum::http::{HeaderMap, StatusCode};
use axum::routing::{get, post};
use axum::{Json, Router};
use fe2o3_amqp::link::receiver::CreditMode;
use fe2o3_amqp::types::messaging::{Data, Message, MessageId, Properties};
use fe2o3_amqp::{Connection, Receiver, Sender, Session};
use serde_json::{json, Value};
use skilj_amqp::{
    dispatch_inbound_message, produce_once, run_inbound, run_inbound_until, run_outbound_until,
    InboundAction, InboundMapping, InboundMessageMeta, OutboundMapping,
};
use std::sync::{Arc, Mutex};
use std::time::Duration;
use testcontainers::core::{ContainerPort, WaitFor};
use testcontainers::runners::AsyncRunner;
use testcontainers::{ContainerAsync, GenericImage, ImageExt};

fn runtime() -> &'static tokio::runtime::Runtime {
    static RUNTIME: std::sync::OnceLock<tokio::runtime::Runtime> = std::sync::OnceLock::new();
    RUNTIME.get_or_init(|| {
        tokio::runtime::Runtime::new().expect("failed to build a tokio runtime for these tests")
    })
}

// --- provisioning: one shared, ephemeral Artemis broker for the whole
// file - see this file's own doc comment for why.

struct TestBroker {
    url: String,
    _container: ContainerAsync<GenericImage>,
}

static TEST_BROKER: tokio::sync::OnceCell<Option<TestBroker>> = tokio::sync::OnceCell::const_new();

async fn test_broker() -> Option<&'static str> {
    TEST_BROKER
        .get_or_init(provision_broker)
        .await
        .as_ref()
        .map(|b| b.url.as_str())
}

async fn provision_broker() -> Option<TestBroker> {
    let image = GenericImage::new("apache/artemis", "latest-alpine")
        .with_exposed_port(ContainerPort::Tcp(61616))
        .with_wait_for(WaitFor::message_on_stdout("AMQ221007"))
        .with_env_var("ANONYMOUS_LOGIN", "true");
    let container = match image.start().await {
        Ok(container) => {
            skilj_test_support::remove_container_on_exit(container.id());
            container
        }
        Err(e) => {
            eprintln!(
                "skipping: starting the ephemeral Artemis container failed \
                 (no reachable Docker daemon, most likely - see CONTRIBUTING.md's \
                 own DOCKER_HOST note): {e}"
            );
            return None;
        }
    };
    // Not 127.0.0.1: from inside a container (CI's job container), the
    // broker's mapped port is on the Docker host, which `get_host`
    // answers with the bridge network's gateway.
    let host = match container.get_host().await {
        Ok(host) => host,
        Err(e) => {
            eprintln!("skipping: getting the Artemis container's own host failed: {e}");
            return None;
        }
    };
    let port = match container
        .get_host_port_ipv4(ContainerPort::Tcp(61616))
        .await
    {
        Ok(port) => port,
        Err(e) => {
            eprintln!("skipping: getting the Artemis container's own mapped port failed: {e}");
            return None;
        }
    };
    Some(TestBroker {
        url: format!("amqp://{host}:{port}"),
        _container: container,
    })
}

/// A real `Connection`/`Session` pair against the shared test broker -
/// each test opens its own, cheap enough not to need sharing the way
/// the broker container itself does. Returns *both* handles - dropping
/// `ConnectionHandle` closes the connection (it implements `Drop`
/// exactly for that), so a caller that only keeps the `SessionHandle`
/// around finds every operation on it failing with
/// `SessionStopped(ConnectionStopped(Closed))` as soon as the
/// now-dropped `Connection` tears the whole thing down - confirmed by
/// testing, not assumed: this is exactly the failure every test in this
/// file hit on a first draft that returned only the session.
async fn connect(
    url: &str,
    name: &str,
) -> (
    fe2o3_amqp::connection::ConnectionHandle<()>,
    fe2o3_amqp::session::SessionHandle<()>,
) {
    // Retried briefly: under load (a full workspace run, several broker
    // containers starting at once) the broker's port can be up before it
    // accepts AMQP connections, which failed every test in this file at
    // once (docs/architecture.md §146).
    let mut attempt = 0;
    let mut connection = loop {
        attempt += 1;
        match Connection::open(name, url).await {
            Ok(connection) => break connection,
            Err(e) if attempt < 20 => {
                eprintln!("connecting to Artemis (attempt {attempt}) failed, retrying: {e}");
                tokio::time::sleep(Duration::from_millis(500)).await;
            }
            Err(e) => panic!("connecting to the ephemeral Artemis broker must succeed: {e}"),
        }
    };
    let session = Session::begin(&mut connection)
        .await
        .expect("beginning a session must succeed");
    (connection, session)
}

// --- mock skilj server: consume/ack (outbound), external/trigger (inbound) ---

type TriggerRequest = (Value, Option<String>);

#[derive(Clone, Default)]
struct MockSkiljState {
    /// How many batch calls (docs/architecture.md §227) this mock got.
    batch_calls: Arc<Mutex<usize>>,
    queues: Arc<Mutex<std::collections::HashMap<String, std::collections::VecDeque<Value>>>>,
    event_types: Arc<Mutex<std::collections::HashMap<String, String>>>,
    acked: Arc<Mutex<Vec<i64>>>,
    /// The highest sequence acknowledged so far per bearer credential -
    /// a lower one is refused with 409, the real server's own
    /// `acknowledgement_regresses` (a read cursor never moves backwards).
    ack_cursors: Arc<Mutex<std::collections::HashMap<String, i64>>>,
    external_requests: Arc<Mutex<Vec<Value>>>,
    /// The `Idempotency-Key` header of each `external_requests` entry.
    external_request_keys: Arc<Mutex<Vec<Option<String>>>>,
    trigger_requests: Arc<Mutex<Vec<TriggerRequest>>>,
    /// issue #21 - `POST /v1/events/external` returns a 500
    /// while this is `> 0`, decrementing it each time - see
    /// `skilj-kafka/tests/kafka_bridge.rs`'s own identical fields.
    fail_external_requests: Arc<Mutex<usize>>,
    fail_acks: Arc<Mutex<usize>>,
    parked_deliveries: Arc<Mutex<Vec<Value>>>,
    unparkable_reports: Arc<Mutex<Vec<Value>>>,
    /// `POST /v1/parked-deliveries` itself returns a 500 while this is
    /// `> 0` (docs/architecture.md §98).
    fail_parked_reports: Arc<Mutex<usize>>,
}

async fn get_events_consume(
    State(state): State<MockSkiljState>,
    headers: HeaderMap,
) -> Json<Value> {
    let token = bearer_token(&headers);
    // issue #21 - peeks rather than drains, so a manual-ack
    // caller that fails to ack gets the identical still-unacked event(s)
    // back on its next GET - see `skilj-kafka/tests/kafka_bridge.rs`'s
    // own identical change.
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
    headers: HeaderMap,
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
            StatusCode::FORBIDDEN,
            Json(json!({ "code": "grant_scope_mismatch", "message": "scope mismatch" })),
        );
    }
    {
        let mut remaining = state.fail_external_requests.lock().unwrap();
        if *remaining > 0 {
            *remaining -= 1;
            return (StatusCode::INTERNAL_SERVER_ERROR, Json(Value::Null));
        }
    }
    state.external_requests.lock().unwrap().push(body);
    state.external_request_keys.lock().unwrap().push(
        headers
            .get("idempotency-key")
            .and_then(|v| v.to_str().ok())
            .map(str::to_string),
    );
    (
        StatusCode::CREATED,
        Json(json!({ "sequence": 1, "redelivered": false })),
    )
}

async fn post_parked_deliveries(
    State(state): State<MockSkiljState>,
    Json(body): Json<Value>,
) -> (StatusCode, Json<Value>) {
    if body["request"]["payload"]["orderId"] == json!("o-unparkable") {
        state.unparkable_reports.lock().unwrap().push(body);
        return (
            StatusCode::FORBIDDEN,
            Json(json!({ "code": "grant_scope_mismatch", "message": "scope mismatch" })),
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
    events: impl Into<std::collections::VecDeque<Value>>,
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
            post_events_external(State(state.clone()), headers, Json(item)).await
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

fn unique_address(prefix: &str) -> String {
    format!(
        "{prefix}-{}",
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    )
}

/// The outbound scenario: a skilj `OrderPlaced` event, tagged with a
/// real `order` DCB tag, gets sent to a real Artemis address with that
/// tag's own value as the message's own `group-id`, and its skilj
/// sequence number as `group-sequence` - proving `produce_once` actually
/// talks to a real AMQP 1.0 broker correctly. Received back with a real
/// `Receiver` to verify the payload and properties round-trip exactly,
/// and the mock skilj server's own `/consume/ack` was called only
/// *after* the send succeeded.
#[test]
fn an_order_placed_event_is_sent_with_its_own_tag_as_the_group_id() {
    runtime().block_on(async {
        let Some(url) = test_broker().await else {
            return;
        };
        let address = unique_address("orders");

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

        let (_send_conn, mut send_session) = connect(url, "sender-conn").await;
        let mut sender = Sender::attach(&mut send_session, "sender-link", address.as_str())
            .await
            .unwrap();
        let (_recv_conn, mut recv_session) = connect(url, "receiver-conn").await;
        let mut receiver = Receiver::attach(&mut recv_session, "receiver-link", address.as_str())
            .await
            .unwrap();

        let mapping = OutboundMapping {
            event_type: "OrderPlaced".to_string(),
            credential: token,
            destination: address.clone(),
            key_tag_key: Some("order".to_string()),
            partition: None,
        };
        let http = skilj_amqp::http_client();
        let retry_policy = skilj_retry::RetryPolicy::default();
        let mut retry_state = None;
        let served = produce_once(
            &http,
            &skilj_base_url,
            &mut sender,
            &mapping,
            &retry_policy,
            &mut retry_state,
        )
        .await
        .unwrap();
        assert_eq!(served, 1);

        let delivery = tokio::time::timeout(Duration::from_secs(15), receiver.recv::<Data>())
            .await
            .expect("must receive the sent message within 15s")
            .unwrap();
        receiver.accept(&delivery).await.unwrap();

        let properties = delivery.message().properties.as_ref().unwrap();
        assert_eq!(properties.group_id.as_deref(), Some("o-42"));
        assert_eq!(properties.group_sequence, Some(7));
        let payload: Value = serde_json::from_slice(delivery.body().0.as_ref()).unwrap();
        assert_eq!(payload, json!({ "orderId": "o-42" }));
        // issue #18 - the event's own correlation_id round-trips
        // as AMQP 1.0's real standard correlation-id property, distinct
        // from group_id above (derived from the unrelated `order` DCB
        // tag). No causation_id application-property at all -
        // `causationId: null` on the consumed event means nothing is
        // sent, not an empty-string property.
        assert_eq!(
            properties.correlation_id,
            Some(MessageId::String("corr-42".to_string()))
        );
        assert!(delivery.message().application_properties.is_none());

        assert_eq!(
            mock_state.acked.lock().unwrap().as_slice(),
            &[7],
            "skilj must have been acked for sequence 7 after the real AMQP send succeeded"
        );
    });
}

/// The inbound `Record` scenario: a real message sent with real
/// `group-id`/`group-sequence` properties (as an upstream, non-skilj
/// sender would), received back with a real `Receiver`, and dispatched
/// through `dispatch_inbound_message` exactly as `run_inbound` would -
/// proving the `Idempotency-Key` sent to skilj is genuinely read from
/// this message's own real AMQP properties, not synthesised. A key, not a
/// `dedupe` cursor: a watermark over the group would drop a message
/// redelivered after later ones (docs/architecture.md §175). Without a
/// group, `message-id` is the key.
#[test]
fn an_inbound_record_message_carries_its_own_real_group_id_and_sequence_as_key() {
    runtime().block_on(async {
        let Some(url) = test_broker().await else {
            return;
        };
        let address = unique_address("orders-in");

        let mock_state = MockSkiljState::default();
        let skilj_base_url = serve_mock_skilj(mock_state.clone()).await;

        let (_send_conn, mut send_session) = connect(url, "sender-conn").await;
        let mut sender = Sender::attach(&mut send_session, "sender-link", address.as_str())
            .await
            .unwrap();
        let (_recv_conn, mut recv_session) = connect(url, "receiver-conn").await;
        let mut receiver = Receiver::attach(&mut recv_session, "receiver-link", address.as_str())
            .await
            .unwrap();

        let message = Message::builder()
            .properties(
                Properties::builder()
                    .group_id(Some("partition-a".to_string()))
                    .group_sequence(Some(42u32))
                    .build(),
            )
            .data(br#"{"orderId":"o-1"}"#.to_vec())
            .build();
        sender
            .send(message)
            .await
            .unwrap()
            .accepted_or_else(|o| format!("{o:?}"))
            .unwrap();

        let delivery = tokio::time::timeout(Duration::from_secs(15), receiver.recv::<Data>())
            .await
            .expect("must receive the sent message within 15s")
            .unwrap();
        receiver.accept(&delivery).await.unwrap();

        let properties = delivery.message().properties.as_ref();
        let meta = InboundMessageMeta {
            group_id: properties.and_then(|p| p.group_id.clone()),
            group_sequence: properties.and_then(|p| p.group_sequence),
            message_id: properties.and_then(|p| p.message_id.clone()),
            correlation_id: None,
            causation_id: None,
        };

        let mapping = InboundMapping {
            blobs: None,
            credential: "external-token".to_string(),
            action: InboundAction::Record {
                event_type: "OrderPlaced".to_string(),
            },
        };
        let http = skilj_amqp::http_client();
        dispatch_inbound_message(
            &http,
            &skilj_base_url,
            &mapping,
            &meta,
            delivery.body().0.as_ref(),
        )
        .await
        .unwrap();

        let without_group = InboundMessageMeta {
            message_id: Some(MessageId::String("m-7".to_string())),
            ..Default::default()
        };
        dispatch_inbound_message(
            &http,
            &skilj_base_url,
            &mapping,
            &without_group,
            br#"{"orderId":"o-2"}"#,
        )
        .await
        .unwrap();

        let requests = mock_state.external_requests.lock().unwrap();
        assert_eq!(requests.len(), 2);
        assert_eq!(requests[0]["payload"], json!({ "orderId": "o-1" }));
        assert_eq!(requests[0].get("dedupe"), None);
        assert_eq!(
            mock_state.external_request_keys.lock().unwrap().as_slice(),
            &[Some("partition-a:42".to_string()), Some("m-7".to_string())]
        );
    });
}

/// issue #18 - the inbound half of the same round trip the
/// outbound test above already proves: a real AMQP message carrying a
/// real `correlation-id` property and a `Skilj-Causation-Id`
/// application-property gets both read back (`InboundMessageMeta`) and
/// forwarded as `correlationId`/`causationId` on the `POST
/// /v1/events/external` body `dispatch_inbound_message` sends - not left
/// for skilj to generate a fresh one, which is what would happen if this
/// bridge silently dropped them.
#[test]
fn an_inbound_record_message_forwards_its_own_correlation_and_causation_properties() {
    runtime().block_on(async {
        let Some(url) = test_broker().await else {
            return;
        };
        let address = unique_address("orders-in-correlated");

        let mock_state = MockSkiljState::default();
        let skilj_base_url = serve_mock_skilj(mock_state.clone()).await;

        let (_send_conn, mut send_session) = connect(url, "sender-conn").await;
        let mut sender = Sender::attach(&mut send_session, "sender-link", address.as_str())
            .await
            .unwrap();
        let (_recv_conn, mut recv_session) = connect(url, "receiver-conn").await;
        let mut receiver = Receiver::attach(&mut recv_session, "receiver-link", address.as_str())
            .await
            .unwrap();

        let message = Message::builder()
            .properties(
                Properties::builder()
                    .correlation_id(MessageId::String("upstream-corr-1".to_string()))
                    .build(),
            )
            .application_properties(
                fe2o3_amqp_types::messaging::ApplicationProperties::builder()
                    .insert("Skilj-Causation-Id", "upstream-cause-1")
                    .build(),
            )
            .data(br#"{"orderId":"o-2"}"#.to_vec())
            .build();
        sender
            .send(message)
            .await
            .unwrap()
            .accepted_or_else(|o| format!("{o:?}"))
            .unwrap();

        let delivery = tokio::time::timeout(Duration::from_secs(15), receiver.recv::<Data>())
            .await
            .expect("must receive the sent message within 15s")
            .unwrap();
        receiver.accept(&delivery).await.unwrap();

        let properties = delivery.message().properties.as_ref();
        let causation_id = delivery
            .message()
            .application_properties
            .as_ref()
            .and_then(|props| props.get("Skilj-Causation-Id"))
            .and_then(|v| match v {
                fe2o3_amqp_types::primitives::SimpleValue::String(s) => Some(s.clone()),
                _ => None,
            });
        let meta = InboundMessageMeta {
            group_id: properties.and_then(|p| p.group_id.clone()),
            group_sequence: properties.and_then(|p| p.group_sequence),
            message_id: properties.and_then(|p| p.message_id.clone()),
            correlation_id: properties.and_then(|p| p.correlation_id.clone()),
            causation_id,
        };

        let mapping = InboundMapping {
            blobs: None,
            credential: "external-token".to_string(),
            action: InboundAction::Record {
                event_type: "OrderPlaced".to_string(),
            },
        };
        let http = skilj_amqp::http_client();
        dispatch_inbound_message(
            &http,
            &skilj_base_url,
            &mapping,
            &meta,
            delivery.body().0.as_ref(),
        )
        .await
        .unwrap();

        let requests = mock_state.external_requests.lock().unwrap();
        assert_eq!(requests.len(), 1);
        assert_eq!(requests[0]["correlationId"], json!("upstream-corr-1"));
        assert_eq!(requests[0]["causationId"], json!("upstream-cause-1"));
    });
}

/// The inbound `Trigger` scenario: a real message sent with a real
/// `message-id` property, dispatched as a command trigger - proving
/// `Idempotency-Key` is derived from that message's own real
/// `message-id`, stringified via `skilj_amqp`'s own conversion, not a
/// synthesised value.
#[test]
fn an_inbound_trigger_message_derives_its_idempotency_key_from_its_own_real_message_id() {
    runtime().block_on(async {
        let Some(url) = test_broker().await else {
            return;
        };
        let address = unique_address("withdrawals-in");

        let mock_state = MockSkiljState::default();
        let skilj_base_url = serve_mock_skilj(mock_state.clone()).await;

        let (_send_conn, mut send_session) = connect(url, "sender-conn").await;
        let mut sender = Sender::attach(&mut send_session, "sender-link", address.as_str())
            .await
            .unwrap();
        let (_recv_conn, mut recv_session) = connect(url, "receiver-conn").await;
        let mut receiver = Receiver::attach(&mut recv_session, "receiver-link", address.as_str())
            .await
            .unwrap();

        let message = Message::builder()
            .properties(
                Properties::builder()
                    .message_id(MessageId::String("real-message-id-123".to_string()))
                    .build(),
            )
            .data(br#"{"amount":20}"#.to_vec())
            .build();
        sender
            .send(message)
            .await
            .unwrap()
            .accepted_or_else(|o| format!("{o:?}"))
            .unwrap();

        let delivery = tokio::time::timeout(Duration::from_secs(15), receiver.recv::<Data>())
            .await
            .expect("must receive the sent message within 15s")
            .unwrap();
        receiver.accept(&delivery).await.unwrap();

        let properties = delivery.message().properties.as_ref();
        let meta = InboundMessageMeta {
            group_id: properties.and_then(|p| p.group_id.clone()),
            group_sequence: properties.and_then(|p| p.group_sequence),
            message_id: properties.and_then(|p| p.message_id.clone()),
            correlation_id: None,
            causation_id: None,
        };

        let mapping = InboundMapping {
            blobs: None,
            credential: "command-token".to_string(),
            action: InboundAction::Trigger {
                command_type: "WithdrawMoney".to_string(),
            },
        };
        let http = skilj_amqp::http_client();
        dispatch_inbound_message(
            &http,
            &skilj_base_url,
            &mapping,
            &meta,
            delivery.body().0.as_ref(),
        )
        .await
        .unwrap();

        let requests = mock_state.trigger_requests.lock().unwrap();
        assert_eq!(requests.len(), 1);
        assert_eq!(requests[0].0["payload"], json!({ "amount": 20 }));
        assert_eq!(requests[0].1.as_deref(), Some("real-message-id-123"));
    });
}

/// issue #21 - a message that keeps failing to dispatch is
/// retried with backoff (the mock's own `fail_external_requests` toggle
/// makes `POST /v1/events/external` fail exactly twice), then reported
/// to skilj's own `POST /v1/parked-deliveries` and the delivery accepted
/// anyway once `retry_policy` (`max_attempts: 2`) exhausts - `run_inbound`
/// itself, not `dispatch_inbound_message` directly, since the retry loop
/// lives there.
#[test]
fn an_inbound_message_parks_and_reports_after_exhausting_retries() {
    runtime().block_on(async {
        let Some(url) = test_broker().await else {
            return;
        };
        let address = unique_address("orders-parking");

        let mock_state = MockSkiljState::default();
        *mock_state.fail_external_requests.lock().unwrap() = 2;
        let skilj_base_url = serve_mock_skilj(mock_state.clone()).await;

        let (_send_conn, mut send_session) = connect(url, "parking-sender-conn").await;
        let mut sender = Sender::attach(&mut send_session, "parking-sender-link", address.as_str())
            .await
            .unwrap();
        // The receiver must attach *before* the message is sent - the
        // same ordering every other inbound test in this file already
        // uses (see e.g. `an_inbound_record_message_carries_its_own_real_group_id_and_sequence_as_key`
        // above), since there's no durable subscription here for a
        // broker to hold the message for otherwise.
        let (_recv_conn, mut recv_session) = connect(url, "parking-receiver-conn").await;
        let mut receiver =
            Receiver::attach(&mut recv_session, "parking-receiver-link", address.as_str())
                .await
                .unwrap();
        let message = Message::builder()
            .data(br#"{"orderId":"o-parked"}"#.to_vec())
            .build();
        sender
            .send(message)
            .await
            .unwrap()
            .accepted_or_else(|o| format!("{o:?}"))
            .unwrap();

        let mut mappings = std::collections::HashMap::new();
        mappings.insert(
            address.clone(),
            InboundMapping {
                blobs: None,
                credential: "external-token".to_string(),
                action: InboundAction::Record {
                    event_type: "OrderPlaced".to_string(),
                },
            },
        );

        let http = skilj_amqp::http_client();
        let retry_policy = skilj_retry::RetryPolicy::bounded(
            Duration::from_millis(10),
            1.0,
            Duration::from_millis(10),
            2,
        );
        tokio::spawn(async move {
            run_inbound(
                &mut receiver,
                &http,
                &skilj_base_url,
                &address,
                &mappings,
                &retry_policy,
            )
            .await;
        });

        // 20s budget, not 5s - see skilj-kafka's own identical test for
        // why real broker connection/session setup needs more slack than
        // this test's own retry-policy math alone.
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
        assert_eq!(parked["source"], json!("amqp-inbound"));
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

/// docs/architecture.md §238: a message skilj refuses as too large is moved
/// past, without a retry, and isn't parked, so the next one goes through.
#[test]
fn an_inbound_message_too_large_to_store_is_moved_past_and_not_parked() {
    runtime().block_on(async {
        let Some(url) = test_broker().await else {
            return;
        };
        let address = unique_address("orders-too-large");
        let mock_state = MockSkiljState::default();
        let skilj_base_url = serve_mock_skilj(mock_state.clone()).await;
        let (_send_conn, mut send_session) = connect(url, "too-large-sender-conn").await;
        let mut sender =
            Sender::attach(&mut send_session, "too-large-sender-link", address.as_str())
                .await
                .unwrap();
        let (_recv_conn, mut recv_session) = connect(url, "too-large-receiver-conn").await;
        let mut receiver = Receiver::attach(
            &mut recv_session,
            "too-large-receiver-link",
            address.as_str(),
        )
        .await
        .unwrap();
        for order in ["o-too-large", "o-after"] {
            let message = Message::builder()
                .data(json!({ "orderId": order }).to_string().into_bytes())
                .build();
            sender
                .send(message)
                .await
                .unwrap()
                .accepted_or_else(|o| format!("{o:?}"))
                .unwrap();
        }
        let mut mappings = std::collections::HashMap::new();
        mappings.insert(
            address.clone(),
            InboundMapping {
                blobs: None,
                credential: "external-token".to_string(),
                action: InboundAction::Record {
                    event_type: "OrderPlaced".to_string(),
                },
            },
        );
        let http = skilj_amqp::http_client();
        // A policy that would park at once, if this were retried at all.
        let retry_policy = skilj_retry::RetryPolicy::bounded(
            Duration::from_millis(10),
            1.0,
            Duration::from_millis(10),
            1,
        );
        tokio::spawn(async move {
            run_inbound(
                &mut receiver,
                &http,
                &skilj_base_url,
                &address,
                &mappings,
                &retry_policy,
            )
            .await;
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

/// issue #21 - the outbound direction's own shape: unlike
/// inbound, exhausting a *configured* `retry_policy` (default is
/// `RetryPolicy::unbounded`) skips the event instead of parking it -
/// acknowledged to skilj without ever successfully sending it, no
/// `POST /v1/parked-deliveries` call at all. `fail_acks` is this test's
/// own deterministic trigger - see `skilj-kafka/tests/kafka_bridge.rs`'s
/// own identical test for why an ack failure (not a send failure) still
/// exercises the real skip path.
#[test]
fn an_outbound_event_is_skipped_after_exhausting_a_configured_retry_cap() {
    runtime().block_on(async {
        let Some(url) = test_broker().await else {
            return;
        };
        let address = unique_address("orders-skip");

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

        let (_send_conn, mut send_session) = connect(url, "skip-sender-conn").await;
        let mut sender = Sender::attach(&mut send_session, "skip-sender-link", address.as_str())
            .await
            .unwrap();

        let mapping = OutboundMapping {
            event_type: "OrderPlaced".to_string(),
            credential: token,
            destination: address.clone(),
            key_tag_key: Some("order".to_string()),
            partition: None,
        };
        let http = skilj_amqp::http_client();
        let retry_policy = skilj_retry::RetryPolicy::bounded(
            Duration::from_millis(10),
            1.0,
            Duration::from_millis(10),
            2,
        );
        let mut retry_state = None;

        let served = produce_once(
            &http,
            &skilj_base_url,
            &mut sender,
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

        let served = produce_once(
            &http,
            &skilj_base_url,
            &mut sender,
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

/// issue #25's investigation (docs/architecture.md §54) - the
/// AMQP twin of `skilj_kafka`'s own
/// `two_partitioned_mappings_together_produce_every_key_exactly_once`:
/// two `OutboundMapping`s for the same `EventType`, different
/// `credential`s (simulating two independent `EventReadToken`s, each
/// seeing the identical stream), same `partition_count`, different
/// `partition_index`. Each gets a single `produce_once` call over its
/// own full six-event queue. The union of what actually lands on the
/// real Artemis address across both must be exactly those six group-ids,
/// no duplicates (double-send) and no gaps (lost delivery) - and every
/// sequence must be acknowledged regardless of which instance actually
/// sent it, proving a partition-skip still advances that instance's own
/// cursor.
#[test]
fn two_partitioned_mappings_together_send_every_key_exactly_once() {
    runtime().block_on(async {
        let Some(url) = test_broker().await else {
            return;
        };
        let address = unique_address("orders-partitioned");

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

        let (_send_conn_0, mut send_session_0) = connect(url, "sender-conn-0").await;
        let mut sender_0 = Sender::attach(&mut send_session_0, "sender-link-0", address.as_str())
            .await
            .unwrap();
        let (_send_conn_1, mut send_session_1) = connect(url, "sender-conn-1").await;
        let mut sender_1 = Sender::attach(&mut send_session_1, "sender-link-1", address.as_str())
            .await
            .unwrap();
        let (_recv_conn, mut recv_session) = connect(url, "receiver-conn").await;
        let mut receiver = Receiver::attach(&mut recv_session, "receiver-link", address.as_str())
            .await
            .unwrap();

        let http = skilj_amqp::http_client();
        let retry_policy = skilj_retry::RetryPolicy::default();

        let mapping_0 = OutboundMapping {
            event_type: "OrderPlaced".to_string(),
            credential: token_0,
            destination: address.clone(),
            key_tag_key: Some("order".to_string()),
            partition: Some((0, 2)),
        };
        let mut retry_state_0 = None;
        produce_once(
            &http,
            &skilj_base_url,
            &mut sender_0,
            &mapping_0,
            &retry_policy,
            &mut retry_state_0,
        )
        .await
        .unwrap();

        let mapping_1 = OutboundMapping {
            event_type: "OrderPlaced".to_string(),
            credential: token_1,
            destination: address.clone(),
            key_tag_key: Some("order".to_string()),
            partition: Some((1, 2)),
        };
        let mut retry_state_1 = None;
        produce_once(
            &http,
            &skilj_base_url,
            &mut sender_1,
            &mapping_1,
            &retry_policy,
            &mut retry_state_1,
        )
        .await
        .unwrap();

        let mut received_keys = std::collections::HashSet::new();
        for _ in 0..order_ids.len() {
            let delivery = tokio::time::timeout(Duration::from_secs(15), receiver.recv::<Data>())
                .await
                .expect("must receive every message within 15s")
                .unwrap();
            receiver.accept(&delivery).await.unwrap();
            let group_id = delivery
                .message()
                .properties
                .as_ref()
                .and_then(|p| p.group_id.clone())
                .expect("every message in this test carries a group-id");
            assert!(
                received_keys.insert(group_id.clone()),
                "key {group_id} was sent more than once - double-send across partitions"
            );
        }
        assert_eq!(
            received_keys,
            order_ids.iter().map(|s| s.to_string()).collect(),
            "every key must be sent exactly once across both partitions"
        );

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

/// docs/architecture.md §98: a message that exhausted its retries and
/// whose park report failed too used to be left unsettled - held by this
/// link until the connection closed, never redelivered while the bridge
/// kept running, and holding a unit of link credit. It is now released,
/// so the broker redelivers it and the next round of retries reports it.
/// Here: two failed dispatches, a failed report, then (redelivered) two
/// more failed dispatches and a successful report.
#[test]
fn a_message_whose_park_report_fails_is_released_and_parked_on_redelivery() {
    runtime().block_on(async {
        let Some(url) = test_broker().await else {
            return;
        };
        let address = unique_address("orders-report-fails");

        let mock_state = MockSkiljState::default();
        *mock_state.fail_external_requests.lock().unwrap() = 4;
        *mock_state.fail_parked_reports.lock().unwrap() = 1;
        let skilj_base_url = serve_mock_skilj(mock_state.clone()).await;

        let (_send_conn, mut send_session) = connect(url, "report-fails-sender-conn").await;
        let mut sender = Sender::attach(
            &mut send_session,
            "report-fails-sender-link",
            address.as_str(),
        )
        .await
        .unwrap();
        let (_recv_conn, mut recv_session) = connect(url, "report-fails-receiver-conn").await;
        let mut receiver = Receiver::attach(
            &mut recv_session,
            "report-fails-receiver-link",
            address.as_str(),
        )
        .await
        .unwrap();
        sender
            .send(
                Message::builder()
                    .data(br#"{"orderId":"o-released"}"#.to_vec())
                    .build(),
            )
            .await
            .unwrap()
            .accepted_or_else(|o| format!("{o:?}"))
            .unwrap();

        let mut mappings = std::collections::HashMap::new();
        mappings.insert(
            address.clone(),
            InboundMapping {
                blobs: None,
                credential: "external-token".to_string(),
                action: InboundAction::Record {
                    event_type: "OrderPlaced".to_string(),
                },
            },
        );
        let http = skilj_amqp::http_client();
        let retry_policy = skilj_retry::RetryPolicy::bounded(
            Duration::from_millis(10),
            1.0,
            Duration::from_millis(10),
            2,
        );
        tokio::spawn(async move {
            run_inbound(
                &mut receiver,
                &http,
                &skilj_base_url,
                &address,
                &mappings,
                &retry_policy,
            )
            .await;
        });

        let mut parked = Vec::new();
        for _ in 0..200 {
            tokio::time::sleep(Duration::from_millis(100)).await;
            parked = mock_state.parked_deliveries.lock().unwrap().clone();
            if !parked.is_empty() {
                break;
            }
        }
        assert_eq!(
            parked.len(),
            1,
            "the message was never redelivered and parked"
        );
        assert_eq!(
            parked[0]["request"]["payload"],
            json!({ "orderId": "o-released" })
        );
    });
}

/// `run_outbound_until`/`run_inbound_until` return once asked
/// (docs/architecture.md §129). The outbound loop sends and acks the event
/// it was served, then - idle, a 60 s poll interval ahead - stops at once.
/// The inbound loop, stopped while a failing delivery waits out a 60 s
/// backoff, releases that delivery rather than leaving it unsettled with
/// its link, so the broker redelivers it straight away - on that same
/// link here, which an unsettled delivery never would be.
#[test]
fn the_run_loops_stop_when_asked() {
    runtime().block_on(async {
        let Some(url) = test_broker().await else {
            return;
        };
        let address = unique_address("orders-stop");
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

        // Attached before anything is sent, so the broker keeps the message
        // for it, as every other test in this file does.
        let (_in_conn, mut in_session) = connect(url, "stop-in-conn").await;
        let mut receiver = Receiver::attach(&mut in_session, "stop-in-link", address.as_str())
            .await
            .unwrap();
        let (_out_conn, mut out_session) = connect(url, "stop-out-conn").await;
        let mut sender = Sender::attach(&mut out_session, "stop-out-link", address.as_str())
            .await
            .unwrap();
        let mappings = vec![OutboundMapping {
            event_type: "OrderPlaced".to_string(),
            credential: "read-token".to_string(),
            destination: address.clone(),
            key_tag_key: None,
            partition: None,
        }];
        let (stop_outbound, stopped) = tokio::sync::oneshot::channel::<()>();
        let outbound = tokio::spawn({
            let skilj_base_url = skilj_base_url.clone();
            async move {
                run_outbound_until(
                    &skilj_base_url,
                    &mut sender,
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

        // The sent message waits at `address`; every dispatch of it fails.
        *mock_state.fail_external_requests.lock().unwrap() = 1000;
        let mut inbound_mappings = std::collections::HashMap::new();
        inbound_mappings.insert(
            address.clone(),
            InboundMapping {
                blobs: None,
                credential: "external-token".to_string(),
                action: InboundAction::Record {
                    event_type: "OrderPlaced".to_string(),
                },
            },
        );
        let (stop_inbound, stopped) = tokio::sync::oneshot::channel::<()>();
        let inbound = tokio::spawn({
            let (skilj_base_url, address) = (skilj_base_url.clone(), address.clone());
            async move {
                run_inbound_until(
                    &mut receiver,
                    &skilj_amqp::http_client(),
                    &skilj_base_url,
                    &address,
                    &inbound_mappings,
                    &skilj_retry::RetryPolicy::bounded(
                        Duration::from_secs(60),
                        1.0,
                        Duration::from_secs(60),
                        10,
                    ),
                    async {
                        let _ = stopped.await;
                    },
                )
                .await;
                receiver
            }
        });
        for _ in 0..150 {
            if *mock_state.fail_external_requests.lock().unwrap() < 1000 {
                break;
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
        assert!(
            *mock_state.fail_external_requests.lock().unwrap() < 1000,
            "the inbound loop must have tried the message"
        );
        stop_inbound.send(()).unwrap();
        let mut receiver = tokio::time::timeout(Duration::from_secs(5), inbound)
            .await
            .expect("run_inbound_until must return once asked")
            .unwrap();

        // Released, the broker redelivers it on this same link; left
        // unsettled, it never would while the link lives.
        let delivery = tokio::time::timeout(Duration::from_secs(10), receiver.recv::<Data>())
            .await
            .expect("the released delivery must be redelivered at once")
            .unwrap();
        receiver.accept(&delivery).await.unwrap();
        let payload: Value = serde_json::from_slice(delivery.body().0.as_ref()).unwrap();
        assert_eq!(payload, json!({ "orderId": "o-9" }));
    });
}

/// docs/architecture.md §144: a message that isn't JSON is parked on its
/// first failure - no retry can make it JSON - and the parked request
/// keeps its raw content, not a `null`.
#[test]
fn a_non_json_message_is_parked_at_once_with_its_raw_content() {
    runtime().block_on(async {
        let Some(url) = test_broker().await else {
            return;
        };
        let address = unique_address("orders-malformed");

        let mock_state = MockSkiljState::default();
        let skilj_base_url = serve_mock_skilj(mock_state.clone()).await;

        let (_send_conn, mut send_session) = connect(url, "malformed-sender-conn").await;
        let mut sender =
            Sender::attach(&mut send_session, "malformed-sender-link", address.as_str())
                .await
                .unwrap();
        let (_recv_conn, mut recv_session) = connect(url, "malformed-receiver-conn").await;
        let mut receiver = Receiver::attach(
            &mut recv_session,
            "malformed-receiver-link",
            address.as_str(),
        )
        .await
        .unwrap();
        sender
            .send(Message::builder().data(b"not json {".to_vec()).build())
            .await
            .unwrap()
            .accepted_or_else(|o| format!("{o:?}"))
            .unwrap();

        let mut mappings = std::collections::HashMap::new();
        mappings.insert(
            address.clone(),
            InboundMapping {
                blobs: None,
                credential: "external-token".to_string(),
                action: InboundAction::Record {
                    event_type: "OrderPlaced".to_string(),
                },
            },
        );
        let http = skilj_amqp::http_client();
        // Retried, this would take 20 s and five attempts to park.
        let retry_policy = skilj_retry::RetryPolicy::bounded(
            Duration::from_secs(5),
            1.0,
            Duration::from_secs(5),
            5,
        );
        tokio::spawn(async move {
            run_inbound(
                &mut receiver,
                &http,
                &skilj_base_url,
                &address,
                &mappings,
                &retry_policy,
            )
            .await;
        });

        let mut parked = None;
        for _ in 0..150 {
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

/// docs/architecture.md §144: a message whose body isn't data sections
/// (here an `amqp-value` string, as a JMS `TextMessage` arrives) can't be
/// decoded. It used to be left unsettled, holding a unit of link credit
/// for good; with a credit of one, nothing after it ever arrived. It is
/// rejected now, so the next message still gets through.
#[test]
fn an_undecodable_message_is_rejected_and_does_not_stall_the_receiver() {
    runtime().block_on(async {
        let Some(url) = test_broker().await else {
            return;
        };
        let address = unique_address("orders-undecodable");

        let mock_state = MockSkiljState::default();
        let skilj_base_url = serve_mock_skilj(mock_state.clone()).await;

        let (_send_conn, mut send_session) = connect(url, "undecodable-sender-conn").await;
        let mut sender = Sender::attach(
            &mut send_session,
            "undecodable-sender-link",
            address.as_str(),
        )
        .await
        .unwrap();
        let (_recv_conn, mut recv_session) = connect(url, "undecodable-receiver-conn").await;
        let mut receiver = Receiver::builder()
            .name("undecodable-receiver-link")
            .source(address.as_str())
            .credit_mode(CreditMode::Auto(1))
            .attach(&mut recv_session)
            .await
            .unwrap();
        sender
            .send(
                Message::builder()
                    .value(r#"{"orderId":"o-text"}"#.to_string())
                    .build(),
            )
            .await
            .unwrap()
            .accepted_or_else(|o| format!("{o:?}"))
            .unwrap();
        sender
            .send(
                Message::builder()
                    .data(br#"{"orderId":"o-after"}"#.to_vec())
                    .build(),
            )
            .await
            .unwrap()
            .accepted_or_else(|o| format!("{o:?}"))
            .unwrap();

        let mut mappings = std::collections::HashMap::new();
        mappings.insert(
            address.clone(),
            InboundMapping {
                blobs: None,
                credential: "external-token".to_string(),
                action: InboundAction::Record {
                    event_type: "OrderPlaced".to_string(),
                },
            },
        );
        let http = skilj_amqp::http_client();
        let retry_policy = skilj_retry::RetryPolicy::bounded(
            Duration::from_millis(10),
            1.0,
            Duration::from_millis(10),
            2,
        );
        tokio::spawn(async move {
            run_inbound(
                &mut receiver,
                &http,
                &skilj_base_url,
                &address,
                &mappings,
                &retry_policy,
            )
            .await;
        });

        let mut delivered = false;
        for _ in 0..150 {
            tokio::time::sleep(Duration::from_millis(100)).await;
            if !mock_state.external_requests.lock().unwrap().is_empty() {
                delivered = true;
                break;
            }
        }
        assert!(
            delivered,
            "the message after the undecodable one must still be dispatched"
        );
        let requests = mock_state.external_requests.lock().unwrap();
        assert_eq!(requests.len(), 1);
        assert_eq!(requests[0]["payload"], json!({ "orderId": "o-after" }));
    });
}

/// docs/architecture.md §227: a backlog goes to skilj in batches, each
/// message under its own key and in the order received - after the first
/// one, which fails twice, is retried on its own.
#[test]
fn a_backlog_is_recorded_in_batches_in_order() {
    runtime().block_on(async {
        let Some(url) = test_broker().await else {
            return;
        };
        let address = unique_address("orders-batched");

        let mock_state = MockSkiljState::default();
        *mock_state.fail_external_requests.lock().unwrap() = 2;
        let skilj_base_url = serve_mock_skilj(mock_state.clone()).await;

        let (_send_conn, mut send_session) = connect(url, "batch-sender-conn").await;
        let mut sender = Sender::attach(&mut send_session, "batch-sender-link", address.as_str())
            .await
            .unwrap();
        let (_recv_conn, mut recv_session) = connect(url, "batch-receiver-conn").await;
        let mut receiver =
            Receiver::attach(&mut recv_session, "batch-receiver-link", address.as_str())
                .await
                .unwrap();
        let expected: Vec<String> = (0..30).map(|i| format!("o-{i}")).collect();
        for (sequence, order) in expected.iter().enumerate() {
            let message = Message::builder()
                .properties(
                    Properties::builder()
                        .group_id(Some("g".to_string()))
                        .group_sequence(Some(sequence as u32))
                        .build(),
                )
                .data(format!(r#"{{"orderId":"{order}"}}"#).into_bytes())
                .build();
            sender
                .send(message)
                .await
                .unwrap()
                .accepted_or_else(|o| format!("{o:?}"))
                .unwrap();
        }

        let mut mappings = std::collections::HashMap::new();
        mappings.insert(
            address.clone(),
            InboundMapping {
                blobs: None,
                credential: "external-token".to_string(),
                action: InboundAction::Record {
                    event_type: "OrderPlaced".to_string(),
                },
            },
        );
        let http = skilj_amqp::http_client();
        let retry_policy = skilj_retry::RetryPolicy::bounded(
            Duration::from_millis(10),
            1.0,
            Duration::from_millis(10),
            100,
        );
        tokio::spawn(async move {
            skilj_amqp::run_inbound_until_with(
                &mut receiver,
                &http,
                &skilj_base_url,
                &address,
                &mappings,
                &retry_policy,
                skilj_amqp::InboundBatching {
                    max_items: 10,
                    linger: Duration::from_millis(200),
                },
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
            if delivered(&mock_state).len() >= expected.len() {
                break;
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
        tokio::time::sleep(Duration::from_millis(500)).await;
        assert_eq!(delivered(&mock_state), expected);
        let keys: Vec<Option<String>> = (0..30).map(|i| Some(format!("g:{i}"))).collect();
        assert_eq!(
            mock_state.external_request_keys.lock().unwrap().as_slice(),
            keys.as_slice()
        );
        assert!(*mock_state.batch_calls.lock().unwrap() > 0);
    });
}

#[test]
fn an_unparkable_inbound_message_is_accepted_without_redelivery_loop() {
    runtime().block_on(async {
        let Some(url) = test_broker().await else {
            return;
        };
        let address = unique_address("orders-unparkable");
        let mock_state = MockSkiljState::default();
        let skilj_base_url = serve_mock_skilj(mock_state.clone()).await;
        let (_send_conn, mut send_session) = connect(url, "unparkable-sender-conn").await;
        let mut sender = Sender::attach(
            &mut send_session,
            "unparkable-sender-link",
            address.as_str(),
        )
        .await
        .unwrap();
        let (_recv_conn, mut recv_session) = connect(url, "unparkable-receiver-conn").await;
        let mut receiver = Receiver::attach(
            &mut recv_session,
            "unparkable-receiver-link",
            address.as_str(),
        )
        .await
        .unwrap();
        for order in ["o-unparkable", "o-after"] {
            let message = Message::builder()
                .data(json!({ "orderId": order }).to_string().into_bytes())
                .build();
            sender
                .send(message)
                .await
                .unwrap()
                .accepted_or_else(|o| format!("{o:?}"))
                .unwrap();
        }
        let mut mappings = std::collections::HashMap::new();
        mappings.insert(
            address.clone(),
            InboundMapping {
                blobs: None,
                credential: "external-token".to_string(),
                action: InboundAction::Record {
                    event_type: "OrderPlaced".to_string(),
                },
            },
        );
        let http = skilj_amqp::http_client();
        let retry_policy = skilj_retry::RetryPolicy::bounded(
            Duration::from_millis(10),
            1.0,
            Duration::from_millis(10),
            2,
        );
        tokio::spawn(async move {
            run_inbound(
                &mut receiver,
                &http,
                &skilj_base_url,
                &address,
                &mappings,
                &retry_policy,
            )
            .await;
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
