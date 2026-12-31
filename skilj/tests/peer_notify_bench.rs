//! Cross-instance peer `pg_notify` (`skilj_events`) fan-out benchmark
//! for issue #277 (part 4) - not a test, so `#[ignore]`d. Run with:
//!
//! ```sh
//! cargo test --release -p skilj --test peer_notify_bench -- --ignored --nocapture
//! ```
//!
//! (`DATABASE_URL` to run against a server of your own, otherwise the
//! embedded one.) Measures writer command throughput and latency across 1
//! writer `Skilj` instance (`8` concurrent callers on
//! `POST /v1/commands/trigger`) alongside `SKILJ_BENCH_PEERS` (default `1`)
//! connected peer `Skilj` instances listening on `skilj_events`:
//!
//! - **peer-0sub**: 0 active subscribers per peer (docs/architecture.md
//!   §278's zero-refetch `dispatch_batch` fast path);
//! - **peer-1sub**: 1 active `graphql-transport-ws` `allEvents` subscriber
//!   per peer;
//! - **peer-4sub**: 4 active `graphql-transport-ws` `allEvents` subscribers
//!   per peer, awaiting delivery through the final committed sequence.
//!
//! Environment knobs:
//! - `SKILJ_BENCH_PEERS`: peer `Skilj` instance count (default `1`, `>= 1`);
//! - `SKILJ_BENCH_SUBSCRIBERS`: comma-separated subscriber counts per peer
//!   (default `0,1,4`, non-negative integers);
//! - `SKILJ_BENCH_COMMANDS`: commands per scenario (default `400`, positive
//!   multiple of `8`);
//! - `SKILJ_BENCH_REQUIRE_DURABLE=1`: refuses skipped database setup and
//!   asserts `fsync`, `synchronous_commit`, and `full_page_writes` are `on`;
//! - `SKILJ_BENCH_RECORD`, `SKILJ_BENCH_ROUNDS`, `SKILJ_BENCH_SLOWDOWN_US`,
//!   and `SKILJ_BENCH_SERVER_STATS`: `skilj_test_support::bench`'s knobs.
#![expect(
    clippy::unwrap_used,
    reason = "integration test helpers; allow-unwrap-in-tests skips only #[test] fns and #[cfg(test)] modules"
)]

use axum::body::Body;
use axum::http::{Request, StatusCode};
use futures_util::{SinkExt, StreamExt};
use http_body_util::BodyExt;
use jiff::Timestamp;
use jsonwebtoken::{EncodingKey, Header};
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};
use serde_json::json;
use skilj::{CommandType, EventType, IdpConfig, SigningAlgorithm, Skilj};
use skilj_core::access_control::{self, AccessLevel, Role, RoleAccessMapping, RoleStatus};
use skilj_core::bootstrap::ContextCreator;
use skilj_core::db::{self, Pool};
use skilj_core::event_store::{BoundedContext, BoundedContextStatus, Event};
use skilj_core::plugin::BoundedContextEvent;
use skilj_core::shared::{
    generate_token_id, generate_token_secret, CommandDecision, EventSpec, TagMapping,
};
use skilj_test_support::bench;
use std::collections::HashSet;
use std::time::{Duration, Instant};
use tokio_tungstenite::tungstenite::client::IntoClientRequest;
use tokio_tungstenite::tungstenite::Message;
use tower::ServiceExt;

const BENCH_VERSION: u32 = 1;
const WORKERS: usize = 8;
const DEFAULT_PEERS: usize = 1;
const DEFAULT_SUBSCRIBERS: &[usize] = &[0, 1, 4];
const DEFAULT_COMMANDS: usize = 400;
const LISTENER_POLL_TIMEOUT: Duration = Duration::from_secs(10);
const SCENARIO_TIMEOUT: Duration = Duration::from_secs(120);

const TEST_PRIVATE_KEY_PEM: &str = "-----BEGIN PRIVATE KEY-----
MIIEvQIBADANBgkqhkiG9w0BAQEFAASCBKcwggSjAgEAAoIBAQDPHVFsUHiWXSbG
/TCig1cTQHNT6FnoYoZtMEjvDiQArsOL/dFoM9pmGRM9CfEtQGNum4TsimPtgJec
awfdPnW0uJCRlIF9wGmYdh2mYNBKw8jqxwp664Gd5uqH5L6A4pN8bfGO7+2niD6p
8t0cNeyYOd0PusbAEDcpzCUZmr6KQyM5i8/wk5oO98gntp+ZpMjUZabAD6R8DyhM
IZmV645jo5NPJG7zuSz+3dmKkNY0/GXz8YwvZ2swqmmOANRZHHfN1vgP2ycK02WZ
4yihx6EiuQCDseddBw+xit9KSvSq6GwmwnV1qVpMVNlSGGOeVX7v7JQ3z/BNbQ85
5p6s/FjhAgMBAAECggEAFu8fKghLIhNUjOpSbVxv0vDrFFqBQitOyV50ZQxCzlSL
0L+dZZWAVJfoOnUUYLdli0TrVioI4K7Bmw97AnO9IvLhB03TfPJGfxxtMhQ8XFsL
r3u03GGhq7N7OusIcUslm7ys5/AHd+qtTbJX65zJAx49LVW4VmI1SYqSfSBWgway
8uGYaXyCfwuxQ+xB4fQd6llm/+9dqS+U36LVSMWgEmVjceorYFhPVLfuX4A1wHjF
mDl40AwPBqzVbOIzFDMDikk4heFi6wlt6N3LGDtyBUUuzEg5TBhyiirvNvTjW+4V
Z4MZs3tez+IqM0+F4EsgAEQUU12YQxa4lobm8/zgZQKBgQD81FMzymNR6xWhUSwY
4RtkVntfMBOMp1rVGcVyBxOLKxEXF6ctk2rV38krfUI50h/lWzrbpl+zJvEe8D1H
vZjYj28sL3wf0CSnPYUeGANTxrW1dTiz1HVzzChfbAEWj3fsVrlghNcnHBkDDhqz
L/rPEfp//fB0SyLAEAJt87cgFwKBgQDRtjtH1gIkGn5GCS3u0FAbxV+qrUlTvu4t
Di1GcEw32jootQQSMZN1PxEvLuehaBlaASEL2OZzZlQ4q60LV1Jisvd7wqv5EYnG
o+sKtrCS5iXKfkxqTmg+JS7OZazggyvgBnv4GXT0US6/G4nw7C9JaS2jyOvPGIPS
K8dsWDIxxwKBgQCgr4FBxTticPqKUECqf0cdeilm0fNazXJZRcvLMNwm8vQlrQ6/
VJXt4BDG5xEUFovXBShfOVpRTkqo0x7fXYyq9l49wuAsh+kDsYHNIo3azMvny9yB
zmHnerWeD9KROBWLy4J96W+kl6L94hTuFWxd9psyhX4xKx+m2YXxw5d7eQKBgFB2
I86PHOkvRQ2oDfiX8nSFSQxaSk0Yb5fX3aUuBwBS+YeO1E4KuXH9zaEV1QeHwlpX
Ho/GG71hIKVRsSYtzc1Sr0PL0GHSydLuJ4tHxv3F0fAcf0M2bCaT656DQk4t5dKh
ikUJt2baEx59+XH3nLkE4t75gwhFdqZX5775I+EXAoGAfnpHlLZdGW48rl9Cl887
hRDjXDm/gP/ljCrvxxiWselEgaLj2o4NiT28QAfq7KgtOIpAeLAGzIBP6vkE7KFp
nAF+t4gRpooXXSI5oXCBcGI9a26q68UV3iDEmQGiP8kVHOsdzcOKY0qk1ulNAIV4
fU919gnTKorSq3FdV6zGZ8s=
-----END PRIVATE KEY-----
";
const TEST_MODULUS_N: &str = "zx1RbFB4ll0mxv0wooNXE0BzU-hZ6GKGbTBI7w4kAK7Di_3RaDPaZhkTPQnxLUBjbpuE7Ipj7YCXnGsH3T51tLiQkZSBfcBpmHYdpmDQSsPI6scKeuuBnebqh-S-gOKTfG3xju_tp4g-qfLdHDXsmDndD7rGwBA3KcwlGZq-ikMjOYvP8JOaDvfIJ7afmaTI1GWmwA-kfA8oTCGZleuOY6OTTyRu87ks_t3ZipDWNPxl8_GML2drMKppjgDUWRx3zdb4D9snCtNlmeMoocehIrkAg7HnXQcPsYrfSkr0quhsJsJ1dalaTFTZUhhjnlV-7-yUN8_wTW0POeaerPxY4Q";
const TEST_EXPONENT_E: &str = "AQAB";
const TEST_KID: &str = "test-key-1";
const TEST_ISSUER: &str = "https://idp.example.test/";
const TEST_AUDIENCE: &str = "skilj-test-client";

#[derive(Debug, Serialize, Deserialize, JsonSchema)]
struct DepositedPayload {
    account_id: String,
    amount: i64,
}

struct Deposited;

impl EventType for Deposited {
    type Payload = DepositedPayload;
    const NAME: &'static str = "Deposited";
    fn tag_mappings() -> Vec<TagMapping> {
        vec![TagMapping {
            key: "account".into(),
            field: "account_id".into(),
            blind: false,
        }]
    }
}

#[allow(
    dead_code,
    reason = "the event enum carries Deposited for BoundedContextEvent decoding"
)]
enum AccountEvent {
    Deposited(DepositedPayload),
}

impl BoundedContextEvent for AccountEvent {
    fn try_from_event(event: &Event) -> Option<Result<Self, serde_json::Error>> {
        match event.event_type.name.as_str() {
            "Deposited" => Some(serde_json::from_str(&event.payload).map(AccountEvent::Deposited)),
            _ => None,
        }
    }
}

struct Deposit;

impl CommandType for Deposit {
    type Payload = DepositedPayload;
    type Event = AccountEvent;
    const NAME: &'static str = "Deposit";
    fn rest_trigger_allowed() -> bool {
        true
    }
    fn tag_mappings() -> Vec<TagMapping> {
        vec![TagMapping {
            key: "account".into(),
            field: "account_id".into(),
            blind: false,
        }]
    }
    fn decide(payload: &Self::Payload, matching_events: &[Self::Event]) -> CommandDecision {
        let balance: i64 = matching_events
            .iter()
            .map(|event| match event {
                AccountEvent::Deposited(d) => d.amount,
            })
            .sum();
        if balance + payload.amount > i64::MAX / 2 {
            return CommandDecision::Rejected {
                reason: "balance cap".to_string(),
                kind: "balance_cap".to_string(),
            };
        }
        CommandDecision::Accepted {
            events: vec![EventSpec {
                event_type: "Deposited".to_string(),
                payload: serde_json::json!({
                    "account_id": payload.account_id,
                    "amount": payload.amount,
                }),
            }],
        }
    }
}

fn parse_peers_from(raw: Option<&str>) -> usize {
    let peers = match raw {
        None => DEFAULT_PEERS,
        Some(value) => value
            .parse::<usize>()
            .unwrap_or_else(|err| panic!("SKILJ_BENCH_PEERS={value:?}: {err}")),
    };
    assert!(peers >= 1, "SKILJ_BENCH_PEERS ({peers}) must be >= 1");
    peers
}

fn parse_subscribers_from(raw: Option<&str>) -> Vec<usize> {
    let Some(raw) = raw else {
        return DEFAULT_SUBSCRIBERS.to_vec();
    };
    assert!(
        !raw.trim().is_empty(),
        "SKILJ_BENCH_SUBSCRIBERS must not be empty"
    );
    let mut subs = Vec::new();
    for token in raw.split(',') {
        let parsed = token.parse::<usize>().unwrap_or_else(|err| {
            panic!("invalid SKILJ_BENCH_SUBSCRIBERS entry {token:?} in {raw:?}: {err}")
        });
        if !subs.contains(&parsed) {
            subs.push(parsed);
        }
    }
    assert!(
        !subs.is_empty(),
        "SKILJ_BENCH_SUBSCRIBERS must select at least one subscriber count"
    );
    subs
}

fn parse_commands_from(raw: Option<&str>) -> usize {
    let commands = match raw {
        None => DEFAULT_COMMANDS,
        Some(value) => value
            .parse::<usize>()
            .unwrap_or_else(|err| panic!("SKILJ_BENCH_COMMANDS={value:?}: {err}")),
    };
    assert!(
        commands >= WORKERS && commands.is_multiple_of(WORKERS),
        "SKILJ_BENCH_COMMANDS ({commands}) must be a positive multiple of {WORKERS}"
    );
    commands
}

fn env_opt(name: &str) -> Option<String> {
    match std::env::var(name) {
        Ok(val) => Some(val),
        Err(std::env::VarError::NotPresent) => None,
        Err(err) => panic!("{name}: {err}"),
    }
}

fn scenario_name(subs: usize) -> String {
    format!("peer-{subs}sub")
}

fn runtime() -> &'static tokio::runtime::Runtime {
    static RUNTIME: std::sync::OnceLock<tokio::runtime::Runtime> = std::sync::OnceLock::new();
    RUNTIME.get_or_init(|| tokio::runtime::Runtime::new().expect("tokio runtime"))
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

async fn serve_jwks() -> String {
    let jwks = json!({
        "keys": [{
            "kty": "RSA",
            "use": "sig",
            "alg": "RS256",
            "kid": TEST_KID,
            "n": TEST_MODULUS_N,
            "e": TEST_EXPONENT_E,
        }]
    });
    let app = axum::Router::new().route(
        "/jwks.json",
        axum::routing::get(move || {
            let jwks = jwks.clone();
            async move { axum::Json(jwks) }
        }),
    );
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("failed to bind an ephemeral port for JWKS server");
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move {
        let _ = axum::serve(listener, app).await;
    });
    format!("http://{addr}/jwks.json")
}

fn sign_jwt(subject: &str) -> String {
    let mut header = Header::new(jsonwebtoken::Algorithm::RS256);
    header.kid = Some(TEST_KID.to_string());
    let claims = json!({
        "sub": subject,
        "iss": TEST_ISSUER,
        "aud": TEST_AUDIENCE,
        "exp": (jiff::Timestamp::now() + jiff::SignedDuration::from_hours(1)).as_second(),
    });
    let key = EncodingKey::from_rsa_pem(TEST_PRIVATE_KEY_PEM.as_bytes())
        .expect("well-formed test RSA private key");
    jsonwebtoken::encode(&header, &claims, &key).expect("signing test JWT")
}

type WsStream =
    tokio_tungstenite::WebSocketStream<tokio_tungstenite::MaybeTlsStream<tokio::net::TcpStream>>;

async fn open_subscriber_ws(url: &str, jwt: &str, bc_name: &str, sub_id: &str) -> WsStream {
    let mut request = url
        .into_client_request()
        .expect("well-formed ws:// client request");
    request.headers_mut().insert(
        "sec-websocket-protocol",
        "graphql-transport-ws".parse().unwrap(),
    );
    let (mut ws, _) = tokio_tungstenite::connect_async(request)
        .await
        .expect("connecting to peer graphql_router() websocket");
    ws.send(Message::text(
        json!({
            "type": "connection_init",
            "payload": { "Authorization": format!("Bearer {jwt}") },
        })
        .to_string(),
    ))
    .await
    .expect("sending connection_init");

    let ack = loop {
        match tokio::time::timeout(Duration::from_secs(10), ws.next()).await {
            Ok(Some(Ok(Message::Text(text)))) => {
                let value: serde_json::Value = serde_json::from_str(&text).unwrap();
                if value["type"] == "ka" {
                    continue;
                }
                break value;
            }
            Ok(Some(Ok(Message::Ping(_)))) | Ok(Some(Ok(Message::Pong(_)))) => continue,
            other => panic!("unexpected connection_ack response: {other:?}"),
        }
    };
    assert_eq!(
        ack["type"], "connection_ack",
        "expected connection_ack: {ack}"
    );

    ws.send(Message::text(
        json!({
            "id": sub_id,
            "type": "subscribe",
            "payload": {
                "query": "subscription($bc: String!) { allEvents(boundedContext: $bc) { sequence } }",
                "variables": { "bc": bc_name },
            },
        })
        .to_string(),
    ))
    .await
    .expect("sending subscribe");
    ws
}

async fn close_subscriber_ws(mut ws: WsStream, sub_id: &str) {
    let _ = ws
        .send(Message::text(
            json!({ "id": sub_id, "type": "complete" }).to_string(),
        ))
        .await;
    let _ = ws.close(None).await;
}

async fn await_ws_sequence(ws: &mut WsStream, target_seq: i64, context: &str) -> i64 {
    loop {
        let frame = tokio::time::timeout(Duration::from_secs(30), ws.next())
            .await
            .unwrap_or_else(|_| panic!("{context}: timed out waiting for sequence {target_seq}"));
        match frame {
            None => panic!("{context}: websocket stream ended unexpectedly before {target_seq}"),
            Some(Err(err)) => panic!("{context}: websocket error: {err}"),
            Some(Ok(Message::Ping(_)))
            | Some(Ok(Message::Pong(_)))
            | Some(Ok(Message::Frame(_))) => {
                continue;
            }
            Some(Ok(Message::Close(close))) => {
                panic!("{context}: websocket closed unexpectedly: {close:?}");
            }
            Some(Ok(Message::Binary(bin))) => {
                panic!(
                    "{context}: unexpected binary websocket frame ({} bytes)",
                    bin.len()
                );
            }
            Some(Ok(Message::Text(text))) => {
                let msg: serde_json::Value =
                    serde_json::from_str(&text).expect("well-formed JSON websocket message");
                match msg["type"].as_str() {
                    Some("ka") => continue,
                    Some("next") => {
                        if let Some(errors) = msg["payload"].get("errors").filter(|v| !v.is_null())
                        {
                            panic!("{context}: graphql subscription error: {errors}");
                        }
                        let seq = msg["payload"]["data"]["allEvents"]["sequence"]
                            .as_i64()
                            .unwrap_or_else(|| {
                                panic!("{context}: missing sequence in next message: {msg}")
                            });
                        if seq >= target_seq {
                            return seq;
                        }
                    }
                    Some(other) => {
                        panic!(
                            "{context}: unexpected graphql-transport-ws message {other:?}: {msg}"
                        );
                    }
                    None => panic!("{context}: websocket message missing type: {msg}"),
                }
            }
        }
    }
}

async fn query_idle_listener_pids(pool: &Pool) -> Vec<i32> {
    sqlx::query_scalar(
        "SELECT pid FROM pg_stat_activity \
         WHERE datname = current_database() \
           AND pid != pg_backend_pid() \
           AND state = 'idle' \
           AND query LIKE 'LISTEN \"skilj_events\";%'",
    )
    .fetch_all(pool)
    .await
    .expect("querying pg_stat_activity for skilj_events listeners")
}

async fn wait_for_new_listener_pid(pool: &Pool, known: &mut HashSet<i32>, label: &str) -> i32 {
    let deadline = Instant::now() + LISTENER_POLL_TIMEOUT;
    loop {
        let pids = query_idle_listener_pids(pool).await;
        if let Some(&new_pid) = pids.iter().find(|pid| !known.contains(pid)) {
            known.insert(new_pid);
            return new_pid;
        }
        assert!(
            Instant::now() < deadline,
            "timed out waiting for {label} PgListener pid in pg_stat_activity (known={known:?})"
        );
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
}

async fn verify_pids_idle(pool: &Pool, expected_pids: &[i32]) {
    let active: HashSet<i32> = query_idle_listener_pids(pool).await.into_iter().collect();
    for pid in expected_pids {
        assert!(
            active.contains(pid),
            "peer listener pid {pid} is no longer idle on skilj_events (active={active:?})"
        );
    }
}

async fn bind_peer_graphql(skilj: &Skilj) -> String {
    let router = skilj
        .graphql_router()
        .await
        .expect("building peer graphql_router");
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("binding ephemeral peer graphql_router port");
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move {
        let _ = axum::serve(listener, router).await;
    });
    format!("ws://{addr}/graphql")
}

async fn trigger_deposit(
    router: &axum::Router,
    credential: &str,
    account_id: &str,
    with_slowdown: bool,
) -> (Duration, i64) {
    let body = json!({ "payload": { "account_id": account_id, "amount": 1 } });
    let request = Request::builder()
        .method("POST")
        .uri("/v1/commands/trigger")
        .header("authorization", format!("Bearer {credential}"))
        .header("content-type", "application/json")
        .body(Body::from(body.to_string()))
        .unwrap();
    let started = Instant::now();
    if with_slowdown {
        bench::slowdown().await;
    }
    let response = router.clone().oneshot(request).await.unwrap();
    let status = response.status();
    let bytes = response.into_body().collect().await.unwrap().to_bytes();
    assert_eq!(
        status,
        StatusCode::OK,
        "POST /v1/commands/trigger failed: {status} {}",
        String::from_utf8_lossy(&bytes)
    );
    let parsed: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
    assert_eq!(parsed["accepted"], true, "command rejected: {parsed}");
    let seq = parsed["triggeredEventSequences"][0]
        .as_i64()
        .expect("triggeredEventSequences[0]");
    (started.elapsed(), seq)
}

struct BenchCluster {
    bc_name: String,
    writer: Skilj,
    writer_router: axum::Router,
    command_credential: String,
    reader_jwt: String,
    peers: Vec<Skilj>,
    peer_ws_urls: Vec<String>,
    peer_listener_pids: Vec<i32>,
}

impl BenchCluster {
    async fn setup(database_url: String, pool: &Pool, peer_count: usize, commands: usize) -> Self {
        let jwks_url = serve_jwks().await;
        let idp = IdpConfig::new(
            jwks_url.parse().unwrap(),
            TEST_ISSUER,
            TEST_AUDIENCE,
            SigningAlgorithm::Rs256,
        );
        let broadcast_capacity = (commands * 4).max(4096);
        let max_events_per_read = commands.max(1000);

        let admin_subject = format!("admin_{}", generate_token_id());
        let admin_role = Role {
            identity_subject_key: None,
            id: generate_token_id(),
            external_subject: admin_subject.clone(),
            name: "Admin".to_string(),
            superadmin: false,
            status: RoleStatus::Active,
            created_at: now(),
            revoked_at: None,
        };
        db::insert_role(pool, &admin_role).await.unwrap();

        let reader_subject = format!("reader_{}", generate_token_id());
        let reader_role = Role {
            identity_subject_key: None,
            id: generate_token_id(),
            external_subject: reader_subject.clone(),
            name: "Reader".to_string(),
            superadmin: false,
            status: RoleStatus::Active,
            created_at: now(),
            revoked_at: None,
        };
        db::insert_role(pool, &reader_role).await.unwrap();

        let bc_name = format!("peernotify_{}", generate_token_id());
        let bc = BoundedContext {
            name: bc_name.clone(),
            status: BoundedContextStatus::Active,
            created_at: now(),
            created_by: ContextCreator::SystemCreator,
            template: None,
        };
        db::insert_bounded_context(pool, &bc).await.unwrap();

        let admin_mapping = RoleAccessMapping {
            role: admin_role,
            bounded_context: bc.clone(),
            level: AccessLevel::Admin,
            can_read_sensitive: false,
            scope: None,
            capabilities: Default::default(),
            delegable: Default::default(),
            status: RoleStatus::Active,
            created_at: now(),
            revoked_at: None,
        };
        db::insert_role_access_mapping(pool, &admin_mapping)
            .await
            .unwrap();

        let reader_mapping = RoleAccessMapping {
            role: reader_role,
            bounded_context: bc,
            level: AccessLevel::Read,
            can_read_sensitive: false,
            scope: None,
            capabilities: Default::default(),
            delegable: Default::default(),
            status: RoleStatus::Active,
            created_at: now(),
            revoked_at: None,
        };
        db::insert_role_access_mapping(pool, &reader_mapping)
            .await
            .unwrap();

        let mut seen_pids: HashSet<i32> =
            query_idle_listener_pids(pool).await.into_iter().collect();

        let (writer, writer_report) = Skilj::builder(database_url.clone())
            .pool_options(skilj::default_pool_options().max_connections(20))
            .identity_provider(idp.clone())
            .event_broadcast_capacity(broadcast_capacity)
            .max_events_per_read(max_events_per_read)
            .bounded_context(bc_name.clone())
            .event_type::<Deposited>()
            .command_type::<Deposit>()
            .reconciliation_role(admin_subject.clone())
            .build()
            .await
            .unwrap();
        assert_eq!(writer_report.skipped_no_access, Vec::<String>::new());
        let _writer_listener_pid = wait_for_new_listener_pid(pool, &mut seen_pids, "writer").await;

        let command_type = db::get_command_type(pool, &bc_name, Deposit::NAME)
            .await
            .unwrap()
            .unwrap();
        let command_token = access_control::create_command_token(
            &admin_mapping,
            &command_type,
            generate_token_id(),
            generate_token_secret(),
            None,
            now(),
        )
        .unwrap();
        db::insert_command_token(pool, &command_token)
            .await
            .unwrap();

        let mut peers = Vec::with_capacity(peer_count);
        let mut peer_ws_urls = Vec::with_capacity(peer_count);
        let mut peer_listener_pids = Vec::with_capacity(peer_count);
        for idx in 0..peer_count {
            let (peer, peer_report) = Skilj::builder(database_url.clone())
                .pool_options(skilj::default_pool_options().max_connections(12))
                .identity_provider(idp.clone())
                .event_broadcast_capacity(broadcast_capacity)
                .max_events_per_read(max_events_per_read)
                .bounded_context(bc_name.clone())
                .event_type::<Deposited>()
                .command_type::<Deposit>()
                .reconciliation_role(admin_subject.clone())
                .build()
                .await
                .unwrap();
            assert_eq!(peer_report.skipped_no_access, Vec::<String>::new());
            let pid = wait_for_new_listener_pid(pool, &mut seen_pids, &format!("peer-{idx}")).await;
            let ws_url = bind_peer_graphql(&peer).await;
            peers.push(peer);
            peer_ws_urls.push(ws_url);
            peer_listener_pids.push(pid);
        }
        assert_eq!(peer_listener_pids.len(), peer_count);

        let writer_router = writer.rest_router();
        let reader_jwt = sign_jwt(&reader_subject);

        // Pre-warmup readiness probe: verify every peer receives an event
        // committed on the writer via skilj_events before dropping back to
        // zero active subscribers.
        let mut probe_sockets = Vec::with_capacity(peer_count);
        for (idx, ws_url) in peer_ws_urls.iter().enumerate() {
            probe_sockets.push(
                open_subscriber_ws(ws_url, &reader_jwt, &bc_name, &format!("probe-{idx}")).await,
            );
        }
        tokio::time::sleep(Duration::from_millis(150)).await;
        let (_, probe_seq) = trigger_deposit(
            &writer_router,
            &format!("{}.{}", command_token.id, command_token.secret),
            "probe-account",
            false,
        )
        .await;
        for (idx, ws) in probe_sockets.iter_mut().enumerate() {
            let received = await_ws_sequence(ws, probe_seq, &format!("probe peer-{idx}")).await;
            assert_eq!(received, probe_seq);
        }
        for (idx, ws) in probe_sockets.into_iter().enumerate() {
            close_subscriber_ws(ws, &format!("probe-{idx}")).await;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
        verify_pids_idle(pool, &peer_listener_pids).await;

        Self {
            bc_name,
            writer,
            writer_router,
            command_credential: format!("{}.{}", command_token.id, command_token.secret),
            reader_jwt,
            peers,
            peer_ws_urls,
            peer_listener_pids,
        }
    }

    async fn shutdown(self) {
        for peer in self.peers {
            peer.shutdown(Duration::from_secs(10)).await;
        }
        self.writer.shutdown(Duration::from_secs(10)).await;
    }
}

#[allow(
    clippy::too_many_arguments,
    reason = "benchmark scenario runner passes configuration directly without extra wrapper struct"
)]
async fn run_scenario(
    recorder: &bench::Recorder,
    round: Option<usize>,
    cluster: &BenchCluster,
    server: Option<&bench::ServerStats>,
    subs_per_peer: usize,
    commands: usize,
    label: &str,
) {
    let run_id = generate_token_id();
    let total_subs = cluster.peers.len() * subs_per_peer;

    let (target_seq, mut sockets) = if subs_per_peer > 0 {
        let mut sockets = Vec::with_capacity(total_subs);
        for (peer_idx, ws_url) in cluster.peer_ws_urls.iter().enumerate() {
            for sub_idx in 0..subs_per_peer {
                let ws =
                    open_subscriber_ws(ws_url, &cluster.reader_jwt, &cluster.bc_name, "1").await;
                sockets.push((peer_idx, sub_idx, ws));
            }
        }
        tokio::time::sleep(Duration::from_millis(150)).await;
        let (_, canary_seq) = trigger_deposit(
            &cluster.writer_router,
            &cluster.command_credential,
            &format!("canary-{run_id}"),
            false,
        )
        .await;
        for (peer_idx, sub_idx, ws) in &mut sockets {
            let received = await_ws_sequence(
                ws,
                canary_seq,
                &format!("canary peer={peer_idx} sub={sub_idx}"),
            )
            .await;
            assert_eq!(received, canary_seq);
        }
        (Some(canary_seq + commands as i64), sockets)
    } else {
        (None, Vec::new())
    };

    let server_begin = match server {
        Some(server) if round.is_some() => {
            server.settle().await;
            Some(server.begin(vec![format!("bc_{}", cluster.bc_name)]).await)
        }
        _ => None,
    };

    let per_worker = commands / WORKERS;
    let started = Instant::now();
    let mut writer_tasks = tokio::task::JoinSet::new();
    for worker in 0..WORKERS {
        let router = cluster.writer_router.clone();
        let credential = cluster.command_credential.clone();
        let run_id = run_id.clone();
        writer_tasks.spawn(async move {
            let mut latencies = Vec::with_capacity(per_worker);
            for i in 0..per_worker {
                let account_id = format!("acct-{run_id}-{worker}-{i}");
                let (latency, _) = trigger_deposit(&router, &credential, &account_id, true).await;
                latencies.push(latency);
            }
            latencies
        });
    }

    let mut sub_tasks = tokio::task::JoinSet::new();
    if let Some(target_seq) = target_seq {
        for (peer_idx, sub_idx, mut ws) in sockets.drain(..) {
            sub_tasks.spawn(async move {
                let delivered = await_ws_sequence(
                    &mut ws,
                    target_seq,
                    &format!("subscriber peer={peer_idx} sub={sub_idx}"),
                )
                .await;
                assert_eq!(delivered, target_seq);
                ws
            });
        }
    }

    let (mut latencies, finished_sockets) = tokio::time::timeout(SCENARIO_TIMEOUT, async {
        let mut latencies = Vec::with_capacity(commands);
        while let Some(res) = writer_tasks.join_next().await {
            latencies.extend(res.expect("writer task panicked"));
        }
        let mut finished = Vec::with_capacity(total_subs);
        while let Some(res) = sub_tasks.join_next().await {
            finished.push(res.expect("subscriber drain task panicked"));
        }
        (latencies, finished)
    })
    .await
    .expect("peer_notify_bench scenario timed out");
    let elapsed = started.elapsed();

    for ws in finished_sockets {
        close_subscriber_ws(ws, "1").await;
    }
    if subs_per_peer > 0 {
        tokio::time::sleep(Duration::from_millis(50)).await;
    }

    let server_stats = match (server, server_begin) {
        (Some(server), Some(begin)) => Some(server.end(begin, commands).await),
        _ => None,
    };

    latencies.sort_unstable();
    let pct = |p: f64| latencies[((latencies.len() - 1) as f64 * p) as usize];
    println!(
        "{label:<16} peers={} subs={} commands={commands} {:>7.0} cmd/s   p50 {:>6.1} ms   p99 {:>6.1} ms",
        cluster.peers.len(),
        subs_per_peer,
        latencies.len() as f64 / elapsed.as_secs_f64(),
        pct(0.50).as_secs_f64() * 1000.0,
        pct(0.99).as_secs_f64() * 1000.0,
    );

    if let Some(round) = round {
        recorder.scenario(bench::Scenario {
            name: scenario_name(subs_per_peer),
            round,
            unit: "command",
            operations: latencies.len(),
            expected_operations: commands,
            elapsed,
            samples: &latencies,
            settings: json!({
                "peers": cluster.peers.len(),
                "verified_peer_listeners": cluster.peer_listener_pids.len(),
                "subscribers_per_peer": subs_per_peer,
                "total_subscribers": total_subs,
                "workers": WORKERS,
                "commands": commands,
            })
            .to_string(),
            extra: server_stats
                .map(|stats| ("server", stats))
                .into_iter()
                .collect(),
        });
    }
}

#[test]
#[ignore = "benchmark - run explicitly, see the module doc comment"]
fn peer_notify_bench() {
    let recorder = bench::Recorder::from_env("peer_notify_bench", BENCH_VERSION);
    let peers = parse_peers_from(env_opt("SKILJ_BENCH_PEERS").as_deref());
    let subscribers = parse_subscribers_from(env_opt("SKILJ_BENCH_SUBSCRIBERS").as_deref());
    let commands = parse_commands_from(env_opt("SKILJ_BENCH_COMMANDS").as_deref());
    let require_durable = std::env::var("SKILJ_BENCH_REQUIRE_DURABLE").as_deref() == Ok("1");

    runtime().block_on(async {
        let Some(database_url) =
            skilj_test_support::database_url("skilj_peer_notify_bench").await
        else {
            assert!(
                !require_durable,
                "durable benchmark requires a working database; it cannot skip"
            );
            recorder.skip("no test database");
            return;
        };
        let pool = match db::connect(&database_url).await {
            Ok(pool) => pool,
            Err(err) => {
                assert!(
                    !require_durable,
                    "durable benchmark requires a working database; it cannot skip: {err}"
                );
                eprintln!("skipping: connecting to the test database failed: {err}");
                recorder.skip("no test database");
                return;
            }
        };
        let postgres_settings: serde_json::Value =
            serde_json::from_str(&bench::postgres_settings(&pool).await).unwrap();
        if require_durable {
            for name in ["fsync", "synchronous_commit", "full_page_writes"] {
                assert_eq!(
                    postgres_settings[name], "on",
                    "durable benchmark requires {name}=on"
                );
            }
        }
        db::migrate(&pool)
            .await
            .expect("a migration failing is the code under test failing, never a skip");

        let cluster = BenchCluster::setup(database_url, &pool, peers, commands).await;
        let server = bench::ServerStats::from_env(&pool).await;
        let server_ref = server.as_ref();

        // Warm-up: caches, prepared statements, pool connections.
        run_scenario(&recorder, None, &cluster, None, 0, commands, "(warm-up)").await;

        let rounds = bench::rounds(2);
        for round in 1..=rounds {
            println!("--- round {round} ({commands} commands, {peers} peer(s)) ---");
            for &subs in &subscribers {
                let name = scenario_name(subs);
                run_scenario(
                    &recorder,
                    Some(round),
                    &cluster,
                    server_ref,
                    subs,
                    commands,
                    &name,
                )
                .await;
            }
        }

        cluster.shutdown().await;
        recorder.complete(
            json!({
                "postgres": postgres_settings,
                "rounds": rounds,
                "require_durable": require_durable,
                "warmup": "one unrecorded peer-0sub scenario with 8 callers",
                "boundary": "in-process writer POST /v1/commands/trigger -> Postgres skilj_events NOTIFY -> peer graphql-transport-ws allEvents",
            })
            .to_string(),
        );
    });
}

#[test]
fn peer_notify_bench_env_validation_and_scenario_naming() {
    assert_eq!(parse_peers_from(None), 1);
    assert_eq!(parse_peers_from(Some("3")), 3);
    assert_eq!(parse_subscribers_from(None), vec![0, 1, 4]);
    assert_eq!(parse_subscribers_from(Some("0,2,2")), vec![0, 2]);
    assert_eq!(parse_commands_from(None), 400);
    assert_eq!(parse_commands_from(Some("16")), 16);
    assert_eq!(scenario_name(0), "peer-0sub");
    assert_eq!(scenario_name(1), "peer-1sub");
    assert_eq!(scenario_name(4), "peer-4sub");

    for bad_peers in ["0", "-1", "abc", ""] {
        let err = std::panic::catch_unwind(|| parse_peers_from(Some(bad_peers)))
            .expect_err("invalid SKILJ_BENCH_PEERS must panic");
        let msg = err
            .downcast_ref::<String>()
            .map(String::as_str)
            .or_else(|| err.downcast_ref::<&str>().copied())
            .unwrap_or("");
        assert!(msg.contains("SKILJ_BENCH_PEERS"), "unexpected panic: {msg}");
    }

    for bad_subs in ["", " ", "0,,1", "-1", "nope"] {
        let err = std::panic::catch_unwind(|| parse_subscribers_from(Some(bad_subs)))
            .expect_err("invalid SKILJ_BENCH_SUBSCRIBERS must panic");
        let msg = err
            .downcast_ref::<String>()
            .map(String::as_str)
            .or_else(|| err.downcast_ref::<&str>().copied())
            .unwrap_or("");
        assert!(
            msg.contains("SKILJ_BENCH_SUBSCRIBERS"),
            "unexpected panic: {msg}"
        );
    }

    for bad_cmds in ["0", "7", "17", "abc", ""] {
        let err = std::panic::catch_unwind(|| parse_commands_from(Some(bad_cmds)))
            .expect_err("invalid SKILJ_BENCH_COMMANDS must panic");
        let msg = err
            .downcast_ref::<String>()
            .map(String::as_str)
            .or_else(|| err.downcast_ref::<&str>().copied())
            .unwrap_or("");
        assert!(
            msg.contains("SKILJ_BENCH_COMMANDS"),
            "unexpected panic: {msg}"
        );
    }
}
