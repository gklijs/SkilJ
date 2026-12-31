//! In-process MCP agent endpoint throughput and latency benchmark for
//! issue #277 (part 5) - not a test, so `#[ignore]`d. Run with:
//!
//! ```sh
//! cargo test --release -p skilj --features mcp --test agent_bench -- --ignored --nocapture
//! ```
//!
//! (`DATABASE_URL` to run against a server of your own, otherwise the
//! embedded one.) Registers 4 bounded contexts (`ag_<id12>_0..3`) with 8
//! `agent_callable` command types each (32 tools total) and exercises
//! `POST /v1/mcp` on `Skilj::agent_router()` in-process with a non-superadmin
//! Role JWT (`AccessLevel::Write`) at 1 and 8 concurrent callers
//! (docs/architecture.md §263, §287; docs/performance.md):
//!
//! - **tools-list**: `tools/list` JSON-RPC requests returning all 32 sorted
//!   tool definitions;
//! - **tools-call**: `tools/call` JSON-RPC requests cycling across all 32
//!   tools with spread `account` payloads.
//!
//! Environment knobs:
//! - `SKILJ_BENCH_KINDS`: comma-separated subset of `tools-list,tools-call`
//!   (default both);
//! - `SKILJ_BENCH_REQUESTS`: requests per scenario (default `400`, positive
//!   multiple of `8`);
//! - `SKILJ_BENCH_REQUIRE_DURABLE=1`: refuses skipped database setup and
//!   asserts `fsync`, `synchronous_commit`, and `full_page_writes` are `on`;
//! - `SKILJ_BENCH_RECORD`, `SKILJ_BENCH_ROUNDS`, `SKILJ_BENCH_SLOWDOWN_US`,
//!   and `SKILJ_BENCH_SERVER_STATS`: `skilj_test_support::bench`'s knobs.
#![expect(
    clippy::unwrap_used,
    reason = "integration test helpers; allow-unwrap-in-tests skips only #[test] fns and #[cfg(test)] modules"
)]
#![cfg(feature = "mcp")]

use axum::body::Body;
use axum::http::{Request, StatusCode};
use http_body_util::BodyExt;
use jiff::Timestamp;
use jsonwebtoken::{EncodingKey, Header};
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use skilj::{CommandType, EventType, IdpConfig, SigningAlgorithm, Skilj};
use skilj_core::access_control::{AccessLevel, Role, RoleAccessMapping, RoleStatus};
use skilj_core::bootstrap::ContextCreator;
use skilj_core::db::{self, Pool};
use skilj_core::event_store::{BoundedContext, BoundedContextStatus, Event};
use skilj_core::plugin::BoundedContextEvent;
use skilj_core::shared::{generate_token_id, CommandDecision, EventSpec, TagMapping};
use skilj_test_support::bench;
use std::time::{Duration, Instant};
use tower::ServiceExt;

const BENCH_VERSION: u32 = 1;
const CONCURRENCY: usize = 8;
const DEFAULT_REQUESTS: usize = 400;
const CONTEXT_COUNT: usize = 4;
const COMMANDS_PER_CONTEXT: usize = 8;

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
const TEST_AUDIENCE: &str = "skilj-agent-bench-client";

#[derive(Debug, Serialize, Deserialize, JsonSchema)]
struct AgentDepositedPayload {
    account: String,
    amount: i64,
}

struct AgentDeposited;

impl EventType for AgentDeposited {
    type Payload = AgentDepositedPayload;
    const NAME: &'static str = "AgentDeposited";
    fn tag_mappings() -> Vec<TagMapping> {
        vec![TagMapping::new("account", "account")]
    }
}

enum AgentEvent {
    AgentDeposited(AgentDepositedPayload),
}

impl BoundedContextEvent for AgentEvent {
    fn try_from_event(event: &Event) -> Option<Result<Self, serde_json::Error>> {
        match event.event_type.name.as_str() {
            "AgentDeposited" => {
                Some(serde_json::from_str(&event.payload).map(AgentEvent::AgentDeposited))
            }
            _ => None,
        }
    }
}

macro_rules! define_agent_command {
    ($struct_name:ident, $cmd_name:literal) => {
        struct $struct_name;

        impl CommandType for $struct_name {
            type Payload = AgentDepositedPayload;
            type Event = AgentEvent;
            const NAME: &'static str = $cmd_name;
            fn agent_callable() -> bool {
                true
            }
            fn tag_mappings() -> Vec<TagMapping> {
                vec![TagMapping::new("account", "account")]
            }
            fn decide(
                payload: &Self::Payload,
                matching_events: &[Self::Event],
            ) -> CommandDecision {
                let balance: i64 = matching_events
                    .iter()
                    .map(|event| match event {
                        AgentEvent::AgentDeposited(d) => d.amount,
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
                        event_type: AgentDeposited::NAME.to_string(),
                        payload: json!({
                            "account": payload.account,
                            "amount": payload.amount,
                        }),
                    }],
                }
            }
        }
    };
}

define_agent_command!(Command0, "Command0");
define_agent_command!(Command1, "Command1");
define_agent_command!(Command2, "Command2");
define_agent_command!(Command3, "Command3");
define_agent_command!(Command4, "Command4");
define_agent_command!(Command5, "Command5");
define_agent_command!(Command6, "Command6");
define_agent_command!(Command7, "Command7");

const COMMAND_NAMES: [&str; COMMANDS_PER_CONTEXT] = [
    "Command0", "Command1", "Command2", "Command3", "Command4", "Command5", "Command6", "Command7",
];

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Kind {
    ToolsList,
    ToolsCall,
}

impl Kind {
    fn name(self) -> &'static str {
        match self {
            Kind::ToolsList => "tools-list",
            Kind::ToolsCall => "tools-call",
        }
    }
}

fn parse_kinds_from(raw: Option<&str>) -> Vec<Kind> {
    let Some(raw) = raw else {
        return vec![Kind::ToolsList, Kind::ToolsCall];
    };
    assert!(
        !raw.trim().is_empty(),
        "SKILJ_BENCH_KINDS must select at least one kind"
    );
    let mut kinds = Vec::new();
    for token in raw.split(',') {
        let kind = match token {
            "tools-list" => Kind::ToolsList,
            "tools-call" => Kind::ToolsCall,
            other => panic!("invalid SKILJ_BENCH_KINDS entry {other:?} in {raw:?}"),
        };
        assert!(
            !kinds.contains(&kind),
            "duplicate SKILJ_BENCH_KINDS entry {token:?} in {raw:?}"
        );
        kinds.push(kind);
    }
    assert!(
        !kinds.is_empty(),
        "SKILJ_BENCH_KINDS must select at least one kind"
    );
    kinds
}

fn parse_requests_from(raw: Option<&str>) -> usize {
    let requests = match raw {
        None => DEFAULT_REQUESTS,
        Some(value) => value
            .parse::<usize>()
            .unwrap_or_else(|err| panic!("SKILJ_BENCH_REQUESTS={value:?}: {err}")),
    };
    assert!(
        requests >= CONCURRENCY && requests.is_multiple_of(CONCURRENCY),
        "SKILJ_BENCH_REQUESTS ({requests}) must be a positive multiple of {CONCURRENCY}"
    );
    requests
}

fn env_opt(name: &str) -> Option<String> {
    match std::env::var(name) {
        Ok(val) => Some(val),
        Err(std::env::VarError::NotPresent) => None,
        Err(err) => panic!("{name}: {err}"),
    }
}

fn scenario_name(kind: Kind, callers: usize) -> String {
    format!("{}/{callers}c", kind.name())
}

fn runtime() -> &'static tokio::runtime::Runtime {
    static RUNTIME: std::sync::OnceLock<tokio::runtime::Runtime> = std::sync::OnceLock::new();
    RUNTIME.get_or_init(|| tokio::runtime::Runtime::new().expect("tokio runtime"))
}

fn now() -> Timestamp {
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
        "exp": (Timestamp::now() + jiff::SignedDuration::from_hours(1)).as_second(),
    });
    let key = EncodingKey::from_rsa_pem(TEST_PRIVATE_KEY_PEM.as_bytes())
        .expect("well-formed test RSA private key");
    jsonwebtoken::encode(&header, &claims, &key).expect("signing test JWT")
}

async fn insert_role(pool: &Pool, subject: &str, name: &str) -> Role {
    let role = Role {
        identity_subject_key: None,
        id: generate_token_id(),
        external_subject: subject.to_string(),
        name: name.to_string(),
        superadmin: false,
        status: RoleStatus::Active,
        created_at: now(),
        revoked_at: None,
    };
    db::insert_role(pool, &role).await.unwrap();
    role
}

async fn grant(pool: &Pool, role: &Role, bc: &BoundedContext, level: AccessLevel) {
    let mapping = RoleAccessMapping {
        role: role.clone(),
        bounded_context: bc.clone(),
        level,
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
}

async fn post_mcp(router: &axum::Router, jwt: &str, body: &Value) -> (Duration, Value) {
    let request = Request::builder()
        .method("POST")
        .uri("/v1/mcp")
        .header("authorization", format!("Bearer {jwt}"))
        .header("content-type", "application/json")
        .body(Body::from(body.to_string()))
        .unwrap();
    let started = Instant::now();
    bench::slowdown().await;
    let response = router.clone().oneshot(request).await.unwrap();
    let status = response.status();
    let bytes = response.into_body().collect().await.unwrap().to_bytes();
    assert_eq!(
        status,
        StatusCode::OK,
        "POST /v1/mcp failed: {status} {}",
        String::from_utf8_lossy(&bytes)
    );
    let parsed: Value = serde_json::from_slice(&bytes).unwrap();
    (started.elapsed(), parsed)
}

struct Setup {
    skilj: Skilj,
    router: axum::Router,
    schemas: Vec<String>,
    tool_names: Vec<String>,
    writer_jwt: String,
}

impl Setup {
    async fn new(database_url: String, pool: &Pool) -> Self {
        let jwks_url = serve_jwks().await;
        let admin_subject = format!("admin_{}", generate_token_id());
        let writer_subject = format!("writer_{}", generate_token_id());

        let admin_role = insert_role(pool, &admin_subject, "Admin").await;
        let writer_role = insert_role(pool, &writer_subject, "Writer").await;

        let id = generate_token_id();
        let prefix = id.get(..12).unwrap();
        let mut schemas = Vec::with_capacity(CONTEXT_COUNT);
        let mut tool_names = Vec::with_capacity(CONTEXT_COUNT * COMMANDS_PER_CONTEXT);
        let mut builder = Skilj::builder(database_url)
            .pool_options(skilj::default_pool_options().max_connections(20))
            .identity_provider(IdpConfig::new(
                jwks_url.parse().unwrap(),
                TEST_ISSUER,
                TEST_AUDIENCE,
                SigningAlgorithm::Rs256,
            ))
            .reconciliation_role(admin_subject)
            .concurrent_index_interval(None);

        for i in 0..CONTEXT_COUNT {
            let bc_name = format!("ag_{prefix}_{i}");
            let bc = BoundedContext {
                name: bc_name.clone(),
                status: BoundedContextStatus::Active,
                created_at: now(),
                created_by: ContextCreator::SystemCreator,
                template: None,
            };
            db::insert_bounded_context(pool, &bc).await.unwrap();
            grant(pool, &admin_role, &bc, AccessLevel::Admin).await;
            grant(pool, &writer_role, &bc, AccessLevel::Write).await;

            builder = builder
                .bounded_context(bc_name.clone())
                .event_type::<AgentDeposited>()
                .command_type::<Command0>()
                .command_type::<Command1>()
                .command_type::<Command2>()
                .command_type::<Command3>()
                .command_type::<Command4>()
                .command_type::<Command5>()
                .command_type::<Command6>()
                .command_type::<Command7>();

            schemas.push(format!("bc_{bc_name}"));
            for cmd in COMMAND_NAMES {
                tool_names.push(format!("{bc_name}-{cmd}"));
            }
        }

        let (skilj, report) = builder.build().await.unwrap();
        assert_eq!(report.skipped_no_access, Vec::<String>::new());
        let router = skilj.agent_router();
        let writer_jwt = sign_jwt(&writer_subject);

        Self {
            skilj,
            router,
            schemas,
            tool_names,
            writer_jwt,
        }
    }

    async fn shutdown(self) {
        drop(self.router);
        self.skilj.shutdown(Duration::from_secs(10)).await;
    }
}

#[allow(
    clippy::too_many_arguments,
    reason = "benchmark scenario runner passes configuration directly without extra wrapper struct"
)]
async fn run_scenario(
    recorder: &bench::Recorder,
    round: Option<usize>,
    setup: &Setup,
    server: Option<&bench::ServerStats>,
    kind: Kind,
    callers: usize,
    requests: usize,
    label: &str,
) {
    let run_id = generate_token_id();
    let per_caller = requests / callers;
    let total_tools = CONTEXT_COUNT * COMMANDS_PER_CONTEXT;
    let server_begin = match (server, round) {
        (Some(server), Some(_)) => {
            server.settle().await;
            Some(server.begin(setup.schemas.clone()).await)
        }
        _ => None,
    };

    let list_body = json!({
        "jsonrpc": "2.0",
        "id": 1,
        "method": "tools/list",
    });

    let started = Instant::now();
    let mut tasks = tokio::task::JoinSet::new();
    for caller in 0..callers {
        let router = setup.router.clone();
        let tool_names = setup.tool_names.clone();
        let writer_jwt = setup.writer_jwt.clone();
        let list_body = list_body.clone();
        let run_id = run_id.clone();
        tasks.spawn(async move {
            let mut latencies = Vec::with_capacity(per_caller);
            let mut called_mask: u32 = 0;
            for i in 0..per_caller {
                let idx = caller * per_caller + i;
                match kind {
                    Kind::ToolsList => {
                        let (latency, answer) = post_mcp(&router, &writer_jwt, &list_body).await;
                        let tools = answer["result"]["tools"]
                            .as_array()
                            .unwrap_or_else(|| panic!("tools/list missing tools array: {answer}"));
                        assert_eq!(tools.len(), total_tools, "{answer}");
                        assert!(
                            tools.windows(2).all(|w| {
                                w[0]["name"].as_str().unwrap() < w[1]["name"].as_str().unwrap()
                            }),
                            "tools/list not sorted: {answer}"
                        );
                        latencies.push(latency);
                    }
                    Kind::ToolsCall => {
                        let tool_idx = idx % total_tools;
                        let tool_name = &tool_names[tool_idx];
                        let account = format!("acct-{run_id}-{caller}-{i}");
                        let call_body = json!({
                            "jsonrpc": "2.0",
                            "id": 2,
                            "method": "tools/call",
                            "params": {
                                "name": tool_name,
                                "arguments": {
                                    "payload": {
                                        "account": account,
                                        "amount": 10,
                                    }
                                }
                            }
                        });
                        let (latency, answer) = post_mcp(&router, &writer_jwt, &call_body).await;
                        assert_ne!(
                            answer["result"]["isError"],
                            json!(true),
                            "tools/call error: {answer}"
                        );
                        assert_eq!(
                            answer["result"]["structuredContent"]["outcome"],
                            json!("accepted"),
                            "tools/call unexpected outcome: {answer}"
                        );
                        called_mask |= 1u32 << tool_idx;
                        latencies.push(latency);
                    }
                }
            }
            (latencies, called_mask)
        });
    }

    let mut latencies = Vec::with_capacity(requests);
    let mut total_called_mask: u32 = 0;
    while let Some(res) = tasks.join_next().await {
        let (task_latencies, task_mask) = res.expect("caller task panicked");
        latencies.extend(task_latencies);
        total_called_mask |= task_mask;
    }
    let elapsed = started.elapsed();

    if kind == Kind::ToolsCall {
        assert_eq!(
            total_called_mask.count_ones() as usize,
            requests.min(total_tools),
            "tools/call must cover {} distinct tools (mask={total_called_mask:#010x})",
            requests.min(total_tools)
        );
    }

    let server_stats = match (server, server_begin) {
        (Some(server), Some(begin)) => Some(server.end(begin, latencies.len()).await),
        _ => None,
    };

    latencies.sort_unstable();
    let pct = |p: f64| latencies[((latencies.len() - 1) as f64 * p) as usize];
    println!(
        "{label:<28} {:>7.0} req/s   p50 {:>6.1} ms   p99 {:>6.1} ms",
        latencies.len() as f64 / elapsed.as_secs_f64(),
        pct(0.50).as_secs_f64() * 1000.0,
        pct(0.99).as_secs_f64() * 1000.0,
    );

    if let Some(round) = round {
        let mut settings = json!({
            "kind": kind.name(),
            "callers": callers,
            "requests": requests,
            "contexts": CONTEXT_COUNT,
            "tools": total_tools,
        });
        if kind == Kind::ToolsCall {
            settings["tools_called"] = json!(total_called_mask.count_ones());
        }
        recorder.scenario(bench::Scenario {
            name: scenario_name(kind, callers),
            round,
            unit: "request",
            operations: latencies.len(),
            expected_operations: per_caller * callers,
            elapsed,
            samples: &latencies,
            settings: settings.to_string(),
            extra: server_stats
                .map(|stats| ("server", stats))
                .into_iter()
                .collect(),
        });
    }
}

#[test]
#[ignore = "benchmark - run explicitly, see the module doc comment"]
fn agent_bench() {
    let recorder = bench::Recorder::from_env("agent_bench", BENCH_VERSION);
    let kinds = parse_kinds_from(env_opt("SKILJ_BENCH_KINDS").as_deref());
    let requests = parse_requests_from(env_opt("SKILJ_BENCH_REQUESTS").as_deref());
    let require_durable = std::env::var("SKILJ_BENCH_REQUIRE_DURABLE").as_deref() == Ok("1");

    runtime().block_on(async {
        let Some(database_url) = skilj_test_support::database_url("skilj_agent_bench").await else {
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
        let postgres_settings: Value =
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

        let setup = Setup::new(database_url, &pool).await;
        let server = bench::ServerStats::from_env(&pool).await;
        let server_ref = server.as_ref();

        for &kind in &kinds {
            let label = format!("(warm-up, {})", kind.name());
            run_scenario(
                &recorder,
                None,
                &setup,
                None,
                kind,
                CONCURRENCY,
                requests,
                &label,
            )
            .await;
        }
        if let Some(server) = server_ref {
            server.settle().await;
        }

        let rounds = bench::rounds(2);
        for round in 1..=rounds {
            println!("--- round {round} ({requests} requests each) ---");
            for &kind in &kinds {
                for callers in [1, CONCURRENCY] {
                    let name = scenario_name(kind, callers);
                    run_scenario(
                        &recorder,
                        Some(round),
                        &setup,
                        server_ref,
                        kind,
                        callers,
                        requests,
                        &name,
                    )
                    .await;
                }
            }
        }

        setup.shutdown().await;
        recorder.complete(
            json!({
                "postgres": postgres_settings,
                "rounds": rounds,
                "require_durable": require_durable,
                "warmup": "one unrecorded 8-caller scenario per selected kind",
                "boundary": "in-process POST /v1/mcp (tools/list, tools/call) on Skilj::agent_router(), no network",
            })
            .to_string(),
        );
    });
}

#[test]
fn agent_bench_env_validation_and_scenario_naming() {
    assert_eq!(
        parse_kinds_from(None),
        vec![Kind::ToolsList, Kind::ToolsCall]
    );
    assert_eq!(parse_kinds_from(Some("tools-list")), vec![Kind::ToolsList]);
    assert_eq!(
        parse_kinds_from(Some("tools-call,tools-list")),
        vec![Kind::ToolsCall, Kind::ToolsList]
    );
    assert_eq!(parse_requests_from(None), DEFAULT_REQUESTS);
    assert_eq!(parse_requests_from(Some("16")), 16);

    assert_eq!(scenario_name(Kind::ToolsList, 1), "tools-list/1c");
    assert_eq!(scenario_name(Kind::ToolsList, 8), "tools-list/8c");
    assert_eq!(scenario_name(Kind::ToolsCall, 1), "tools-call/1c");
    assert_eq!(scenario_name(Kind::ToolsCall, 8), "tools-call/8c");

    for bad_kinds in ["", " ", "bogus", "tools-list,tools-list", "tools-call,"] {
        let err = std::panic::catch_unwind(|| parse_kinds_from(Some(bad_kinds)))
            .expect_err("invalid SKILJ_BENCH_KINDS must panic");
        let msg = err
            .downcast_ref::<String>()
            .map(String::as_str)
            .or_else(|| err.downcast_ref::<&str>().copied())
            .unwrap_or("");
        assert!(msg.contains("SKILJ_BENCH_KINDS"), "unexpected panic: {msg}");
    }

    for bad_reqs in ["0", "7", "17", "-8", "abc", ""] {
        let err = std::panic::catch_unwind(|| parse_requests_from(Some(bad_reqs)))
            .expect_err("invalid SKILJ_BENCH_REQUESTS must panic");
        let msg = err
            .downcast_ref::<String>()
            .map(String::as_str)
            .or_else(|| err.downcast_ref::<&str>().copied())
            .unwrap_or("");
        assert!(
            msg.contains("SKILJ_BENCH_REQUESTS"),
            "unexpected panic: {msg}"
        );
    }
}
