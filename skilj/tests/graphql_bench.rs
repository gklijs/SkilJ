//! In-process GraphQL throughput and latency benchmark for issue #277 (part 5)
//! - not a test, so `#[ignore]`d. Run with:
//!
//! ```sh
//! cargo test --release -p skilj --test graphql_bench -- --ignored --nocapture
//! ```
//!
//! (`DATABASE_URL` to run against a server of your own, otherwise the
//! embedded one.) Registers 4 federated bounded contexts (`gql_0..gql_3`) with
//! 8 command types each (32 command types total) and a keyed synchronous
//! projection (`BenchBalance`) per bounded context, using
//! `FederationOptions::new()` so `submitCommand`, `projection`, and `_entities`
//! coexist on `Skilj::graphql_router()` (docs/architecture.md §5, §194, §287;
//! docs/performance.md). Measures 1 and 8 concurrent in-process callers with
//! non-superadmin Role JWTs across:
//!
//! - **submit-command**: `submitCommand` mutations distributed across all 4
//!   bounded contexts and 32 command types with spread `account` keys;
//! - **projection**: `projection` queries reading seeded `BenchBalance` rows
//!   across all 4 bounded contexts;
//! - **entities**: federated `_entities` batch queries reading
//!   `SKILJ_BENCH_ENTITIES_BATCH` (default `8`) projection instances per
//!   request.
//!
//! Environment knobs:
//! - `SKILJ_BENCH_KINDS`: comma-separated subset of
//!   `submit-command,projection,entities` (default all three);
//! - `SKILJ_BENCH_REQUESTS`: requests per scenario (default `400`, positive
//!   multiple of `8`);
//! - `SKILJ_BENCH_ENTITIES_BATCH`: representations per `_entities` request
//!   (default `8`, in `1..=skilj_core::event_store::DEFAULT_MAX_EVENTS_PER_READ`);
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
use http_body_util::BodyExt;
use jiff::Timestamp;
use jsonwebtoken::{EncodingKey, Header};
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use skilj::{CommandType, EventType, IdpConfig, Projection, SigningAlgorithm, Skilj};
use skilj_core::access_control::{AccessLevel, Role, RoleAccessMapping, RoleStatus};
use skilj_core::bootstrap::ContextCreator;
use skilj_core::db::{self, Pool};
use skilj_core::event_store::{
    BoundedContext, BoundedContextStatus, Event, DEFAULT_MAX_EVENTS_PER_READ,
};
use skilj_core::plugin::BoundedContextEvent;
use skilj_core::shared::{generate_token_id, CommandDecision, EventSpec, TagMapping};
use skilj_graphql::federation::FederationOptions;
use skilj_test_support::bench;
use std::time::{Duration, Instant};
use tower::ServiceExt;

const BENCH_VERSION: u32 = 1;
const CONCURRENCY: usize = 8;
const DEFAULT_REQUESTS: usize = 400;
const DEFAULT_ENTITIES_BATCH: usize = 8;
const SEED_KEYS_PER_BC: usize = 16;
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
const TEST_AUDIENCE: &str = "skilj-graphql-bench-client";

#[derive(Debug, Serialize, Deserialize, JsonSchema)]
struct BenchDepositedPayload {
    account: String,
    amount: i64,
}

struct BenchDeposited;

impl EventType for BenchDeposited {
    type Payload = BenchDepositedPayload;
    const NAME: &'static str = "BenchDeposited";
    fn tag_mappings() -> Vec<TagMapping> {
        vec![TagMapping::new("account", "account")]
    }
}

enum BenchEvent {
    BenchDeposited(BenchDepositedPayload),
}

impl BoundedContextEvent for BenchEvent {
    fn try_from_event(event: &Event) -> Option<Result<Self, serde_json::Error>> {
        match event.event_type.name.as_str() {
            "BenchDeposited" => {
                Some(serde_json::from_str(&event.payload).map(BenchEvent::BenchDeposited))
            }
            _ => None,
        }
    }
}

macro_rules! define_bench_command {
    ($struct_name:ident, $cmd_name:literal) => {
        struct $struct_name;

        impl CommandType for $struct_name {
            type Payload = BenchDepositedPayload;
            type Event = BenchEvent;
            const NAME: &'static str = $cmd_name;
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
                        BenchEvent::BenchDeposited(d) => d.amount,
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
                        event_type: BenchDeposited::NAME.to_string(),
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

define_bench_command!(Command0, "Command0");
define_bench_command!(Command1, "Command1");
define_bench_command!(Command2, "Command2");
define_bench_command!(Command3, "Command3");
define_bench_command!(Command4, "Command4");
define_bench_command!(Command5, "Command5");
define_bench_command!(Command6, "Command6");
define_bench_command!(Command7, "Command7");

const COMMAND_NAMES: [&str; COMMANDS_PER_CONTEXT] = [
    "Command0", "Command1", "Command2", "Command3", "Command4", "Command5", "Command6", "Command7",
];

#[derive(Debug, Default, Serialize, Deserialize, JsonSchema)]
struct BenchBalanceState {
    total: i64,
}

struct BenchBalance;

impl Projection for BenchBalance {
    type State = BenchBalanceState;
    type Event = BenchEvent;
    const NAME: &'static str = "BenchBalance";
    fn consumed_event_types() -> Vec<&'static str> {
        vec![BenchDeposited::NAME]
    }
    fn sync() -> bool {
        true
    }
    fn keys(event: &Self::Event) -> Vec<String> {
        let BenchEvent::BenchDeposited(payload) = event;
        vec![payload.account.clone()]
    }
    fn project(state: &mut Self::State, event: &Self::Event, _key: &str) {
        let BenchEvent::BenchDeposited(payload) = event;
        state.total += payload.amount;
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Kind {
    SubmitCommand,
    Projection,
    Entities,
}

impl Kind {
    fn name(self) -> &'static str {
        match self {
            Kind::SubmitCommand => "submit-command",
            Kind::Projection => "projection",
            Kind::Entities => "entities",
        }
    }
}

fn parse_kinds_from(raw: Option<&str>) -> Vec<Kind> {
    let Some(raw) = raw else {
        return vec![Kind::SubmitCommand, Kind::Projection, Kind::Entities];
    };
    assert!(
        !raw.trim().is_empty(),
        "SKILJ_BENCH_KINDS must select at least one kind"
    );
    let mut kinds = Vec::new();
    for token in raw.split(',') {
        let kind = match token {
            "submit-command" => Kind::SubmitCommand,
            "projection" => Kind::Projection,
            "entities" => Kind::Entities,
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

fn parse_entities_batch_from(raw: Option<&str>) -> usize {
    let batch = match raw {
        None => DEFAULT_ENTITIES_BATCH,
        Some(value) => value
            .parse::<usize>()
            .unwrap_or_else(|err| panic!("SKILJ_BENCH_ENTITIES_BATCH={value:?}: {err}")),
    };
    assert!(
        (1..=DEFAULT_MAX_EVENTS_PER_READ).contains(&batch),
        "SKILJ_BENCH_ENTITIES_BATCH ({batch}) must be in 1..={DEFAULT_MAX_EVENTS_PER_READ}"
    );
    batch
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

async fn send_graphql(
    router: &axum::Router,
    jwt: &str,
    query: &str,
    variables: Value,
    with_slowdown: bool,
) -> (Duration, Value) {
    let request = Request::builder()
        .method("POST")
        .uri("/graphql")
        .header("authorization", format!("Bearer {jwt}"))
        .header("content-type", "application/json")
        .body(Body::from(
            json!({ "query": query, "variables": variables }).to_string(),
        ))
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
        "POST /graphql failed: {status} {}",
        String::from_utf8_lossy(&bytes)
    );
    let body: Value = serde_json::from_slice(&bytes).unwrap();
    (started.elapsed(), body)
}

struct Setup {
    skilj: Skilj,
    router: axum::Router,
    bc_names: Vec<String>,
    schemas: Vec<String>,
    writer_jwt: String,
    reader_jwt: String,
    projection_query: String,
}

impl Setup {
    async fn new(database_url: String, pool: &Pool) -> Self {
        let jwks_url = serve_jwks().await;
        let admin_subject = format!("admin_{}", generate_token_id());
        let writer_subject = format!("writer_{}", generate_token_id());
        let reader_subject = format!("reader_{}", generate_token_id());

        let admin_role = insert_role(pool, &admin_subject, "Admin").await;
        let writer_role = insert_role(pool, &writer_subject, "Writer").await;
        let reader_role = insert_role(pool, &reader_subject, "Reader").await;

        let mut bc_names = Vec::with_capacity(CONTEXT_COUNT);
        let mut schemas = Vec::with_capacity(CONTEXT_COUNT);
        let mut federation = FederationOptions::new();
        let mut builder = Skilj::builder(database_url)
            .pool_options(skilj::default_pool_options().max_connections(20))
            .identity_provider(IdpConfig::new(
                jwks_url.parse().unwrap(),
                TEST_ISSUER,
                TEST_AUDIENCE,
                SigningAlgorithm::Rs256,
            ))
            .reconciliation_role(admin_subject)
            .concurrent_index_interval(None)
            .async_projection_poll_interval(Duration::from_secs(3600));

        for i in 0..CONTEXT_COUNT {
            let bc_name = format!("gql_{i}");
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
            grant(pool, &reader_role, &bc, AccessLevel::Read).await;

            federation = federation.publish(bc_name.clone());
            builder = builder
                .bounded_context(bc_name.clone())
                .event_type::<BenchDeposited>()
                .command_type::<Command0>()
                .command_type::<Command1>()
                .command_type::<Command2>()
                .command_type::<Command3>()
                .command_type::<Command4>()
                .command_type::<Command5>()
                .command_type::<Command6>()
                .command_type::<Command7>()
                .projection::<BenchBalance>();

            schemas.push(format!("bc_{bc_name}"));
            bc_names.push(bc_name);
        }

        let (skilj, report) = builder
            .graphql_federation(federation)
            .build()
            .await
            .unwrap();
        assert_eq!(report.skipped_no_access, Vec::<String>::new());
        let router = skilj.graphql_router().await.unwrap();
        let writer_jwt = sign_jwt(&writer_subject);
        let reader_jwt = sign_jwt(&reader_subject);

        // Seed SEED_KEYS_PER_BC accounts per bounded context once before warm-up.
        let submit_mutation = "mutation($bc: String!, $cmd: String!, $payload: String!) { \
             submitCommand(boundedContext: $bc, commandTypeName: $cmd, payload: $payload) { \
                 accepted \
             } \
         }";
        for (bc_idx, bc_name) in bc_names.iter().enumerate() {
            for key_idx in 0..SEED_KEYS_PER_BC {
                let account = format!("seed-{bc_idx}-{key_idx}");
                let cmd = COMMAND_NAMES[key_idx % COMMANDS_PER_CONTEXT];
                let (_, response) = send_graphql(
                    &router,
                    &writer_jwt,
                    submit_mutation,
                    json!({
                        "bc": bc_name,
                        "cmd": cmd,
                        "payload": json!({ "account": account, "amount": 10 }).to_string(),
                    }),
                    false,
                )
                .await;
                assert!(response.get("errors").is_none(), "seed error: {response}");
                assert_eq!(
                    response["data"]["submitCommand"]["accepted"],
                    json!(true),
                    "seed rejected: {response}"
                );
            }
        }

        let fragments: String = bc_names
            .iter()
            .map(|bc| format!("... on {bc}_BenchBalance {{ projectionKey total }}"))
            .collect::<Vec<_>>()
            .join(" ");
        let projection_query = format!(
            "query($bc: String!, $key: String!) {{ \
                 projection(boundedContext: $bc, name: \"BenchBalance\", key: $key) {{ \
                     __typename {fragments} \
                 }} \
             }}"
        );

        Self {
            skilj,
            router,
            bc_names,
            schemas,
            writer_jwt,
            reader_jwt,
            projection_query,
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
    entities_batch: usize,
    label: &str,
) {
    let run_id = generate_token_id();
    let per_caller = requests / callers;
    let server_begin = match (server, round) {
        (Some(server), Some(_)) => {
            server.settle().await;
            Some(server.begin(setup.schemas.clone()).await)
        }
        _ => None,
    };

    let submit_mutation = "mutation($bc: String!, $cmd: String!, $payload: String!) { \
         submitCommand(boundedContext: $bc, commandTypeName: $cmd, payload: $payload) { \
             accepted \
         } \
     }";
    let fragments: String = setup
        .bc_names
        .iter()
        .map(|bc| format!("... on {bc}_BenchBalance {{ projectionKey total }}"))
        .collect::<Vec<_>>()
        .join(" ");
    let entities_query = format!(
        "query($representations: [_Any!]!) {{ \
             _entities(representations: $representations) {{ \
                 __typename {fragments} \
             }} \
         }}"
    );

    let started = Instant::now();
    let mut tasks = tokio::task::JoinSet::new();
    for caller in 0..callers {
        let router = setup.router.clone();
        let bc_names = setup.bc_names.clone();
        let writer_jwt = setup.writer_jwt.clone();
        let reader_jwt = setup.reader_jwt.clone();
        let projection_query = setup.projection_query.clone();
        let entities_query = entities_query.clone();
        let run_id = run_id.clone();
        tasks.spawn(async move {
            let mut latencies = Vec::with_capacity(per_caller);
            let mut called_mask: u32 = 0;
            for i in 0..per_caller {
                let idx = caller * per_caller + i;
                let bc_idx = idx % CONTEXT_COUNT;
                let bc_name = &bc_names[bc_idx];
                match kind {
                    Kind::SubmitCommand => {
                        let cmd_idx = (idx / CONTEXT_COUNT) % COMMANDS_PER_CONTEXT;
                        let account = format!("req-{run_id}-{caller}-{i}");
                        let (latency, response) = send_graphql(
                            &router,
                            &writer_jwt,
                            submit_mutation,
                            json!({
                                "bc": bc_name,
                                "cmd": COMMAND_NAMES[cmd_idx],
                                "payload": json!({ "account": account, "amount": 10 }).to_string(),
                            }),
                            true,
                        )
                        .await;
                        assert!(
                            response.get("errors").is_none(),
                            "submitCommand errors: {response}"
                        );
                        assert_eq!(
                            response["data"]["submitCommand"]["accepted"],
                            json!(true),
                            "submitCommand rejected: {response}"
                        );
                        called_mask |= 1u32 << (bc_idx * COMMANDS_PER_CONTEXT + cmd_idx);
                        latencies.push(latency);
                    }
                    Kind::Projection => {
                        let key_idx = (idx / CONTEXT_COUNT) % SEED_KEYS_PER_BC;
                        let key = format!("seed-{bc_idx}-{key_idx}");
                        let (latency, response) = send_graphql(
                            &router,
                            &reader_jwt,
                            &projection_query,
                            json!({ "bc": bc_name, "key": key }),
                            true,
                        )
                        .await;
                        assert!(
                            response.get("errors").is_none(),
                            "projection errors: {response}"
                        );
                        assert_eq!(
                            response["data"]["projection"]["total"],
                            json!(10),
                            "projection unexpected state: {response}"
                        );
                        latencies.push(latency);
                    }
                    Kind::Entities => {
                        let type_name = format!("{bc_name}_BenchBalance");
                        let representations: Vec<Value> = (0..entities_batch)
                            .map(|j| {
                                let key_idx = (idx + j) % SEED_KEYS_PER_BC;
                                json!({
                                    "__typename": type_name,
                                    "projectionKey": format!("seed-{bc_idx}-{key_idx}"),
                                })
                            })
                            .collect();
                        let (latency, response) = send_graphql(
                            &router,
                            &reader_jwt,
                            &entities_query,
                            json!({ "representations": representations }),
                            true,
                        )
                        .await;
                        assert!(
                            response.get("errors").is_none(),
                            "_entities errors: {response}"
                        );
                        let entities = response["data"]["_entities"]
                            .as_array()
                            .unwrap_or_else(|| panic!("missing _entities array: {response}"));
                        assert_eq!(entities.len(), entities_batch, "{response}");
                        for item in entities {
                            assert_eq!(item["total"], json!(10), "{response}");
                        }
                        latencies.push(latency);
                    }
                }
            }
            (latencies, called_mask)
        });
    }

    let total_command_types = CONTEXT_COUNT * COMMANDS_PER_CONTEXT;
    let mut latencies = Vec::with_capacity(requests);
    let mut total_called_mask: u32 = 0;
    while let Some(res) = tasks.join_next().await {
        let (task_latencies, task_mask) = res.expect("caller task panicked");
        latencies.extend(task_latencies);
        total_called_mask |= task_mask;
    }
    let elapsed = started.elapsed();

    if kind == Kind::SubmitCommand {
        assert_eq!(
            total_called_mask.count_ones() as usize,
            requests.min(total_command_types),
            "submitCommand must cover {} distinct command types (mask={total_called_mask:#010x})",
            requests.min(total_command_types)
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
            "command_types": total_command_types,
        });
        if kind == Kind::Entities {
            settings["entities_batch"] = json!(entities_batch);
        }
        if kind == Kind::SubmitCommand {
            settings["commands_called"] = json!(total_called_mask.count_ones());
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
fn graphql_bench() {
    let recorder = bench::Recorder::from_env("graphql_bench", BENCH_VERSION);
    let kinds = parse_kinds_from(env_opt("SKILJ_BENCH_KINDS").as_deref());
    let requests = parse_requests_from(env_opt("SKILJ_BENCH_REQUESTS").as_deref());
    let entities_batch =
        parse_entities_batch_from(env_opt("SKILJ_BENCH_ENTITIES_BATCH").as_deref());
    let require_durable = std::env::var("SKILJ_BENCH_REQUIRE_DURABLE").as_deref() == Ok("1");

    runtime().block_on(async {
        let Some(database_url) = skilj_test_support::database_url("skilj_graphql_bench").await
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
                entities_batch,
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
                        entities_batch,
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
                "boundary": "in-process POST /graphql (submitCommand, projection, _entities) on Skilj::graphql_router(), no network",
            })
            .to_string(),
        );
    });
}

#[test]
fn graphql_bench_env_validation_and_scenario_naming() {
    assert_eq!(
        parse_kinds_from(None),
        vec![Kind::SubmitCommand, Kind::Projection, Kind::Entities]
    );
    assert_eq!(parse_kinds_from(Some("entities")), vec![Kind::Entities]);
    assert_eq!(
        parse_kinds_from(Some("projection,submit-command")),
        vec![Kind::Projection, Kind::SubmitCommand]
    );
    assert_eq!(parse_requests_from(None), DEFAULT_REQUESTS);
    assert_eq!(parse_requests_from(Some("16")), 16);
    assert_eq!(parse_entities_batch_from(None), DEFAULT_ENTITIES_BATCH);
    assert_eq!(parse_entities_batch_from(Some("4")), 4);
    assert_eq!(
        parse_entities_batch_from(Some(&DEFAULT_MAX_EVENTS_PER_READ.to_string())),
        DEFAULT_MAX_EVENTS_PER_READ
    );

    assert_eq!(scenario_name(Kind::SubmitCommand, 1), "submit-command/1c");
    assert_eq!(scenario_name(Kind::SubmitCommand, 8), "submit-command/8c");
    assert_eq!(scenario_name(Kind::Projection, 1), "projection/1c");
    assert_eq!(scenario_name(Kind::Projection, 8), "projection/8c");
    assert_eq!(scenario_name(Kind::Entities, 1), "entities/1c");
    assert_eq!(scenario_name(Kind::Entities, 8), "entities/8c");

    for bad_kinds in ["", " ", "bogus", "projection,projection", "entities,"] {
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

    let over_max = (DEFAULT_MAX_EVENTS_PER_READ + 1).to_string();
    for bad_batch in ["0", "-1", "abc", "", over_max.as_str()] {
        let err = std::panic::catch_unwind(|| parse_entities_batch_from(Some(bad_batch)))
            .expect_err("invalid SKILJ_BENCH_ENTITIES_BATCH must panic");
        let msg = err
            .downcast_ref::<String>()
            .map(String::as_str)
            .or_else(|| err.downcast_ref::<&str>().copied())
            .unwrap_or("");
        assert!(
            msg.contains("SKILJ_BENCH_ENTITIES_BATCH"),
            "unexpected panic: {msg}"
        );
    }
}
