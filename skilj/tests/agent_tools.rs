//! The agent endpoint (issue #229, docs/architecture.md §263) with types
//! of this test's own, over `Skilj::agent_router()`: what startup refuses
//! about a marked command type, `#[requires_role]`, approval, a command
//! without REST triggering, owner scopes, a panicking `decide()`, tenants,
//! and OAuth discovery (`SkiljBuilder::agent_endpoint_url`). skilj-demo's
//! `tests/agent_tools.rs` covers the listing, rejections, idempotency and
//! the transport with the demo's banking commands.
#![expect(
    clippy::unwrap_used,
    reason = "integration test helpers; allow-unwrap-in-tests skips only #[test] fns and #[cfg(test)] modules"
)]
#![cfg(feature = "mcp")]

use axum::body::Body;
use axum::http::{HeaderMap, Request, StatusCode};
use http_body_util::BodyExt;
use jsonwebtoken::{EncodingKey, Header};
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use skilj::{
    requires_role, CommandType, EventType, IdpConfig, SigningAlgorithm, Skilj, SkiljBuilder,
};
use skilj_core::access_control::{AccessLevel, Role, RoleAccessMapping, RoleStatus};
use skilj_core::bootstrap::ContextCreator;
use skilj_core::db::{self, Pool};
use skilj_core::event_store::{BoundedContext, BoundedContextStatus, Event};
use skilj_core::plugin::BoundedContextEvent;
use skilj_core::shared::{
    generate_token_id, generate_token_secret, CommandDecision, EventSpec, TagMapping,
};
use tower::ServiceExt;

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
const TEST_AUDIENCE: &str = "skilj-agent-test-client";

// --- types ---

#[derive(Debug, Serialize, Deserialize, JsonSchema)]
struct NotePayload {
    id: String,
    owner: String,
}

struct Noted;

impl EventType for Noted {
    type Payload = NotePayload;
    const NAME: &'static str = "Noted";
    fn tag_mappings() -> Vec<TagMapping> {
        vec![
            TagMapping::new("id", "id"),
            TagMapping::new("owner", "owner"),
        ]
    }
}

enum Events {
    #[allow(dead_code, reason = "decide() never reads the history in these tests")]
    Noted(NotePayload),
}

impl BoundedContextEvent for Events {
    fn try_from_event(event: &Event) -> Option<Result<Self, serde_json::Error>> {
        (event.event_type.name == "Noted")
            .then(|| serde_json::from_str(&event.payload).map(Events::Noted))
    }
}

fn note(payload: &NotePayload) -> CommandDecision {
    CommandDecision::Accepted {
        events: vec![EventSpec {
            event_type: "Noted".to_string(),
            payload: json!({ "id": payload.id, "owner": payload.owner }),
        }],
    }
}

/// Marked, and only for the role named treasurer (PLAN-1).
struct Guarded;

#[requires_role("treasurer")]
impl CommandType for Guarded {
    type Payload = NotePayload;
    type Event = Events;
    const NAME: &'static str = "Guarded";
    fn agent_callable() -> bool {
        true
    }
    fn decide(payload: &Self::Payload, _: &[Self::Event]) -> CommandDecision {
        note(payload)
    }
}

/// Marked, and needs approval (OP-5).
struct Approved;

impl CommandType for Approved {
    type Payload = NotePayload;
    type Event = Events;
    const NAME: &'static str = "Approved";
    fn agent_callable() -> bool {
        true
    }
    fn requires_approval() -> bool {
        true
    }
    fn decide(payload: &Self::Payload, _: &[Self::Event]) -> CommandDecision {
        note(payload)
    }
}

/// Marked, without REST triggering (PLAN-3).
struct NoRest;

impl CommandType for NoRest {
    type Payload = NotePayload;
    type Event = Events;
    const NAME: &'static str = "NoRest";
    fn agent_callable() -> bool {
        true
    }
    fn decide(payload: &Self::Payload, _: &[Self::Event]) -> CommandDecision {
        note(payload)
    }
}

/// Marked, triggerable over REST, with an owner dimension (PLAN-8).
struct Owned;

impl CommandType for Owned {
    type Payload = NotePayload;
    type Event = Events;
    const NAME: &'static str = "Owned";
    fn agent_callable() -> bool {
        true
    }
    fn rest_trigger_allowed() -> bool {
        true
    }
    fn tag_mappings() -> Vec<TagMapping> {
        vec![
            TagMapping::new("id", "id"),
            TagMapping::new("owner", "owner"),
        ]
    }
    fn owner_tag_key() -> Option<&'static str> {
        Some("owner")
    }
    fn decide(payload: &Self::Payload, _: &[Self::Event]) -> CommandDecision {
        note(payload)
    }
}

/// Marked, and its decide() panics (OP-1).
struct Explodes;

impl CommandType for Explodes {
    type Payload = NotePayload;
    type Event = Events;
    const NAME: &'static str = "Explodes";
    fn agent_callable() -> bool {
        true
    }
    fn decide(payload: &Self::Payload, _: &[Self::Event]) -> CommandDecision {
        panic!("decide() blew up on {} near the-secret-detail", payload.id)
    }
}

/// A payload that holds itself.
#[derive(Debug, Serialize, Deserialize, JsonSchema)]
struct TreePayload {
    children: Vec<TreePayload>,
}

/// Marked, with a recursive payload: refused at startup.
struct Grow;

impl CommandType for Grow {
    type Payload = TreePayload;
    type Event = Events;
    const NAME: &'static str = "Grow";
    fn agent_callable() -> bool {
        true
    }
}

/// Unmarked, with a recursive payload: builds.
struct GrowQuietly;

impl CommandType for GrowQuietly {
    type Payload = TreePayload;
    type Event = Events;
    const NAME: &'static str = "GrowQuietly";
}

/// Marked, with a name that makes its tool name over 64 characters.
struct Long;

impl CommandType for Long {
    type Payload = NotePayload;
    type Event = Events;
    const NAME: &'static str =
        "ThisCommandNameIsLongEnoughThatItsToolNameGoesOverTheLimitOfSixtyFour";
    fn agent_callable() -> bool {
        true
    }
}

// --- harness ---

fn runtime() -> &'static tokio::runtime::Runtime {
    static RUNTIME: std::sync::OnceLock<tokio::runtime::Runtime> = std::sync::OnceLock::new();
    RUNTIME.get_or_init(|| tokio::runtime::Runtime::new().unwrap())
}

static TEST_DB: tokio::sync::OnceCell<Option<(String, Pool)>> = tokio::sync::OnceCell::const_new();

async fn test_db() -> Option<(String, Pool)> {
    TEST_DB
        .get_or_init(|| async {
            let database_url = skilj_test_support::database_url("skilj_agent_tools").await?;
            let pool = match db::connect(&database_url).await {
                Ok(pool) => pool,
                Err(e) => {
                    eprintln!("skipping: connecting to the test database failed: {e}");
                    return None;
                }
            };
            db::migrate(&pool)
                .await
                .expect("a migration failing is the code under test failing, never a skip");
            Some((database_url, pool))
        })
        .await
        .clone()
}

fn unique_name(prefix: &str) -> String {
    format!("{prefix}_{}", generate_token_id())
}

fn test_now() -> jiff::Timestamp {
    jiff::Timestamp::now()
        .round(
            jiff::TimestampRound::new()
                .smallest(jiff::Unit::Microsecond)
                .mode(jiff::RoundMode::Trunc),
        )
        .unwrap()
}

async fn serve_jwks() -> String {
    let jwks = json!({ "keys": [{
        "kty": "RSA", "use": "sig", "alg": "RS256", "kid": TEST_KID,
        "n": TEST_MODULUS_N, "e": TEST_EXPONENT_E,
    }]});
    let app = axum::Router::new().route(
        "/jwks.json",
        axum::routing::get(move || {
            let jwks = jwks.clone();
            async move { axum::Json(jwks) }
        }),
    );
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move {
        axum::serve(listener, app).await.unwrap();
    });
    format!("http://{addr}/jwks.json")
}

/// A JWT for `subject` with `audiences` as its `aud`.
fn sign_jwt(subject: &str, audiences: &[&str]) -> String {
    let mut header = Header::new(jsonwebtoken::Algorithm::RS256);
    header.kid = Some(TEST_KID.to_string());
    let aud = match audiences {
        [one] => json!(one),
        several => json!(several),
    };
    let claims = json!({
        "sub": subject,
        "iss": TEST_ISSUER,
        "aud": aud,
        "exp": (jiff::Timestamp::now() + jiff::SignedDuration::from_hours(1)).as_second(),
    });
    let key = EncodingKey::from_rsa_pem(TEST_PRIVATE_KEY_PEM.as_bytes()).unwrap();
    jsonwebtoken::encode(&header, &claims, &key).unwrap()
}

async fn insert_context(pool: &Pool, name: &str) -> BoundedContext {
    let bc = BoundedContext {
        name: name.to_string(),
        status: BoundedContextStatus::Active,
        created_at: test_now(),
        created_by: ContextCreator::SystemCreator,
        template: None,
    };
    db::insert_bounded_context(pool, &bc).await.unwrap();
    bc
}

async fn insert_role(pool: &Pool, name: &str, superadmin: bool) -> Role {
    let role = Role {
        identity_subject_key: None,
        id: generate_token_id(),
        external_subject: unique_name("subject"),
        name: name.to_string(),
        superadmin,
        status: RoleStatus::Active,
        created_at: test_now(),
        revoked_at: None,
    };
    db::insert_role(pool, &role).await.unwrap();
    role
}

async fn grant(
    pool: &Pool,
    role: &Role,
    bounded_context: &str,
    level: AccessLevel,
    scope: Option<&str>,
) -> RoleAccessMapping {
    let mapping = RoleAccessMapping {
        role: role.clone(),
        bounded_context: db::get_bounded_context(pool, bounded_context)
            .await
            .unwrap()
            .unwrap(),
        level,
        can_read_sensitive: false,
        scope: scope.map(str::to_string),
        capabilities: Default::default(),
        delegable: Default::default(),
        status: RoleStatus::Active,
        created_at: test_now(),
        revoked_at: None,
    };
    db::insert_role_access_mapping(pool, &mapping)
        .await
        .unwrap();
    mapping
}

async fn mint_token(
    pool: &Pool,
    admin: &RoleAccessMapping,
    command: &str,
    scope: Option<&str>,
) -> String {
    let command_type = db::get_command_type(pool, &admin.bounded_context.name, command)
        .await
        .unwrap()
        .unwrap();
    let token = skilj_core::access_control::create_command_token(
        admin,
        &command_type,
        generate_token_id(),
        generate_token_secret(),
        scope.map(str::to_string),
        test_now(),
    )
    .unwrap();
    db::insert_command_token(pool, &token).await.unwrap();
    format!("{}.{}", token.id, token.secret)
}

fn idp(jwks_url: &str) -> IdpConfig {
    IdpConfig::new(
        jwks_url.parse().unwrap(),
        TEST_ISSUER,
        TEST_AUDIENCE,
        SigningAlgorithm::Rs256,
    )
}

fn builder(database_url: &str) -> SkiljBuilder {
    Skilj::builder(database_url).pool_options(db::PgPoolOptions::new().max_connections(3))
}

struct App {
    skilj: Skilj,
    router: axum::Router,
    bc: String,
    admin: RoleAccessMapping,
}

/// A fresh bounded context with this test's marked types, its admin
/// (the reconciliation role), and the agent router.
async fn app(pool: Pool, database_url: &str) -> App {
    let bc = unique_name("agents");
    insert_context(&pool, &bc).await;
    let admin_role = insert_role(&pool, "Admin", false).await;
    let admin = grant(&pool, &admin_role, &bc, AccessLevel::Admin, None).await;
    let jwks_url = serve_jwks().await;
    let (skilj, _) = builder(database_url)
        .identity_provider(idp(&jwks_url))
        .reconciliation_role(admin_role.external_subject.clone())
        .bounded_context(bc.clone())
        .event_type::<Noted>()
        .command_type::<Guarded>()
        .command_type::<Approved>()
        .command_type::<NoRest>()
        .command_type::<Owned>()
        .command_type::<Explodes>()
        .build()
        .await
        .unwrap();
    let router = skilj.agent_router();
    App {
        skilj,
        router,
        bc,
        admin,
    }
}

async fn send(router: &axum::Router, request: Request<Body>) -> (StatusCode, HeaderMap, Value) {
    let response = router.clone().oneshot(request).await.unwrap();
    let status = response.status();
    let headers = response.headers().clone();
    let bytes = response.into_body().collect().await.unwrap().to_bytes();
    (
        status,
        headers,
        serde_json::from_slice(&bytes).unwrap_or(Value::Null),
    )
}

/// POSTs `body` to `/v1/mcp` with `authorization` as the whole header.
async fn post_with(
    router: &axum::Router,
    authorization: Option<&str>,
    body: Value,
) -> (StatusCode, HeaderMap, Value) {
    let mut request = Request::builder()
        .method("POST")
        .uri("/v1/mcp")
        .header("content-type", "application/json");
    if let Some(authorization) = authorization {
        request = request.header("authorization", authorization);
    }
    send(router, request.body(Body::from(body.to_string())).unwrap()).await
}

async fn post(
    router: &axum::Router,
    credential: &str,
    body: Value,
) -> (StatusCode, HeaderMap, Value) {
    post_with(router, Some(&format!("Bearer {credential}")), body).await
}

fn list() -> Value {
    json!({"jsonrpc": "2.0", "id": 1, "method": "tools/list"})
}

fn call(name: &str, payload: Value) -> Value {
    json!({"jsonrpc": "2.0", "id": 2, "method": "tools/call",
           "params": {"name": name, "arguments": {"payload": payload}}})
}

async fn listed(router: &axum::Router, credential: &str) -> Vec<String> {
    let (status, _, answer) = post(router, credential, list()).await;
    assert_eq!(status, StatusCode::OK, "{answer}");
    answer["result"]["tools"]
        .as_array()
        .unwrap_or_else(|| panic!("{answer}"))
        .iter()
        .map(|t| t["name"].as_str().unwrap().to_string())
        .collect()
}

async fn called(router: &axum::Router, credential: &str, name: &str, payload: Value) -> Value {
    let (status, _, answer) = post(router, credential, call(name, payload)).await;
    assert_eq!(status, StatusCode::OK, "{answer}");
    answer
}

async fn event_ids(pool: &Pool, bc: &str) -> Vec<String> {
    db::list_events_for_bounded_context(pool, bc)
        .await
        .unwrap()
        .into_iter()
        .map(|e| serde_json::from_str::<Value>(&e.payload).unwrap()["id"].to_string())
        .collect()
}

fn challenge(headers: &HeaderMap) -> String {
    headers["www-authenticate"].to_str().unwrap().to_string()
}

// --- tests ---

/// AC3: build() refuses a marked command type with a recursive payload,
/// and one whose tool name is over 64 characters, naming it; an unmarked
/// recursive payload builds.
#[test]
fn startup_refuses_a_marked_command_that_can_t_be_a_tool() {
    runtime().block_on(async {
        let Some((database_url, _pool)) = test_db().await else {
            return;
        };
        let refused = builder(&database_url)
            .bounded_context("shop")
            .command_type::<Grow>()
            .build()
            .await
            .err()
            .expect("a recursive marked payload is refused");
        assert_eq!(
            skilj_core::error::SkiljRejection::code(&refused),
            "agent_tool_refused"
        );
        assert!(refused.to_string().contains("shop-Grow"), "{refused}");

        let refused = builder(&database_url)
            .bounded_context("shop")
            .command_type::<Long>()
            .build()
            .await
            .err()
            .expect("an overlong tool name is refused");
        assert_eq!(
            skilj_core::error::SkiljRejection::code(&refused),
            "agent_tool_refused"
        );
        assert!(refused.to_string().contains(Long::NAME), "{refused}");
        assert!(builder(&database_url)
            .bounded_context("shop")
            .command_type::<Long>()
            .agent_tool_definitions()
            .is_err());

        let (_skilj, _) = builder(&database_url)
            .bounded_context(unique_name("quiet"))
            .command_type::<GrowQuietly>()
            .build()
            .await
            .unwrap();
    });
}

/// (1) `#[requires_role]`: a Role of another name neither lists nor calls
/// the tool; one named treasurer does (PLAN-1).
#[test]
fn requires_role_decides_who_sees_the_tool() {
    runtime().block_on(async {
        let Some((database_url, pool)) = test_db().await else {
            return;
        };
        let app = app(pool.clone(), &database_url).await;
        let tool = format!("{}-Guarded", app.bc);

        let clerk = insert_role(&pool, "clerk", false).await;
        grant(&pool, &clerk, &app.bc, AccessLevel::Write, None).await;
        let clerk_jwt = sign_jwt(&clerk.external_subject, &[TEST_AUDIENCE]);
        assert!(!listed(&app.router, &clerk_jwt).await.contains(&tool));
        let answer = called(
            &app.router,
            &clerk_jwt,
            &tool,
            json!({"id": "g1", "owner": "o"}),
        )
        .await;
        assert_eq!(answer["error"]["code"], -32602, "{answer}");
        assert!(event_ids(&pool, &app.bc).await.is_empty());

        let treasurer = insert_role(&pool, "treasurer", false).await;
        grant(&pool, &treasurer, &app.bc, AccessLevel::Write, None).await;
        let treasurer_jwt = sign_jwt(&treasurer.external_subject, &[TEST_AUDIENCE]);
        assert!(listed(&app.router, &treasurer_jwt).await.contains(&tool));
        let answer = called(
            &app.router,
            &treasurer_jwt,
            &tool,
            json!({"id": "g2", "owner": "o"}),
        )
        .await;
        assert_eq!(
            answer["result"]["structuredContent"]["outcome"], "accepted",
            "{answer}"
        );
        assert_eq!(event_ids(&pool, &app.bc).await, ["\"g2\""]);
        drop(app.skilj);
    });
}

/// (2) A command that needs approval answers a pending proposal holding
/// the payload, and appends nothing (OP-5, OP-15).
#[test]
fn a_command_that_needs_approval_answers_pending_approval() {
    runtime().block_on(async {
        let Some((database_url, pool)) = test_db().await else {
            return;
        };
        let app = app(pool.clone(), &database_url).await;
        let role = insert_role(&pool, "Agent", false).await;
        grant(&pool, &role, &app.bc, AccessLevel::Write, None).await;
        let jwt = sign_jwt(&role.external_subject, &[TEST_AUDIENCE]);
        let answer = called(
            &app.router,
            &jwt,
            &format!("{}-Approved", app.bc),
            json!({"id": "a1", "owner": "o"}),
        )
        .await;
        let content = &answer["result"]["structuredContent"];
        assert_eq!(content["outcome"], "pending_approval", "{answer}");
        let proposal =
            db::get_command_proposal(&pool, &app.bc, content["proposal_id"].as_str().unwrap())
                .await
                .unwrap()
                .unwrap();
        assert_eq!(proposal.command_type_name, "Approved");
        assert_eq!(
            serde_json::from_str::<Value>(&proposal.payload).unwrap(),
            json!({"id": "a1", "owner": "o"})
        );
        assert_eq!(
            proposal.status,
            skilj_core::approvals::CommandProposalStatus::Pending
        );
        assert!(event_ids(&pool, &app.bc).await.is_empty());
    });
}

/// (3) A marked command without REST triggering is no tool for a
/// CommandToken, but is for a Role with a grant (PLAN-3).
#[test]
fn a_token_needs_rest_triggering_too() {
    runtime().block_on(async {
        let Some((database_url, pool)) = test_db().await else {
            return;
        };
        let app = app(pool.clone(), &database_url).await;
        let tool = format!("{}-NoRest", app.bc);
        let token = mint_token(&pool, &app.admin, "NoRest", None).await;
        assert!(listed(&app.router, &token).await.is_empty());
        let answer = called(
            &app.router,
            &token,
            &tool,
            json!({"id": "n1", "owner": "o"}),
        )
        .await;
        assert_eq!(answer["error"]["code"], -32602, "{answer}");
        assert!(event_ids(&pool, &app.bc).await.is_empty());

        let role = insert_role(&pool, "Agent", false).await;
        grant(&pool, &role, &app.bc, AccessLevel::Write, None).await;
        let jwt = sign_jwt(&role.external_subject, &[TEST_AUDIENCE]);
        let answer = called(&app.router, &jwt, &tool, json!({"id": "n2", "owner": "o"})).await;
        assert_eq!(
            answer["result"]["structuredContent"]["outcome"], "accepted",
            "{answer}"
        );
    });
}

/// (6) Owner scopes: a grant scoped to one owner lists the tool, is
/// accepted for that owner and refused for another, with the code
/// authorization gives; a token scoped to the owner alike (PLAN-8, PLAN-11).
#[test]
fn owner_scopes_are_checked_at_call() {
    runtime().block_on(async {
        let Some((database_url, pool)) = test_db().await else {
            return;
        };
        let app = app(pool.clone(), &database_url).await;
        let tool = format!("{}-Owned", app.bc);
        let role = insert_role(&pool, "Agent", false).await;
        grant(&pool, &role, &app.bc, AccessLevel::Write, Some("x")).await;
        let jwt = sign_jwt(&role.external_subject, &[TEST_AUDIENCE]);
        assert!(listed(&app.router, &jwt).await.contains(&tool));
        let answer = called(&app.router, &jwt, &tool, json!({"id": "o1", "owner": "x"})).await;
        assert_eq!(
            answer["result"]["structuredContent"]["outcome"], "accepted",
            "{answer}"
        );
        let answer = called(&app.router, &jwt, &tool, json!({"id": "o2", "owner": "y"})).await;
        assert_eq!(answer["result"]["isError"], true, "{answer}");
        assert_eq!(
            answer["result"]["structuredContent"]["code"],
            "grant_scope_mismatch"
        );

        let token = mint_token(&pool, &app.admin, "Owned", Some("x")).await;
        assert_eq!(listed(&app.router, &token).await, [tool.as_str()]);
        let answer = called(
            &app.router,
            &token,
            &tool,
            json!({"id": "o3", "owner": "y"}),
        )
        .await;
        assert_eq!(
            answer["result"]["structuredContent"]["code"], "grant_scope_mismatch",
            "{answer}"
        );
        assert_eq!(event_ids(&pool, &app.bc).await, ["\"o1\""]);
    });
}

/// (4) A decide() that panics answers only that the tool failed
/// internally, and the next call is answered (OP-1).
#[test]
fn a_panicking_decide_shows_nothing_of_the_panic() {
    runtime().block_on(async {
        let Some((database_url, pool)) = test_db().await else {
            return;
        };
        let app = app(pool.clone(), &database_url).await;
        let role = insert_role(&pool, "Agent", false).await;
        grant(&pool, &role, &app.bc, AccessLevel::Write, None).await;
        let jwt = sign_jwt(&role.external_subject, &[TEST_AUDIENCE]);
        let answer = called(
            &app.router,
            &jwt,
            &format!("{}-Explodes", app.bc),
            json!({"id": "boom", "owner": "o"}),
        )
        .await;
        assert_eq!(answer["result"]["isError"], true, "{answer}");
        assert!(
            !answer.to_string().contains("the-secret-detail"),
            "{answer}"
        );
        assert!(!answer.to_string().contains("blew up"), "{answer}");
        assert!(answer["result"]["structuredContent"]["error"]
            .as_str()
            .unwrap()
            .contains("internal error"));
        let answer = called(
            &app.router,
            &jwt,
            &format!("{}-NoRest", app.bc),
            json!({"id": "after", "owner": "o"}),
        )
        .await;
        assert_eq!(
            answer["result"]["structuredContent"]["outcome"], "accepted",
            "{answer}"
        );
    });
}

/// (5) A Role granted on a tenant lists the template's marked commands
/// named for the tenant, and its call appends in the tenant's context
/// (userDecision 4).
#[test]
fn a_tenant_gets_tools_named_for_it() {
    runtime().block_on(async {
        let Some((database_url, pool)) = test_db().await else {
            return;
        };
        let template = unique_name("tmpl");
        insert_context(&pool, &template).await;
        let admin_role = insert_role(&pool, "Admin", false).await;
        grant(&pool, &admin_role, &template, AccessLevel::Admin, None).await;
        let jwks_url = serve_jwks().await;
        let (skilj, _) = builder(&database_url)
            .identity_provider(idp(&jwks_url))
            .reconciliation_role(admin_role.external_subject.clone())
            .bounded_context(template.clone())
            .event_type::<Noted>()
            .command_type::<NoRest>()
            .build()
            .await
            .unwrap();

        let superadmin = insert_role(&pool, "Superadmin", true).await;
        let operator = insert_role(&pool, "Operator", false).await;
        let tenant = unique_name("tnt");
        let graphql = skilj.graphql_router().await.unwrap();
        let request = Request::builder()
            .method("POST")
            .uri("/graphql")
            .header(
                "authorization",
                format!(
                    "Bearer {}",
                    sign_jwt(&superadmin.external_subject, &[TEST_AUDIENCE])
                ),
            )
            .header("content-type", "application/json")
            .body(Body::from(
                json!({
                    "query": "mutation($template: String!, $name: String!, $roleId: ID!) { \
                        createBoundedContextFromTemplate(template: $template, name: $name, \
                        roleId: $roleId, level: WRITE, canReadSensitive: false) { name } }",
                    "variables": {"template": template, "name": tenant, "roleId": operator.id},
                })
                .to_string(),
            ))
            .unwrap();
        let (status, _, answer) = send(&graphql, request).await;
        assert_eq!(status, StatusCode::OK);
        assert!(answer.get("errors").is_none(), "{answer}");

        let router = skilj.agent_router();
        let jwt = sign_jwt(&operator.external_subject, &[TEST_AUDIENCE]);
        let tool = format!("{tenant}-NoRest");
        assert_eq!(listed(&router, &jwt).await, [tool.as_str()]);
        let answer = called(&router, &jwt, &tool, json!({"id": "t1", "owner": "o"})).await;
        assert_eq!(
            answer["result"]["structuredContent"]["outcome"], "accepted",
            "{answer}"
        );
        assert_eq!(event_ids(&pool, &tenant).await, ["\"t1\""]);
        assert!(event_ids(&pool, &template).await.is_empty());
    });
}

/// (8) OAuth discovery: what build() refuses about agent_endpoint_url, the
/// metadata and challenges served with one, the audience it narrows JWTs
/// to (PLAN-14, OP-20, OP-22, OP-23, OP-26, OP-27), and none of it
/// without one.
#[test]
fn oauth_discovery_follows_agent_endpoint_url() {
    runtime().block_on(async {
        let Some((database_url, pool)) = test_db().await else {
            return;
        };
        let refused = builder(&database_url)
            .agent_endpoint_url("https://x.example/v1/mcp")
            .build()
            .await
            .err()
            .unwrap();
        assert_eq!(
            skilj_core::error::SkiljRejection::code(&refused),
            "agent_endpoint_needs_identity_provider"
        );
        let jwks_url = serve_jwks().await;
        for bad in [
            "https://x.example/v1/mcp?a=1",
            "https://x.example/v1/mcp#top",
            "https://user:pw@x.example/v1/mcp",
            "http://x.example/v1/mcp",
            "https://x/mcp",
            "https://x/v1/mcp/",
            "https://x.example/a/../v1/mcp",
            "HTTPS://X.EXAMPLE/v1/mcp",
            "https://x.example/\"q/v1/mcp",
        ] {
            let refused = builder(&database_url)
                .identity_provider(idp(&jwks_url))
                .agent_endpoint_url(bad)
                .build()
                .await
                .err()
                .unwrap_or_else(|| panic!("{bad} is accepted"));
            assert_eq!(
                skilj_core::error::SkiljRejection::code(&refused),
                "agent_endpoint_url_invalid",
                "{bad}"
            );
        }
        for good in ["http://localhost:8080/v1/mcp", "https://x.example/api/v1/mcp"] {
            builder(&database_url)
                .identity_provider(idp(&jwks_url))
                .agent_endpoint_url(good)
                .build()
                .await
                .unwrap_or_else(|e| panic!("{good}: {e}"));
        }

        // With discovery on: two configured audiences besides the endpoint.
        let url = "https://x.example/api/v1/mcp";
        let bc = unique_name("disc");
        insert_context(&pool, &bc).await;
        let admin = insert_role(&pool, "Admin", false).await;
        grant(&pool, &admin, &bc, AccessLevel::Admin, None).await;
        let (skilj, _) = builder(&database_url)
            .identity_provider(
                IdpConfig::new(
                    jwks_url.parse().unwrap(),
                    TEST_ISSUER,
                    "graphql-a",
                    SigningAlgorithm::Rs256,
                )
                .with_additional_audience("graphql-b"),
            )
            .agent_endpoint_url(url)
            .reconciliation_role(admin.external_subject.clone())
            .bounded_context(bc.clone())
            .event_type::<Noted>()
            .command_type::<NoRest>()
            .build()
            .await
            .unwrap();
        let router = skilj.agent_router();
        let metadata_url = "https://x.example/.well-known/oauth-protected-resource/api/v1/mcp";

        for origin in [None, Some("https://elsewhere.example")] {
            let mut request = Request::builder()
                .method("GET")
                .uri("/.well-known/oauth-protected-resource/v1/mcp");
            if let Some(origin) = origin {
                request = request.header("origin", origin);
            }
            let (status, _, answer) = send(&router, request.body(Body::empty()).unwrap()).await;
            assert_eq!(status, StatusCode::OK);
            assert_eq!(
                answer,
                json!({"resource": url, "authorization_servers": [TEST_ISSUER],
                       "bearer_methods_supported": ["header"]})
            );
        }
        let root = Request::builder()
            .method("GET")
            .uri("/.well-known/oauth-protected-resource")
            .body(Body::empty())
            .unwrap();
        assert_eq!(send(&router, root).await.0, StatusCode::NOT_FOUND);

        let plain = format!("Bearer resource_metadata=\"{metadata_url}\"");
        let invalid = format!("Bearer resource_metadata=\"{metadata_url}\", error=\"invalid_token\"");
        let (status, headers, _) = post_with(&router, None, list()).await;
        assert_eq!(status, StatusCode::UNAUTHORIZED);
        assert_eq!(challenge(&headers), plain);
        for header in ["Basic dTpw", "Bearer one", "Bearer a.b.c.d"] {
            let (status, headers, _) = post_with(&router, Some(header), list()).await;
            assert_eq!(status, StatusCode::UNAUTHORIZED, "{header}");
            assert_eq!(challenge(&headers), plain, "{header}");
        }
        let subject = &admin.external_subject;
        for aud in ["graphql-a", "graphql-b", "https://x.example/api/v1/mcp/"] {
            let (status, headers, _) = post(&router, &sign_jwt(subject, &[aud]), list()).await;
            assert_eq!(status, StatusCode::UNAUTHORIZED, "{aud}");
            assert_eq!(challenge(&headers), invalid, "{aud}");
        }
        let for_endpoint = sign_jwt(subject, &[url]);
        assert_eq!(listed(&router, &for_endpoint).await, [format!("{bc}-NoRest")]);
        // ... and GraphQL doesn't accept it.
        let graphql = skilj.graphql_router().await.unwrap();
        let request = Request::builder()
            .method("POST")
            .uri("/graphql")
            .header("authorization", format!("Bearer {for_endpoint}"))
            .header("content-type", "application/json")
            .body(Body::from(
                json!({"query": format!("query {{ commandTypes(boundedContext: {bc:?}) {{ name }} }}")})
                    .to_string(),
            ))
            .unwrap();
        let (_, _, answer) = send(&graphql, request).await;
        assert!(answer.get("errors").is_some(), "{answer}");

        // Without the URL: no metadata, a plain challenge, the configured
        // audience accepted.
        let app = app(pool.clone(), &database_url).await;
        let metadata = Request::builder()
            .method("GET")
            .uri("/.well-known/oauth-protected-resource/v1/mcp")
            .body(Body::empty())
            .unwrap();
        assert_eq!(send(&app.router, metadata).await.0, StatusCode::NOT_FOUND);
        let (status, headers, _) = post_with(&app.router, None, list()).await;
        assert_eq!(status, StatusCode::UNAUTHORIZED);
        assert_eq!(challenge(&headers), "Bearer");
        let jwt = sign_jwt(&app.admin.role.external_subject, &[TEST_AUDIENCE]);
        assert!(!listed(&app.router, &jwt).await.is_empty());
        drop(app.skilj);
    });
}

#[derive(Clone, Default)]
struct QueryLog(std::sync::Arc<std::sync::Mutex<Vec<String>>>);

impl QueryLog {
    fn reset(&self) {
        self.0.lock().unwrap().clear();
        tracing::callsite::rebuild_interest_cache();
    }

    fn snapshot(&self) -> Vec<String> {
        self.0.lock().unwrap().clone()
    }
}

#[derive(Default)]
struct SqlFields {
    summary: String,
    statement: String,
}

impl tracing::field::Visit for SqlFields {
    fn record_str(&mut self, field: &tracing::field::Field, value: &str) {
        match field.name() {
            "summary" => self.summary = value.to_string(),
            "db.statement" => self.statement = value.trim().to_string(),
            _ => {}
        }
    }

    fn record_debug(&mut self, field: &tracing::field::Field, value: &dyn std::fmt::Debug) {
        self.record_str(field, &format!("{value:?}"));
    }
}

impl<S: tracing::Subscriber> tracing_subscriber::Layer<S> for QueryLog {
    fn on_event(
        &self,
        event: &tracing::Event<'_>,
        _ctx: tracing_subscriber::layer::Context<'_, S>,
    ) {
        if event.metadata().target() != "sqlx::query" {
            return;
        }
        let mut f = SqlFields::default();
        event.record(&mut f);
        let sql = if f.statement.is_empty() {
            f.summary
        } else {
            f.statement
        };
        self.0.lock().unwrap().push(sql.replace('\n', " "));
    }
}

/// AC #5: a Role caller's `tools/call` retains the resolved `CommandType`
/// from `visible_tools` and fetches `.command_types` exactly once (not twice).
#[test]
fn agent_tool_call_fetches_command_type_once() {
    use tracing_subscriber::layer::SubscriberExt;
    use tracing_subscriber::Layer as _;

    let log = QueryLog::default();
    let subscriber = tracing_subscriber::registry().with(
        log.clone()
            .with_filter(tracing_subscriber::filter::LevelFilter::DEBUG),
    );
    let dispatch = tracing::Dispatch::new(subscriber);
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();

    tracing::dispatcher::with_default(&dispatch, || {
        rt.block_on(async {
            let Some(database_url) =
                skilj_test_support::database_url("skilj_agent_tools_query_log_test").await
            else {
                eprintln!("skipping: no test database");
                return;
            };
            let pool = match db::connect_with(
                &database_url,
                db::PgPoolOptions::new().max_connections(3),
            )
            .await
            {
                Ok(pool) => pool,
                Err(e) => {
                    eprintln!("skipping: connecting to the test database failed: {e}");
                    return;
                }
            };
            db::migrate(&pool)
                .await
                .expect("a migration failing is the code under test failing, never a skip");

            let app = app(pool.clone(), &database_url).await;
            let tool = format!("{}-Owned", app.bc);
            let role = insert_role(&pool, "member", false).await;
            grant(&pool, &role, &app.bc, AccessLevel::Write, None).await;
            let jwt = sign_jwt(&role.external_subject, &[TEST_AUDIENCE]);

            // Warm EventCache's registrations stamp for `app.bc` so the cold-start
            // `list_command_types_for_bounded_context` refresh (§180) does not mask
            // the steady-state `get_command_type` count measured below.
            let warm = called(
                &app.router,
                &jwt,
                &tool,
                json!({"id": "warm-0", "owner": "o"}),
            )
            .await;
            assert_eq!(
                warm["result"]["structuredContent"]["outcome"], "accepted",
                "{warm}"
            );

            log.reset();
            let answer = called(
                &app.router,
                &jwt,
                &tool,
                json!({"id": "once-1", "owner": "o"}),
            )
            .await;
            let queries = log.snapshot();
            assert_eq!(
                answer["result"]["structuredContent"]["outcome"], "accepted",
                "{answer}"
            );
            let ct_selects: Vec<&String> = queries
                .iter()
                .filter(|q| {
                    q.trim_start().to_ascii_uppercase().starts_with("SELECT ")
                        && q.contains(".command_types")
                })
                .collect();
            assert_eq!(
                ct_selects.len(),
                1,
                "tools/call for a Role caller must SELECT from .command_types exactly once: {ct_selects:?}"
            );

            drop(app.skilj);
            pool.close().await;
        });
    });
}
