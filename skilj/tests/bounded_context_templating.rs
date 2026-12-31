//! End-to-end tests for issue #13's templated bounded-context
//! tenants (`createBoundedContextFromTemplate`/
//! `resyncBoundedContextFromTemplate`, `surface BoundedContextTemplating`
//! in specs/skilj.allium). Same real-HTTP-through-`Skilj::graphql_router()`,
//! real-JWKS-server harness as `skilj/tests/graphql_type_registration.rs` -
//! see its own doc comment for the details, duplicated here rather than
//! extracted into shared test-support (the same call this project's
//! earlier passes already made).
//!
//! `creating_a_tenant_from_a_template_lets_it_actually_process_commands`
//! is the load-bearing one: it's the test that would fail with a real
//! `no_decider_registered` GraphQL error if `TemplateCache`'s dispatch-
//! resolution indirection (`skilj/src/lib.rs`) were missing or wrong -
//! every `Registered*` map a dispatcher consults is keyed by whatever
//! literal name `#[auto_register]` declared at `.build()` time (always
//! the *template*'s own name), never a tenant's, so proving a tenant can
//! actually get a command accepted is the only real proof the mechanism
//! works, not just that the mutation itself returns success.
//!
//! `TEMPLATE_BOUNDED_CONTEXT` is a compile-time literal, not
//! `unique_name(...)` - `CommandType`/`EventType::BOUNDED_CONTEXT` is a
//! `const`, fixed at compile time by definition (see
//! `skilj/tests/auto_register.rs`'s own doc comment for the identical
//! reasoning). `resync_bounded_context_from_template_pulls_in_a_later_schema_change`
//! needs no compiled `decide()` at all - only `registerEventType`'s own
//! ordinary schema-evolution behaviour - so it uses a fresh,
//! `unique_name`-scoped template bounded context instead, fully isolated
//! from the compiled fixture the dispatch test needs.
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
use serde_json::json;
use skilj::{auto_register, CommandType, EventType, IdpConfig, SigningAlgorithm, Skilj};
use skilj_core::access_control::{AccessLevel, Role, RoleAccessMapping, RoleStatus};
use skilj_core::bootstrap::ContextCreator;
use skilj_core::db::Pool;
use skilj_core::event_store::{BoundedContext, BoundedContextStatus, Event};
use skilj_core::plugin::BoundedContextEvent;
use skilj_core::shared::{generate_token_id, CommandDecision};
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
/// The `aud` this deployment's tokens carry - `IdpConfig` requires one.
const TEST_AUDIENCE: &str = "skilj-test-client";

// --- provisioning: DATABASE_URL, else embedded Postgres, else skip ---

struct TestDb {
    database_url: String,
}

static TEST_DB: tokio::sync::OnceCell<Option<TestDb>> = tokio::sync::OnceCell::const_new();

fn runtime() -> &'static tokio::runtime::Runtime {
    static RUNTIME: std::sync::OnceLock<tokio::runtime::Runtime> = std::sync::OnceLock::new();
    RUNTIME.get_or_init(|| {
        tokio::runtime::Runtime::new()
            .expect("failed to build a tokio runtime for bounded_context_templating tests")
    })
}

async fn test_database_url() -> Option<String> {
    TEST_DB
        .get_or_init(provision)
        .await
        .as_ref()
        .map(|db| db.database_url.clone())
}

async fn check_reachable(database_url: &str, label: &str) -> bool {
    match skilj_core::db::connect(database_url).await {
        Ok(pool) => {
            skilj_core::db::migrate(&pool)
                .await
                .unwrap_or_else(|e| panic!("migrating {label}: {e} (a migration failing is the code under test failing, never a skip)"));
            true
        }
        Err(_) => false,
    }
}

async fn provision() -> Option<TestDb> {
    let url = skilj_test_support::database_url("skilj_bounded_context_templating_test").await?;
    let database_url = url;
    if !check_reachable(&database_url, "the test database").await {
        return None;
    }
    Some(TestDb { database_url })
}

fn unique_name(prefix: &str) -> String {
    format!("{prefix}_{}", generate_token_id())
}

fn test_now() -> jiff::Timestamp {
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
        .expect("failed to bind an ephemeral port for the JWKS test server");
    let addr = listener
        .local_addr()
        .expect("a bound listener always has a local address");
    tokio::spawn(async move {
        axum::serve(listener, app)
            .await
            .expect("test JWKS server failed");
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
        .expect("the test private key PEM is well-formed");
    jsonwebtoken::encode(&header, &claims, &key).expect("signing a well-formed JWT never fails")
}

async fn graphql_request(
    router: &axum::Router,
    jwt: &str,
    query: &str,
    variables: serde_json::Value,
) -> serde_json::Value {
    let request = Request::builder()
        .method("POST")
        .uri("/graphql")
        .header("authorization", format!("Bearer {jwt}"))
        .header("content-type", "application/json")
        .body(Body::from(
            json!({ "query": query, "variables": variables }).to_string(),
        ))
        .unwrap();

    let response = router.clone().oneshot(request).await.unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    let body = response.into_body().collect().await.unwrap().to_bytes();
    serde_json::from_slice(&body).unwrap()
}

async fn insert_role(pool: &Pool, superadmin: bool, name: &str) -> (Role, String) {
    let external_subject = unique_name("subject");
    let role = Role {
        identity_subject_key: None,
        id: generate_token_id(),
        external_subject: external_subject.clone(),
        name: name.to_string(),
        superadmin,
        status: RoleStatus::Active,
        created_at: test_now(),
        revoked_at: None,
    };
    skilj_core::db::insert_role(pool, &role).await.unwrap();
    (role, sign_jwt(&external_subject))
}

async fn insert_bounded_context(pool: &Pool, name: &str) -> BoundedContext {
    let bc = BoundedContext {
        name: name.to_string(),
        status: BoundedContextStatus::Active,
        created_at: test_now(),
        created_by: ContextCreator::SystemCreator,
        template: None,
    };
    skilj_core::db::insert_bounded_context(pool, &bc)
        .await
        .unwrap();
    bc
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
        created_at: test_now(),
        revoked_at: None,
    };
    skilj_core::db::insert_role_access_mapping(pool, &mapping)
        .await
        .unwrap();
}

const CREATE_FROM_TEMPLATE_MUTATION: &str = "\
    mutation($template: String!, $name: String!, $roleId: ID!, $level: AccessLevel!) { \
        createBoundedContextFromTemplate(template: $template, name: $name, roleId: $roleId, \
            level: $level, canReadSensitive: false) { \
            name \
        } \
    }";

/// Same as `CREATE_FROM_TEMPLATE_MUTATION` above, plus the optional
/// `scope` argument and its own read-back - cross-tenant read fix
/// (docs/architecture.md's own write-up of these passes). A separate
/// constant rather than adding `$scope` to the shared one above: every
/// other caller of that one passes no `scope` at all, and this keeps
/// their own query shape - and so their own `accessMappings` selection
/// set - untouched.
const CREATE_FROM_TEMPLATE_WITH_SCOPE_MUTATION: &str = "\
    mutation($template: String!, $name: String!, $roleId: ID!, $level: AccessLevel!, $scope: String) { \
        createBoundedContextFromTemplate(template: $template, name: $name, roleId: $roleId, \
            level: $level, canReadSensitive: false, scope: $scope) { \
            name accessMappings { scope } \
        } \
    }";

const RESYNC_MUTATION: &str = "\
    mutation($bc: String!) { \
        resyncBoundedContextFromTemplate(boundedContext: $bc) { name } \
    }";

const SUBMIT_COMMAND_MUTATION: &str = "\
    mutation($bc: String!, $type: String!, $payload: String!) { \
        submitCommand(boundedContext: $bc, commandTypeName: $type, payload: $payload) { \
            accepted rejectionReason rejectionKind \
        } \
    }";

const EVENT_TYPES_QUERY: &str = "\
    query($bc: String!) { eventTypes(boundedContext: $bc) { name schemaVersion schema } }";

const COMMAND_TYPES_QUERY: &str = "\
    query($bc: String!) { commandTypes(boundedContext: $bc) { name } }";

const ARCHIVE_MUTATION: &str = "\
    mutation($name: String!) { archiveBoundedContext(name: $name) { name } }";

const DELETE_MUTATION: &str = "\
    mutation($name: String!) { deleteBoundedContext(name: $name) { name } }";

const REGISTER_COMMAND_TYPE_WITH_APPROVAL_MUTATION: &str = "\
    mutation($bc: String!, $name: String!, $schema: String!, $role: String, $deadline: Int) { \
        registerCommandType(boundedContext: $bc, name: $name, schema: $schema, \
            tagMappings: [], sensitiveFields: [], privateFields: [], blobFields: [], \
            restTriggerAllowed: false, \
            requiresApproval: true, approvalRole: $role, approvalDeadlineSeconds: $deadline, \
            approvalAllowsSelfApproval: true) { name } \
    }";

const REGISTER_COMMAND_TYPE_WITHOUT_APPROVAL_MUTATION: &str = "\
    mutation($bc: String!, $name: String!, $schema: String!) { \
        registerCommandType(boundedContext: $bc, name: $name, schema: $schema, \
            tagMappings: [], sensitiveFields: [], privateFields: [], blobFields: [], \
            restTriggerAllowed: false) { name } \
    }";

const COMMAND_TYPES_WITH_APPROVAL_QUERY: &str = "\
    query($bc: String!) { commandTypes(boundedContext: $bc) { \
        name requiresApproval \
        approvalPolicy { approverRole deadlineSeconds allowsSelfApproval } \
    } }";

const SUBMIT_COMMAND_WITH_APPROVAL_MUTATION: &str = "\
    mutation($bc: String!, $type: String!, $payload: String!) { \
        submitCommand(boundedContext: $bc, commandTypeName: $type, payload: $payload) { \
            accepted pendingApproval proposalId \
        } \
    }";

// --- fixtures for the dispatch test - see this file's own doc comment
// for why these need a compile-time-fixed BOUNDED_CONTEXT ---

#[derive(Debug, Default, Serialize, Deserialize, JsonSchema)]
struct FixturePayload {}

const TEMPLATE_BOUNDED_CONTEXT: &str = "skilj_templating_test_template";

struct TemplateFixtureEvent;

#[auto_register(TEMPLATE_BOUNDED_CONTEXT)]
impl EventType for TemplateFixtureEvent {
    type Payload = FixturePayload;
    const NAME: &'static str = "TemplatingFixtureEvent";
    fn direct_creation_allowed() -> bool {
        true
    }
}

enum TemplateFixtureBoundedContextEvent {
    Fixture(FixturePayload),
}

impl BoundedContextEvent for TemplateFixtureBoundedContextEvent {
    fn try_from_event(event: &Event) -> Option<Result<Self, serde_json::Error>> {
        match event.event_type.name.as_str() {
            "TemplatingFixtureEvent" => Some(
                serde_json::from_str(&event.payload)
                    .map(TemplateFixtureBoundedContextEvent::Fixture),
            ),
            _ => None,
        }
    }
}

struct TemplateFixtureCommand;

#[auto_register(TEMPLATE_BOUNDED_CONTEXT)]
impl CommandType for TemplateFixtureCommand {
    type Payload = FixturePayload;
    type Event = TemplateFixtureBoundedContextEvent;
    const NAME: &'static str = "TemplatingFixtureCommand";
    fn decide(_payload: &Self::Payload, _matching_events: &[Self::Event]) -> CommandDecision {
        CommandDecision::Accepted { events: vec![] }
    }
}

// --- a second, independent fixture set for the template-deletion test
// below - it archives and deletes its own template, so it needs a
// compile-time-fixed name of its own, isolated from `TEMPLATE_BOUNDED_
// CONTEXT` above (deleting that one would corrupt the dispatch test,
// which runs concurrently in the same binary by default) ---

const DELETION_TEMPLATE_BOUNDED_CONTEXT: &str = "skilj_templating_test_deltpl";

struct DeletionTemplateFixtureEvent;

#[auto_register(DELETION_TEMPLATE_BOUNDED_CONTEXT)]
impl EventType for DeletionTemplateFixtureEvent {
    type Payload = FixturePayload;
    const NAME: &'static str = "DeletionTemplatingFixtureEvent";
    fn direct_creation_allowed() -> bool {
        true
    }
}

enum DeletionTemplateFixtureBoundedContextEvent {
    Fixture(FixturePayload),
}

impl BoundedContextEvent for DeletionTemplateFixtureBoundedContextEvent {
    fn try_from_event(event: &Event) -> Option<Result<Self, serde_json::Error>> {
        match event.event_type.name.as_str() {
            "DeletionTemplatingFixtureEvent" => Some(
                serde_json::from_str(&event.payload)
                    .map(DeletionTemplateFixtureBoundedContextEvent::Fixture),
            ),
            _ => None,
        }
    }
}

struct DeletionTemplateFixtureCommand;

#[auto_register(DELETION_TEMPLATE_BOUNDED_CONTEXT)]
impl CommandType for DeletionTemplateFixtureCommand {
    type Payload = FixturePayload;
    type Event = DeletionTemplateFixtureBoundedContextEvent;
    const NAME: &'static str = "DeletionTemplatingFixtureCommand";
    fn decide(_payload: &Self::Payload, _matching_events: &[Self::Event]) -> CommandDecision {
        CommandDecision::Accepted { events: vec![] }
    }
}

// --- a third, independent fixture set for the end-to-end approval
// submission test below - it needs a real compiled-in decider so
// `submitCommand` reaches the approval gate rather than failing with
// `NoDeciderRegistered`, so it can't reuse the fresh-template harness
// the policy-copying tests use ---

const APPROVAL_TEMPLATE_BOUNDED_CONTEXT: &str = "skilj_templating_test_apptpl";

struct ApprovalFixtureEvent;

#[auto_register(APPROVAL_TEMPLATE_BOUNDED_CONTEXT)]
impl EventType for ApprovalFixtureEvent {
    type Payload = FixturePayload;
    const NAME: &'static str = "ApprovalFixtureEvent";
    fn direct_creation_allowed() -> bool {
        true
    }
}

enum ApprovalFixtureBoundedContextEvent {
    Fixture(FixturePayload),
}

impl BoundedContextEvent for ApprovalFixtureBoundedContextEvent {
    fn try_from_event(event: &Event) -> Option<Result<Self, serde_json::Error>> {
        match event.event_type.name.as_str() {
            "ApprovalFixtureEvent" => Some(
                serde_json::from_str(&event.payload)
                    .map(ApprovalFixtureBoundedContextEvent::Fixture),
            ),
            _ => None,
        }
    }
}

struct ApprovalFixtureCommand;

#[auto_register(APPROVAL_TEMPLATE_BOUNDED_CONTEXT)]
impl CommandType for ApprovalFixtureCommand {
    type Payload = FixturePayload;
    type Event = ApprovalFixtureBoundedContextEvent;
    const NAME: &'static str = "ApprovalFixtureCommand";
    fn decide(_payload: &Self::Payload, _matching_events: &[Self::Event]) -> CommandDecision {
        CommandDecision::Accepted { events: vec![] }
    }
}

/// The decisive test - see this file's own doc comment. Without
/// `TemplateCache`'s dispatch-resolution indirection, `submitCommand`
/// below would fail with `no_decider_registered`: `TemplateFixtureCommand`
/// is only ever compiled into the `(TEMPLATE_BOUNDED_CONTEXT, ...)` map
/// entry, never into one keyed by the tenant's own, runtime-chosen name.
#[test]
fn creating_a_tenant_from_a_template_lets_it_actually_process_commands() {
    runtime().block_on(async {
        let Some(database_url) = test_database_url().await else {
            return;
        };
        let pool = skilj_core::db::connect(&database_url).await.unwrap();
        let jwks_url = serve_jwks().await;

        // Idempotent get-or-insert, matching auto_register.rs's own
        // `ensure_bounded_context` - other tests in this same binary run
        // concurrently and may already have created this fixed-name
        // context.
        if skilj_core::db::get_bounded_context(&pool, TEMPLATE_BOUNDED_CONTEXT)
            .await
            .unwrap()
            .is_none()
        {
            let _ = insert_bounded_context(&pool, TEMPLATE_BOUNDED_CONTEXT).await;
        }
        let template_bc = skilj_core::db::get_bounded_context(&pool, TEMPLATE_BOUNDED_CONTEXT)
            .await
            .unwrap()
            .unwrap();

        let (reconciliation_role, _) = insert_role(&pool, false, "Reconciliation").await;
        grant(
            &pool,
            &reconciliation_role,
            &template_bc,
            AccessLevel::Admin,
        )
        .await;

        let (_superadmin, superadmin_jwt) = insert_role(&pool, true, "Superadmin").await;
        let (tenant_role, tenant_jwt) = insert_role(&pool, false, "Tenant Operator").await;

        let (skilj, _report) = Skilj::builder(database_url)
            .identity_provider(IdpConfig::new(
                jwks_url.parse().unwrap(),
                TEST_ISSUER,
                TEST_AUDIENCE,
                SigningAlgorithm::Rs256,
            ))
            .auto_register()
            .reconciliation_role(reconciliation_role.external_subject.clone())
            .build()
            .await
            .unwrap();
        let router = skilj.graphql_router().await.unwrap();

        let tenant_name = unique_name("tenant");
        let response = graphql_request(
            &router,
            &superadmin_jwt,
            CREATE_FROM_TEMPLATE_MUTATION,
            json!({
                "template": TEMPLATE_BOUNDED_CONTEXT,
                "name": tenant_name,
                "roleId": tenant_role.id,
                "level": "ADMIN",
            }),
        )
        .await;
        assert!(
            response.get("errors").is_none(),
            "unexpected errors: {response:?}"
        );
        assert_eq!(
            response["data"]["createBoundedContextFromTemplate"]["name"],
            tenant_name
        );

        // The decisive assertion: a real command, submitted immediately -
        // zero intervening GraphQL round-trips - against the tenant's own
        // runtime-chosen name, reaches the exact `decide()` compiled
        // under the template's name.
        //
        // NOT a reliable regression test for ultra-review bug_001's own
        // same-instance race specifically, despite the shape suggesting
        // it should be: verified directly (temporarily removed the
        // create resolver's synchronous `template_cache.refresh` call
        // and reran) that this still passes without it, in this harness -
        // one local Postgres, no real network hop, everything in one
        // process, so the background cross-instance `PgListener` task
        // wins that race too reliably to ever demonstrate the gap here.
        // The synchronous refresh stays (it's still correct, and closes
        // a real window once network latency between instances is
        // real), but don't read a pass here as proof it's load-bearing.
        let response = graphql_request(
            &router,
            &tenant_jwt,
            SUBMIT_COMMAND_MUTATION,
            json!({
                "bc": tenant_name,
                "type": "TemplatingFixtureCommand",
                "payload": "{}",
            }),
        )
        .await;
        assert!(
            response.get("errors").is_none(),
            "unexpected errors: {response:?}"
        );
        assert_eq!(response["data"]["submitCommand"]["accepted"], true);

        // Structural check, now that the decisive assertion above is
        // safely past: the tenant's own schema really does carry the
        // template's type registrations as real rows, not just a live
        // dispatch fallback. `commandTypes` is `AdminAccess`-gated, so
        // this needs the tenant's own admin-level mapping granted above,
        // not the superadmin caller (a superadmin has no per-context
        // mapping of its own on any ordinary bounded context).
        let response = graphql_request(
            &router,
            &tenant_jwt,
            COMMAND_TYPES_QUERY,
            json!({ "bc": tenant_name }),
        )
        .await;
        assert!(
            response.get("errors").is_none(),
            "unexpected errors: {response:?}"
        );
        assert_eq!(
            response["data"]["commandTypes"][0]["name"],
            "TemplatingFixtureCommand"
        );
    });
}

/// Proves `resyncBoundedContextFromTemplate` actually pulls in a real
/// schema change, not just that the call succeeds - fully via GraphQL's
/// own `registerEventType`/`eventTypes`, no compiled `decide()` needed,
/// so this uses a fresh `unique_name`-scoped template rather than the
/// compile-time-fixed one the dispatch test above needs.
#[test]
fn resync_bounded_context_from_template_pulls_in_a_later_schema_change() {
    runtime().block_on(async {
        let Some(database_url) = test_database_url().await else {
            return;
        };
        let pool = skilj_core::db::connect(&database_url).await.unwrap();
        let jwks_url = serve_jwks().await;

        let template_name = unique_name("rtpl");
        let template_bc = insert_bounded_context(&pool, &template_name).await;
        let (admin_role, admin_jwt) = insert_role(&pool, false, "Template Admin").await;
        grant(&pool, &admin_role, &template_bc, AccessLevel::Admin).await;
        let (_superadmin, superadmin_jwt) = insert_role(&pool, true, "Superadmin").await;
        let (tenant_role, tenant_jwt) = insert_role(&pool, false, "Tenant Operator").await;

        let (skilj, _report) = Skilj::builder(database_url)
            .identity_provider(IdpConfig::new(
                jwks_url.parse().unwrap(),
                TEST_ISSUER,
                TEST_AUDIENCE,
                SigningAlgorithm::Rs256,
            ))
            .build()
            .await
            .unwrap();
        let router = skilj.graphql_router().await.unwrap();

        // v1, on the template.
        let register_v1 = "\
            mutation($bc: String!) { \
                registerEventType(boundedContext: $bc, name: \"ResyncFixtureEvent\", \
                    schema: \"{\\\"properties\\\":{\\\"amount\\\":{\\\"type\\\":\\\"number\\\"}}}\", \
                    tagMappings: [], sensitiveFields: [], privateFields: [], externalCreationAllowed: true, \
                    directCreationAllowed: true, systemTriggeredAllowed: false, \
                    eventReadAllowed: true) { name } \
            }";
        let response =
            graphql_request(&router, &admin_jwt, register_v1, json!({ "bc": template_name })).await;
        assert!(response.get("errors").is_none(), "unexpected errors: {response:?}");

        // Stamp the tenant out of the template at v1.
        let tenant_name = unique_name("rtnt");
        let response = graphql_request(
            &router,
            &superadmin_jwt,
            CREATE_FROM_TEMPLATE_MUTATION,
            json!({
                "template": template_name,
                "name": tenant_name,
                "roleId": tenant_role.id,
                "level": "ADMIN",
            }),
        )
        .await;
        assert!(response.get("errors").is_none(), "unexpected errors: {response:?}");

        let response = graphql_request(
            &router,
            &tenant_jwt,
            EVENT_TYPES_QUERY,
            json!({ "bc": tenant_name }),
        )
        .await;
        assert_eq!(response["data"]["eventTypes"][0]["schemaVersion"], 1);

        // v2, on the template only - additive and backwards-compatible,
        // per schema_is_backwards_compatible's own rules (a new optional
        // property).
        let register_v2 = "\
            mutation($bc: String!) { \
                registerEventType(boundedContext: $bc, name: \"ResyncFixtureEvent\", \
                    schema: \"{\\\"properties\\\":{\\\"amount\\\":{\\\"type\\\":\\\"number\\\"},\\\"note\\\":{\\\"type\\\":\\\"string\\\"}}}\", \
                    tagMappings: [], sensitiveFields: [], privateFields: [], externalCreationAllowed: true, \
                    directCreationAllowed: true, systemTriggeredAllowed: false, \
                    eventReadAllowed: true) { name schemaVersion } \
            }";
        let response =
            graphql_request(&router, &admin_jwt, register_v2, json!({ "bc": template_name })).await;
        assert!(response.get("errors").is_none(), "unexpected errors: {response:?}");
        assert_eq!(response["data"]["registerEventType"]["schemaVersion"], 2);

        // Before resync: the tenant is still on v1 - the whole point
        // being tested here is that this doesn't happen automatically.
        let response = graphql_request(
            &router,
            &tenant_jwt,
            EVENT_TYPES_QUERY,
            json!({ "bc": tenant_name }),
        )
        .await;
        assert_eq!(response["data"]["eventTypes"][0]["schemaVersion"], 1);

        // Resync - now it does.
        let response = graphql_request(
            &router,
            &superadmin_jwt,
            RESYNC_MUTATION,
            json!({ "bc": tenant_name }),
        )
        .await;
        assert!(response.get("errors").is_none(), "unexpected errors: {response:?}");

        let response = graphql_request(
            &router,
            &tenant_jwt,
            EVENT_TYPES_QUERY,
            json!({ "bc": tenant_name }),
        )
        .await;
        assert_eq!(response["data"]["eventTypes"][0]["schemaVersion"], 2);
        assert!(response["data"]["eventTypes"][0]["schema"]
            .as_str()
            .unwrap()
            .contains("note"));
    });
}

/// Ultra-review bug_002's own regression test: a `roleId` that doesn't
/// resolve to any real `Role` must not leave an orphaned tenant behind.
/// Without the fix, `insert_bounded_context` had already committed by
/// the time the bad `roleId` was even looked up, so the name was
/// permanently stuck (`BoundedContextNameTaken` on any retry, with no
/// way to reach `deleteBoundedContext` either, since that itself
/// requires archiving first). The decisive assertion is the *second*
/// call: the exact same name, now with a real `roleId`, must succeed -
/// which is only possible if the first call's failure left nothing
/// behind to collide with.
#[test]
fn a_bad_role_id_leaves_no_orphaned_tenant_behind() {
    runtime().block_on(async {
        let Some(database_url) = test_database_url().await else {
            return;
        };
        let pool = skilj_core::db::connect(&database_url).await.unwrap();
        let jwks_url = serve_jwks().await;

        let template_name = unique_name("atpl");
        insert_bounded_context(&pool, &template_name).await;
        let (_superadmin, superadmin_jwt) = insert_role(&pool, true, "Superadmin").await;
        let (real_role, _) = insert_role(&pool, false, "Real Role").await;

        let (skilj, _report) = Skilj::builder(database_url)
            .identity_provider(IdpConfig::new(
                jwks_url.parse().unwrap(),
                TEST_ISSUER,
                TEST_AUDIENCE,
                SigningAlgorithm::Rs256,
            ))
            .build()
            .await
            .unwrap();
        let router = skilj.graphql_router().await.unwrap();

        let tenant_name = unique_name("orphan");
        let bogus_role_id = generate_token_id();

        let response = graphql_request(
            &router,
            &superadmin_jwt,
            CREATE_FROM_TEMPLATE_MUTATION,
            json!({
                "template": template_name,
                "name": tenant_name,
                "roleId": bogus_role_id,
                "level": "ADMIN",
            }),
        )
        .await;
        assert!(
            response.get("errors").is_some(),
            "expected a not_found error: {response:?}"
        );

        // The decisive check: retrying the identical name with a real
        // role now succeeds - proving nothing from the failed call was
        // left behind to collide with it.
        let response = graphql_request(
            &router,
            &superadmin_jwt,
            CREATE_FROM_TEMPLATE_MUTATION,
            json!({
                "template": template_name,
                "name": tenant_name,
                "roleId": real_role.id,
                "level": "ADMIN",
            }),
        )
        .await;
        assert!(
            response.get("errors").is_none(),
            "unexpected errors: {response:?}"
        );
        assert_eq!(
            response["data"]["createBoundedContextFromTemplate"]["name"],
            tenant_name
        );
    });
}

/// Ultra-review bug_005's own regression test: deleting a template must
/// not silently stop its tenants from processing commands. Without the
/// fix, `TemplateCache` read the same nullable `template` column
/// `DeleteBoundedContext`'s `ON DELETE SET NULL` cascade clears, so
/// dispatch resolution would fall back to the tenant's own name -  never
/// a real dispatcher-map key - the moment the template's row was gone.
#[test]
fn deleting_a_template_does_not_break_its_tenants_own_dispatch() {
    runtime().block_on(async {
        let Some(database_url) = test_database_url().await else {
            return;
        };
        let pool = skilj_core::db::connect(&database_url).await.unwrap();
        let jwks_url = serve_jwks().await;

        if skilj_core::db::get_bounded_context(&pool, DELETION_TEMPLATE_BOUNDED_CONTEXT)
            .await
            .unwrap()
            .is_none()
        {
            let _ = insert_bounded_context(&pool, DELETION_TEMPLATE_BOUNDED_CONTEXT).await;
        }
        let template_bc =
            skilj_core::db::get_bounded_context(&pool, DELETION_TEMPLATE_BOUNDED_CONTEXT)
                .await
                .unwrap()
                .unwrap();

        let (reconciliation_role, _) = insert_role(&pool, false, "Reconciliation").await;
        grant(
            &pool,
            &reconciliation_role,
            &template_bc,
            AccessLevel::Admin,
        )
        .await;
        let (template_admin, template_admin_jwt) =
            insert_role(&pool, false, "Template Admin").await;
        grant(&pool, &template_admin, &template_bc, AccessLevel::Admin).await;
        let (_superadmin, superadmin_jwt) = insert_role(&pool, true, "Superadmin").await;
        let (tenant_role, tenant_jwt) = insert_role(&pool, false, "Tenant Operator").await;

        let (skilj, _report) = Skilj::builder(database_url)
            .identity_provider(IdpConfig::new(
                jwks_url.parse().unwrap(),
                TEST_ISSUER,
                TEST_AUDIENCE,
                SigningAlgorithm::Rs256,
            ))
            .auto_register()
            .reconciliation_role(reconciliation_role.external_subject.clone())
            .build()
            .await
            .unwrap();
        let router = skilj.graphql_router().await.unwrap();

        let tenant_name = unique_name("dtnt");
        let response = graphql_request(
            &router,
            &superadmin_jwt,
            CREATE_FROM_TEMPLATE_MUTATION,
            json!({
                "template": DELETION_TEMPLATE_BOUNDED_CONTEXT,
                "name": tenant_name,
                "roleId": tenant_role.id,
                "level": "ADMIN",
            }),
        )
        .await;
        assert!(
            response.get("errors").is_none(),
            "unexpected errors: {response:?}"
        );

        let submit = json!({
            "bc": tenant_name,
            "type": "DeletionTemplatingFixtureCommand",
            "payload": "{}",
        });

        // Baseline: dispatch works while the template still exists.
        let response = graphql_request(
            &router,
            &tenant_jwt,
            SUBMIT_COMMAND_MUTATION,
            submit.clone(),
        )
        .await;
        assert!(
            response.get("errors").is_none(),
            "unexpected errors: {response:?}"
        );
        assert_eq!(response["data"]["submitCommand"]["accepted"], true);

        // Archive then delete the template - the tenant's own `template`
        // column is cleared by the FK cascade at this point, but its
        // `dispatch_template` is not.
        let response = graphql_request(
            &router,
            &template_admin_jwt,
            ARCHIVE_MUTATION,
            json!({ "name": DELETION_TEMPLATE_BOUNDED_CONTEXT }),
        )
        .await;
        assert!(
            response.get("errors").is_none(),
            "unexpected errors: {response:?}"
        );
        let response = graphql_request(
            &router,
            &superadmin_jwt,
            DELETE_MUTATION,
            json!({ "name": DELETION_TEMPLATE_BOUNDED_CONTEXT }),
        )
        .await;
        assert!(
            response.get("errors").is_none(),
            "unexpected errors: {response:?}"
        );

        // The decisive assertion: the tenant still answers exactly what
        // it answered before its template was deleted.
        let response = graphql_request(&router, &tenant_jwt, SUBMIT_COMMAND_MUTATION, submit).await;
        assert!(
            response.get("errors").is_none(),
            "unexpected errors: {response:?}"
        );
        assert_eq!(response["data"]["submitCommand"]["accepted"], true);
    });
}

/// `createBoundedContextFromTemplate`'s own optional `scope` argument
/// (cross-tenant read fix, docs/architecture.md's own write-up of these
/// passes): a tenant's initial grant can be created already-scoped, in
/// this one call, and reads back correctly on the returned
/// `accessMappings`. Omitting `scope` still creates an unrestricted
/// grant, exactly as before this argument existed.
#[test]
fn create_bounded_context_from_template_carries_scope_onto_the_initial_grant() {
    runtime().block_on(async {
        let Some(database_url) = test_database_url().await else {
            return;
        };
        let pool = skilj_core::db::connect(&database_url).await.unwrap();
        let jwks_url = serve_jwks().await;

        let template_name = unique_name("sctpl");
        insert_bounded_context(&pool, &template_name).await;
        let (_superadmin, superadmin_jwt) = insert_role(&pool, true, "Superadmin").await;
        let (scoped_role, _scoped_jwt) = insert_role(&pool, false, "Scoped Tenant Operator").await;
        let (unscoped_role, _unscoped_jwt) =
            insert_role(&pool, false, "Unscoped Tenant Operator").await;

        let (skilj, _report) = Skilj::builder(database_url)
            .identity_provider(IdpConfig::new(
                jwks_url.parse().unwrap(),
                TEST_ISSUER,
                TEST_AUDIENCE,
                SigningAlgorithm::Rs256,
            ))
            .build()
            .await
            .unwrap();
        let router = skilj.graphql_router().await.unwrap();

        // A real scope, carried through in the same call.
        let tenant_name = unique_name("sctnt");
        let response = graphql_request(
            &router,
            &superadmin_jwt,
            CREATE_FROM_TEMPLATE_WITH_SCOPE_MUTATION,
            json!({
                "template": template_name,
                "name": tenant_name,
                "roleId": scoped_role.id,
                "level": "ADMIN",
                "scope": "company-a",
            }),
        )
        .await;
        assert!(
            response.get("errors").is_none(),
            "unexpected errors: {response:?}"
        );
        assert_eq!(
            response["data"]["createBoundedContextFromTemplate"]["name"],
            tenant_name
        );
        assert_eq!(
            response["data"]["createBoundedContextFromTemplate"]["accessMappings"][0]["scope"],
            "company-a"
        );

        // Omitted entirely: still unrestricted, exactly as before this
        // argument existed - a second, independent tenant/role pair so
        // this assertion can't be satisfied by accidentally reading the
        // grant above back.
        let unscoped_tenant_name = unique_name("uctnt");
        let response = graphql_request(
            &router,
            &superadmin_jwt,
            CREATE_FROM_TEMPLATE_WITH_SCOPE_MUTATION,
            json!({
                "template": template_name,
                "name": unscoped_tenant_name,
                "roleId": unscoped_role.id,
                "level": "ADMIN",
                "scope": null,
            }),
        )
        .await;
        assert!(
            response.get("errors").is_none(),
            "unexpected errors: {response:?}"
        );
        assert!(
            response["data"]["createBoundedContextFromTemplate"]["accessMappings"][0]["scope"]
                .is_null()
        );
    });
}

/// docs/architecture.md §239: a blob field is registered like a sensitive
/// one, so a tenant stamped from a template has it too.
#[test]
fn a_templates_blob_fields_are_copied_to_its_tenants() {
    runtime().block_on(async {
        let Some(database_url) = test_database_url().await else {
            return;
        };
        let pool = skilj_core::db::connect(&database_url).await.unwrap();
        let jwks_url = serve_jwks().await;

        let template_name = unique_name("rtpl");
        let template_bc = insert_bounded_context(&pool, &template_name).await;
        let (admin_role, admin_jwt) = insert_role(&pool, false, "Template Admin").await;
        grant(&pool, &admin_role, &template_bc, AccessLevel::Admin).await;
        let (_superadmin, superadmin_jwt) = insert_role(&pool, true, "Superadmin").await;
        let (tenant_role, _tenant_jwt) = insert_role(&pool, false, "Tenant Operator").await;

        let (skilj, _report) = Skilj::builder(database_url)
            .identity_provider(IdpConfig::new(
                jwks_url.parse().unwrap(),
                TEST_ISSUER,
                TEST_AUDIENCE,
                SigningAlgorithm::Rs256,
            ))
            .build()
            .await
            .unwrap();
        let router = skilj.graphql_router().await.unwrap();

        let response = graphql_request(
            &router,
            &admin_jwt,
            "mutation($bc: String!) { \
                registerEventType(boundedContext: $bc, name: \"BlobFixtureEvent\", \
                    schema: \"{\\\"properties\\\":{\\\"id\\\":{\\\"type\\\":\\\"string\\\"},\\\"doc\\\":{\\\"type\\\":\\\"object\\\"}}}\", \
                    tagMappings: [], sensitiveFields: [], privateFields: [], \
                    blobFields: [{field: \"doc\", subjectKey: \"customer\", subjectField: \"id\"}], \
                    externalCreationAllowed: true, directCreationAllowed: true, \
                    systemTriggeredAllowed: false, eventReadAllowed: true) { name } \
            }",
            json!({ "bc": template_name }),
        )
        .await;
        assert!(response.get("errors").is_none(), "unexpected errors: {response:?}");

        let tenant_name = unique_name("btnt");
        let response = graphql_request(
            &router,
            &superadmin_jwt,
            CREATE_FROM_TEMPLATE_MUTATION,
            json!({
                "template": template_name,
                "name": tenant_name,
                "roleId": tenant_role.id,
                "level": "ADMIN",
            }),
        )
        .await;
        assert!(response.get("errors").is_none(), "unexpected errors: {response:?}");

        let copied = skilj_core::db::get_event_type(&pool, &tenant_name, "BlobFixtureEvent")
            .await
            .unwrap()
            .unwrap();
        assert_eq!(
            copied.blob_fields,
            vec![skilj_core::blob::BlobField::with_subject("doc", "customer", "id")]
        );
    });
}

/// issue #98 + templating: a command type that requires approval in the
/// template must require it in a tenant stamped from that template. Without
/// the fix in `apply_template_registrations`, the `command_types` row is
/// copied but the `command_approval_policies` row is not, so the tenant's
/// `requiresApproval` reads `false` and submissions commit directly with no
/// proposal.
#[test]
fn a_templates_approval_policies_are_copied_to_its_tenants() {
    runtime().block_on(async {
        let Some(database_url) = test_database_url().await else {
            return;
        };
        let pool = skilj_core::db::connect(&database_url).await.unwrap();
        let jwks_url = serve_jwks().await;

        let template_name = unique_name("atpl");
        let template_bc = insert_bounded_context(&pool, &template_name).await;
        let (admin_role, admin_jwt) = insert_role(&pool, false, "Template Admin").await;
        grant(&pool, &admin_role, &template_bc, AccessLevel::Admin).await;
        let (_superadmin, superadmin_jwt) = insert_role(&pool, true, "Superadmin").await;
        let (tenant_role, tenant_jwt) = insert_role(&pool, false, "Tenant Operator").await;

        let (skilj, _report) = Skilj::builder(database_url)
            .identity_provider(IdpConfig::new(
                jwks_url.parse().unwrap(),
                TEST_ISSUER,
                TEST_AUDIENCE,
                SigningAlgorithm::Rs256,
            ))
            .build()
            .await
            .unwrap();
        let router = skilj.graphql_router().await.unwrap();

        // Register a command type with approval required on the template.
        let response = graphql_request(
            &router,
            &admin_jwt,
            REGISTER_COMMAND_TYPE_WITH_APPROVAL_MUTATION,
            json!({
                "bc": template_name,
                "name": "GatedCommand",
                "schema": r#"{"type":"object"}"#,
                "role": "Approver",
                "deadline": 3600,
            }),
        )
        .await;
        assert!(
            response.get("errors").is_none(),
            "unexpected errors: {response:?}"
        );

        // Control: the template's policy is present.
        let template_policy =
            skilj_core::db::get_command_approval_policy(&pool, &template_name, "GatedCommand")
                .await
                .unwrap();
        assert!(
            template_policy.is_some(),
            "the template should have an approval policy"
        );
        let template_policy = template_policy.unwrap();
        assert_eq!(template_policy.approver_role.as_deref(), Some("Approver"));
        assert_eq!(template_policy.deadline_seconds, Some(3600));
        assert!(template_policy.allow_self_approval);

        // Stamp the tenant out of the template.
        let tenant_name = unique_name("atnt");
        let response = graphql_request(
            &router,
            &superadmin_jwt,
            CREATE_FROM_TEMPLATE_MUTATION,
            json!({
                "template": template_name,
                "name": tenant_name,
                "roleId": tenant_role.id,
                "level": "ADMIN",
            }),
        )
        .await;
        assert!(
            response.get("errors").is_none(),
            "unexpected errors: {response:?}"
        );

        // The tenant's policy is copied.
        let tenant_policy =
            skilj_core::db::get_command_approval_policy(&pool, &tenant_name, "GatedCommand")
                .await
                .unwrap();
        assert!(
            tenant_policy.is_some(),
            "the tenant should have the template's approval policy"
        );
        assert_eq!(tenant_policy.unwrap(), template_policy);

        // GraphQL introspection agrees: `requiresApproval` is resolved live
        // from the tenant's own `command_approval_policies` table, so a copied
        // row reads `true` here.
        let response = graphql_request(
            &router,
            &tenant_jwt,
            COMMAND_TYPES_WITH_APPROVAL_QUERY,
            json!({ "bc": tenant_name }),
        )
        .await;
        assert!(
            response.get("errors").is_none(),
            "unexpected errors: {response:?}"
        );
        let ct = &response["data"]["commandTypes"];
        assert_eq!(ct[0]["name"], "GatedCommand");
        assert_eq!(ct[0]["requiresApproval"], true);
        assert_eq!(ct[0]["approvalPolicy"]["approverRole"], "Approver");
        assert_eq!(ct[0]["approvalPolicy"]["deadlineSeconds"], 3600);
        assert_eq!(ct[0]["approvalPolicy"]["allowsSelfApproval"], true);

        // Stop its background tasks: the shared runtime outlives the test,
        // and every instance left running holds database connections.
        skilj.shutdown(std::time::Duration::from_secs(10)).await;
    });
}

/// The negative case: a command type with no approval policy in the template
/// stays approval-free in the tenant. The fix backfills only when the
/// template has a policy, so a template without one adds nothing.
#[test]
fn a_templates_command_type_without_an_approval_policy_stays_approval_free_in_its_tenant() {
    runtime().block_on(async {
        let Some(database_url) = test_database_url().await else {
            return;
        };
        let pool = skilj_core::db::connect(&database_url).await.unwrap();
        let jwks_url = serve_jwks().await;

        let template_name = unique_name("ntpl");
        let template_bc = insert_bounded_context(&pool, &template_name).await;
        let (admin_role, admin_jwt) = insert_role(&pool, false, "Template Admin").await;
        grant(&pool, &admin_role, &template_bc, AccessLevel::Admin).await;
        let (_superadmin, superadmin_jwt) = insert_role(&pool, true, "Superadmin").await;
        let (tenant_role, tenant_jwt) = insert_role(&pool, false, "Tenant Operator").await;

        let (skilj, _report) = Skilj::builder(database_url)
            .identity_provider(IdpConfig::new(
                jwks_url.parse().unwrap(),
                TEST_ISSUER,
                TEST_AUDIENCE,
                SigningAlgorithm::Rs256,
            ))
            .build()
            .await
            .unwrap();
        let router = skilj.graphql_router().await.unwrap();

        // Register a command type with no approval policy on the template.
        let response = graphql_request(
            &router,
            &admin_jwt,
            REGISTER_COMMAND_TYPE_WITHOUT_APPROVAL_MUTATION,
            json!({
                "bc": template_name,
                "name": "FreeCommand",
                "schema": r#"{"type":"object"}"#,
            }),
        )
        .await;
        assert!(
            response.get("errors").is_none(),
            "unexpected errors: {response:?}"
        );

        // Control: the template has no policy.
        assert!(
            skilj_core::db::get_command_approval_policy(&pool, &template_name, "FreeCommand")
                .await
                .unwrap()
                .is_none()
        );

        // Stamp the tenant.
        let tenant_name = unique_name("ntnt");
        let response = graphql_request(
            &router,
            &superadmin_jwt,
            CREATE_FROM_TEMPLATE_MUTATION,
            json!({
                "template": template_name,
                "name": tenant_name,
                "roleId": tenant_role.id,
                "level": "ADMIN",
            }),
        )
        .await;
        assert!(
            response.get("errors").is_none(),
            "unexpected errors: {response:?}"
        );

        // The tenant has no policy either.
        assert!(
            skilj_core::db::get_command_approval_policy(&pool, &tenant_name, "FreeCommand")
                .await
                .unwrap()
                .is_none()
        );

        // GraphQL introspection agrees.
        let response = graphql_request(
            &router,
            &tenant_jwt,
            COMMAND_TYPES_WITH_APPROVAL_QUERY,
            json!({ "bc": tenant_name }),
        )
        .await;
        assert!(
            response.get("errors").is_none(),
            "unexpected errors: {response:?}"
        );
        let ct = &response["data"]["commandTypes"];
        assert_eq!(ct[0]["name"], "FreeCommand");
        assert_eq!(ct[0]["requiresApproval"], false);
        assert!(ct[0]["approvalPolicy"].is_null());

        // Stop its background tasks: the shared runtime outlives the test,
        // and every instance left running holds database connections.
        skilj.shutdown(std::time::Duration::from_secs(10)).await;
    });
}

/// `resyncBoundedContextFromTemplate`'s approval-policy mirroring must
/// backfill a missing policy from the template, never clobber a
/// tenant-modified one, and never remove one the template later dropped -
/// the same "startup never removes a protection" stance §102 takes for the
/// resolver's `requiresApproval`-omitted arm.
#[test]
fn resync_backfills_and_preserves_tenant_approval_policies() {
    runtime().block_on(async {
        let Some(database_url) = test_database_url().await else {
            return;
        };
        let pool = skilj_core::db::connect(&database_url).await.unwrap();
        let jwks_url = serve_jwks().await;

        let template_name = unique_name("rtpl");
        let template_bc = insert_bounded_context(&pool, &template_name).await;
        let (admin_role, admin_jwt) = insert_role(&pool, false, "Template Admin").await;
        grant(&pool, &admin_role, &template_bc, AccessLevel::Admin).await;
        let (_superadmin, superadmin_jwt) = insert_role(&pool, true, "Superadmin").await;
        let (tenant_role, _) = insert_role(&pool, false, "Tenant Operator").await;

        let (skilj, _report) = Skilj::builder(database_url)
            .identity_provider(IdpConfig::new(
                jwks_url.parse().unwrap(),
                TEST_ISSUER,
                TEST_AUDIENCE,
                SigningAlgorithm::Rs256,
            ))
            .build()
            .await
            .unwrap();
        let router = skilj.graphql_router().await.unwrap();

        // Register a command type with no approval policy on the template.
        let response = graphql_request(
            &router,
            &admin_jwt,
            REGISTER_COMMAND_TYPE_WITHOUT_APPROVAL_MUTATION,
            json!({
                "bc": template_name,
                "name": "GatedCommand",
                "schema": r#"{"type":"object"}"#,
            }),
        )
        .await;
        assert!(
            response.get("errors").is_none(),
            "unexpected errors: {response:?}"
        );

        // Stamp the tenant (no policy yet).
        let tenant_name = unique_name("rtnt");
        let response = graphql_request(
            &router,
            &superadmin_jwt,
            CREATE_FROM_TEMPLATE_MUTATION,
            json!({
                "template": template_name,
                "name": tenant_name,
                "roleId": tenant_role.id,
                "level": "ADMIN",
            }),
        )
        .await;
        assert!(
            response.get("errors").is_none(),
            "unexpected errors: {response:?}"
        );
        assert!(
            skilj_core::db::get_command_approval_policy(&pool, &tenant_name, "GatedCommand")
                .await
                .unwrap()
                .is_none()
        );

        // Phase 1 - backfill: add a policy to the template, resync, the
        // tenant gets it.
        let policy = skilj_core::approvals::CommandApprovalPolicy::new(
            Some("Approver".to_string()),
            Some(3600),
        )
        .allowing_self_approval(true);
        skilj_core::db::set_command_approval_policy(
            &pool,
            &template_name,
            "GatedCommand",
            Some(&policy),
        )
        .await
        .unwrap();
        let response = graphql_request(
            &router,
            &superadmin_jwt,
            RESYNC_MUTATION,
            json!({ "bc": tenant_name }),
        )
        .await;
        assert!(
            response.get("errors").is_none(),
            "unexpected errors: {response:?}"
        );
        let tenant_policy =
            skilj_core::db::get_command_approval_policy(&pool, &tenant_name, "GatedCommand")
                .await
                .unwrap()
                .expect("resync should backfill the template's policy");
        assert_eq!(tenant_policy.deadline_seconds, Some(3600));

        // Phase 2 - don't clobber: modify the tenant's policy, resync, the
        // tenant's modification is preserved.
        let modified = skilj_core::approvals::CommandApprovalPolicy::new(
            Some("Approver".to_string()),
            Some(7200),
        )
        .allowing_self_approval(false);
        skilj_core::db::set_command_approval_policy(
            &pool,
            &tenant_name,
            "GatedCommand",
            Some(&modified),
        )
        .await
        .unwrap();
        let response = graphql_request(
            &router,
            &superadmin_jwt,
            RESYNC_MUTATION,
            json!({ "bc": tenant_name }),
        )
        .await;
        assert!(
            response.get("errors").is_none(),
            "unexpected errors: {response:?}"
        );
        let tenant_policy =
            skilj_core::db::get_command_approval_policy(&pool, &tenant_name, "GatedCommand")
                .await
                .unwrap()
                .expect("the tenant's policy should still be present");
        assert_eq!(tenant_policy.deadline_seconds, Some(7200));
        assert!(!tenant_policy.allow_self_approval);

        // Phase 3 - don't remove: remove the template's policy, resync, the
        // tenant's policy is still there.
        skilj_core::db::set_command_approval_policy(&pool, &template_name, "GatedCommand", None)
            .await
            .unwrap();
        let response = graphql_request(
            &router,
            &superadmin_jwt,
            RESYNC_MUTATION,
            json!({ "bc": tenant_name }),
        )
        .await;
        assert!(
            response.get("errors").is_none(),
            "unexpected errors: {response:?}"
        );
        let tenant_policy =
            skilj_core::db::get_command_approval_policy(&pool, &tenant_name, "GatedCommand")
                .await
                .unwrap()
                .expect("the tenant's policy should not be removed by a template-side removal");
        assert_eq!(tenant_policy.deadline_seconds, Some(7200));

        // Stop its background tasks: the shared runtime outlives the test,
        // and every instance left running holds database connections.
        skilj.shutdown(std::time::Duration::from_secs(10)).await;
    });
}

/// End-to-end: an approval-required command submitted to a tenant created
/// from a template becomes a proposal (`pendingApproval: true`), not an
/// immediately-committed command - the human-in-the-loop gate the template
/// designed in is present in the tenant. Uses a compiled-in fixture so
/// `submitCommand` reaches the approval gate rather than failing with
/// `NoDeciderRegistered`.
#[test]
fn an_approval_required_command_in_a_tenant_created_from_a_template_becomes_a_proposal() {
    runtime().block_on(async {
        let Some(database_url) = test_database_url().await else {
            return;
        };
        let pool = skilj_core::db::connect(&database_url).await.unwrap();
        let jwks_url = serve_jwks().await;

        // Idempotent get-or-insert, matching the dispatch test's own
        // `ensure_bounded_context` - other tests in this same binary run
        // concurrently and may already have created this fixed-name context.
        if skilj_core::db::get_bounded_context(&pool, APPROVAL_TEMPLATE_BOUNDED_CONTEXT)
            .await
            .unwrap()
            .is_none()
        {
            let _ = insert_bounded_context(&pool, APPROVAL_TEMPLATE_BOUNDED_CONTEXT).await;
        }
        let template_bc =
            skilj_core::db::get_bounded_context(&pool, APPROVAL_TEMPLATE_BOUNDED_CONTEXT)
                .await
                .unwrap()
                .unwrap();

        let (reconciliation_role, _) = insert_role(&pool, false, "Reconciliation").await;
        grant(
            &pool,
            &reconciliation_role,
            &template_bc,
            AccessLevel::Admin,
        )
        .await;
        let (_superadmin, superadmin_jwt) = insert_role(&pool, true, "Superadmin").await;
        let (tenant_role, tenant_jwt) = insert_role(&pool, false, "Tenant Operator").await;

        let (skilj, _report) = Skilj::builder(database_url)
            .identity_provider(IdpConfig::new(
                jwks_url.parse().unwrap(),
                TEST_ISSUER,
                TEST_AUDIENCE,
                SigningAlgorithm::Rs256,
            ))
            .auto_register()
            .reconciliation_role(reconciliation_role.external_subject.clone())
            .build()
            .await
            .unwrap();
        let router = skilj.graphql_router().await.unwrap();

        // Set an approval policy on the template's compiled-in command
        // type (auto-registered by `.auto_register()` above).
        let policy = skilj_core::approvals::CommandApprovalPolicy::new(
            Some("Approver".to_string()),
            Some(3600),
        )
        .allowing_self_approval(true);
        skilj_core::db::set_command_approval_policy(
            &pool,
            APPROVAL_TEMPLATE_BOUNDED_CONTEXT,
            "ApprovalFixtureCommand",
            Some(&policy),
        )
        .await
        .unwrap();

        // Stamp the tenant out of the template.
        let tenant_name = unique_name("aptnt");
        let response = graphql_request(
            &router,
            &superadmin_jwt,
            CREATE_FROM_TEMPLATE_MUTATION,
            json!({
                "template": APPROVAL_TEMPLATE_BOUNDED_CONTEXT,
                "name": tenant_name,
                "roleId": tenant_role.id,
                "level": "ADMIN",
            }),
        )
        .await;
        assert!(
            response.get("errors").is_none(),
            "unexpected errors: {response:?}"
        );

        // The tenant's policy is copied.
        assert!(
            skilj_core::db::get_command_approval_policy(
                &pool,
                &tenant_name,
                "ApprovalFixtureCommand"
            )
            .await
            .unwrap()
            .is_some(),
            "the tenant should have the template's approval policy"
        );

        // The decisive assertion: submitting the approval-gated command to
        // the tenant creates a proposal, not an immediate commit. Without
        // the fix, this would be `accepted: true, pendingApproval: false` -
        // the command would execute with no approver.
        let response = graphql_request(
            &router,
            &tenant_jwt,
            SUBMIT_COMMAND_WITH_APPROVAL_MUTATION,
            json!({
                "bc": tenant_name,
                "type": "ApprovalFixtureCommand",
                "payload": "{}",
            }),
        )
        .await;
        assert!(
            response.get("errors").is_none(),
            "unexpected errors: {response:?}"
        );
        assert_eq!(response["data"]["submitCommand"]["accepted"], false);
        assert_eq!(response["data"]["submitCommand"]["pendingApproval"], true);
        assert!(
            response["data"]["submitCommand"]["proposalId"]
                .as_str()
                .is_some(),
            "a proposal id should be returned: {response:?}"
        );

        // Stop its background tasks: the shared runtime outlives the test,
        // and every instance left running holds database connections.
        skilj.shutdown(std::time::Duration::from_secs(10)).await;
    });
}

/// Template creation copies both `requires_capability` and `owner_tag_key`, and
/// resync uses backfill-only `existing.or(source)` precedence on both trivial
/// reconciliation and staged rebuilds: `None -> Some` is backfilled, `Some ->
/// None` is never stripped, and tenant `Some(a)` is never clobbered by template
/// `Some(b)`.
#[test]
fn template_provisioning_and_resync_copy_and_backfill_projection_protections() {
    runtime().block_on(async {
        let Some(database_url) = test_database_url().await else {
            return;
        };
        let pool = skilj_core::db::connect(&database_url).await.unwrap();
        let jwks_url = serve_jwks().await;

        let template_name = unique_name("ptpl");
        let template_bc = insert_bounded_context(&pool, &template_name).await;
        let (admin_role, admin_jwt) = insert_role(&pool, false, "Template Admin").await;
        grant(&pool, &admin_role, &template_bc, AccessLevel::Admin).await;
        let (_superadmin, superadmin_jwt) = insert_role(&pool, true, "Superadmin").await;
        let (tenant_role, _) = insert_role(&pool, false, "Tenant Operator").await;

        let (skilj, _report) = Skilj::builder(database_url)
            .identity_provider(IdpConfig::new(
                jwks_url.parse().unwrap(),
                TEST_ISSUER,
                TEST_AUDIENCE,
                SigningAlgorithm::Rs256,
            ))
            .build()
            .await
            .unwrap();
        let router = skilj.graphql_router().await.unwrap();

        let register_event = "mutation($bc: String!, $name: String!) { \
            registerEventType(boundedContext: $bc, name: $name, \
                schema: \"{\\\"type\\\":\\\"object\\\",\\\"properties\\\":{\\\"company_id\\\":{\\\"type\\\":\\\"string\\\"}}}\", \
                tagMappings: [{ key: \"company\", field: \"company_id\" }], \
                ownerTagKey: \"company\", sensitiveFields: [], privateFields: [], \
                externalCreationAllowed: true, directCreationAllowed: true, \
                systemTriggeredAllowed: false, eventReadAllowed: true) { name } \
        }";
        let register_projection = "mutation($bc: String!, $name: String!, $schema: String!, $consumed: [String!]!, $cap: String, $owner: String) { \
            registerProjection(boundedContext: $bc, name: $name, schema: $schema, \
                consumedEventTypes: $consumed, sync: false, \
                requiresCapability: $cap, ownerTagKey: $owner) { outcome } \
        }";

        for event_name in ["TplOpened", "TplExtra"] {
            let resp = graphql_request(
                &router,
                &admin_jwt,
                register_event,
                json!({ "bc": template_name, "name": event_name }),
            )
            .await;
            assert!(resp.get("errors").is_none(), "registerEventType: {resp:?}");
        }

        let schema_v1 = r#"{"type":"object","properties":{"n":{"type":"integer"}}}"#;
        let schema_v2 =
            r#"{"type":"object","properties":{"n":{"type":"integer"},"m":{"type":"integer"}}}"#;

        for (name, cap, owner) in [
            ("CopyBoth", Some("billing"), Some("company")),
            ("BackfillMe", None, None),
            ("BackfillRebuild", None, None),
        ] {
            let resp = graphql_request(
                &router,
                &admin_jwt,
                register_projection,
                json!({
                    "bc": template_name,
                    "name": name,
                    "schema": schema_v1,
                    "consumed": ["TplOpened"],
                    "cap": cap,
                    "owner": owner,
                }),
            )
            .await;
            assert!(resp.get("errors").is_none(), "registerProjection({name}): {resp:?}");
        }

        // Phase 1: create copies both requires_capability and owner_tag_key.
        let tenant_name = unique_name("ptnt");
        let resp = graphql_request(
            &router,
            &superadmin_jwt,
            CREATE_FROM_TEMPLATE_MUTATION,
            json!({
                "template": template_name,
                "name": tenant_name,
                "roleId": tenant_role.id,
                "level": "ADMIN",
            }),
        )
        .await;
        assert!(resp.get("errors").is_none(), "create from template: {resp:?}");

        let copied = skilj_core::db::get_projection(&pool, &tenant_name, "CopyBoth")
            .await
            .unwrap()
            .unwrap();
        assert_eq!(copied.requires_capability.as_deref(), Some("billing"));
        assert_eq!(
            copied.owner_tag_key.as_deref(),
            Some("company"),
            "template creation must copy source.owner_tag_key"
        );
        for name in ["BackfillMe", "BackfillRebuild"] {
            let p = skilj_core::db::get_projection(&pool, &tenant_name, name)
                .await
                .unwrap()
                .unwrap();
            assert!(p.requires_capability.is_none());
            assert!(p.owner_tag_key.is_none());
        }

        // Phase 2: resync backfills None -> Some on trivial reconcile and staged rebuild.
        let resp = graphql_request(
            &router,
            &admin_jwt,
            register_projection,
            json!({
                "bc": template_name,
                "name": "BackfillMe",
                "schema": schema_v1,
                "consumed": ["TplOpened"],
                "cap": "tpl_cap",
                "owner": "company",
            }),
        )
        .await;
        assert!(resp.get("errors").is_none(), "{resp:?}");

        // Advance template BackfillRebuild live row directly so resync hits RebuildStaged.
        let tpl_opened = skilj_core::db::get_event_type(&pool, &template_name, "TplOpened")
            .await
            .unwrap()
            .unwrap();
        let tpl_extra = skilj_core::db::get_event_type(&pool, &template_name, "TplExtra")
            .await
            .unwrap()
            .unwrap();
        let updated_tpl_rebuild = skilj_core::projections::Projection {
            bounded_context: template_bc.clone(),
            name: "BackfillRebuild".to_string(),
            schema: schema_v1.to_string(),
            schema_version: 2,
            consumed_event_types: vec![tpl_opened.clone(), tpl_extra.clone()],
            sync: false,
            caught_up_to: None,
            owner_tag_key: Some("company".to_string()),
            requires_capability: Some("tpl_reb_cap".to_string()),
        };
        skilj_core::db::upsert_projection(&pool, &updated_tpl_rebuild)
            .await
            .unwrap();

        // Seed one tenant TplExtra event so the consumed_event_types change on
        // BackfillRebuild triggers consumed_change_has_history and stages a
        // pending rebuild during Phase 2 resync.
        let tenant_schema = format!("\"bc_{tenant_name}\"");
        sqlx::query(sqlx::AssertSqlSafe(format!(
            "INSERT INTO {tenant_schema}.events \
             (sequence, event_type_name, payload, metadata_type, metadata_version, \
              metadata_client_id, metadata_created_at, tags, origin_kind) \
             VALUES (0, 'TplExtra', '{{\"company_id\":\"company-a\"}}', \
                     'TplExtra', 1, 'test', now(), \
                     '[{{\"key\":\"company\",\"value\":\"company-a\"}}]'::jsonb, \
                     'directly_created')"
        )))
        .execute(&pool)
        .await
        .unwrap();
        sqlx::query(sqlx::AssertSqlSafe(format!(
            "UPDATE {tenant_schema}.sequence SET next_value = 0"
        )))
        .execute(&pool)
        .await
        .unwrap();

        let resp = graphql_request(
            &router,
            &superadmin_jwt,
            RESYNC_MUTATION,
            json!({ "bc": tenant_name }),
        )
        .await;
        assert!(resp.get("errors").is_none(), "resync phase 2: {resp:?}");

        let backfilled = skilj_core::db::get_projection(&pool, &tenant_name, "BackfillMe")
            .await
            .unwrap()
            .unwrap();
        assert_eq!(backfilled.requires_capability.as_deref(), Some("tpl_cap"));
        assert_eq!(backfilled.owner_tag_key.as_deref(), Some("company"));

        let backfilled_reb = skilj_core::db::get_projection(&pool, &tenant_name, "BackfillRebuild")
            .await
            .unwrap()
            .unwrap();
        assert_eq!(
            backfilled_reb.requires_capability.as_deref(),
            Some("tpl_reb_cap")
        );
        assert_eq!(backfilled_reb.owner_tag_key.as_deref(), Some("company"));
        assert!(
            skilj_core::db::get_projection_rebuild(
                &pool,
                &tenant_name,
                "BackfillRebuild",
                skilj_core::projections::ProjectionRebuildStatus::Pending,
            )
            .await
            .unwrap()
            .is_some(),
            "resync must stage pending rebuild on tenant BackfillRebuild"
        );

        // Phase 3: resync never strips Some -> None.
        let resp = graphql_request(
            &router,
            &admin_jwt,
            register_projection,
            json!({
                "bc": template_name,
                "name": "CopyBoth",
                "schema": schema_v1,
                "consumed": ["TplOpened"],
                "cap": serde_json::Value::Null,
                "owner": serde_json::Value::Null,
            }),
        )
        .await;
        assert!(resp.get("errors").is_none(), "{resp:?}");

        let resp = graphql_request(
            &router,
            &superadmin_jwt,
            RESYNC_MUTATION,
            json!({ "bc": tenant_name }),
        )
        .await;
        assert!(resp.get("errors").is_none(), "resync phase 3: {resp:?}");

        let after_strip = skilj_core::db::get_projection(&pool, &tenant_name, "CopyBoth")
            .await
            .unwrap()
            .unwrap();
        assert_eq!(after_strip.requires_capability.as_deref(), Some("billing"));
        assert_eq!(after_strip.owner_tag_key.as_deref(), Some("company"));

        // Phase 4: resync never clobbers tenant Some(a) with template Some(b)
        // on either trivial reconcile or staged rebuild.
        skilj_core::db::set_projection_requires_capability(
            &pool,
            &tenant_name,
            "CopyBoth",
            Some("tenant_cap"),
        )
        .await
        .unwrap();
        skilj_core::db::set_projection_owner_tag_key(
            &pool,
            &tenant_name,
            "CopyBoth",
            Some("tenant_owner"),
        )
        .await
        .unwrap();
        let resp = graphql_request(
            &router,
            &admin_jwt,
            register_projection,
            json!({
                "bc": template_name,
                "name": "CopyBoth",
                "schema": schema_v1,
                "consumed": ["TplOpened"],
                "cap": "template_cap",
                "owner": "template_owner",
            }),
        )
        .await;
        assert!(resp.get("errors").is_none(), "{resp:?}");

        skilj_core::db::set_projection_requires_capability(
            &pool,
            &tenant_name,
            "BackfillRebuild",
            Some("tenant_reb_cap"),
        )
        .await
        .unwrap();
        skilj_core::db::set_projection_owner_tag_key(
            &pool,
            &tenant_name,
            "BackfillRebuild",
            Some("tenant_reb_owner"),
        )
        .await
        .unwrap();
        let updated_tpl_rebuild_v3 = skilj_core::projections::Projection {
            schema: schema_v2.to_string(),
            schema_version: 3,
            owner_tag_key: Some("template_reb_owner".to_string()),
            requires_capability: Some("template_reb_cap".to_string()),
            ..updated_tpl_rebuild
        };
        skilj_core::db::upsert_projection(&pool, &updated_tpl_rebuild_v3)
            .await
            .unwrap();

        let resp = graphql_request(
            &router,
            &superadmin_jwt,
            RESYNC_MUTATION,
            json!({ "bc": tenant_name }),
        )
        .await;
        assert!(resp.get("errors").is_none(), "resync phase 4: {resp:?}");

        let final_trivial = skilj_core::db::get_projection(&pool, &tenant_name, "CopyBoth")
            .await
            .unwrap()
            .unwrap();
        assert_eq!(
            final_trivial.requires_capability.as_deref(),
            Some("tenant_cap")
        );
        assert_eq!(
            final_trivial.owner_tag_key.as_deref(),
            Some("tenant_owner")
        );

        let final_rebuild = skilj_core::db::get_projection(&pool, &tenant_name, "BackfillRebuild")
            .await
            .unwrap()
            .unwrap();
        assert_eq!(
            final_rebuild.requires_capability.as_deref(),
            Some("tenant_reb_cap")
        );
        assert_eq!(
            final_rebuild.owner_tag_key.as_deref(),
            Some("tenant_reb_owner")
        );

        skilj.shutdown(std::time::Duration::from_secs(10)).await;
    });
}
