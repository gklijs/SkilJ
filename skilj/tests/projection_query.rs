//! End-to-end tests for `skilj-graphql`'s `ProjectionQuery` - the
//! JSON-Schema-driven `projection` field (see `skilj_graphql::projection_types`
//! for the type-generation mechanism itself, and its own crate-level unit
//! tests for the scalar/nullable/list/nested-object mapping in isolation;
//! this file is the real end-to-end path only). Same real-HTTP-through-
//! `Skilj::graphql_router()`, real-JWKS-server harness as
//! `skilj/tests/graphql_business_surfaces.rs` - see its own doc comment
//! for the details, duplicated here rather than extracted into shared
//! test-support (the same call every prior pass in this project already
//! made).
#![expect(
    clippy::unwrap_used,
    reason = "integration test helpers; allow-unwrap-in-tests skips only #[test] fns and #[cfg(test)] modules"
)]

use axum::body::Body;
use axum::http::{Request, StatusCode};
use http_body_util::BodyExt;
use jsonwebtoken::{EncodingKey, Header};
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};
use serde_json::json;
use skilj::{CommandType, EventType, IdpConfig, Projection, SigningAlgorithm, Skilj};
use skilj_core::access_control::{AccessLevel, Role, RoleAccessMapping, RoleStatus};
use skilj_core::bootstrap::ContextCreator;
use skilj_core::event_store::{BoundedContext, BoundedContextStatus, Event};
use skilj_core::plugin::BoundedContextEvent;
use skilj_core::shared::{
    generate_token_id, generate_token_secret, CommandDecision, EventSpec, SensitiveField,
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
/// The `aud` this deployment's tokens carry - `IdpConfig` requires one.
const TEST_AUDIENCE: &str = "skilj-test-client";

// --- fixtures ---

#[derive(Debug, Serialize, Deserialize, JsonSchema)]
struct MoneyDepositedPayload {
    amount: i64,
}

struct MoneyDeposited;

impl EventType for MoneyDeposited {
    type Payload = MoneyDepositedPayload;
    const NAME: &'static str = "MoneyDeposited";
    fn direct_creation_allowed() -> bool {
        true
    }
}

#[derive(Debug, Serialize, Deserialize, JsonSchema)]
struct ItemPurchasedPayload {
    customer_id: String,
    item: String,
}

struct ItemPurchased;

impl EventType for ItemPurchased {
    type Payload = ItemPurchasedPayload;
    const NAME: &'static str = "ItemPurchased";
    fn direct_creation_allowed() -> bool {
        true
    }
}

/// A real sensitive field on the *source* `EventType` - `email` is
/// declared sensitive, keyed by `customer_id`. `project()` below copies
/// it straight into `CustomerProfile`'s own state verbatim, still
/// ciphertext at that point (nothing decrypts before folding) - real
/// decrypt-on-read for a `Projection` happens entirely on the read side,
/// automatically, with no `Projection.sensitive_fields` declaration
/// anywhere ([§9](../../docs/architecture.md#next-steps)'s own "read_projection's own decrypt-on-read" pass).
#[derive(Debug, Serialize, Deserialize, JsonSchema)]
struct AccountOpenedPayload {
    customer_id: String,
    email: String,
}

struct AccountOpened;

impl EventType for AccountOpened {
    type Payload = AccountOpenedPayload;
    const NAME: &'static str = "AccountOpened";
    fn direct_creation_allowed() -> bool {
        true
    }
    fn sensitive_fields() -> Vec<SensitiveField> {
        vec![SensitiveField {
            field: "email".to_string(),
            subject_key: "customer".to_string(),
            subject_field: "customer_id".to_string(),
        }]
    }
}

enum BankingEvent {
    MoneyDeposited(MoneyDepositedPayload),
    ItemPurchased(ItemPurchasedPayload),
    AccountOpened(AccountOpenedPayload),
}

impl BoundedContextEvent for BankingEvent {
    fn try_from_event(event: &Event) -> Option<Result<Self, serde_json::Error>> {
        match event.event_type.name.as_str() {
            "MoneyDeposited" => {
                Some(serde_json::from_str(&event.payload).map(BankingEvent::MoneyDeposited))
            }
            "ItemPurchased" => {
                Some(serde_json::from_str(&event.payload).map(BankingEvent::ItemPurchased))
            }
            "AccountOpened" => {
                Some(serde_json::from_str(&event.payload).map(BankingEvent::AccountOpened))
            }
            _ => None,
        }
    }
}

#[derive(Debug, Serialize, Deserialize, JsonSchema)]
struct WithdrawPayload {
    amount: i64,
}

struct WithdrawMoney;

impl CommandType for WithdrawMoney {
    type Payload = WithdrawPayload;
    type Event = BankingEvent;
    const NAME: &'static str = "WithdrawMoney";
    fn decide(payload: &Self::Payload, _matching_events: &[Self::Event]) -> CommandDecision {
        CommandDecision::Accepted {
            events: vec![EventSpec {
                event_type: "MoneyDeposited".to_string(),
                payload: serde_json::json!({ "amount": payload.amount }),
            }],
        }
    }
}

/// The one-level nested shape - exercises `projection_types`' `$ref`
/// resolution end-to-end, not just via its own crate-level unit tests.
#[derive(Debug, Default, Serialize, Deserialize, JsonSchema)]
struct LastDeposit {
    amount: i64,
}

#[derive(Debug, Default, Serialize, Deserialize, JsonSchema)]
struct AccountBalanceState {
    total: i64,
    last_deposit: LastDeposit,
}

/// `sync()`, deliberately - `ProjectionQuery` is the surface under test
/// here, not the projection mechanism itself ([§8](../../docs/architecture.md#open-for-a-future-pass) item 6, already covered
/// by `skilj-core/tests/sync_projections.rs`/`async_projections.rs`) -
/// `sync` keeps `caught_up_to` deterministically current the moment a
/// command's write commits, so `waitForSequence` assertions below don't
/// also need to tolerate the background consumer's own poll cadence.
struct AccountBalance;

/// `projection_query_wait_timeout` in `projection_query_end_to_end`. The
/// test waits it out once (`LaggingBalance`), and it must be long enough
/// that a request refused at once (§88) still answers within it on a loaded
/// CI runner: at 150 ms, a slow refusal failed the assertion that it didn't
/// wait.
const WAIT_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(2);

/// An async projection that never catches up, so waiting for a committed
/// sequence genuinely times out (docs/architecture.md §88). Its `project`
/// panics: `contain_panic` (§80) rolls that tick's catch-up back, so
/// `caught_up_to` never moves. It used to be `AccountBalance` on an
/// hour-long poll interval, relying on `build()`'s first tick running
/// before the test's command - but that tick runs on a spawned task, and
/// under load it ran after, caught up, and the expected timeout never
/// came (§146).
struct LaggingBalance;

impl Projection for LaggingBalance {
    type State = AccountBalanceState;
    type Event = BankingEvent;
    const NAME: &'static str = "LaggingBalance";
    fn consumed_event_types() -> Vec<&'static str> {
        vec!["MoneyDeposited"]
    }
    fn project(_state: &mut Self::State, _event: &Self::Event, _key: &str) {
        panic!("LaggingBalance never catches up - see its doc comment");
    }
}

impl Projection for AccountBalance {
    type State = AccountBalanceState;
    type Event = BankingEvent;
    const NAME: &'static str = "AccountBalance";
    fn consumed_event_types() -> Vec<&'static str> {
        vec!["MoneyDeposited"]
    }
    fn sync() -> bool {
        true
    }
    fn project(state: &mut Self::State, event: &Self::Event, _key: &str) {
        if let BankingEvent::MoneyDeposited(payload) = event {
            state.total += payload.amount;
            state.last_deposit = LastDeposit {
                amount: payload.amount,
            };
        }
    }
}

/// Identical to `AccountBalance` in every way except `REQUIRES_CAPABILITY` -
/// exists purely to exercise issue #17's whole-projection team
/// gate end to end, on both the `projection` field and (the fix itself)
/// `projectionSchema`.
struct StaffOnlyBalance;

impl Projection for StaffOnlyBalance {
    type State = AccountBalanceState;
    type Event = BankingEvent;
    const NAME: &'static str = "StaffOnlyBalance";
    const REQUIRES_CAPABILITY: Option<&'static str> = Some("support");
    fn consumed_event_types() -> Vec<&'static str> {
        vec!["MoneyDeposited"]
    }
    fn sync() -> bool {
        true
    }
    fn project(state: &mut Self::State, event: &Self::Event, _key: &str) {
        if let BankingEvent::MoneyDeposited(payload) = event {
            state.total += payload.amount;
            state.last_deposit = LastDeposit {
                amount: payload.amount,
            };
        }
    }
}

/// Keyed by `customer_id` - [§9](../../docs/architecture.md#next-steps)'s own "keyed / multi-row Projections"
/// pass, exercised end-to-end: `ItemPurchased`'s own `customer_id` field
/// names which customer's row an event belongs to, so each customer gets
/// an independently-addressed instance from the shared `ItemPurchased`
/// stream, not one blob shared by all of them.
#[derive(Debug, Default, Serialize, Deserialize, JsonSchema)]
struct PurchaseHistoryState {
    items: Vec<String>,
}

struct CustomerPurchaseHistory;

impl Projection for CustomerPurchaseHistory {
    type State = PurchaseHistoryState;
    type Event = BankingEvent;
    const NAME: &'static str = "CustomerPurchaseHistory";
    fn consumed_event_types() -> Vec<&'static str> {
        vec!["ItemPurchased"]
    }
    fn sync() -> bool {
        true
    }
    fn keys(event: &Self::Event) -> Vec<String> {
        match event {
            BankingEvent::ItemPurchased(payload) => vec![payload.customer_id.clone()],
            _ => Vec::new(),
        }
    }
    fn project(state: &mut Self::State, event: &Self::Event, _key: &str) {
        if let BankingEvent::ItemPurchased(payload) = event {
            state.items.push(payload.item.clone());
        }
    }
}

/// Keyed by `customer_id`, folding `AccountOpened`'s own sensitive
/// `email` field straight into its own state, verbatim - `project()`
/// never decrypts (nothing does, before folding), so `email` here is
/// real ciphertext until a granted caller queries it.
#[derive(Debug, Default, Serialize, Deserialize, JsonSchema)]
struct CustomerProfileState {
    email: String,
}

struct CustomerProfile;

impl Projection for CustomerProfile {
    type State = CustomerProfileState;
    type Event = BankingEvent;
    const NAME: &'static str = "CustomerProfile";
    const SUBJECT_KEY: Option<&'static str> = Some("customer");
    // The rebuilds in the test add an optional field the fold doesn't touch.
    const LIVE_FOLD_COMPATIBLE: bool = true;
    fn consumed_event_types() -> Vec<&'static str> {
        vec!["AccountOpened"]
    }
    fn sync() -> bool {
        true
    }
    fn keys(event: &Self::Event) -> Vec<String> {
        match event {
            BankingEvent::AccountOpened(payload) => vec![payload.customer_id.clone()],
            _ => Vec::new(),
        }
    }
    fn project(state: &mut Self::State, event: &Self::Event, _key: &str) {
        if let BankingEvent::AccountOpened(payload) = event {
            state.email = payload.email.clone();
        }
    }
}

// --- provisioning: DATABASE_URL, else embedded Postgres, else skip ---

struct TestDb {
    database_url: String,
}

static TEST_DB: tokio::sync::OnceCell<Option<TestDb>> = tokio::sync::OnceCell::const_new();

fn runtime() -> &'static tokio::runtime::Runtime {
    static RUNTIME: std::sync::OnceLock<tokio::runtime::Runtime> = std::sync::OnceLock::new();
    RUNTIME.get_or_init(|| {
        tokio::runtime::Runtime::new()
            .expect("failed to build a tokio runtime for projection_query tests")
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
            pool.close().await;
            true
        }
        Err(e) => {
            eprintln!("skipping: connecting to {label} failed: {e}");
            false
        }
    }
}

async fn provision() -> Option<TestDb> {
    let url = skilj_test_support::database_url("skilj_projection_query_test").await?;
    if !check_reachable(&url, "the test database").await {
        return None;
    }
    Some(TestDb { database_url: url })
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

// --- JWKS test server + JWT signing ---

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
            .expect("the JWKS test server stopped unexpectedly");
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

/// A field outside the caller's tier is not in its schema
/// (docs/architecture.md §265): validation refuses it as an unknown field,
/// with no data and no error code, before any resolver runs.
fn assert_unknown_field(response: &serde_json::Value, field: &str) {
    assert!(response["data"].is_null(), "{response}");
    let error = &response["errors"][0];
    assert!(error["extensions"]["code"].is_null(), "{response}");
    assert!(
        error["message"]
            .as_str()
            .unwrap_or_default()
            .contains(&format!("Unknown field \"{field}\"")),
        "{response}"
    );
}

async fn graphql_request(
    router: &axum::Router,
    jwt: Option<&str>,
    query: &str,
    variables: serde_json::Value,
) -> serde_json::Value {
    let mut request = Request::builder().method("POST").uri("/graphql");
    if let Some(jwt) = jwt {
        request = request.header("authorization", format!("Bearer {jwt}"));
    }
    let request = request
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

const SUBMIT_COMMAND_MUTATION: &str = "\
    mutation($bc: String!, $payload: String!) { \
        submitCommand(boundedContext: $bc, commandTypeName: \"WithdrawMoney\", payload: $payload) { \
            accepted triggeredEventSequences \
        } \
    }";

#[test]
fn projection_query_end_to_end() {
    runtime().block_on(async {
        if test_database_url().await.is_none() {
            return;
        }
        let database_url = test_database_url().await.unwrap();
        let jwks_url = serve_jwks().await;
        let pool = skilj_core::db::connect(&database_url).await.unwrap();

        let admin_subject = unique_name("admin");
        let admin_role = Role {
            identity_subject_key: None,
            id: generate_token_id(),
            external_subject: admin_subject.clone(),
            name: "Admin".to_string(),
            superadmin: false,
            status: RoleStatus::Active,
            created_at: test_now(),
            revoked_at: None,
        };
        skilj_core::db::insert_role(&pool, &admin_role)
            .await
            .unwrap();

        let bc_name = unique_name("banking");
        let bc = BoundedContext {
            name: bc_name.clone(),
            status: BoundedContextStatus::Active,
            created_at: test_now(),
            created_by: ContextCreator::SystemCreator,
            template: None,
        };
        skilj_core::db::insert_bounded_context(&pool, &bc)
            .await
            .unwrap();

        let admin_mapping = RoleAccessMapping {
            role: admin_role.clone(),
            bounded_context: bc.clone(),
            level: AccessLevel::Admin,
            can_read_sensitive: false,
            scope: None,
            capabilities: Default::default(),
            delegable: Default::default(),
            status: RoleStatus::Active,
            created_at: test_now(),
            revoked_at: None,
        };
        skilj_core::db::insert_role_access_mapping(&pool, &admin_mapping)
            .await
            .unwrap();

        let (skilj, report) = Skilj::builder(database_url.clone())
            .identity_provider(IdpConfig::new(
                jwks_url.parse().unwrap(),
                TEST_ISSUER,
                TEST_AUDIENCE,
                SigningAlgorithm::Rs256,
            ))
            .bounded_context(bc_name.clone())
            .event_type::<MoneyDeposited>()
            .command_type::<WithdrawMoney>()
            .projection::<AccountBalance>()
            .projection::<LaggingBalance>()
            .reconciliation_role(admin_subject)
            .projection_query_wait_timeout(WAIT_TIMEOUT)
            .async_projection_poll_interval(std::time::Duration::from_secs(3600))
            .build()
            .await
            .unwrap();
        assert_eq!(report.skipped_no_access, Vec::<String>::new());

        let admin_jwt = sign_jwt(&admin_role.external_subject);
        let router = skilj.graphql_router().await.unwrap();

        let type_name =
            skilj_graphql::projection_types::graphql_type_name(&bc_name, "AccountBalance");
        let query = format!(
            "query($bc: String!, $name: String!, $wait: Int) {{ \
                projection(boundedContext: $bc, name: $name, waitForSequence: $wait) {{ \
                    ... on {type_name} {{ total lastDeposit {{ amount }} }} \
                }} \
            }}"
        );

        // Trigger a real command, producing a real event.
        let response = graphql_request(
            &router,
            Some(&admin_jwt),
            SUBMIT_COMMAND_MUTATION,
            json!({ "bc": bc_name, "payload": r#"{"amount":20}"# }),
        )
        .await;
        assert!(
            response.get("errors").is_none(),
            "unexpected errors: {response:?}"
        );
        let first_sequence = response["data"]["submitCommand"]["triggeredEventSequences"][0]
            .as_i64()
            .unwrap();

        // No waitForSequence at all - answers from wherever the
        // projection currently is (sync, so already current).
        let response = graphql_request(
            &router,
            Some(&admin_jwt),
            &query,
            json!({ "bc": bc_name, "name": "AccountBalance", "wait": null }),
        )
        .await;
        assert!(
            response.get("errors").is_none(),
            "unexpected errors: {response:?}"
        );
        assert_eq!(response["data"]["projection"]["total"], 20);
        assert_eq!(response["data"]["projection"]["lastDeposit"]["amount"], 20);

        // waitForSequence naming the triggering event's own sequence -
        // the read-your-writes lever actually runs and succeeds, not
        // just accepted syntactically.
        let response = graphql_request(
            &router,
            Some(&admin_jwt),
            &query,
            json!({ "bc": bc_name, "name": "AccountBalance", "wait": first_sequence }),
        )
        .await;
        assert!(
            response.get("errors").is_none(),
            "unexpected errors: {response:?}"
        );
        assert_eq!(response["data"]["projection"]["total"], 20);

        // A committed sequence the (async, hour-interval) projection
        // hasn't reached within the short configured timeout - a
        // distinguishable timeout rejection (ReadYourWritesWhenRequested),
        // not a generic error.
        let lagging_type =
            skilj_graphql::projection_types::graphql_type_name(&bc_name, "LaggingBalance");
        let lagging_query = format!(
            "query($bc: String!, $name: String!, $wait: Int) {{ \
                projection(boundedContext: $bc, name: $name, waitForSequence: $wait) {{ \
                    ... on {lagging_type} {{ total }} \
                }} \
            }}"
        );
        let started = std::time::Instant::now();
        let response = graphql_request(
            &router,
            Some(&admin_jwt),
            &lagging_query,
            json!({ "bc": bc_name, "name": "LaggingBalance", "wait": first_sequence }),
        )
        .await;
        assert_eq!(
            response["errors"][0]["extensions"]["code"],
            "projection_caught_up_timed_out"
        );
        assert!(started.elapsed() >= WAIT_TIMEOUT);

        // docs/architecture.md §88: a sequence nothing has committed yet
        // can't be one the caller knows - refused at once rather than
        // waited on for the whole timeout.
        let started = std::time::Instant::now();
        let response = graphql_request(
            &router,
            Some(&admin_jwt),
            &query,
            json!({ "bc": bc_name, "name": "AccountBalance", "wait": first_sequence + 1000 }),
        )
        .await;
        assert_eq!(
            response["errors"][0]["extensions"]["code"],
            "wait_for_sequence_not_committed"
        );
        let elapsed = started.elapsed();
        assert!(
            elapsed < WAIT_TIMEOUT,
            "the refusal took {elapsed:?}, as long as waiting out the {WAIT_TIMEOUT:?} timeout"
        );

        // A Read-level-only grant still succeeds - ProjectionQuery faces
        // ReadAccess, not AdminAccess (require_read_mapping, not
        // require_admin_mapping).
        let reader_subject = unique_name("reader");
        let reader_role = Role {
            identity_subject_key: None,
            id: generate_token_id(),
            external_subject: reader_subject.clone(),
            name: "Reader".to_string(),
            superadmin: false,
            status: RoleStatus::Active,
            created_at: test_now(),
            revoked_at: None,
        };
        skilj_core::db::insert_role(&pool, &reader_role)
            .await
            .unwrap();
        let reader_mapping = RoleAccessMapping {
            role: reader_role,
            bounded_context: bc.clone(),
            level: AccessLevel::Read,
            can_read_sensitive: false,
            scope: None,
            capabilities: Default::default(),
            delegable: Default::default(),
            status: RoleStatus::Active,
            created_at: test_now(),
            revoked_at: None,
        };
        skilj_core::db::insert_role_access_mapping(&pool, &reader_mapping)
            .await
            .unwrap();
        let reader_jwt = sign_jwt(&reader_subject);

        let response = graphql_request(
            &router,
            Some(&reader_jwt),
            &query,
            json!({ "bc": bc_name, "name": "AccountBalance", "wait": null }),
        )
        .await;
        assert!(
            response.get("errors").is_none(),
            "unexpected errors: {response:?}"
        );
        assert_eq!(response["data"]["projection"]["total"], 20);

        // A caller with no grant on this bounded context at all is
        // rejected - and can't even tell it exists: its schema has no
        // `{bc}_AccountBalance` type, so the query fails validation exactly
        // as one naming a bounded context that doesn't exist does
        // (docs/architecture.md §138).
        let stranger_subject = unique_name("stranger");
        let stranger_role = Role {
            identity_subject_key: None,
            id: generate_token_id(),
            external_subject: stranger_subject.clone(),
            name: "Stranger".to_string(),
            superadmin: false,
            status: RoleStatus::Active,
            created_at: test_now(),
            revoked_at: None,
        };
        skilj_core::db::insert_role(&pool, &stranger_role)
            .await
            .unwrap();
        let stranger_jwt = sign_jwt(&stranger_subject);

        let response = graphql_request(
            &router,
            Some(&stranger_jwt),
            &query,
            json!({ "bc": bc_name, "name": "AccountBalance", "wait": null }),
        )
        .await;
        let absent_type =
            skilj_graphql::projection_types::graphql_type_name("no_such_context", "AccountBalance");
        let absent = graphql_request(
            &router,
            Some(&stranger_jwt),
            &query.replace(&type_name, &absent_type),
            json!({ "bc": "no_such_context", "name": "AccountBalance", "wait": null }),
        )
        .await;
        assert!(response["data"].is_null(), "{response}");
        assert_eq!(
            response["errors"][0]["message"]
                .as_str()
                .unwrap()
                .replace(&type_name, "<type>"),
            absent["errors"][0]["message"]
                .as_str()
                .unwrap()
                .replace(&absent_type, "<type>"),
            "an existing bounded context answers a stranger as a missing one does: \
             {response} vs {absent}"
        );

        // An unknown projection name - the resolver rejects before ever
        // needing to select a concrete fragment type, so the query
        // document (still naming the real type) stays valid regardless.
        let response = graphql_request(
            &router,
            Some(&admin_jwt),
            &query,
            json!({ "bc": bc_name, "name": "NoSuchProjection", "wait": null }),
        )
        .await;
        assert_eq!(
            response["errors"][0]["extensions"]["code"],
            "Projection_not_found"
        );

        skilj.shutdown(std::time::Duration::from_secs(10)).await;
        pool.close().await;
    });
}

/// Drift audit finding #9 (2026-08-20, see project memory
/// `skilj-drift-audit-2026-08-20`): `ProjectionQuery`'s own `exposes:
/// projection.name/schema/schema_version` had no route reachable at
/// `ReadAccess` level - only `TypeRegistration`'s `AdminAccess`-gated
/// `projections` query returned this data. Checks the new
/// `projectionSchema` field directly: reachable by a plain `ReadAccess`
/// grant (the fix), still rejects a caller with no grant at all, and
/// still rejects an unknown projection name.
#[test]
fn projection_schema_end_to_end() {
    runtime().block_on(async {
        if test_database_url().await.is_none() {
            return;
        }
        let database_url = test_database_url().await.unwrap();
        let jwks_url = serve_jwks().await;
        let pool = skilj_core::db::connect(&database_url).await.unwrap();

        let admin_subject = unique_name("admin");
        let admin_role = Role {
            identity_subject_key: None,
            id: generate_token_id(),
            external_subject: admin_subject.clone(),
            name: "Admin".to_string(),
            superadmin: false,
            status: RoleStatus::Active,
            created_at: test_now(),
            revoked_at: None,
        };
        skilj_core::db::insert_role(&pool, &admin_role)
            .await
            .unwrap();

        let bc_name = unique_name("banking");
        let bc = BoundedContext {
            name: bc_name.clone(),
            status: BoundedContextStatus::Active,
            created_at: test_now(),
            created_by: ContextCreator::SystemCreator,
            template: None,
        };
        skilj_core::db::insert_bounded_context(&pool, &bc)
            .await
            .unwrap();

        let admin_mapping = RoleAccessMapping {
            role: admin_role.clone(),
            bounded_context: bc.clone(),
            level: AccessLevel::Admin,
            can_read_sensitive: false,
            scope: None,
            capabilities: Default::default(),
            delegable: Default::default(),
            status: RoleStatus::Active,
            created_at: test_now(),
            revoked_at: None,
        };
        skilj_core::db::insert_role_access_mapping(&pool, &admin_mapping)
            .await
            .unwrap();

        let (skilj, report) = Skilj::builder(database_url.clone())
            .identity_provider(IdpConfig::new(
                jwks_url.parse().unwrap(),
                TEST_ISSUER,
                TEST_AUDIENCE,
                SigningAlgorithm::Rs256,
            ))
            .bounded_context(bc_name.clone())
            .event_type::<MoneyDeposited>()
            .command_type::<WithdrawMoney>()
            .projection::<AccountBalance>()
            .reconciliation_role(admin_subject)
            .build()
            .await
            .unwrap();
        assert_eq!(report.skipped_no_access, Vec::<String>::new());

        let admin_jwt = sign_jwt(&admin_role.external_subject);
        let router = skilj.graphql_router().await.unwrap();

        let query = "query($bc: String!, $name: String!) { \
            projectionSchema(boundedContext: $bc, name: $name) { \
                name schema schemaVersion \
            } \
        }";

        let response = graphql_request(
            &router,
            Some(&admin_jwt),
            query,
            json!({ "bc": bc_name, "name": "AccountBalance" }),
        )
        .await;
        assert!(
            response.get("errors").is_none(),
            "unexpected errors: {response:?}"
        );
        assert_eq!(
            response["data"]["projectionSchema"]["name"],
            "AccountBalance"
        );
        assert_eq!(response["data"]["projectionSchema"]["schemaVersion"], 1);
        let schema = response["data"]["projectionSchema"]["schema"]
            .as_str()
            .unwrap();
        assert!(
            schema.contains("total"),
            "the real AccountBalanceState schema must be returned: {schema}"
        );

        // A plain Read-level grant reaches this too - the fix itself:
        // ProjectionQuery faces ReadAccess, not AdminAccess.
        let reader_subject = unique_name("reader");
        let reader_role = Role {
            identity_subject_key: None,
            id: generate_token_id(),
            external_subject: reader_subject.clone(),
            name: "Reader".to_string(),
            superadmin: false,
            status: RoleStatus::Active,
            created_at: test_now(),
            revoked_at: None,
        };
        skilj_core::db::insert_role(&pool, &reader_role)
            .await
            .unwrap();
        let reader_mapping = RoleAccessMapping {
            role: reader_role,
            bounded_context: bc.clone(),
            level: AccessLevel::Read,
            can_read_sensitive: false,
            scope: None,
            capabilities: Default::default(),
            delegable: Default::default(),
            status: RoleStatus::Active,
            created_at: test_now(),
            revoked_at: None,
        };
        skilj_core::db::insert_role_access_mapping(&pool, &reader_mapping)
            .await
            .unwrap();
        let reader_jwt = sign_jwt(&reader_subject);

        let response = graphql_request(
            &router,
            Some(&reader_jwt),
            query,
            json!({ "bc": bc_name, "name": "AccountBalance" }),
        )
        .await;
        assert!(
            response.get("errors").is_none(),
            "unexpected errors: {response:?}"
        );
        assert_eq!(
            response["data"]["projectionSchema"]["name"],
            "AccountBalance"
        );

        // No grant at all - still rejected.
        let stranger_subject = unique_name("stranger");
        let stranger_role = Role {
            identity_subject_key: None,
            id: generate_token_id(),
            external_subject: stranger_subject.clone(),
            name: "Stranger".to_string(),
            superadmin: false,
            status: RoleStatus::Active,
            created_at: test_now(),
            revoked_at: None,
        };
        skilj_core::db::insert_role(&pool, &stranger_role)
            .await
            .unwrap();
        let stranger_jwt = sign_jwt(&stranger_subject);

        let response = graphql_request(
            &router,
            Some(&stranger_jwt),
            query,
            json!({ "bc": bc_name, "name": "AccountBalance" }),
        )
        .await;
        assert_eq!(
            response["errors"][0]["extensions"]["code"],
            "grant_not_active"
        );

        // An unknown projection name.
        let response = graphql_request(
            &router,
            Some(&admin_jwt),
            query,
            json!({ "bc": bc_name, "name": "NoSuchProjection" }),
        )
        .await;
        assert_eq!(
            response["errors"][0]["extensions"]["code"],
            "Projection_not_found"
        );

        skilj.shutdown(std::time::Duration::from_secs(10)).await;
        pool.close().await;
    });
}

/// issue #17's own gap and fix, end to end over real HTTP: a
/// `REQUIRES_CAPABILITY`-declaring projection rejects a Role not carrying the
/// required name on *both* `projection` and `projectionSchema`. Before
/// the fix, `projectionSchema` skipped this check entirely while
/// `projection` enforced it - a wrong-team caller could still learn the
/// projection's declared shape (name/schema/schemaVersion) even though
/// its actual data was correctly refused, contradicting
/// `CapabilityGatedWhenDeclared`'s "invisible, not merely unreadable" promise
/// for one field on the same surface.
#[test]
fn capability_gated_projection_gates_both_projection_and_projection_schema_end_to_end() {
    runtime().block_on(async {
        if test_database_url().await.is_none() {
            return;
        }
        let database_url = test_database_url().await.unwrap();
        let jwks_url = serve_jwks().await;
        let pool = skilj_core::db::connect(&database_url).await.unwrap();

        let admin_subject = unique_name("admin");
        let admin_role = Role {
            identity_subject_key: None,
            id: generate_token_id(),
            external_subject: admin_subject.clone(),
            name: "Admin".to_string(),
            superadmin: false,
            status: RoleStatus::Active,
            created_at: test_now(),
            revoked_at: None,
        };
        skilj_core::db::insert_role(&pool, &admin_role)
            .await
            .unwrap();

        let bc_name = unique_name("banking");
        let bc = BoundedContext {
            name: bc_name.clone(),
            status: BoundedContextStatus::Active,
            created_at: test_now(),
            created_by: ContextCreator::SystemCreator,
            template: None,
        };
        skilj_core::db::insert_bounded_context(&pool, &bc)
            .await
            .unwrap();

        let admin_mapping = RoleAccessMapping {
            role: admin_role.clone(),
            bounded_context: bc.clone(),
            level: AccessLevel::Admin,
            can_read_sensitive: false,
            scope: None,
            capabilities: Default::default(),
            delegable: Default::default(),
            status: RoleStatus::Active,
            created_at: test_now(),
            revoked_at: None,
        };
        skilj_core::db::insert_role_access_mapping(&pool, &admin_mapping)
            .await
            .unwrap();

        let (skilj, report) = Skilj::builder(database_url.clone())
            .identity_provider(IdpConfig::new(
                jwks_url.parse().unwrap(),
                TEST_ISSUER,
                TEST_AUDIENCE,
                SigningAlgorithm::Rs256,
            ))
            .bounded_context(bc_name.clone())
            .event_type::<MoneyDeposited>()
            .command_type::<WithdrawMoney>()
            .projection::<StaffOnlyBalance>()
            .reconciliation_role(admin_subject)
            .build()
            .await
            .unwrap();
        assert_eq!(report.skipped_no_access, Vec::<String>::new());

        let admin_jwt = sign_jwt(&admin_role.external_subject);
        let router = skilj.graphql_router().await.unwrap();

        // Produce real state so an authorized read below proves it sees
        // actual data, not just an untouched default.
        let response = graphql_request(
            &router,
            Some(&admin_jwt),
            SUBMIT_COMMAND_MUTATION,
            json!({ "bc": bc_name, "payload": r#"{"amount":30}"# }),
        )
        .await;
        assert!(
            response.get("errors").is_none(),
            "unexpected errors: {response:?}"
        );

        let type_name =
            skilj_graphql::projection_types::graphql_type_name(&bc_name, "StaffOnlyBalance");
        let data_query = format!(
            "query($bc: String!, $name: String!) {{ \
                projection(boundedContext: $bc, name: $name) {{ \
                    ... on {type_name} {{ total }} \
                }} \
            }}"
        );
        let schema_query = "query($bc: String!, $name: String!) { \
            projectionSchema(boundedContext: $bc, name: $name) { name schema } \
        }";

        // A "support" Role, plain read-level: on the team - both fields
        // succeed.
        let support_subject = unique_name("support");
        let support_role = Role {
            identity_subject_key: None,
            id: generate_token_id(),
            external_subject: support_subject.clone(),
            name: "support".to_string(),
            superadmin: false,
            status: RoleStatus::Active,
            created_at: test_now(),
            revoked_at: None,
        };
        skilj_core::db::insert_role(&pool, &support_role)
            .await
            .unwrap();
        let support_mapping = RoleAccessMapping {
            role: support_role,
            bounded_context: bc.clone(),
            level: AccessLevel::Read,
            can_read_sensitive: false,
            scope: None,
            capabilities: ["support".to_string()].into(),
            delegable: Default::default(),
            status: RoleStatus::Active,
            created_at: test_now(),
            revoked_at: None,
        };
        skilj_core::db::insert_role_access_mapping(&pool, &support_mapping)
            .await
            .unwrap();
        let support_jwt = sign_jwt(&support_subject);

        let response = graphql_request(
            &router,
            Some(&support_jwt),
            &data_query,
            json!({ "bc": bc_name, "name": "StaffOnlyBalance" }),
        )
        .await;
        assert!(
            response.get("errors").is_none(),
            "support role should read the data: {response:?}"
        );
        assert_eq!(response["data"]["projection"]["total"], 30);

        let response = graphql_request(
            &router,
            Some(&support_jwt),
            schema_query,
            json!({ "bc": bc_name, "name": "StaffOnlyBalance" }),
        )
        .await;
        assert!(
            response.get("errors").is_none(),
            "support role should read the schema: {response:?}"
        );
        assert_eq!(
            response["data"]["projectionSchema"]["name"],
            "StaffOnlyBalance"
        );

        // A read-level grant without the capability: refused on both
        // fields, as a projection that does not exist is - `projectionSchema` is the fix this test exists to pin
        // down, `projection` is the pre-existing behaviour it must not
        // regress.
        let reader_subject = unique_name("reader");
        let reader_role = Role {
            identity_subject_key: None,
            id: generate_token_id(),
            external_subject: reader_subject.clone(),
            name: "Reader".to_string(),
            superadmin: false,
            status: RoleStatus::Active,
            created_at: test_now(),
            revoked_at: None,
        };
        skilj_core::db::insert_role(&pool, &reader_role)
            .await
            .unwrap();
        let reader_role_id = reader_role.id.clone();
        let reader_mapping = RoleAccessMapping {
            role: reader_role,
            bounded_context: bc.clone(),
            level: AccessLevel::Read,
            can_read_sensitive: false,
            scope: None,
            capabilities: Default::default(),
            delegable: Default::default(),
            status: RoleStatus::Active,
            created_at: test_now(),
            revoked_at: None,
        };
        skilj_core::db::insert_role_access_mapping(&pool, &reader_mapping)
            .await
            .unwrap();
        let reader_jwt = sign_jwt(&reader_subject);

        // The type is not in this caller's schema at all, so the query
        // fails validation - with exactly the message a query naming a
        // type that does not exist gets.
        let response = graphql_request(
            &router,
            Some(&reader_jwt),
            &data_query,
            json!({ "bc": bc_name, "name": "StaffOnlyBalance" }),
        )
        .await;
        let nothing_there = data_query.replace(&type_name, "Nothing_there");
        let missing = graphql_request(
            &router,
            Some(&reader_jwt),
            &nothing_there,
            json!({ "bc": bc_name, "name": "StaffOnlyBalance" }),
        )
        .await;
        // With the only projection gated, the reader's schema has no
        // `projection` field at all; either way the answer is the one a
        // query for something that does not exist gets.
        assert_eq!(
            response["errors"][0]["message"], missing["errors"][0]["message"],
            "a gated type must look exactly like one that does not exist"
        );

        // `projectionSchema` is the fix this test exists to pin down.
        let response = graphql_request(
            &router,
            Some(&reader_jwt),
            schema_query,
            json!({ "bc": bc_name, "name": "StaffOnlyBalance" }),
        )
        .await;
        assert_eq!(
            response["errors"][0]["extensions"]["code"],
            "Projection_not_found"
        );

        // Granting the capability takes effect on the next request, with
        // no rebuild: the reader's schema now carries the type.
        assert!(skilj_core::db::add_mapping_capability(
            &pool,
            &reader_role_id,
            &bc_name,
            "support"
        )
        .await
        .unwrap());
        let response = graphql_request(
            &router,
            Some(&reader_jwt),
            &data_query,
            json!({ "bc": bc_name, "name": "StaffOnlyBalance" }),
        )
        .await;
        assert!(
            response.get("errors").is_none(),
            "after the grant: {response:?}"
        );
        assert_eq!(response["data"]["projection"]["total"], 30);

        skilj.shutdown(std::time::Duration::from_secs(10)).await;
        pool.close().await;
    });
}

/// [§9](../../docs/architecture.md#next-steps)'s own "keyed / multi-row Projections" pass, end-to-end: three real
/// `ItemPurchased` events (two for `"alice"`, one for `"bob"`), each
/// customer's own row queried independently, a never-touched key
/// answering with the default (empty) state rather than an error, and
/// the implicit `""` instance (`key` omitted entirely) - untouched by
/// any of these customer-keyed events - answering the same way.
#[test]
fn keyed_projection_end_to_end() {
    runtime().block_on(async {
        if test_database_url().await.is_none() {
            return;
        }
        let database_url = test_database_url().await.unwrap();
        let jwks_url = serve_jwks().await;
        let pool = skilj_core::db::connect(&database_url).await.unwrap();

        let admin_subject = unique_name("admin");
        let admin_role = Role {
            identity_subject_key: None,
            id: generate_token_id(),
            external_subject: admin_subject.clone(),
            name: "Admin".to_string(),
            superadmin: false,
            status: RoleStatus::Active,
            created_at: test_now(),
            revoked_at: None,
        };
        skilj_core::db::insert_role(&pool, &admin_role)
            .await
            .unwrap();

        let bc_name = unique_name("shop");
        let bc = BoundedContext {
            name: bc_name.clone(),
            status: BoundedContextStatus::Active,
            created_at: test_now(),
            created_by: ContextCreator::SystemCreator,
            template: None,
        };
        skilj_core::db::insert_bounded_context(&pool, &bc)
            .await
            .unwrap();

        let admin_mapping = RoleAccessMapping {
            role: admin_role.clone(),
            bounded_context: bc.clone(),
            level: AccessLevel::Admin,
            can_read_sensitive: false,
            scope: None,
            capabilities: Default::default(),
            delegable: Default::default(),
            status: RoleStatus::Active,
            created_at: test_now(),
            revoked_at: None,
        };
        skilj_core::db::insert_role_access_mapping(&pool, &admin_mapping)
            .await
            .unwrap();

        let (skilj, report) = Skilj::builder(database_url.clone())
            .identity_provider(IdpConfig::new(
                jwks_url.parse().unwrap(),
                TEST_ISSUER,
                TEST_AUDIENCE,
                SigningAlgorithm::Rs256,
            ))
            .bounded_context(bc_name.clone())
            .event_type::<ItemPurchased>()
            .projection::<CustomerPurchaseHistory>()
            .reconciliation_role(admin_subject)
            .build()
            .await
            .unwrap();
        assert_eq!(report.skipped_no_access, Vec::<String>::new());

        // A real direct-creation token, minted the same way the admin
        // console already would - constructed directly here since
        // minting one isn't itself under test.
        let event_type = skilj_core::db::get_event_type(&pool, &bc_name, "ItemPurchased")
            .await
            .unwrap()
            .unwrap();
        let token = skilj_core::access_control::create_direct_creation_token(
            &admin_mapping,
            &event_type,
            generate_token_id(),
            generate_token_secret(),
            None,
            test_now(),
        )
        .unwrap();
        skilj_core::db::insert_direct_creation_token(&pool, &token)
            .await
            .unwrap();
        let credential = format!("{}.{}", token.id, token.secret);

        let rest_router = skilj.rest_router();
        for (customer, item) in [("alice", "book"), ("bob", "pen"), ("alice", "pen")] {
            let request = Request::builder()
                .method("POST")
                .uri("/v1/events/direct")
                .header("authorization", format!("Bearer {credential}"))
                .header("content-type", "application/json")
                .body(Body::from(
                    json!({ "payload": { "customer_id": customer, "item": item } }).to_string(),
                ))
                .unwrap();
            let response = rest_router.clone().oneshot(request).await.unwrap();
            assert_eq!(response.status(), StatusCode::CREATED);
        }

        let graphql_router = skilj.graphql_router().await.unwrap();
        let admin_jwt = sign_jwt(&admin_role.external_subject);
        let type_name =
            skilj_graphql::projection_types::graphql_type_name(&bc_name, "CustomerPurchaseHistory");
        let query = format!(
            "query($bc: String!, $key: String) {{ \
                projection(boundedContext: $bc, name: \"CustomerPurchaseHistory\", key: $key) {{ \
                    ... on {type_name} {{ items }} \
                }} \
            }}"
        );

        let response = graphql_request(
            &graphql_router,
            Some(&admin_jwt),
            &query,
            json!({ "bc": bc_name, "key": "alice" }),
        )
        .await;
        assert!(
            response.get("errors").is_none(),
            "unexpected errors: {response:?}"
        );
        let items: Vec<&str> = response["data"]["projection"]["items"]
            .as_array()
            .unwrap()
            .iter()
            .map(|v| v.as_str().unwrap())
            .collect();
        assert_eq!(items, vec!["book", "pen"]);

        let response = graphql_request(
            &graphql_router,
            Some(&admin_jwt),
            &query,
            json!({ "bc": bc_name, "key": "bob" }),
        )
        .await;
        assert!(
            response.get("errors").is_none(),
            "unexpected errors: {response:?}"
        );
        let items: Vec<&str> = response["data"]["projection"]["items"]
            .as_array()
            .unwrap()
            .iter()
            .map(|v| v.as_str().unwrap())
            .collect();
        assert_eq!(items, vec!["pen"]);

        // A key nothing has touched yet - the default (empty) state, not
        // an error.
        let response = graphql_request(
            &graphql_router,
            Some(&admin_jwt),
            &query,
            json!({ "bc": bc_name, "key": "carol" }),
        )
        .await;
        assert!(
            response.get("errors").is_none(),
            "unexpected errors: {response:?}"
        );
        assert!(response["data"]["projection"]["items"]
            .as_array()
            .unwrap()
            .is_empty());

        // key omitted entirely - the implicit "" instance, which none of
        // these customer-keyed events ever touched either.
        let response = graphql_request(
            &graphql_router,
            Some(&admin_jwt),
            &query,
            json!({ "bc": bc_name, "key": null }),
        )
        .await;
        assert!(
            response.get("errors").is_none(),
            "unexpected errors: {response:?}"
        );
        assert!(response["data"]["projection"]["items"]
            .as_array()
            .unwrap()
            .is_empty());

        skilj.shutdown(std::time::Duration::from_secs(10)).await;
        pool.close().await;
    });
}

const FORGET_SUBJECT_MUTATION: &str = "\
    mutation($bc: String!, $subjectKey: String!, $subjectValue: String!) { \
        forgetSubject(boundedContext: $bc, subjectKey: $subjectKey, subjectValue: $subjectValue) { \
            status \
        } \
    }";

/// [§9](../../docs/architecture.md#next-steps)'s own "read_projection's own decrypt-on-read" pass, end-to-end:
/// `CustomerProfile` is keyed by `customer_id` and folds `AccountOpened`'s
/// own sensitive `email` field straight into its own state, verbatim -
/// with no `Projection.sensitive_fields` declared anywhere. Neither
/// grant sees ciphertext; `can_read_sensitive` and the matching
/// `external_subject` both see plaintext; `forgetSubject` destroying the
/// key makes even the previously-granted caller see ciphertext again -
/// the crypto-shredding guarantee verified through a projection this
/// time, not just raw events (`skilj/tests/decrypt_on_read.rs` already
/// covers that for events). Nor does a rebuild bring the value back, with or
/// without a new key for the subject (docs/architecture.md §235, issue #133).
#[test]
fn keyed_projection_decrypt_on_read_end_to_end() {
    runtime().block_on(async {
        if test_database_url().await.is_none() {
            return;
        }
        let database_url = test_database_url().await.unwrap();
        let jwks_url = serve_jwks().await;
        let pool = skilj_core::db::connect(&database_url).await.unwrap();

        let admin_subject = unique_name("admin");
        let admin_role = Role {
            identity_subject_key: None,
            id: generate_token_id(),
            external_subject: admin_subject.clone(),
            name: "Admin".to_string(),
            superadmin: false,
            status: RoleStatus::Active,
            created_at: test_now(),
            revoked_at: None,
        };
        skilj_core::db::insert_role(&pool, &admin_role)
            .await
            .unwrap();

        let bc_name = unique_name("accounts");
        let bc = BoundedContext {
            name: bc_name.clone(),
            status: BoundedContextStatus::Active,
            created_at: test_now(),
            created_by: ContextCreator::SystemCreator,
            template: None,
        };
        skilj_core::db::insert_bounded_context(&pool, &bc)
            .await
            .unwrap();

        let admin_mapping = RoleAccessMapping {
            role: admin_role.clone(),
            bounded_context: bc.clone(),
            level: AccessLevel::Admin,
            can_read_sensitive: false,
            scope: None,
            capabilities: Default::default(),
            delegable: Default::default(),
            status: RoleStatus::Active,
            created_at: test_now(),
            revoked_at: None,
        };
        skilj_core::db::insert_role_access_mapping(&pool, &admin_mapping)
            .await
            .unwrap();

        // can_read_sensitive = true - grant (a).
        let sensitive_subject = unique_name("sensitive-reader");
        let sensitive_role = Role {
            identity_subject_key: None,
            id: generate_token_id(),
            external_subject: sensitive_subject.clone(),
            name: "SensitiveReader".to_string(),
            superadmin: false,
            status: RoleStatus::Active,
            created_at: test_now(),
            revoked_at: None,
        };
        skilj_core::db::insert_role(&pool, &sensitive_role)
            .await
            .unwrap();
        skilj_core::db::insert_role_access_mapping(
            &pool,
            &RoleAccessMapping {
                role: sensitive_role.clone(),
                bounded_context: bc.clone(),
                level: AccessLevel::Read,
                can_read_sensitive: true,
                scope: None,
                capabilities: Default::default(),
                delegable: Default::default(),
                status: RoleStatus::Active,
                created_at: test_now(),
                revoked_at: None,
            },
        )
        .await
        .unwrap();

        // external_subject matching the customer id used below - grant
        // (b), with no can_read_sensitive at all.
        let self_role = Role {
            identity_subject_key: None,
            id: generate_token_id(),
            external_subject: "cust-1".to_string(),
            name: "Self".to_string(),
            superadmin: false,
            status: RoleStatus::Active,
            created_at: test_now(),
            revoked_at: None,
        };
        skilj_core::db::insert_role(&pool, &self_role)
            .await
            .unwrap();
        skilj_core::db::insert_role_access_mapping(
            &pool,
            &RoleAccessMapping {
                role: self_role.clone(),
                bounded_context: bc.clone(),
                level: AccessLevel::Read,
                can_read_sensitive: false,
                scope: None,
                capabilities: Default::default(),
                delegable: Default::default(),
                status: RoleStatus::Active,
                created_at: test_now(),
                revoked_at: None,
            },
        )
        .await
        .unwrap();

        let (skilj, report) = Skilj::builder(database_url.clone())
            .identity_provider(IdpConfig::new(
                jwks_url.parse().unwrap(),
                TEST_ISSUER,
                TEST_AUDIENCE,
                SigningAlgorithm::Rs256,
            ))
            .bounded_context(bc_name.clone())
            .event_type::<AccountOpened>()
            .projection::<CustomerProfile>()
            .reconciliation_role(admin_subject)
            .key_provider(skilj_core::encryption::InMemoryKeyProvider::from_bytes(
                [7u8; 32],
            ))
            .build()
            .await
            .unwrap();
        assert_eq!(report.skipped_no_access, Vec::<String>::new());

        // A real direct-creation token, minted the same way the admin
        // console already would.
        let event_type = skilj_core::db::get_event_type(&pool, &bc_name, "AccountOpened")
            .await
            .unwrap()
            .unwrap();
        let token = skilj_core::access_control::create_direct_creation_token(
            &admin_mapping,
            &event_type,
            generate_token_id(),
            generate_token_secret(),
            None,
            test_now(),
        )
        .unwrap();
        skilj_core::db::insert_direct_creation_token(&pool, &token)
            .await
            .unwrap();
        let credential = format!("{}.{}", token.id, token.secret);

        let rest_router = skilj.rest_router();
        let request = Request::builder()
            .method("POST")
            .uri("/v1/events/direct")
            .header("authorization", format!("Bearer {credential}"))
            .header("content-type", "application/json")
            .body(Body::from(
                json!({ "payload": { "customer_id": "cust-1", "email": "person@example.com" } })
                    .to_string(),
            ))
            .unwrap();
        let response = rest_router.oneshot(request).await.unwrap();
        assert_eq!(response.status(), StatusCode::CREATED);

        let graphql_router = skilj.graphql_router().await.unwrap();
        let type_name =
            skilj_graphql::projection_types::graphql_type_name(&bc_name, "CustomerProfile");
        let query = format!(
            "query($bc: String!, $key: String) {{ \
                projection(boundedContext: $bc, name: \"CustomerProfile\", key: $key) {{ \
                    ... on {type_name} {{ email }} \
                }} \
            }}"
        );

        // Neither grant - ciphertext.
        let admin_jwt = sign_jwt(&admin_role.external_subject);
        let response = graphql_request(
            &graphql_router,
            Some(&admin_jwt),
            &query,
            json!({ "bc": bc_name, "key": "cust-1" }),
        )
        .await;
        assert!(
            response.get("errors").is_none(),
            "unexpected errors: {response:?}"
        );
        let ciphertext = response["data"]["projection"]["email"]
            .as_str()
            .unwrap()
            .to_string();
        assert_ne!(ciphertext, "person@example.com");

        // Grant (a): can_read_sensitive.
        let sensitive_jwt = sign_jwt(&sensitive_role.external_subject);
        let response = graphql_request(
            &graphql_router,
            Some(&sensitive_jwt),
            &query,
            json!({ "bc": bc_name, "key": "cust-1" }),
        )
        .await;
        assert!(
            response.get("errors").is_none(),
            "unexpected errors: {response:?}"
        );
        assert_eq!(
            response["data"]["projection"]["email"],
            "person@example.com"
        );

        // Grant (b): the caller's own external_subject matches the
        // instance's own key.
        let self_jwt = sign_jwt(&self_role.external_subject);
        let response = graphql_request(
            &graphql_router,
            Some(&self_jwt),
            &query,
            json!({ "bc": bc_name, "key": "cust-1" }),
        )
        .await;
        assert!(
            response.get("errors").is_none(),
            "unexpected errors: {response:?}"
        );
        assert_eq!(
            response["data"]["projection"]["email"],
            "person@example.com"
        );

        // forgetSubject destroys the key for real - even the previously
        // can_read_sensitive-granted caller now sees ciphertext again.
        let response = graphql_request(
            &graphql_router,
            Some(&admin_jwt),
            FORGET_SUBJECT_MUTATION,
            json!({ "bc": bc_name, "subjectKey": "customer", "subjectValue": "cust-1" }),
        )
        .await;
        assert_eq!(response["data"]["forgetSubject"]["status"], "DESTROYED");

        let response = graphql_request(
            &graphql_router,
            Some(&sensitive_jwt),
            &query,
            json!({ "bc": bc_name, "key": "cust-1" }),
        )
        .await;
        assert!(
            response.get("errors").is_none(),
            "unexpected errors: {response:?}"
        );
        assert_eq!(response["data"]["projection"]["email"], ciphertext);

        // A rebuild folds what's stored, so the forgotten value can't come
        // back through it.
        rebuild_customer_profile(&graphql_router, &admin_jwt, &pool, &bc_name, &["first"]).await;
        let response = graphql_request(
            &graphql_router,
            Some(&sensitive_jwt),
            &query,
            json!({ "bc": bc_name, "key": "cust-1" }),
        )
        .await;
        assert_eq!(response["data"]["projection"]["email"], ciphertext);

        // Nor through a new key for the same subject: an event after the
        // erasure is new data, readable, and the one before it stays shredded,
        // also after another rebuild.
        let request = Request::builder()
            .method("POST")
            .uri("/v1/events/direct")
            .header("authorization", format!("Bearer {credential}"))
            .header("content-type", "application/json")
            .body(Body::from(
                json!({ "payload": { "customer_id": "cust-1", "email": "new@example.com" } })
                    .to_string(),
            ))
            .unwrap();
        let response = skilj.rest_router().oneshot(request).await.unwrap();
        assert_eq!(response.status(), StatusCode::CREATED);
        rebuild_customer_profile(
            &graphql_router,
            &admin_jwt,
            &pool,
            &bc_name,
            &["first", "second"],
        )
        .await;
        let response = graphql_request(
            &graphql_router,
            Some(&sensitive_jwt),
            &query,
            json!({ "bc": bc_name, "key": "cust-1" }),
        )
        .await;
        assert_eq!(response["data"]["projection"]["email"], "new@example.com");

        // docs/architecture.md §237: the response says what it reflects, and
        // an as-of read gets the events as they stood then. A rebuilt row has
        // its own position, like any.
        let positions: Vec<i64> = skilj_core::db::list_events_for_bounded_context(&pool, &bc_name)
            .await
            .unwrap()
            .iter()
            .map(|event| event.sequence)
            .collect();
        let [first, second] = positions[..] else {
            panic!("two events: {positions:?}");
        };
        let as_of_query = format!(
            "query($bc: String!, $key: String) {{ \
                projection(boundedContext: $bc, name: \"CustomerProfile\", key: $key) {{ \
                    ... on {type_name} {{ asOfSequence }} \
                }} \
            }}"
        );
        let response = graphql_request(
            &graphql_router,
            Some(&sensitive_jwt),
            &as_of_query,
            json!({ "bc": bc_name, "key": "cust-1" }),
        )
        .await;
        assert_eq!(response["data"]["projection"]["asOfSequence"], second);
        let response = graphql_request(
            &graphql_router,
            Some(&sensitive_jwt),
            &as_of_query,
            json!({ "bc": bc_name, "key": "nobody" }),
        )
        .await;
        assert!(
            response["data"]["projection"]["asOfSequence"].is_null(),
            "{response:?}"
        );
        // `queryEvents` is Admin-level.
        let auditor = Role {
            identity_subject_key: None,
            id: generate_token_id(),
            external_subject: unique_name("auditor"),
            name: "Auditor".to_string(),
            superadmin: false,
            status: RoleStatus::Active,
            created_at: test_now(),
            revoked_at: None,
        };
        skilj_core::db::insert_role(&pool, &auditor).await.unwrap();
        skilj_core::db::insert_role_access_mapping(
            &pool,
            &RoleAccessMapping {
                role: auditor.clone(),
                bounded_context: bc.clone(),
                level: AccessLevel::Admin,
                can_read_sensitive: true,
                scope: None,
                capabilities: Default::default(),
                delegable: Default::default(),
                status: RoleStatus::Active,
                created_at: test_now(),
                revoked_at: None,
            },
        )
        .await
        .unwrap();
        let response = graphql_request(
            &graphql_router,
            Some(&sign_jwt(&auditor.external_subject)),
            "query($bc: String!) { \
                queryEvents(boundedContext: $bc, eventTypes: [\"AccountOpened\"]) { payload } \
            }",
            json!({ "bc": bc_name }),
        )
        .await;
        let events = response["data"]["queryEvents"]
            .as_array()
            .unwrap_or_else(|| panic!("{response:?}"));
        assert_eq!(events.len(), 2, "{response:?}");
        let payload = |index: usize| -> serde_json::Value {
            serde_json::from_str(events[index]["payload"].as_str().unwrap()).unwrap()
        };
        assert_eq!(payload(0)["email"], ciphertext.as_str());
        assert_eq!(payload(1)["email"], "new@example.com");

        let response = graphql_request(
            &graphql_router,
            Some(&sign_jwt(&auditor.external_subject)),
            "query($bc: String!, $upTo: Int) { \
                queryEvents(boundedContext: $bc, eventTypes: [\"AccountOpened\"], \
                    upToSequence: $upTo) { sequence } \
            }",
            json!({ "bc": bc_name, "upTo": first }),
        )
        .await;
        assert_eq!(
            response["data"]["queryEvents"],
            json!([{ "sequence": first }]),
            "{response:?}"
        );

        skilj.shutdown(std::time::Duration::from_secs(10)).await;
        pool.close().await;
    });
}

/// Rebuilds `CustomerProfile` from history and waits for the promotion. A
/// rebuild needs a changed schema to stage it, so this adds the
/// optional fields `markers`, each rebuild's list holding the ones before it so
/// the change stays backwards compatible.
async fn rebuild_customer_profile(
    router: &axum::Router,
    admin_jwt: &str,
    pool: &skilj_core::db::Pool,
    bounded_context: &str,
    markers: &[&str],
) {
    let mut properties = json!({ "email": { "type": "string" } });
    for marker in markers {
        properties[*marker] = json!({ "type": "string" });
    }
    let schema = json!({
        "$schema": "https://json-schema.org/draft/2020-12/schema",
        "title": "CustomerProfileState",
        "type": "object",
        "properties": properties,
        "required": ["email"],
    })
    .to_string();
    let response = graphql_request(
        router,
        Some(admin_jwt),
        "mutation($bc: String!, $schema: String!) { \
            registerProjection(boundedContext: $bc, name: \"CustomerProfile\", schema: $schema, \
                sync: true, consumedEventTypes: [\"AccountOpened\"]) { \
                rebuild { status } \
            } \
        }",
        json!({ "bc": bounded_context, "schema": schema }),
    )
    .await;
    assert_eq!(
        response["data"]["registerProjection"]["rebuild"]["status"], "PENDING",
        "{response:?}"
    );
    let response = graphql_request(
        router,
        Some(admin_jwt),
        "mutation($bc: String!, $name: String!) { \
            rebuildProjection(boundedContext: $bc, name: $name) { status } \
        }",
        json!({ "bc": bounded_context, "name": "CustomerProfile" }),
    )
    .await;
    assert_eq!(
        response["data"]["rebuildProjection"]["status"], "BUILDING",
        "{response:?}"
    );
    for _ in 0..200 {
        let projection = skilj_core::db::get_projection(pool, bounded_context, "CustomerProfile")
            .await
            .unwrap()
            .unwrap();
        if markers
            .iter()
            .all(|marker| projection.schema.contains(marker))
        {
            return;
        }
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
    }
    panic!("the rebuild was never promoted");
}

/// Two projections whose generated GraphQL type names collide - bounded
/// context `{p}_x` with projection `Y`, and bounded context `{p}` with
/// projection `x_Y`, both `{p}_x_Y`. `async_graphql` keeps only one type
/// per name, so before this was checked the other projection's queries
/// silently rendered through the wrong type. Now exactly one is served;
/// the other is refused with `projection_not_in_schema`, and the
/// schema's `{p}_x_Y` type has one projection's fields, unmixed.
#[test]
fn colliding_projection_type_names_serve_one_and_refuse_the_other() {
    runtime().block_on(async {
        let Some(database_url) = test_database_url().await else {
            return;
        };
        let jwks_url = serve_jwks().await;
        let pool = skilj_core::db::connect(&database_url).await.unwrap();
        let admin_subject = unique_name("admin");
        let role = Role {
            identity_subject_key: None,
            id: generate_token_id(),
            external_subject: admin_subject.clone(),
            name: "Admin".to_string(),
            superadmin: false,
            status: RoleStatus::Active,
            created_at: test_now(),
            revoked_at: None,
        };
        skilj_core::db::insert_role(&pool, &role).await.unwrap();

        let prefix = unique_name("pq");
        let pairs = [
            (format!("{prefix}_x"), "Y", "total", "integer"),
            (prefix.clone(), "x_Y", "label", "string"),
        ];
        for (bc_name, projection, field, json_type) in &pairs {
            let bc = BoundedContext {
                name: bc_name.clone(),
                status: BoundedContextStatus::Active,
                created_at: test_now(),
                created_by: ContextCreator::SystemCreator,
                template: None,
            };
            skilj_core::db::insert_bounded_context(&pool, &bc)
                .await
                .unwrap();
            skilj_core::db::insert_role_access_mapping(
                &pool,
                &RoleAccessMapping {
                    role: role.clone(),
                    bounded_context: bc.clone(),
                    level: AccessLevel::Admin,
                    can_read_sensitive: false,
                    scope: None,
                    capabilities: Default::default(),
                    delegable: Default::default(),
                    status: RoleStatus::Active,
                    created_at: test_now(),
                    revoked_at: None,
                },
            )
            .await
            .unwrap();
            skilj_core::db::upsert_projection(
                &pool,
                &skilj_core::projections::Projection {
                    bounded_context: bc,
                    name: projection.to_string(),
                    schema: json!({ "properties": { *field: { "type": json_type } } })
                        .to_string(),
                    schema_version: 1,
                    consumed_event_types: Vec::new(),
                    sync: false,
                    caught_up_to: None,
                    owner_tag_key: None,
                    requires_capability: None,
                },
            )
            .await
            .unwrap();
        }
        let type_name = format!("{prefix}_x_Y");
        for (bc_name, projection, ..) in &pairs {
            assert_eq!(
                skilj_graphql::projection_types::graphql_type_name(bc_name, projection),
                type_name
            );
        }

        let (skilj, _) = Skilj::builder(database_url)
            .pool_options(skilj_core::db::PgPoolOptions::new().max_connections(4))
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
        let jwt = sign_jwt(&admin_subject);

        let mut served = Vec::new();
        for (bc_name, projection, field, _) in &pairs {
            let response = graphql_request(
                &router,
                Some(&jwt),
                "query($bc: String!, $name: String!) { projection(boundedContext: $bc, name: $name) { __typename } }",
                json!({ "bc": bc_name, "name": projection }),
            )
            .await;
            match response.get("errors") {
                None => {
                    assert_eq!(response["data"]["projection"]["__typename"], json!(type_name));
                    served.push(*field);
                }
                Some(errors) => assert_eq!(
                    errors[0]["extensions"]["code"], "projection_not_in_schema",
                    "{response:?}"
                ),
            }
        }
        assert_eq!(served.len(), 1, "exactly one of the two is served");

        let response = graphql_request(
            &router,
            Some(&jwt),
            "query($t: String!) { __type(name: $t) { fields { name } } }",
            json!({ "t": type_name }),
        )
        .await;
        assert_eq!(
            response["data"]["__type"]["fields"],
            json!([{ "name": served[0] }, { "name": "asOfSequence" }]),
            "the type is the served projection's own: {response:?}"
        );

        skilj.shutdown(std::time::Duration::from_secs(10)).await;
        pool.close().await;
    });
}

/// docs/architecture.md §138: the schema names a type after every
/// bounded context with a projection, and introspection needed no
/// credential - so anyone could list the bounded contexts (tenants)
/// `boundedContexts` keeps to superadmins, with their projections'
/// shapes. Now a caller is served only the types of bounded contexts it
/// has access to: none and no introspection at all without a credential,
/// its own with one, every one as superadmin - and a new grant shows up
/// on the next request.
#[test]
fn each_caller_sees_only_its_own_bounded_contexts_in_the_schema() {
    runtime().block_on(async {
        let Some(database_url) = test_database_url().await else {
            return;
        };
        let jwks_url = serve_jwks().await;
        let pool = skilj_core::db::connect(&database_url).await.unwrap();

        let role = |prefix: &str, superadmin: bool| Role {
            identity_subject_key: None,
            id: generate_token_id(),
            external_subject: unique_name(prefix),
            name: prefix.to_string(),
            superadmin,
            status: RoleStatus::Active,
            created_at: test_now(),
            revoked_at: None,
        };
        let reconciler = role("reconciler", false);
        let reader = role("reader", false);
        let superadmin = role("superadmin", true);
        for role in [&reconciler, &reader, &superadmin] {
            skilj_core::db::insert_role(&pool, role).await.unwrap();
        }
        let context = |name: &str| BoundedContext {
            name: name.to_string(),
            status: BoundedContextStatus::Active,
            created_at: test_now(),
            created_by: ContextCreator::SystemCreator,
            template: None,
        };
        let mapping = |role: &Role, bc: &BoundedContext, level: AccessLevel| RoleAccessMapping {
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
        let ours = context(&unique_name("ours"));
        let theirs = context(&unique_name("theirs"));
        for bc in [&ours, &theirs] {
            skilj_core::db::insert_bounded_context(&pool, bc)
                .await
                .unwrap();
            skilj_core::db::insert_role_access_mapping(
                &pool,
                &mapping(&reconciler, bc, AccessLevel::Admin),
            )
            .await
            .unwrap();
        }
        skilj_core::db::insert_role_access_mapping(
            &pool,
            &mapping(&reader, &ours, AccessLevel::Read),
        )
        .await
        .unwrap();

        let (skilj, _) = Skilj::builder(database_url.clone())
            .identity_provider(IdpConfig::new(
                jwks_url.parse().unwrap(),
                TEST_ISSUER,
                TEST_AUDIENCE,
                SigningAlgorithm::Rs256,
            ))
            .bounded_context(ours.name.clone())
            .event_type::<MoneyDeposited>()
            .projection::<AccountBalance>()
            .bounded_context(theirs.name.clone())
            .event_type::<MoneyDeposited>()
            .projection::<AccountBalance>()
            .reconciliation_role(reconciler.external_subject.clone())
            .async_projection_poll_interval(std::time::Duration::from_secs(3600))
            .build()
            .await
            .unwrap();
        let router = skilj.graphql_router().await.unwrap();

        let ours_type =
            skilj_graphql::projection_types::graphql_type_name(&ours.name, "AccountBalance");
        let theirs_type =
            skilj_graphql::projection_types::graphql_type_name(&theirs.name, "AccountBalance");
        let type_names = |response: &serde_json::Value| -> Vec<String> {
            response["data"]["__schema"]["types"]
                .as_array()
                .map(|types| {
                    types
                        .iter()
                        .map(|t| t["name"].as_str().unwrap().to_string())
                        .collect()
                })
                .unwrap_or_default()
        };
        const INTROSPECT: &str = "{ __schema { types { name } } }";

        let anonymous = graphql_request(&router, None, INTROSPECT, json!({})).await;
        // async-graphql answers disabled introspection with `null`.
        assert!(anonymous["data"]["__schema"].is_null(), "{anonymous}");
        assert!(type_names(&anonymous).is_empty(), "{anonymous}");

        let as_reader = graphql_request(
            &router,
            Some(&sign_jwt(&reader.external_subject)),
            INTROSPECT,
            json!({}),
        )
        .await;
        let names = type_names(&as_reader);
        assert!(names.contains(&ours_type), "{as_reader}");
        assert!(!names.contains(&theirs_type), "{as_reader}");
        assert!(
            !names.iter().any(|name| name.contains(&theirs.name)),
            "nothing names the other bounded context: {names:?}"
        );

        let as_superadmin = graphql_request(
            &router,
            Some(&sign_jwt(&superadmin.external_subject)),
            INTROSPECT,
            json!({}),
        )
        .await;
        let names = type_names(&as_superadmin);
        assert!(
            names.contains(&ours_type) && names.contains(&theirs_type),
            "{as_superadmin}"
        );

        // Access is looked up per request, so a grant takes effect at once.
        skilj_core::db::insert_role_access_mapping(
            &pool,
            &mapping(&reader, &theirs, AccessLevel::Read),
        )
        .await
        .unwrap();
        let as_reader = graphql_request(
            &router,
            Some(&sign_jwt(&reader.external_subject)),
            INTROSPECT,
            json!({}),
        )
        .await;
        assert!(type_names(&as_reader).contains(&theirs_type), "{as_reader}");

        skilj.shutdown(std::time::Duration::from_secs(10)).await;
        pool.close().await;
    });
}

/// docs/architecture.md §265: every authenticated non-superadmin used to
/// be served every root field, so introspection offered a reader
/// `capabilityOverview`, `createRole` or `queryEvents`, each of which
/// always failed for it. Now a reader gets the read-tier root fields only,
/// an admin of some bounded context the admin and read ones, a superadmin
/// all of them; types only left-out fields reach are left out too, a
/// field outside the caller's tier fails validation as an unknown one,
/// and granting or revoking an admin mapping changes the schema on the
/// next request.
#[test]
fn each_caller_sees_only_the_root_fields_it_can_use() {
    use skilj_graphql::root_fields::{RootFieldTier, ROOT_FIELD_TIERS};
    use std::collections::BTreeSet;

    runtime().block_on(async {
        let Some(database_url) = test_database_url().await else {
            return;
        };
        let jwks_url = serve_jwks().await;
        let pool = skilj_core::db::connect(&database_url).await.unwrap();

        let role = |prefix: &str, superadmin: bool| Role {
            identity_subject_key: None,
            id: generate_token_id(),
            external_subject: unique_name(prefix),
            name: prefix.to_string(),
            superadmin,
            status: RoleStatus::Active,
            created_at: test_now(),
            revoked_at: None,
        };
        let reader = role("reader", false);
        let admin = role("admin", false);
        let superadmin = role("superadmin", true);
        for role in [&reader, &admin, &superadmin] {
            skilj_core::db::insert_role(&pool, role).await.unwrap();
        }
        let context = |name: &str| BoundedContext {
            name: name.to_string(),
            status: BoundedContextStatus::Active,
            created_at: test_now(),
            created_by: ContextCreator::SystemCreator,
            template: None,
        };
        let mapping = |role: &Role, bc: &BoundedContext, level: AccessLevel| RoleAccessMapping {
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
        let ours = context(&unique_name("ours"));
        let other = context(&unique_name("other"));
        for bc in [&ours, &other] {
            skilj_core::db::insert_bounded_context(&pool, bc)
                .await
                .unwrap();
        }
        skilj_core::db::insert_role_access_mapping(
            &pool,
            &mapping(&reader, &ours, AccessLevel::Read),
        )
        .await
        .unwrap();
        skilj_core::db::insert_role_access_mapping(
            &pool,
            &mapping(&admin, &ours, AccessLevel::Admin),
        )
        .await
        .unwrap();

        let (skilj, _) = Skilj::builder(database_url.clone())
            .identity_provider(IdpConfig::new(
                jwks_url.parse().unwrap(),
                TEST_ISSUER,
                TEST_AUDIENCE,
                SigningAlgorithm::Rs256,
            ))
            .bounded_context(ours.name.clone())
            .event_type::<MoneyDeposited>()
            .projection::<AccountBalance>()
            .reconciliation_role(admin.external_subject.clone())
            .async_projection_poll_interval(std::time::Duration::from_secs(3600))
            .build()
            .await
            .unwrap();
        let router = skilj.graphql_router().await.unwrap();

        const INTROSPECT: &str = "{ __schema { \
            queryType { fields { name } } \
            mutationType { fields { name } } \
            subscriptionType { fields { name } } \
            types { name } } }";
        // The root fields and the type names a caller's schema has.
        let schema_of = |jwt: String| {
            let router = router.clone();
            async move {
                let response = graphql_request(&router, Some(&jwt), INTROSPECT, json!({})).await;
                assert!(response.get("errors").is_none(), "{response}");
                let schema = &response["data"]["__schema"];
                let mut fields = BTreeSet::new();
                for root in ["queryType", "mutationType", "subscriptionType"] {
                    for field in schema[root]["fields"].as_array().unwrap() {
                        fields.insert(field["name"].as_str().unwrap().to_string());
                    }
                }
                let types: BTreeSet<String> = schema["types"]
                    .as_array()
                    .unwrap()
                    .iter()
                    .map(|t| t["name"].as_str().unwrap().to_string())
                    .collect();
                (fields, types)
            }
        };
        let tier = |wanted: &[RootFieldTier]| -> BTreeSet<String> {
            ROOT_FIELD_TIERS
                .iter()
                .filter(|(_, tier)| wanted.contains(tier))
                .map(|(name, _)| name.to_string())
                .collect()
        };
        let read = tier(&[RootFieldTier::Read]);
        let admin_and_read = tier(&[RootFieldTier::Admin, RootFieldTier::Read]);
        let all = tier(&[
            RootFieldTier::Superadmin,
            RootFieldTier::Admin,
            RootFieldTier::Read,
            RootFieldTier::Bootstrap,
        ]);
        assert!(read.contains("submitCommand") && read.contains("projectionUpdates"));
        assert!(!admin_and_read.contains("createSuperadmin"));

        let reader_jwt = sign_jwt(&reader.external_subject);
        let admin_jwt = sign_jwt(&admin.external_subject);

        let (fields, types) = schema_of(reader_jwt.clone()).await;
        assert_eq!(fields, read, "a reader's root fields");
        for left_out in ["CapabilityOverviewEntry", "MasterKey", "CreatedSuperadmin"] {
            assert!(
                !types.contains(left_out),
                "a reader's schema lists {left_out}"
            );
        }
        assert!(
            types.contains("Role"),
            "private-field grants still name Role"
        );

        let (fields, types) = schema_of(admin_jwt.clone()).await;
        assert_eq!(fields, admin_and_read, "an admin's root fields");
        assert!(!types.contains("CapabilityOverviewEntry"));
        assert!(!types.contains("MasterKey"));

        let (fields, types) = schema_of(sign_jwt(&superadmin.external_subject)).await;
        assert_eq!(fields, all, "a superadmin's root fields");
        assert!(types.contains("CapabilityOverviewEntry") && types.contains("MasterKey"));

        // Outside its tier: refused by validation, as an unknown field,
        // before any resolver - no data and no error code.
        let response = graphql_request(
            &router,
            Some(&reader_jwt),
            "{ capabilityOverview { boundedContext } }",
            json!({}),
        )
        .await;
        assert_unknown_field(&response, "capabilityOverview");
        const QUERY_EVENTS: &str = "query($bc: String!) { \
            queryEvents(boundedContext: $bc, eventTypes: [\"MoneyDeposited\"]) { payload } }";
        let response = graphql_request(
            &router,
            Some(&reader_jwt),
            QUERY_EVENTS,
            json!({ "bc": ours.name }),
        )
        .await;
        assert_unknown_field(&response, "queryEvents");
        let response = graphql_request(
            &router,
            Some(&admin_jwt),
            "{ masterKeys { id } }",
            json!({}),
        )
        .await;
        assert_unknown_field(&response, "masterKeys");

        // An admin of one bounded context still can't use another: the
        // resolvers keep their per-bounded-context checks.
        let response = graphql_request(
            &router,
            Some(&admin_jwt),
            QUERY_EVENTS,
            json!({ "bc": other.name }),
        )
        .await;
        assert_eq!(
            response["errors"][0]["extensions"]["code"], "grant_not_active",
            "{response}"
        );
        let response = graphql_request(
            &router,
            Some(&admin_jwt),
            "mutation($bc: String!) { \
                registerEventType(boundedContext: $bc, name: \"Probe\", schema: \"{}\", \
                    tagMappings: [], sensitiveFields: [], privateFields: [], \
                    externalCreationAllowed: false, directCreationAllowed: false, \
                    systemTriggeredAllowed: false, eventReadAllowed: false) { name } }",
            json!({ "bc": other.name }),
        )
        .await;
        assert_eq!(
            response["errors"][0]["extensions"]["code"], "grant_not_active",
            "{response}"
        );

        // The reach is looked up per request: an admin mapping granted
        // shows the admin fields at once, and revoking it hides them.
        skilj_core::db::insert_role_access_mapping(
            &pool,
            &mapping(&reader, &other, AccessLevel::Admin),
        )
        .await
        .unwrap();
        let (fields, _) = schema_of(reader_jwt.clone()).await;
        assert_eq!(fields, admin_and_read, "after an admin mapping is granted");
        assert!(skilj_core::db::revoke_active_role_access_mapping(
            &pool,
            &reader.id,
            &other.name,
            test_now(),
        )
        .await
        .unwrap());
        let (fields, _) = schema_of(reader_jwt.clone()).await;
        assert_eq!(fields, read, "after the admin mapping is revoked");

        // No credential: the schema is the one it always was - every root
        // field, introspection disabled, and a superadmin-only field
        // reaching its resolver, which refuses it.
        let anonymous = graphql_request(&router, None, INTROSPECT, json!({})).await;
        assert!(anonymous["data"]["__schema"].is_null(), "{anonymous}");
        let response =
            graphql_request(&router, None, "{ boundedContexts { name } }", json!({})).await;
        assert_eq!(
            response["errors"][0]["extensions"]["code"], "unauthenticated",
            "{response}"
        );

        skilj.shutdown(std::time::Duration::from_secs(10)).await;
        pool.close().await;
    });
}

/// `grantCapability`/`revokeCapability`/`setDelegableCapabilities`,
/// `capabilityDelegation` and `capabilityOverview` end to end
/// (docs/architecture.md §228): a superadmin delegates `support` to a
/// context admin, who hands it to an agent and takes it back, never to
/// itself; a grant takes effect on the agent's next request, and what a
/// caller may not do is refused with the answer the rule gives.
#[test]
fn capability_mutations_and_reads_end_to_end() {
    runtime().block_on(async {
        if test_database_url().await.is_none() {
            return;
        }
        let database_url = test_database_url().await.unwrap();
        let jwks_url = serve_jwks().await;
        let pool = skilj_core::db::connect(&database_url).await.unwrap();

        let new_role = |prefix: &str, name: &str, superadmin: bool| Role {
            identity_subject_key: None,
            id: generate_token_id(),
            external_subject: unique_name(prefix),
            name: name.to_string(),
            superadmin,
            status: RoleStatus::Active,
            created_at: test_now(),
            revoked_at: None,
        };
        let admin_role = new_role("admin", "Admin", false);
        let root_role = new_role("root", "Root", true);
        let agent_role = new_role("agent", "Agent", false);
        for role in [&admin_role, &root_role, &agent_role] {
            skilj_core::db::insert_role(&pool, role).await.unwrap();
        }

        let bc_name = unique_name("banking");
        let bc = BoundedContext {
            name: bc_name.clone(),
            status: BoundedContextStatus::Active,
            created_at: test_now(),
            created_by: ContextCreator::SystemCreator,
            template: None,
        };
        skilj_core::db::insert_bounded_context(&pool, &bc)
            .await
            .unwrap();
        for (role, level) in [
            (&admin_role, AccessLevel::Admin),
            (&agent_role, AccessLevel::Read),
        ] {
            skilj_core::db::insert_role_access_mapping(
                &pool,
                &RoleAccessMapping {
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
                },
            )
            .await
            .unwrap();
        }

        let (skilj, report) = Skilj::builder(database_url.clone())
            .identity_provider(IdpConfig::new(
                jwks_url.parse().unwrap(),
                TEST_ISSUER,
                TEST_AUDIENCE,
                SigningAlgorithm::Rs256,
            ))
            .bounded_context(bc_name.clone())
            .event_type::<MoneyDeposited>()
            .command_type::<WithdrawMoney>()
            .projection::<StaffOnlyBalance>()
            .reconciliation_role(admin_role.external_subject.clone())
            .build()
            .await
            .unwrap();
        assert_eq!(report.skipped_no_access, Vec::<String>::new());
        let router = skilj.graphql_router().await.unwrap();
        let admin_jwt = sign_jwt(&admin_role.external_subject);
        let root_jwt = sign_jwt(&root_role.external_subject);
        let agent_jwt = sign_jwt(&agent_role.external_subject);

        let response = graphql_request(
            &router,
            Some(&admin_jwt),
            SUBMIT_COMMAND_MUTATION,
            json!({ "bc": bc_name, "payload": r#"{"amount":30}"# }),
        )
        .await;
        assert!(response.get("errors").is_none(), "{response:?}");

        let code = |response: &serde_json::Value| {
            response["errors"][0]["extensions"]["code"]
                .as_str()
                .map(str::to_string)
        };
        const GRANT: &str = "mutation($r: ID!, $bc: String!, $c: String!) { \
            grantCapability(roleId: $r, boundedContext: $bc, capability: $c) \
            { capabilities delegable } }";
        const REVOKE: &str = "mutation($r: ID!, $bc: String!, $c: String!) { \
            revokeCapability(roleId: $r, boundedContext: $bc, capability: $c) \
            { capabilities } }";
        const DELEGATE: &str = "mutation($r: ID!, $bc: String!, $d: [String!]!) { \
            setDelegableCapabilities(roleId: $r, boundedContext: $bc, delegable: $d) \
            { delegable } }";
        let vars =
            |role: &Role, capability: &str| json!({ "r": role.id, "bc": bc_name, "c": capability });

        // Nothing to hand out until a superadmin says so.
        let response = graphql_request(
            &router,
            Some(&admin_jwt),
            GRANT,
            vars(&agent_role, "support"),
        )
        .await;
        assert_eq!(code(&response).as_deref(), Some("capability_not_delegable"));

        // The agent is no admin anywhere, so grantCapability isn't even in
        // its schema (docs/architecture.md §265).
        let response = graphql_request(
            &router,
            Some(&agent_jwt),
            GRANT,
            vars(&agent_role, "support"),
        )
        .await;
        assert_unknown_field(&response, "grantCapability");

        // Only a superadmin delegates: setDelegableCapabilities isn't in an
        // admin's schema.
        let delegate_vars = json!({ "r": admin_role.id, "bc": bc_name, "d": ["support"] });
        let response =
            graphql_request(&router, Some(&admin_jwt), DELEGATE, delegate_vars.clone()).await;
        assert_unknown_field(&response, "setDelegableCapabilities");
        let response =
            graphql_request(&router, Some(&root_jwt), DELEGATE, delegate_vars.clone()).await;
        assert!(response.get("errors").is_none(), "{response:?}");
        assert_eq!(
            response["data"]["setDelegableCapabilities"]["delegable"],
            json!(["support"])
        );

        // The admin sees what it may hand out, and who holds what.
        let response = graphql_request(
            &router,
            Some(&admin_jwt),
            "query($bc: String!) { capabilityDelegation(boundedContext: $bc) \
             { delegable grants { roleId capabilities } } }",
            json!({ "bc": bc_name }),
        )
        .await;
        assert_eq!(
            response["data"]["capabilityDelegation"]["delegable"],
            json!(["support"])
        );
        assert_eq!(
            response["data"]["capabilityDelegation"]["grants"]
                .as_array()
                .unwrap()
                .len(),
            2
        );

        // Handing it to itself is refused; to the agent is not.
        let response = graphql_request(
            &router,
            Some(&admin_jwt),
            GRANT,
            vars(&admin_role, "support"),
        )
        .await;
        assert_eq!(code(&response).as_deref(), Some("self_grant_refused"));
        let response = graphql_request(
            &router,
            Some(&admin_jwt),
            GRANT,
            vars(&agent_role, "finance"),
        )
        .await;
        assert_eq!(code(&response).as_deref(), Some("capability_not_delegable"));
        let response = graphql_request(
            &router,
            Some(&admin_jwt),
            GRANT,
            vars(&agent_role, "support"),
        )
        .await;
        assert!(response.get("errors").is_none(), "{response:?}");
        assert_eq!(
            response["data"]["grantCapability"]["capabilities"],
            json!(["support"])
        );
        let response = graphql_request(
            &router,
            Some(&admin_jwt),
            GRANT,
            vars(&agent_role, "support"),
        )
        .await;
        assert_eq!(code(&response).as_deref(), Some("capability_not_added"));

        // On the agent's very next request the projection is there.
        let type_name =
            skilj_graphql::projection_types::graphql_type_name(&bc_name, "StaffOnlyBalance");
        let data_query = format!(
            "query($bc: String!, $name: String!) {{ \
                projection(boundedContext: $bc, name: $name) {{ \
                    ... on {type_name} {{ total }} \
                }} \
            }}"
        );
        let read = json!({ "bc": bc_name, "name": "StaffOnlyBalance" });
        let response = graphql_request(&router, Some(&agent_jwt), &data_query, read.clone()).await;
        assert_eq!(response["data"]["projection"]["total"], 30, "{response:?}");

        // The overview shows the requirement met.
        let overview = "{ capabilityOverview { boundedContext required held \
                         requiredButNotHeld heldButNotRequired } }";
        let response = graphql_request(&router, Some(&agent_jwt), overview, json!({})).await;
        assert_unknown_field(&response, "capabilityOverview");
        let entry_for_bc = |response: &serde_json::Value| {
            response["data"]["capabilityOverview"]
                .as_array()
                .unwrap()
                .iter()
                .find(|e| e["boundedContext"] == bc_name.as_str())
                .cloned()
                .unwrap()
        };
        let response = graphql_request(&router, Some(&root_jwt), overview, json!({})).await;
        let entry = entry_for_bc(&response);
        assert_eq!(entry["required"], json!(["support"]));
        assert_eq!(entry["held"], json!(["support"]));
        assert_eq!(entry["requiredButNotHeld"], json!([]));

        // The admin takes it back: the agent loses the type again, and
        // the overview now flags the requirement as held by nobody.
        let response = graphql_request(
            &router,
            Some(&admin_jwt),
            REVOKE,
            vars(&agent_role, "support"),
        )
        .await;
        assert!(response.get("errors").is_none(), "{response:?}");
        let response = graphql_request(&router, Some(&agent_jwt), &data_query, read).await;
        assert!(response["errors"][0]["message"].is_string(), "{response:?}");
        assert!(response["data"].is_null() || response["data"]["projection"].is_null());
        let response = graphql_request(
            &router,
            Some(&admin_jwt),
            REVOKE,
            vars(&agent_role, "support"),
        )
        .await;
        assert_eq!(code(&response).as_deref(), Some("capability_not_revoked"));
        let response = graphql_request(&router, Some(&root_jwt), overview, json!({})).await;
        let entry = entry_for_bc(&response);
        assert_eq!(entry["requiredButNotHeld"], json!(["support"]));

        // A malformed name is refused; an undeclared one is not.
        let response = graphql_request(
            &router,
            Some(&root_jwt),
            GRANT,
            vars(&agent_role, "Not Valid"),
        )
        .await;
        assert_eq!(code(&response).as_deref(), Some("invalid_capability_name"));
        let response = graphql_request(
            &router,
            Some(&root_jwt),
            GRANT,
            vars(&agent_role, "never-required"),
        )
        .await;
        assert!(response.get("errors").is_none(), "{response:?}");
        let response = graphql_request(&router, Some(&root_jwt), overview, json!({})).await;
        assert_eq!(
            entry_for_bc(&response)["heldButNotRequired"],
            json!(["never-required"])
        );

        // The access trail (docs/architecture.md §229): the agent's grant
        // was made before the process started, so its history begins with
        // a baseline, then the admin's grant and revoke of "support" and
        // the superadmin's of "never-required" - and a time before any of
        // it is unknown rather than empty.
        const HISTORY: &str = "query($r: ID!, $bc: String!, $at: String) { \
            capabilityHistory(roleId: $r, boundedContext: $bc, asOf: $at) \
            { known held level capabilities delegable } }";
        let history_vars =
            |role: &Role, at: Option<&str>| json!({ "r": role.id, "bc": bc_name, "at": at });
        let response = graphql_request(
            &router,
            Some(&root_jwt),
            HISTORY,
            history_vars(&agent_role, None),
        )
        .await;
        assert!(response.get("errors").is_none(), "{response:?}");
        let now = &response["data"]["capabilityHistory"];
        assert_eq!(now["known"], json!(true));
        assert_eq!(now["held"], json!(true));
        assert_eq!(now["level"], json!("read"));
        assert_eq!(now["capabilities"], json!(["never-required"]));
        let response = graphql_request(
            &router,
            Some(&root_jwt),
            HISTORY,
            history_vars(&agent_role, Some("2000-01-01T00:00:00Z")),
        )
        .await;
        assert_eq!(response["data"]["capabilityHistory"]["known"], json!(false));
        let response = graphql_request(
            &router,
            Some(&root_jwt),
            HISTORY,
            history_vars(&admin_role, None),
        )
        .await;
        assert_eq!(
            response["data"]["capabilityHistory"]["delegable"],
            json!(["support"])
        );
        let response = graphql_request(
            &router,
            Some(&admin_jwt),
            HISTORY,
            history_vars(&agent_role, None),
        )
        .await;
        assert_unknown_field(&response, "capabilityHistory");

        skilj.shutdown(std::time::Duration::from_secs(10)).await;
        pool.close().await;
    });
}

/// AC1 owner-scope matrix for `capabilityDelegation`, `grantCapability`,
/// and `revokeCapability`: a scoped admin sees and changes only active grants
/// with the exact same scope, while unscoped admins and superadmins keep
/// bounded-context-wide delegation and listing (and an unmapped superadmin
/// still receives `grant_not_active` from `capabilityDelegation`).
#[test]
fn capability_delegation_respects_admin_scope() {
    runtime().block_on(async {
        if test_database_url().await.is_none() {
            return;
        }
        let database_url = test_database_url().await.unwrap();
        let jwks_url = serve_jwks().await;
        let pool = skilj_core::db::connect(&database_url).await.unwrap();

        let new_role = |prefix: &str, name: &str, superadmin: bool| Role {
            identity_subject_key: None,
            id: generate_token_id(),
            external_subject: unique_name(prefix),
            name: name.to_string(),
            superadmin,
            status: RoleStatus::Active,
            created_at: test_now(),
            revoked_at: None,
        };
        let root_role = new_role("root", "Root", true);
        let scoped_admin = new_role("scoped-admin", "ScopedAdmin", false);
        let unscoped_admin = new_role("unscoped-admin", "UnscopedAdmin", false);
        let same_agent = new_role("same-agent", "SameAgent", false);
        let other_agent = new_role("other-agent", "OtherAgent", false);
        let unscoped_agent = new_role("unscoped-agent", "UnscopedAgent", false);
        let revoked_same_agent = new_role("revoked-agent", "RevokedAgent", false);
        for role in [
            &root_role,
            &scoped_admin,
            &unscoped_admin,
            &same_agent,
            &other_agent,
            &unscoped_agent,
            &revoked_same_agent,
        ] {
            skilj_core::db::insert_role(&pool, role).await.unwrap();
        }

        let bc_name = unique_name("banking");
        let bc = BoundedContext {
            name: bc_name.clone(),
            status: BoundedContextStatus::Active,
            created_at: test_now(),
            created_by: ContextCreator::SystemCreator,
            template: None,
        };
        skilj_core::db::insert_bounded_context(&pool, &bc)
            .await
            .unwrap();

        let insert_grant = |role: &Role,
                            level: AccessLevel,
                            scope: Option<&str>,
                            capabilities: &[&str],
                            delegable: &[&str],
                            status: RoleStatus| {
            let pool = pool.clone();
            let role = role.clone();
            let bc = bc.clone();
            let scope = scope.map(str::to_string);
            let capabilities = capabilities.iter().map(|s| s.to_string()).collect();
            let delegable = delegable.iter().map(|s| s.to_string()).collect();
            async move {
                skilj_core::db::insert_role_access_mapping(
                    &pool,
                    &RoleAccessMapping {
                        role,
                        bounded_context: bc,
                        level,
                        can_read_sensitive: false,
                        scope,
                        capabilities,
                        delegable,
                        status,
                        created_at: test_now(),
                        revoked_at: (status == RoleStatus::Revoked).then(test_now),
                    },
                )
                .await
                .unwrap();
            }
        };

        insert_grant(
            &scoped_admin,
            AccessLevel::Admin,
            Some("acme"),
            &[],
            &["support"],
            RoleStatus::Active,
        )
        .await;
        insert_grant(
            &unscoped_admin,
            AccessLevel::Admin,
            None,
            &[],
            &["support"],
            RoleStatus::Active,
        )
        .await;
        insert_grant(
            &same_agent,
            AccessLevel::Read,
            Some("acme"),
            &["alpha"],
            &[],
            RoleStatus::Active,
        )
        .await;
        insert_grant(
            &other_agent,
            AccessLevel::Read,
            Some("globex"),
            &["beta"],
            &[],
            RoleStatus::Active,
        )
        .await;
        insert_grant(
            &unscoped_agent,
            AccessLevel::Read,
            None,
            &["gamma"],
            &[],
            RoleStatus::Active,
        )
        .await;
        insert_grant(
            &revoked_same_agent,
            AccessLevel::Read,
            Some("acme"),
            &["revoked"],
            &[],
            RoleStatus::Revoked,
        )
        .await;

        let (skilj, report) = Skilj::builder(database_url.clone())
            .identity_provider(IdpConfig::new(
                jwks_url.parse().unwrap(),
                TEST_ISSUER,
                TEST_AUDIENCE,
                SigningAlgorithm::Rs256,
            ))
            .bounded_context(bc_name.clone())
            .event_type::<MoneyDeposited>()
            .command_type::<WithdrawMoney>()
            .reconciliation_role(unscoped_admin.external_subject.clone())
            .build()
            .await
            .unwrap();
        assert_eq!(report.skipped_no_access, Vec::<String>::new());
        let router = skilj.graphql_router().await.unwrap();

        let root_jwt = sign_jwt(&root_role.external_subject);
        let scoped_admin_jwt = sign_jwt(&scoped_admin.external_subject);
        let unscoped_admin_jwt = sign_jwt(&unscoped_admin.external_subject);

        let code = |response: &serde_json::Value| {
            response["errors"][0]["extensions"]["code"]
                .as_str()
                .map(str::to_string)
        };
        let visible_role_ids =
            |response: &serde_json::Value| -> std::collections::BTreeSet<String> {
                response["data"]["capabilityDelegation"]["grants"]
                    .as_array()
                    .unwrap()
                    .iter()
                    .map(|g| g["roleId"].as_str().unwrap().to_string())
                    .collect()
            };
        const DELEGATION: &str = "query($bc: String!) { \
            capabilityDelegation(boundedContext: $bc) { \
                delegable grants { roleId capabilities } \
            } \
        }";
        const GRANT: &str = "mutation($r: ID!, $bc: String!, $c: String!) { \
            grantCapability(roleId: $r, boundedContext: $bc, capability: $c) { capabilities } \
        }";
        const REVOKE: &str = "mutation($r: ID!, $bc: String!, $c: String!) { \
            revokeCapability(roleId: $r, boundedContext: $bc, capability: $c) { capabilities } \
        }";

        // Unmapped superadmin still hits require_admin_mapping's grant_not_active.
        let response = graphql_request(
            &router,
            Some(&root_jwt),
            DELEGATION,
            json!({ "bc": bc_name }),
        )
        .await;
        assert_eq!(
            code(&response).as_deref(),
            Some("grant_not_active"),
            "{response:?}"
        );

        // Scoped admin sees only active grants with matching scope, plus own delegable.
        let response = graphql_request(
            &router,
            Some(&scoped_admin_jwt),
            DELEGATION,
            json!({ "bc": bc_name }),
        )
        .await;
        assert!(response.get("errors").is_none(), "{response:?}");
        assert_eq!(
            response["data"]["capabilityDelegation"]["delegable"],
            json!(["support"])
        );
        assert_eq!(
            visible_role_ids(&response),
            [scoped_admin.id.clone(), same_agent.id.clone()]
                .into_iter()
                .collect()
        );

        // Unscoped admin sees every active grant and excludes revoked ones.
        let response = graphql_request(
            &router,
            Some(&unscoped_admin_jwt),
            DELEGATION,
            json!({ "bc": bc_name }),
        )
        .await;
        assert!(response.get("errors").is_none(), "{response:?}");
        assert_eq!(
            visible_role_ids(&response),
            [
                scoped_admin.id.clone(),
                unscoped_admin.id.clone(),
                same_agent.id.clone(),
                other_agent.id.clone(),
                unscoped_agent.id.clone(),
            ]
            .into_iter()
            .collect()
        );

        // Superadmin with an active scoped admin mapping still sees every active grant.
        insert_grant(
            &root_role,
            AccessLevel::Admin,
            Some("acme"),
            &[],
            &[],
            RoleStatus::Active,
        )
        .await;
        let response = graphql_request(
            &router,
            Some(&root_jwt),
            DELEGATION,
            json!({ "bc": bc_name }),
        )
        .await;
        assert!(response.get("errors").is_none(), "{response:?}");
        assert_eq!(
            visible_role_ids(&response),
            [
                root_role.id.clone(),
                scoped_admin.id.clone(),
                unscoped_admin.id.clone(),
                same_agent.id.clone(),
                other_agent.id.clone(),
                unscoped_agent.id.clone(),
            ]
            .into_iter()
            .collect()
        );

        let caps_of = |role: &Role| {
            let pool = pool.clone();
            let role_id = role.id.clone();
            let bc_name = bc_name.clone();
            async move {
                skilj_core::db::get_active_role_access_mapping(&pool, &role_id, &bc_name)
                    .await
                    .unwrap()
                    .unwrap()
                    .capabilities
            }
        };
        let trail_kinds = |role: &Role| {
            let pool = pool.clone();
            let role_id = role.id.clone();
            let bc_name = bc_name.clone();
            async move {
                skilj_core::db::list_access_event_records(&pool, &role_id, &bc_name)
                    .await
                    .unwrap()
                    .into_iter()
                    .map(|r| r.kind)
                    .collect::<Vec<_>>()
            }
        };

        // Scoped admin cannot grant on foreign-scoped or unscoped targets, leaving
        // stored capabilities and trail untouched.
        for (target, expected_cap) in [(&other_agent, "beta"), (&unscoped_agent, "gamma")] {
            let response = graphql_request(
                &router,
                Some(&scoped_admin_jwt),
                GRANT,
                json!({ "r": target.id, "bc": bc_name, "c": "support" }),
            )
            .await;
            assert_eq!(
                code(&response).as_deref(),
                Some("grant_scope_mismatch"),
                "{response:?}"
            );
            assert_eq!(
                caps_of(target).await,
                [expected_cap.to_string()].into_iter().collect()
            );
            assert!(
                !trail_kinds(target)
                    .await
                    .contains(&skilj_core::access_trail::AccessEventKind::CapabilityGranted),
                "denied grant recorded a trail event"
            );
        }

        // Self-grant remains refused; matching-scope grant succeeds.
        let response = graphql_request(
            &router,
            Some(&scoped_admin_jwt),
            GRANT,
            json!({ "r": scoped_admin.id, "bc": bc_name, "c": "support" }),
        )
        .await;
        assert_eq!(code(&response).as_deref(), Some("self_grant_refused"));

        let response = graphql_request(
            &router,
            Some(&scoped_admin_jwt),
            GRANT,
            json!({ "r": same_agent.id, "bc": bc_name, "c": "support" }),
        )
        .await;
        assert!(response.get("errors").is_none(), "{response:?}");
        assert_eq!(
            caps_of(&same_agent).await,
            ["alpha".to_string(), "support".to_string()]
                .into_iter()
                .collect()
        );

        // Give foreign and unscoped targets "support" as superadmin, then verify
        // scoped admin cannot revoke either.
        for target in [&other_agent, &unscoped_agent] {
            let response = graphql_request(
                &router,
                Some(&root_jwt),
                GRANT,
                json!({ "r": target.id, "bc": bc_name, "c": "support" }),
            )
            .await;
            assert!(response.get("errors").is_none(), "{response:?}");
        }
        for (target, initial_cap) in [(&other_agent, "beta"), (&unscoped_agent, "gamma")] {
            let response = graphql_request(
                &router,
                Some(&scoped_admin_jwt),
                REVOKE,
                json!({ "r": target.id, "bc": bc_name, "c": "support" }),
            )
            .await;
            assert_eq!(
                code(&response).as_deref(),
                Some("grant_scope_mismatch"),
                "{response:?}"
            );
            assert_eq!(
                caps_of(target).await,
                [initial_cap.to_string(), "support".to_string()]
                    .into_iter()
                    .collect()
            );
            assert!(
                !trail_kinds(target)
                    .await
                    .contains(&skilj_core::access_trail::AccessEventKind::CapabilityRevoked),
                "denied revoke recorded a trail event"
            );
        }

        // Scoped admin can revoke matching scope; unscoped admin can revoke and
        // re-grant foreign and unscoped targets.
        let response = graphql_request(
            &router,
            Some(&scoped_admin_jwt),
            REVOKE,
            json!({ "r": same_agent.id, "bc": bc_name, "c": "support" }),
        )
        .await;
        assert!(response.get("errors").is_none(), "{response:?}");
        assert_eq!(
            caps_of(&same_agent).await,
            ["alpha".to_string()].into_iter().collect()
        );

        for target in [&other_agent, &unscoped_agent] {
            let response = graphql_request(
                &router,
                Some(&unscoped_admin_jwt),
                REVOKE,
                json!({ "r": target.id, "bc": bc_name, "c": "support" }),
            )
            .await;
            assert!(response.get("errors").is_none(), "{response:?}");
            let response = graphql_request(
                &router,
                Some(&unscoped_admin_jwt),
                GRANT,
                json!({ "r": target.id, "bc": bc_name, "c": "support" }),
            )
            .await;
            assert!(response.get("errors").is_none(), "{response:?}");
        }

        skilj.shutdown(std::time::Duration::from_secs(10)).await;
        pool.close().await;
    });
}

// --- runtime registerProjection protection tightening regression test ---

#[derive(Debug, Serialize, Deserialize, JsonSchema)]
struct TaggedDepositPayload {
    company_id: String,
    account_id: String,
    amount: i64,
}

struct TaggedDeposit;

impl EventType for TaggedDeposit {
    type Payload = TaggedDepositPayload;
    const NAME: &'static str = "TaggedDeposit";
    fn tag_mappings() -> Vec<skilj_core::shared::TagMapping> {
        vec![skilj_core::shared::TagMapping {
            key: "company".to_string(),
            field: "company_id".to_string(),
            blind: false,
        }]
    }
    fn owner_tag_key() -> Option<&'static str> {
        Some("company")
    }
}

enum TaggedBankingEvent {
    TaggedDeposit(TaggedDepositPayload),
}

impl BoundedContextEvent for TaggedBankingEvent {
    fn try_from_event(event: &Event) -> Option<Result<Self, serde_json::Error>> {
        match event.event_type.name.as_str() {
            "TaggedDeposit" => {
                Some(serde_json::from_str(&event.payload).map(TaggedBankingEvent::TaggedDeposit))
            }
            _ => None,
        }
    }
}

struct DepositTagged;

impl CommandType for DepositTagged {
    type Payload = TaggedDepositPayload;
    type Event = TaggedBankingEvent;
    const NAME: &'static str = "DepositTagged";
    fn decide(payload: &Self::Payload, _matching_events: &[Self::Event]) -> CommandDecision {
        CommandDecision::Accepted {
            events: vec![EventSpec {
                event_type: "TaggedDeposit".to_string(),
                payload: serde_json::json!({
                    "company_id": payload.company_id,
                    "account_id": payload.account_id,
                    "amount": payload.amount,
                }),
            }],
        }
    }
}

#[derive(Debug, Default, Serialize, Deserialize, JsonSchema)]
struct TaggedBalanceState {
    total: i64,
}

fn fold_tagged_deposit(state: &mut TaggedBalanceState, event: &TaggedBankingEvent) {
    let TaggedBankingEvent::TaggedDeposit(payload) = event;
    state.total += payload.amount;
}

fn tagged_deposit_keys(event: &TaggedBankingEvent) -> Vec<String> {
    let TaggedBankingEvent::TaggedDeposit(payload) = event;
    vec![payload.account_id.clone()]
}

struct PlainTaggedBalance;

impl Projection for PlainTaggedBalance {
    type State = TaggedBalanceState;
    type Event = TaggedBankingEvent;
    const NAME: &'static str = "PlainTaggedBalance";
    fn consumed_event_types() -> Vec<&'static str> {
        vec!["TaggedDeposit"]
    }
    fn sync() -> bool {
        true
    }
    fn keys(event: &Self::Event) -> Vec<String> {
        tagged_deposit_keys(event)
    }
    fn project(state: &mut Self::State, event: &Self::Event, _key: &str) {
        fold_tagged_deposit(state, event);
    }
}

struct StagedCapBalance;

impl Projection for StagedCapBalance {
    type State = TaggedBalanceState;
    type Event = TaggedBankingEvent;
    const NAME: &'static str = "StagedCapBalance";
    fn consumed_event_types() -> Vec<&'static str> {
        vec!["TaggedDeposit"]
    }
    fn sync() -> bool {
        true
    }
    fn keys(event: &Self::Event) -> Vec<String> {
        tagged_deposit_keys(event)
    }
    fn project(state: &mut Self::State, event: &Self::Event, _key: &str) {
        fold_tagged_deposit(state, event);
    }
}

struct DispatcherCappedBalance;

impl Projection for DispatcherCappedBalance {
    type State = TaggedBalanceState;
    type Event = TaggedBankingEvent;
    const NAME: &'static str = "DispatcherCappedBalance";
    const REQUIRES_CAPABILITY: Option<&'static str> = Some("support");
    fn consumed_event_types() -> Vec<&'static str> {
        vec!["TaggedDeposit"]
    }
    fn sync() -> bool {
        true
    }
    fn keys(event: &Self::Event) -> Vec<String> {
        tagged_deposit_keys(event)
    }
    fn project(state: &mut Self::State, event: &Self::Event, _key: &str) {
        fold_tagged_deposit(state, event);
    }
}

struct DualGatedBalance;

impl Projection for DualGatedBalance {
    type State = TaggedBalanceState;
    type Event = TaggedBankingEvent;
    const NAME: &'static str = "DualGatedBalance";
    const REQUIRES_CAPABILITY: Option<&'static str> = Some("cap_b");
    fn consumed_event_types() -> Vec<&'static str> {
        vec!["TaggedDeposit"]
    }
    fn sync() -> bool {
        true
    }
    fn keys(event: &Self::Event) -> Vec<String> {
        tagged_deposit_keys(event)
    }
    fn project(state: &mut Self::State, event: &Self::Event, _key: &str) {
        fold_tagged_deposit(state, event);
    }
}

async fn insert_test_mapping(
    pool: &skilj_core::db::Pool,
    bc: &BoundedContext,
    name: &str,
    level: AccessLevel,
    scope: Option<&str>,
    capabilities: &[&str],
) -> String {
    let subject = unique_name(name);
    let role = Role {
        identity_subject_key: None,
        id: generate_token_id(),
        external_subject: subject.clone(),
        name: name.to_string(),
        superadmin: false,
        status: RoleStatus::Active,
        created_at: test_now(),
        revoked_at: None,
    };
    skilj_core::db::insert_role(pool, &role)
        .await
        .expect("insert test role");
    let mapping = RoleAccessMapping {
        role,
        bounded_context: bc.clone(),
        level,
        can_read_sensitive: false,
        scope: scope.map(str::to_string),
        capabilities: capabilities.iter().map(|c| (*c).to_string()).collect(),
        delegable: Default::default(),
        status: RoleStatus::Active,
        created_at: test_now(),
        revoked_at: None,
    };
    skilj_core::db::insert_role_access_mapping(pool, &mapping)
        .await
        .expect("insert test role access mapping");
    sign_jwt(&subject)
}

async fn register_projection_mutation(
    router: &axum::Router,
    admin_jwt: &str,
    bc_name: &str,
    name: &str,
    schema: &str,
    requires_capability: Option<&str>,
    owner_tag_key: Option<&str>,
) -> serde_json::Value {
    let response = graphql_request(
        router,
        Some(admin_jwt),
        "mutation($bc: String!, $name: String!, $schema: String!, $cap: String, $owner: String) { \
            registerProjection(boundedContext: $bc, name: $name, schema: $schema, \
                consumedEventTypes: [\"TaggedDeposit\"], sync: true, \
                requiresCapability: $cap, ownerTagKey: $owner) { \
                outcome \
            } \
        }",
        json!({
            "bc": bc_name,
            "name": name,
            "schema": schema,
            "cap": requires_capability,
            "owner": owner_tag_key,
        }),
    )
    .await;
    assert!(
        response.get("errors").is_none(),
        "registerProjection({name}) failed: {response:?}"
    );
    response
}

/// Regression test verifying that runtime `registerProjection` tightening is
/// enforced on `projection`, `projectionSchema`, `SchemaRegistry` invalidation
/// (including staged rebuilds), and sync event folding (`owner_tag_key`).
#[test]
fn runtime_register_projection_tightening_enforces_stored_protections_on_query_and_schema() {
    runtime().block_on(async {
        if test_database_url().await.is_none() {
            return;
        }
        let database_url = test_database_url().await.unwrap();
        let jwks_url = serve_jwks().await;
        let pool = skilj_core::db::connect(&database_url).await.unwrap();

        let admin_subject = unique_name("admin");
        let admin_role = Role {
            identity_subject_key: None,
            id: generate_token_id(),
            external_subject: admin_subject.clone(),
            name: "Admin".to_string(),
            superadmin: false,
            status: RoleStatus::Active,
            created_at: test_now(),
            revoked_at: None,
        };
        skilj_core::db::insert_role(&pool, &admin_role)
            .await
            .unwrap();

        let bc_name = unique_name("projprot");
        let bc = BoundedContext {
            name: bc_name.clone(),
            status: BoundedContextStatus::Active,
            created_at: test_now(),
            created_by: ContextCreator::SystemCreator,
            template: None,
        };
        skilj_core::db::insert_bounded_context(&pool, &bc)
            .await
            .unwrap();
        skilj_core::db::insert_role_access_mapping(
            &pool,
            &RoleAccessMapping {
                role: admin_role.clone(),
                bounded_context: bc.clone(),
                level: AccessLevel::Admin,
                can_read_sensitive: false,
                scope: None,
                capabilities: Default::default(),
                delegable: Default::default(),
                status: RoleStatus::Active,
                created_at: test_now(),
                revoked_at: None,
            },
        )
        .await
        .unwrap();

        let (skilj, report) = Skilj::builder(database_url)
            .identity_provider(IdpConfig::new(
                jwks_url.parse().unwrap(),
                TEST_ISSUER,
                TEST_AUDIENCE,
                SigningAlgorithm::Rs256,
            ))
            .bounded_context(bc_name.clone())
            .event_type::<TaggedDeposit>()
            .command_type::<DepositTagged>()
            .projection::<PlainTaggedBalance>()
            .projection::<StagedCapBalance>()
            .projection::<DispatcherCappedBalance>()
            .projection::<DualGatedBalance>()
            .reconciliation_role(admin_subject)
            .build()
            .await
            .unwrap();
        assert!(report.skipped_no_access.is_empty());

        let admin_jwt = sign_jwt(&admin_role.external_subject);
        let reader_jwt = insert_test_mapping(&pool, &bc, "reader", AccessLevel::Read, None, &[]).await;
        let audit_jwt =
            insert_test_mapping(&pool, &bc, "audit", AccessLevel::Read, None, &["audit"]).await;
        let support_jwt =
            insert_test_mapping(&pool, &bc, "support", AccessLevel::Read, None, &["support"]).await;
        let cap_a_jwt =
            insert_test_mapping(&pool, &bc, "cap_a", AccessLevel::Read, None, &["cap_a"]).await;
        let cap_b_jwt =
            insert_test_mapping(&pool, &bc, "cap_b", AccessLevel::Read, None, &["cap_b"]).await;
        let both_caps_jwt = insert_test_mapping(
            &pool,
            &bc,
            "both_caps",
            AccessLevel::Read,
            None,
            &["cap_a", "cap_b"],
        )
        .await;
        let company_a_jwt = insert_test_mapping(
            &pool,
            &bc,
            "company_a",
            AccessLevel::Read,
            Some("company-a"),
            &[],
        )
        .await;
        let company_b_jwt = insert_test_mapping(
            &pool,
            &bc,
            "company_b",
            AccessLevel::Read,
            Some("company-b"),
            &[],
        )
        .await;

        let router = skilj.graphql_router().await.unwrap();

        let deposit_cmd =
            "mutation($bc: String!, $payload: String!) { \
                submitCommand(boundedContext: $bc, commandTypeName: \"DepositTagged\", payload: $payload) { \
                    accepted rejectionReason \
                } \
            }";
        let data_query = |proj: &str| {
            let type_name = skilj_graphql::projection_types::graphql_type_name(&bc_name, proj);
            format!(
                "query($bc: String!, $name: String!, $key: String) {{ \
                    projection(boundedContext: $bc, name: $name, key: $key) {{ \
                        ... on {type_name} {{ total }} \
                    }} \
                }}"
            )
        };
        let schema_query = "query($bc: String!, $name: String!) { \
            projectionSchema(boundedContext: $bc, name: $name) { name schema } \
        }";

        // Produce a pre-tightening row whose owner column remains NULL.
        let response = graphql_request(
            &router,
            Some(&admin_jwt),
            deposit_cmd,
            json!({
                "bc": bc_name,
                "payload": json!({ "company_id": "company-a", "account_id": "acct-pre", "amount": 10 }).to_string(),
            }),
        )
        .await;
        assert_eq!(response["data"]["submitCommand"]["accepted"], true, "{response:?}");

        let plain_schema = skilj_core::db::get_projection(&pool, &bc_name, "PlainTaggedBalance")
            .await
            .unwrap()
            .unwrap()
            .schema;
        let staged_schema = skilj_core::db::get_projection(&pool, &bc_name, "StagedCapBalance")
            .await
            .unwrap()
            .unwrap()
            .schema;
        let disp_schema = skilj_core::db::get_projection(&pool, &bc_name, "DispatcherCappedBalance")
            .await
            .unwrap()
            .unwrap()
            .schema;
        let dual_schema = skilj_core::db::get_projection(&pool, &bc_name, "DualGatedBalance")
            .await
            .unwrap()
            .unwrap()
            .schema;

        // Subcase 1 (OP-2): tighten ownerTagKey via registerProjection, submit a
        // command producing a tagged event, verify projection_state.owner is
        // stamped in DB, matching scope succeeds, and mismatched scope and
        // pre-tightening untagged row fail closed with grant_scope_mismatch.
        let reg = register_projection_mutation(
            &router,
            &admin_jwt,
            &bc_name,
            "PlainTaggedBalance",
            &plain_schema,
            None,
            Some("company"),
        )
        .await;
        assert_eq!(
            reg["data"]["registerProjection"]["outcome"],
            "RECONCILED_TRIVIALLY"
        );
        let stored_plain = skilj_core::db::get_projection(&pool, &bc_name, "PlainTaggedBalance")
            .await
            .unwrap()
            .unwrap();
        assert_eq!(stored_plain.owner_tag_key.as_deref(), Some("company"));

        let response = graphql_request(
            &router,
            Some(&admin_jwt),
            deposit_cmd,
            json!({
                "bc": bc_name,
                "payload": json!({ "company_id": "company-a", "account_id": "acct-a", "amount": 25 }).to_string(),
            }),
        )
        .await;
        assert_eq!(response["data"]["submitCommand"]["accepted"], true, "{response:?}");

        let (_, owner_after) = skilj_core::db::get_projection_state_and_owner(
            &pool,
            &bc_name,
            "PlainTaggedBalance",
            "acct-a",
        )
        .await
        .unwrap()
        .unwrap();
        assert_eq!(
            owner_after.as_deref(),
            Some("company-a"),
            "sync fold must stamp projection_state.owner from stored owner_tag_key"
        );

        let plain_q = data_query("PlainTaggedBalance");
        let ok_resp = graphql_request(
            &router,
            Some(&company_a_jwt),
            &plain_q,
            json!({ "bc": bc_name, "name": "PlainTaggedBalance", "key": "acct-a" }),
        )
        .await;
        assert!(ok_resp.get("errors").is_none(), "{ok_resp:?}");
        assert_eq!(ok_resp["data"]["projection"]["total"], 25);

        let mismatch_resp = graphql_request(
            &router,
            Some(&company_b_jwt),
            &plain_q,
            json!({ "bc": bc_name, "name": "PlainTaggedBalance", "key": "acct-a" }),
        )
        .await;
        assert_eq!(
            mismatch_resp["errors"][0]["extensions"]["code"],
            "grant_scope_mismatch",
            "{mismatch_resp:?}"
        );

        let untagged_resp = graphql_request(
            &router,
            Some(&company_a_jwt),
            &plain_q,
            json!({ "bc": bc_name, "name": "PlainTaggedBalance", "key": "acct-pre" }),
        )
        .await;
        assert_eq!(
            untagged_resp["errors"][0]["extensions"]["code"],
            "grant_scope_mismatch",
            "{untagged_resp:?}"
        );

        // Subcase 2: trivial requiresCapability tightening enforces on both
        // projection and projectionSchema.
        let reg = register_projection_mutation(
            &router,
            &admin_jwt,
            &bc_name,
            "PlainTaggedBalance",
            &plain_schema,
            Some("audit"),
            Some("company"),
        )
        .await;
        assert_eq!(
            reg["data"]["registerProjection"]["outcome"],
            "RECONCILED_TRIVIALLY"
        );

        let denied_data = graphql_request(
            &router,
            Some(&reader_jwt),
            &plain_q,
            json!({ "bc": bc_name, "name": "PlainTaggedBalance", "key": "acct-a" }),
        )
        .await;
        assert!(
            denied_data.get("errors").is_some() && denied_data["data"]["projection"].is_null(),
            "reader without stored capability must be rejected: {denied_data:?}"
        );
        let denied_schema = graphql_request(
            &router,
            Some(&reader_jwt),
            schema_query,
            json!({ "bc": bc_name, "name": "PlainTaggedBalance" }),
        )
        .await;
        assert_eq!(
            denied_schema["errors"][0]["extensions"]["code"],
            "Projection_not_found",
            "{denied_schema:?}"
        );
        let audit_data = graphql_request(
            &router,
            Some(&audit_jwt),
            &plain_q,
            json!({ "bc": bc_name, "name": "PlainTaggedBalance", "key": "acct-a" }),
        )
        .await;
        assert!(audit_data.get("errors").is_none(), "{audit_data:?}");
        assert_eq!(audit_data["data"]["projection"]["total"], 25);
        let audit_schema = graphql_request(
            &router,
            Some(&audit_jwt),
            schema_query,
            json!({ "bc": bc_name, "name": "PlainTaggedBalance" }),
        )
        .await;
        assert!(audit_schema.get("errors").is_none(), "{audit_schema:?}");
        assert_eq!(
            audit_schema["data"]["projectionSchema"]["name"],
            "PlainTaggedBalance"
        );

        // Subcase 3: staged rebuild requiresCapability tightening enforces
        // immediately on projection/projectionSchema and invalidates SchemaRegistry.
        let mut staged_schema_json: serde_json::Value = serde_json::from_str(&staged_schema).unwrap();
        staged_schema_json["properties"]["note"] = json!({ "type": "string" });
        let reg = register_projection_mutation(
            &router,
            &admin_jwt,
            &bc_name,
            "StagedCapBalance",
            &staged_schema_json.to_string(),
            Some("audit"),
            None,
        )
        .await;
        assert_eq!(
            reg["data"]["registerProjection"]["outcome"],
            "REBUILD_STAGED"
        );
        let staged_q = data_query("StagedCapBalance");
        let staged_type =
            skilj_graphql::projection_types::graphql_type_name(&bc_name, "StagedCapBalance");
        let missing_q = staged_q.replace(&staged_type, "Nothing_there");
        let missing_msg = graphql_request(
            &router,
            Some(&reader_jwt),
            &missing_q,
            json!({ "bc": bc_name, "name": "StagedCapBalance", "key": "acct-a" }),
        )
        .await["errors"][0]["message"]
            .as_str()
            .unwrap()
            .to_string();

        let immediate_denied = graphql_request(
            &router,
            Some(&reader_jwt),
            &staged_q,
            json!({ "bc": bc_name, "name": "StagedCapBalance", "key": "acct-a" }),
        )
        .await;
        assert!(
            immediate_denied.get("errors").is_some()
                && immediate_denied["data"]["projection"].is_null(),
            "staged rebuild capability change must reject immediately: {immediate_denied:?}"
        );
        let denied_staged_schema = graphql_request(
            &router,
            Some(&reader_jwt),
            schema_query,
            json!({ "bc": bc_name, "name": "StagedCapBalance" }),
        )
        .await;
        assert_eq!(
            denied_staged_schema["errors"][0]["extensions"]["code"],
            "Projection_not_found",
            "{denied_staged_schema:?}"
        );

        let mut invalidated = false;
        for _ in 0..40 {
            let resp = graphql_request(
                &router,
                Some(&reader_jwt),
                &staged_q,
                json!({ "bc": bc_name, "name": "StagedCapBalance", "key": "acct-a" }),
            )
            .await;
            if resp["errors"][0]["message"].as_str() == Some(missing_msg.as_str()) {
                invalidated = true;
                break;
            }
            tokio::time::sleep(std::time::Duration::from_millis(50)).await;
        }
        assert!(
            invalidated,
            "SchemaRegistry was not invalidated after staged rebuild changed requires_capability"
        );

        // Subcase 4: stored None with dispatcher Some("support") clears DB column
        // while still enforcing the dispatcher's capability.
        let reg = register_projection_mutation(
            &router,
            &admin_jwt,
            &bc_name,
            "DispatcherCappedBalance",
            &disp_schema,
            None,
            None,
        )
        .await;
        assert_eq!(
            reg["data"]["registerProjection"]["outcome"],
            "RECONCILED_TRIVIALLY"
        );
        let stored_disp = skilj_core::db::get_projection(&pool, &bc_name, "DispatcherCappedBalance")
            .await
            .unwrap()
            .unwrap();
        assert!(stored_disp.requires_capability.is_none());
        let disp_q = data_query("DispatcherCappedBalance");
        // After Subcase 3 invalidated SchemaRegistry, reader_jwt has no
        // admitted projections left, so Query.projection and the hidden type
        // are removed from its per-caller schema. Verify both that rejection
        // and a direct Projection_not_found refusal from fetch_projection_result
        // using audit_jwt (which still has Query.projection in its schema).
        let denied_disp = graphql_request(
            &router,
            Some(&reader_jwt),
            &disp_q,
            json!({ "bc": bc_name, "name": "DispatcherCappedBalance", "key": "acct-a" }),
        )
        .await;
        assert!(
            denied_disp.get("errors").is_some() && denied_disp["data"]["projection"].is_null(),
            "{denied_disp:?}"
        );
        let audit_denied_disp = graphql_request(
            &router,
            Some(&audit_jwt),
            "query($bc: String!, $name: String!, $key: String) { \
                projection(boundedContext: $bc, name: $name, key: $key) { __typename } \
            }",
            json!({ "bc": bc_name, "name": "DispatcherCappedBalance", "key": "acct-a" }),
        )
        .await;
        assert_eq!(
            audit_denied_disp["errors"][0]["extensions"]["code"],
            "Projection_not_found",
            "{audit_denied_disp:?}"
        );
        let denied_disp_schema = graphql_request(
            &router,
            Some(&reader_jwt),
            schema_query,
            json!({ "bc": bc_name, "name": "DispatcherCappedBalance" }),
        )
        .await;
        assert_eq!(
            denied_disp_schema["errors"][0]["extensions"]["code"],
            "Projection_not_found",
            "{denied_disp_schema:?}"
        );
        let ok_disp = graphql_request(
            &router,
            Some(&support_jwt),
            &disp_q,
            json!({ "bc": bc_name, "name": "DispatcherCappedBalance", "key": "acct-a" }),
        )
        .await;
        assert!(ok_disp.get("errors").is_none(), "{ok_disp:?}");

        // Subcase 5: conflicting stored Some("cap_a") and dispatcher Some("cap_b")
        // require holding both capabilities on projection and projectionSchema.
        let reg = register_projection_mutation(
            &router,
            &admin_jwt,
            &bc_name,
            "DualGatedBalance",
            &dual_schema,
            Some("cap_a"),
            None,
        )
        .await;
        assert_eq!(
            reg["data"]["registerProjection"]["outcome"],
            "RECONCILED_TRIVIALLY"
        );
        let dual_q = data_query("DualGatedBalance");
        for (label, jwt) in [("cap_a_only", &cap_a_jwt), ("cap_b_only", &cap_b_jwt)] {
            let resp = graphql_request(
                &router,
                Some(jwt),
                &dual_q,
                json!({ "bc": bc_name, "name": "DualGatedBalance", "key": "acct-a" }),
            )
            .await;
            assert!(
                resp.get("errors").is_some() && resp["data"]["projection"].is_null(),
                "{label} must fail on projection: {resp:?}"
            );
            let schema_resp = graphql_request(
                &router,
                Some(jwt),
                schema_query,
                json!({ "bc": bc_name, "name": "DualGatedBalance" }),
            )
            .await;
            assert_eq!(
                schema_resp["errors"][0]["extensions"]["code"],
                "Projection_not_found",
                "{label} must fail on projectionSchema: {schema_resp:?}"
            );
        }
        let both_resp = graphql_request(
            &router,
            Some(&both_caps_jwt),
            &dual_q,
            json!({ "bc": bc_name, "name": "DualGatedBalance", "key": "acct-a" }),
        )
        .await;
        assert!(both_resp.get("errors").is_none(), "{both_resp:?}");
        let both_schema = graphql_request(
            &router,
            Some(&both_caps_jwt),
            schema_query,
            json!({ "bc": bc_name, "name": "DualGatedBalance" }),
        )
        .await;
        assert!(both_schema.get("errors").is_none(), "{both_schema:?}");

        skilj.shutdown(std::time::Duration::from_secs(10)).await;
        pool.close().await;
    });
}

/// AC1 snapshot-isolation test for `capabilityDelegation` (`CLAUDE-2`, `OP-5`,
/// `CODE-7`, `CONC-3`): proves `list_capability_delegation_snapshot` runs inside
/// `REPEATABLE READ READ ONLY` using connection-local `pg_temp` views requiring
/// `transaction_isolation = 'repeatable read'` and `transaction_read_only = 'on'`
/// (plain `READ COMMITTED` returns 0 rows), and uses `pg_temp.pause_on_second_stmt`
/// with an advisory-lock gate to prove one coherent MVCC snapshot across a
/// concurrent admin narrowing and foreign grant commit.
#[test]
fn capability_delegation_uses_one_snapshot() {
    runtime().block_on(async {
        use sqlx::Connection as _;

        let Some(database_url) = test_database_url().await else {
            return;
        };
        let pool = skilj_core::db::connect(&database_url).await.unwrap();
        let new_role = |name: &str| Role {
            identity_subject_key: None,
            id: generate_token_id(),
            external_subject: unique_name(name),
            name: name.to_string(),
            superadmin: false,
            status: RoleStatus::Active,
            created_at: test_now(),
            revoked_at: None,
        };
        let admin = new_role("snap-admin");
        let agent_a = new_role("snap-a");
        let agent_b = new_role("snap-b");
        let agent_c = new_role("snap-c");
        for role in [&admin, &agent_a, &agent_b, &agent_c] {
            skilj_core::db::insert_role(&pool, role).await.unwrap();
        }
        let bc_name = unique_name("cap_snap");
        let bc = BoundedContext {
            name: bc_name.clone(),
            status: BoundedContextStatus::Active,
            created_at: test_now(),
            created_by: ContextCreator::SystemCreator,
            template: None,
        };
        skilj_core::db::insert_bounded_context(&pool, &bc)
            .await
            .unwrap();
        let insert_grant = |role: &Role, level: AccessLevel, scope: Option<&str>| {
            let pool = pool.clone();
            let role = role.clone();
            let bc = bc.clone();
            let scope = scope.map(str::to_string);
            let delegable = if level == AccessLevel::Admin {
                ["support".to_string()].into_iter().collect()
            } else {
                Default::default()
            };
            async move {
                skilj_core::db::insert_role_access_mapping(
                    &pool,
                    &RoleAccessMapping {
                        role,
                        bounded_context: bc,
                        level,
                        can_read_sensitive: false,
                        scope,
                        capabilities: Default::default(),
                        delegable,
                        status: RoleStatus::Active,
                        created_at: test_now(),
                        revoked_at: None,
                    },
                )
                .await
                .unwrap();
            }
        };
        insert_grant(&admin, AccessLevel::Admin, None).await;
        insert_grant(&agent_a, AccessLevel::Write, Some("acme")).await;
        insert_grant(&agent_b, AccessLevel::Write, Some("globex")).await;

        let opts = (*pool.connect_options()).clone();
        let snap_pool = sqlx::postgres::PgPoolOptions::new()
            .max_connections(1)
            .min_connections(1)
            .connect_with(opts.clone())
            .await
            .unwrap();

        // 1. Prove the real `list_capability_delegation_snapshot` wrapper runs
        // inside REPEATABLE READ READ ONLY using session-local temp views.
        sqlx::query(
            "CREATE TEMP VIEW pg_temp.roles AS \
             SELECT * FROM public.roles \
             WHERE current_setting('transaction_isolation') = 'repeatable read' \
               AND current_setting('transaction_read_only') = 'on'",
        )
        .execute(&snap_pool)
        .await
        .unwrap();
        sqlx::query(
            "CREATE TEMP VIEW pg_temp.role_access_mappings AS \
             SELECT * FROM public.role_access_mappings \
             WHERE current_setting('transaction_isolation') = 'repeatable read' \
               AND current_setting('transaction_read_only') = 'on'",
        )
        .execute(&snap_pool)
        .await
        .unwrap();
        let (rc_count,): (i64,) = sqlx::query_as("SELECT count(*) FROM role_access_mappings")
            .fetch_one(&snap_pool)
            .await
            .unwrap();
        assert_eq!(
            rc_count, 0,
            "plain READ COMMITTED read must see 0 rows through temp view"
        );
        let (_, snap_check) =
            skilj_core::db::list_capability_delegation_snapshot(&snap_pool, &admin.id, &bc_name)
                .await
                .expect("list_capability_delegation_snapshot must run REPEATABLE READ READ ONLY");
        let snap_check_ids: std::collections::BTreeSet<String> =
            snap_check.into_iter().map(|m| m.role.id).collect();
        assert_eq!(
            snap_check_ids,
            [admin.id.clone(), agent_a.id.clone(), agent_b.id.clone()]
                .into_iter()
                .collect()
        );

        // 2. Prove mid-flight MVCC snapshot coherence on the real snapshot wrapper
        // across concurrent narrowing + new foreign grant.
        let pre_admin = skilj_core::db::get_active_role_access_mapping(&pool, &admin.id, &bc_name)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(pre_admin.scope, None);

        let lock_key: i64 = 0x3350_0002;
        sqlx::query(
            "CREATE FUNCTION pg_temp.pause_on_second_stmt(lock_key bigint) \
             RETURNS boolean LANGUAGE plpgsql AS $$ \
             BEGIN \
               IF coalesce(current_setting('skilj_test.first_stmt', true), '') = '' THEN \
                 PERFORM set_config('skilj_test.first_stmt', statement_timestamp()::text, true); \
                 PERFORM pg_sleep(0.005); \
                 RETURN true; \
               END IF; \
               IF current_setting('skilj_test.first_stmt', true) <> statement_timestamp()::text THEN \
                 PERFORM pg_advisory_xact_lock_shared(lock_key); \
               END IF; \
               RETURN true; \
             END $$",
        )
        .execute(&snap_pool)
        .await
        .unwrap();
        sqlx::query(sqlx::AssertSqlSafe(format!(
            "CREATE OR REPLACE TEMP VIEW pg_temp.role_access_mappings AS \
             SELECT * FROM public.role_access_mappings \
             WHERE current_setting('transaction_isolation') = 'repeatable read' \
               AND current_setting('transaction_read_only') = 'on' \
               AND pg_temp.pause_on_second_stmt({lock_key})"
        )))
        .execute(&snap_pool)
        .await
        .unwrap();

        let mut gate_conn = sqlx::PgConnection::connect_with(&opts).await.unwrap();
        sqlx::query("SELECT pg_advisory_lock($1)")
            .bind(lock_key)
            .execute(&mut gate_conn)
            .await
            .unwrap();

        let list_task = {
            let snap_pool = snap_pool.clone();
            let admin_id = admin.id.clone();
            let bc_name = bc_name.clone();
            tokio::spawn(async move {
                skilj_core::db::list_capability_delegation_snapshot(&snap_pool, &admin_id, &bc_name)
                    .await
            })
        };

        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(5);
        loop {
            let waiting: Option<(i32,)> = sqlx::query_as(
                "SELECT pid FROM pg_locks \
                 WHERE locktype = 'advisory' \
                   AND objsubid = 1 \
                   AND ((classid::bigint << 32) | objid::bigint) = $1 \
                   AND NOT granted \
                 LIMIT 1",
            )
            .bind(lock_key)
            .fetch_optional(&pool)
            .await
            .unwrap();
            if waiting.is_some() {
                break;
            }
            if std::time::Instant::now() >= deadline {
                let _ = sqlx::query("SELECT pg_advisory_unlock($1)")
                    .bind(lock_key)
                    .execute(&mut gate_conn)
                    .await;
                panic!("list_capability_delegation_snapshot did not pause on second statement");
            }
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        }

        skilj_core::db::revoke_active_role_access_mapping(&pool, &admin.id, &bc_name, test_now())
            .await
            .unwrap();
        insert_grant(&admin, AccessLevel::Admin, Some("acme")).await;
        insert_grant(&agent_c, AccessLevel::Write, Some("globex")).await;

        sqlx::query("SELECT pg_advisory_unlock($1)")
            .bind(lock_key)
            .execute(&mut gate_conn)
            .await
            .unwrap();

        let (_, snap_mappings) =
            tokio::time::timeout(std::time::Duration::from_secs(10), list_task)
                .await
                .expect("in-flight capability delegation listing must finish")
                .unwrap()
                .unwrap();
        let snap_ids: std::collections::BTreeSet<String> =
            snap_mappings.into_iter().map(|m| m.role.id).collect();
        assert_eq!(
            snap_ids,
            [admin.id.clone(), agent_a.id.clone(), agent_b.id.clone()]
                .into_iter()
                .collect()
        );
        assert!(!snap_ids.contains(&agent_c.id));

        snap_pool.close().await;
        gate_conn.close().await.unwrap();

        let (_, fresh_mappings) =
            skilj_core::db::list_capability_delegation_snapshot(&pool, &admin.id, &bc_name)
                .await
                .unwrap();
        let fresh_ids: std::collections::BTreeSet<String> =
            fresh_mappings.into_iter().map(|m| m.role.id).collect();
        assert_eq!(fresh_ids, [admin.id, agent_a.id].into_iter().collect());

        pool.close().await;
    });
}
