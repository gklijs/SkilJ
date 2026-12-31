//! End-to-end tests for issue #21's admin surface -
//! `parkedDeliveries`/`retryParkedDelivery`/`discardParkedDelivery`. Same
//! real-HTTP-through-`Skilj::graphql_router()`, real-JWKS-server harness
//! as `skilj/tests/graphql_type_registration.rs` - see its own doc
//! comment for the details, duplicated here rather than extracted into
//! shared test-support (the same call this project's earlier passes
//! already made).
//!
//! Deliberately doesn't try to reproduce a real bridge/route failure to
//! get a parked row - `ParkedDelivery.request_json` is seeded directly
//! via `skilj_core::db::insert_parked_delivery` (the exact mechanism
//! `catch_up_cross_context_route` and `skilj-kafka`'s own `run_inbound`
//! each already have their own dedicated tests proving for real - see
//! `skilj-core/tests/cross_context_route_parking.rs` and
//! `skilj-kafka/tests/kafka_bridge.rs`). This file's own job is narrower
//! and complementary: given a parked delivery already exists, does the
//! GraphQL admin surface list/retry/discard it correctly, end to end
//! over real HTTP with real auth.
#![expect(
    clippy::unwrap_used,
    reason = "integration test helpers; allow-unwrap-in-tests skips only #[test] fns and #[cfg(test)] modules"
)]

use axum::body::Body;
use axum::http::{Request, StatusCode};
use http_body_util::BodyExt;
use jsonwebtoken::{EncodingKey, Header};
use serde_json::json;
use skilj::{IdpConfig, SigningAlgorithm, Skilj};
use skilj_core::access_control::{self, AccessLevel, Role, RoleAccessMapping, RoleStatus};
use skilj_core::bootstrap::ContextCreator;
use skilj_core::db::{self, Pool};
use skilj_core::event_store::{BoundedContext, BoundedContextStatus};
use skilj_core::shared::{generate_token_id, generate_token_secret};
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
            .expect("failed to build a tokio runtime for parked_deliveries_graphql tests")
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
        Err(e) => {
            eprintln!("skipping: connecting to {label} failed: {e}");
            false
        }
    }
}

async fn provision() -> Option<TestDb> {
    let url = skilj_test_support::database_url("skilj_parked_deliveries_graphql_test").await?;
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

// --- JWKS test server + JWT signing (same fixture as graphql_type_registration.rs) ---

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

/// Builds a `Skilj` (real `identity_provider`), a real admin `Role` with
/// an active admin-level grant on a fresh bounded context, and that
/// role's own signed JWT - everything every test below needs to call
/// straight into a gated mutation. Also registers a real `MoneyDeposited`
/// `EventType` (`external_creation_allowed: true`) and mints a real
/// `ExternalEventToken` for it - what the `ExternalEvent`-kind retry test
/// needs to redrive through.
async fn setup() -> (Skilj, Pool, String, String, String) {
    setup_with(|builder| builder).await
}

/// [`setup`], with `configure` applied to the builder before `build()`.
async fn setup_with(
    configure: impl FnOnce(skilj::SkiljBuilder) -> skilj::SkiljBuilder,
) -> (Skilj, Pool, String, String, String) {
    let database_url = test_database_url()
        .await
        .expect("test_database_url() must be Some - caller already checked");
    let jwks_url = serve_jwks().await;

    // Small pools: every test here runs at once against one server, and
    // two default-sized pools per test outgrow its 100 connections - the
    // tests then fail with `PoolTimedOut` ("too many clients"). `configure`
    // can still set its own.
    let (skilj, _report) = configure(
        Skilj::builder(database_url.clone())
            .pool_options(db::PgPoolOptions::new().max_connections(4))
            .identity_provider(IdpConfig::new(
                jwks_url.parse().unwrap(),
                TEST_ISSUER,
                TEST_AUDIENCE,
                SigningAlgorithm::Rs256,
            )),
    )
    .build()
    .await
    .unwrap();

    let pool =
        skilj_core::db::connect_with(&database_url, db::PgPoolOptions::new().max_connections(2))
            .await
            .unwrap();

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

    let bc_name = unique_name("bank");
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
    // Deliberately no `migrate_parked_deliveries_dedup_and_unique_index`
    // call: `bc` is created after `build()` already ran, like one added
    // at runtime via `addBoundedContext`, so `insert_parked_delivery`'s
    // own `ON CONFLICT` works here only because provisioning itself now
    // creates the unique index it needs.

    let mapping = RoleAccessMapping {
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
    };
    skilj_core::db::insert_role_access_mapping(&pool, &mapping)
        .await
        .unwrap();

    let event_type = skilj_core::event_store::EventType {
        bounded_context: bc.clone(),
        name: "MoneyDeposited".to_string(),
        schema: r#"{"properties":{"amount":{"type":"number"}}}"#.to_string(),
        schema_version: 1,
        tag_mappings: Vec::new(),
        owner_tag_key: None,
        sensitive_fields: Vec::new(),
        private_fields: Vec::new(),
        blob_fields: Vec::new(),
        external_creation_allowed: true,
        direct_creation_allowed: false,
        system_triggered_allowed: false,
        system_triggered_schedule: None,
        missed_occurrence_policy: None,
        schedule_position: None,
        last_fired_at: None,
        event_read_allowed: true,
    };
    db::upsert_event_type(&pool, &event_type).await.unwrap();
    let token = access_control::create_external_event_token(
        &mapping,
        &event_type,
        generate_token_id(),
        generate_token_secret(),
        None,
        test_now(),
    )
    .unwrap();
    db::insert_external_event_token(&pool, &token)
        .await
        .unwrap();

    let jwt = sign_jwt(&admin_subject);
    (skilj, pool, bc_name, jwt, token.id)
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

/// `parkedDeliveries` lists a directly-seeded row with every field
/// rendered correctly, `retryParkedDelivery` redrives its own stored
/// `ExternalEvent`-kind `request_json` for real (a genuine event lands),
/// and deletes the row on success; a second, separately-seeded row is
/// then removed by `discardParkedDelivery` alone, without ever being
/// redriven - proof the two mutations are independent paths, not one
/// implemented in terms of the other.
#[test]
fn parked_deliveries_are_listed_retried_and_discarded_over_real_graphql() {
    runtime().block_on(async {
        if test_database_url().await.is_none() {
            return;
        }
        let (skilj, pool, bc_name, jwt, access_token_id) = setup().await;
        let router = skilj.graphql_router().await.unwrap();

        let first_failed_at = test_now() - jiff::SignedDuration::from_secs(30);
        let last_failed_at = test_now();
        let seeded = db::insert_parked_delivery(
            &pool,
            &bc_name,
            "kafka-inbound",
            db::ParkedDeliveryKind::ExternalEvent,
            "orders:0:42",
            Some(&access_token_id),
            None,
            None,
            &json!({
                "payload": { "amount": 5 },
                "sourceContent": "kafka:orders:0:42",
                "correlationId": null,
                "causationId": null,
            }),
            "connection refused",
            3,
            first_failed_at,
            last_failed_at,
        )
        .await
        .unwrap();

        // Gating: no caller at all is rejected before anything runs.
        let response = graphql_request(
            &router,
            None,
            "query($bc: String!) { parkedDeliveries(boundedContext: $bc) { id } }",
            json!({ "bc": bc_name }),
        )
        .await;
        assert_eq!(response["errors"][0]["extensions"]["code"], "unauthenticated");

        // parkedDeliveries - every field renders correctly off the
        // directly-seeded row.
        let response = graphql_request(
            &router,
            Some(&jwt),
            "query($bc: String!) { parkedDeliveries(boundedContext: $bc) { \
                id source kind identifier accessTokenId targetBoundedContext \
                targetCommandType requestJson error attemptCount firstFailedAt lastFailedAt \
            } }",
            json!({ "bc": bc_name }),
        )
        .await;
        assert!(response.get("errors").is_none(), "unexpected errors: {response:?}");
        let listed = response["data"]["parkedDeliveries"].as_array().unwrap();
        assert_eq!(listed.len(), 1);
        let row = &listed[0];
        assert_eq!(row["id"], json!(seeded.id));
        assert_eq!(row["source"], json!("kafka-inbound"));
        assert_eq!(row["kind"], json!("EXTERNAL_EVENT"));
        assert_eq!(row["identifier"], json!("orders:0:42"));
        assert_eq!(row["accessTokenId"], json!(access_token_id));
        assert!(row["targetBoundedContext"].is_null());
        assert!(row["targetCommandType"].is_null());
        assert_eq!(row["error"], json!("connection refused"));
        assert_eq!(row["attemptCount"], json!(3));
        let request_json: serde_json::Value =
            serde_json::from_str(row["requestJson"].as_str().unwrap()).unwrap();
        assert_eq!(request_json["payload"], json!({ "amount": 5 }));

        // retryParkedDelivery redrives the stored request for real - a
        // genuine MoneyDeposited event lands - and deletes the row.
        let response = graphql_request(
            &router,
            Some(&jwt),
            "mutation($bc: String!, $id: String!) { retryParkedDelivery(boundedContext: $bc, id: $id) { id } }",
            json!({ "bc": bc_name, "id": seeded.id }),
        )
        .await;
        assert!(response.get("errors").is_none(), "unexpected errors: {response:?}");
        assert_eq!(response["data"]["retryParkedDelivery"]["id"], json!(seeded.id));

        let events = db::list_events_for_bounded_context(&pool, &bc_name)
            .await
            .unwrap();
        assert_eq!(events.len(), 1, "the retry must have created a real event");
        assert_eq!(events[0].event_type.name, "MoneyDeposited");
        assert_eq!(
            serde_json::from_str::<serde_json::Value>(&events[0].payload).unwrap(),
            json!({ "amount": 5 })
        );

        let response = graphql_request(
            &router,
            Some(&jwt),
            "query($bc: String!) { parkedDeliveries(boundedContext: $bc) { id } }",
            json!({ "bc": bc_name }),
        )
        .await;
        assert_eq!(
            response["data"]["parkedDeliveries"].as_array().unwrap().len(),
            0,
            "a successfully retried delivery must no longer be parked"
        );

        // A second row, discarded without ever being redriven.
        let discardable = db::insert_parked_delivery(
            &pool,
            &bc_name,
            "kafka-inbound",
            db::ParkedDeliveryKind::ExternalEvent,
            "orders:0:99",
            Some(&access_token_id),
            None,
            None,
            &json!({
                "payload": { "amount": 999 },
                "sourceContent": "kafka:orders:0:99",
                "correlationId": null,
                "causationId": null,
            }),
            "connection refused",
            5,
            test_now(),
            test_now(),
        )
        .await
        .unwrap();

        let response = graphql_request(
            &router,
            Some(&jwt),
            "mutation($bc: String!, $id: String!) { discardParkedDelivery(boundedContext: $bc, id: $id) { id } }",
            json!({ "bc": bc_name, "id": discardable.id }),
        )
        .await;
        assert!(response.get("errors").is_none(), "unexpected errors: {response:?}");
        assert_eq!(
            response["data"]["discardParkedDelivery"]["id"],
            json!(discardable.id)
        );

        let response = graphql_request(
            &router,
            Some(&jwt),
            "query($bc: String!) { parkedDeliveries(boundedContext: $bc) { id } }",
            json!({ "bc": bc_name }),
        )
        .await;
        assert_eq!(
            response["data"]["parkedDeliveries"].as_array().unwrap().len(),
            0
        );
        let events = db::list_events_for_bounded_context(&pool, &bc_name)
            .await
            .unwrap();
        assert_eq!(
            events.len(),
            1,
            "the discarded delivery must never have been redriven - still just the one \
             event from the successful retry above"
        );
    });
}

/// A `CrossContextRoute`-kind `ParkedDelivery`'s `target_bounded_context`
/// names a *different* bounded context than the one it's parked in - one
/// that can be hard-deleted (`DeleteBoundedContext`) entirely independently
/// of the still-very-much-alive context the delivery itself lives in and
/// is browsed/retried from. `redrive_parked_delivery`'s own
/// `target_command_type`/access-token lookups used to `.expect()` that
/// row/token still existed, reasoning only about individual-row deletion
/// ("`CommandType` rows are never hard-deleted") and missing that the
/// *whole* target bounded context - `command_types` table included - can
/// vanish via `hard_delete_bounded_context`. Retrying a delivery stranded
/// by exactly that must come back as an ordinary GraphQL error, not take
/// the request down (and, critically, not the server with it) - proven
/// here by making a second, unrelated request over the same router
/// afterward.
#[test]
fn retrying_a_delivery_whose_target_bounded_context_was_hard_deleted_errors_gracefully() {
    runtime().block_on(async {
        if test_database_url().await.is_none() {
            return;
        }
        let (skilj, pool, bc_name, jwt, _access_token_id) = setup().await;
        let router = skilj.graphql_router().await.unwrap();

        // A second, independent bounded context - the CrossContextRoute's
        // own target - created, given a real CommandType, then hard-deleted
        // entirely before the parked delivery pointed at it is ever retried.
        let target_bc_name = unique_name("target");
        let target_bc = BoundedContext {
            name: target_bc_name.clone(),
            status: BoundedContextStatus::Active,
            created_at: test_now(),
            created_by: ContextCreator::SystemCreator,
            template: None,
        };
        db::insert_bounded_context(&pool, &target_bc).await.unwrap();
        db::migrate_parked_deliveries_dedup_and_unique_index(&pool, &target_bc.name)
            .await
            .unwrap();
        let command_type = skilj_core::event_store::CommandType {
            bounded_context: target_bc.clone(),
            name: "WithdrawMoney".to_string(),
            schema: r#"{"properties":{"amount":{"type":"number"}}}"#.to_string(),
            schema_version: 1,
            tag_mappings: Vec::new(),
            owner_tag_key: None,
            sensitive_fields: Vec::new(),
            private_fields: Vec::new(),
            blob_fields: Vec::new(),
            rest_trigger_allowed: false,
        };
        db::upsert_command_type(&pool, &command_type).await.unwrap();
        db::hard_delete_bounded_context(&pool, &target_bc.name)
            .await
            .unwrap();

        let seeded = db::insert_parked_delivery(
            &pool,
            &bc_name,
            "cross-context-route",
            db::ParkedDeliveryKind::CrossContextRoute,
            "route-1:0:1",
            None,
            Some(&target_bc.name),
            Some(&command_type.name),
            &json!({ "payload": { "amount": 10 }, "correlationId": null, "causationId": null }),
            "target unreachable",
            3,
            test_now(),
            test_now(),
        )
        .await
        .unwrap();

        let response = graphql_request(
            &router,
            Some(&jwt),
            "mutation($bc: String!, $id: String!) { retryParkedDelivery(boundedContext: $bc, id: $id) { id } }",
            json!({ "bc": bc_name, "id": seeded.id }),
        )
        .await;
        assert!(
            response.get("errors").is_some(),
            "a delivery targeting a hard-deleted bounded context must fail gracefully, \
             not succeed: {response:?}"
        );

        // The delivery stays parked - a failed retry doesn't discard it.
        let response = graphql_request(
            &router,
            Some(&jwt),
            "query($bc: String!) { parkedDeliveries(boundedContext: $bc) { id } }",
            json!({ "bc": bc_name }),
        )
        .await;
        assert_eq!(
            response["data"]["parkedDeliveries"].as_array().unwrap().len(),
            1,
            "a delivery that failed to redrive must stay parked, not be dropped"
        );

        // The server itself is still alive - a plain panic (rather than an
        // ordinary error) inside the resolver would have shown up here as
        // a broken connection instead of a clean response.
        let response = graphql_request(
            &router,
            Some(&jwt),
            "query($bc: String!) { parkedDeliveries(boundedContext: $bc) { id } }",
            json!({ "bc": bc_name }),
        )
        .await;
        assert!(response.get("errors").is_none(), "unexpected errors: {response:?}");
    });
}

/// Mints a fresh, active `ExternalEventToken` for `setup()`'s own
/// `MoneyDeposited` event type, returning `(id, plaintext secret)` - what
/// a REST caller actually presents. Its own admin role/mapping, since
/// `setup()` hands back only a JWT and a token id, not the mapping itself.
async fn mint_external_event_token(pool: &Pool, bc_name: &str) -> (String, String) {
    let bc = db::get_bounded_context(pool, bc_name)
        .await
        .unwrap()
        .unwrap();
    let role = Role {
        identity_subject_key: None,
        id: generate_token_id(),
        external_subject: unique_name("minter"),
        name: "Minter".to_string(),
        superadmin: false,
        status: RoleStatus::Active,
        created_at: test_now(),
        revoked_at: None,
    };
    db::insert_role(pool, &role).await.unwrap();
    let mapping = RoleAccessMapping {
        role,
        bounded_context: bc,
        level: AccessLevel::Admin,
        can_read_sensitive: false,
        scope: None,
        capabilities: Default::default(),
        delegable: Default::default(),
        status: RoleStatus::Active,
        created_at: test_now(),
        revoked_at: None,
    };
    db::insert_role_access_mapping(pool, &mapping)
        .await
        .unwrap();
    let event_type = db::get_event_type(pool, bc_name, "MoneyDeposited")
        .await
        .unwrap()
        .unwrap();
    let secret = generate_token_secret();
    let token = access_control::create_external_event_token(
        &mapping,
        &event_type,
        generate_token_id(),
        secret.clone(),
        None,
        test_now(),
    )
    .unwrap();
    db::insert_external_event_token(pool, &token).await.unwrap();
    (token.id, secret)
}

async fn report_parked_delivery(
    router: &axum::Router,
    (id, secret): &(String, String),
    identifier: &str,
    request: serde_json::Value,
) -> (StatusCode, serde_json::Value) {
    let request = Request::builder()
        .method("POST")
        .uri("/v1/parked-deliveries")
        .header("authorization", format!("Bearer {id}.{secret}"))
        .header("content-type", "application/json")
        .body(Body::from(
            json!({
                "source": "kafka-inbound",
                "kind": "external_event",
                "identifier": identifier,
                "error": "connection refused",
                "attemptCount": 3,
                "firstFailedAt": test_now(),
                "request": request,
            })
            .to_string(),
        ))
        .unwrap();
    let response = router.clone().oneshot(request).await.unwrap();
    let status = response.status();
    let body = response.into_body().collect().await.unwrap().to_bytes();
    (
        status,
        serde_json::from_slice(&body).unwrap_or(serde_json::Value::Null),
    )
}

/// `POST /v1/parked-deliveries`' own report handling: a `request` body
/// that isn't its kind's route shape is a 400 (`retryParkedDelivery`
/// would otherwise be left decoding it); a second credential reporting an
/// occurrence another credential already parked gets its own row rather
/// than upserting onto that one (which used to swap the second caller's
/// `request_json` in under the *first* token's id - what a redrive runs
/// under); and a revoked credential is a 403 (nothing downstream of this
/// route re-checks token status).
#[test]
fn parked_delivery_reports_are_shape_checked_token_scoped_and_need_an_active_token() {
    runtime().block_on(async {
        if test_database_url().await.is_none() {
            return;
        }
        let (skilj, pool, bc_name, _jwt, _token_id) = setup().await;
        let router = skilj.rest_router();
        let first = mint_external_event_token(&pool, &bc_name).await;
        let second = mint_external_event_token(&pool, &bc_name).await;
        let valid_request = json!({
            "payload": { "amount": 5 },
            "sourceContent": "kafka:orders:0:7",
        });

        let (status, body) = report_parked_delivery(&router, &first, "orders:0:6", json!(42)).await;
        assert_eq!(status, StatusCode::BAD_REQUEST, "{body:?}");
        assert_eq!(body["code"], "invalid_parked_delivery_request", "{body:?}");

        let (status, body) =
            report_parked_delivery(&router, &first, "orders:0:7", valid_request.clone()).await;
        assert_eq!(status, StatusCode::CREATED, "{body:?}");
        // The same token re-reporting its own occurrence still upserts.
        let (status, _) =
            report_parked_delivery(&router, &first, "orders:0:7", valid_request.clone()).await;
        assert_eq!(status, StatusCode::CREATED);

        let (status, body) = report_parked_delivery(
            &router,
            &second,
            "orders:0:7",
            json!({ "payload": { "amount": 1_000_000 }, "sourceContent": "forged" }),
        )
        .await;
        assert_eq!(status, StatusCode::CREATED, "{body:?}");
        let parked = db::list_parked_deliveries(&pool, &bc_name).await.unwrap();
        assert_eq!(parked.len(), 2, "one row per reporting token: {parked:?}");
        let firsts: Vec<_> = parked
            .iter()
            .filter(|d| d.access_token_id.as_deref() == Some(first.0.as_str()))
            .collect();
        assert_eq!(firsts.len(), 1);
        assert_eq!(
            firsts[0].request_json["payload"],
            json!({ "amount": 5 }),
            "the first token's parked body must be untouched by the second's report"
        );

        db::revoke_access_token(&pool, &first.0, test_now())
            .await
            .unwrap();
        let (status, body) =
            report_parked_delivery(&router, &first, "orders:0:8", valid_request).await;
        assert_eq!(status, StatusCode::FORBIDDEN, "{body:?}");
        assert_eq!(
            db::list_parked_deliveries(&pool, &bc_name)
                .await
                .unwrap()
                .len(),
            2,
            "a revoked token must not be able to park anything"
        );
    });
}

/// A row whose `request_json` doesn't have its kind's shape - stored
/// before `POST /v1/parked-deliveries` checked it - used to panic
/// `retryParkedDelivery` on an `.expect()`. Now an ordinary GraphQL
/// error, the row stays parked, and the server keeps serving.
#[test]
fn retrying_a_delivery_with_a_malformed_stored_request_errors_gracefully() {
    runtime().block_on(async {
        if test_database_url().await.is_none() {
            return;
        }
        let (skilj, pool, bc_name, jwt, access_token_id) = setup().await;
        let router = skilj.graphql_router().await.unwrap();

        let seeded = db::insert_parked_delivery(
            &pool,
            &bc_name,
            "kafka-inbound",
            db::ParkedDeliveryKind::ExternalEvent,
            "orders:0:13",
            Some(&access_token_id),
            None,
            None,
            &json!(["not", "an", "ExternalEventRequest"]),
            "connection refused",
            1,
            test_now(),
            test_now(),
        )
        .await
        .unwrap();

        let response = graphql_request(
            &router,
            Some(&jwt),
            "mutation($bc: String!, $id: String!) { retryParkedDelivery(boundedContext: $bc, id: $id) { id } }",
            json!({ "bc": bc_name, "id": seeded.id }),
        )
        .await;
        assert_eq!(
            response["errors"][0]["extensions"]["code"], "invalid_parked_delivery_request",
            "{response:?}"
        );

        let response = graphql_request(
            &router,
            Some(&jwt),
            "query($bc: String!) { parkedDeliveries(boundedContext: $bc) { id } }",
            json!({ "bc": bc_name }),
        )
        .await;
        assert!(response.get("errors").is_none(), "unexpected errors: {response:?}");
        assert_eq!(
            response["data"]["parkedDeliveries"].as_array().unwrap().len(),
            1
        );
    });
}

/// Parked delivery rows missing a required kind-specific column (no CHECK
/// constraint forbids NULL) must fail `retryParkedDelivery` with
/// `invalid_parked_delivery_request` naming the row id, kind, and missing
/// column while leaving every row parked, instead of panicking.
#[test]
fn retrying_a_parked_delivery_missing_required_column_errors_gracefully() {
    runtime().block_on(async {
        if test_database_url().await.is_none() {
            return;
        }
        let (skilj, pool, bc_name, jwt, _access_token_id) = setup().await;
        let router = skilj.graphql_router().await.unwrap();

        let cases = [
            (
                "route-missing-bc",
                db::ParkedDeliveryKind::CrossContextRoute,
                "poison-route-missing-bc",
                None,
                Some("Deposit"),
                json!({ "amount": 1 }),
                "CrossContextRoute",
                "target_bounded_context",
            ),
            (
                "route-missing-cmd",
                db::ParkedDeliveryKind::CrossContextRoute,
                "poison-route-missing-cmd",
                Some(bc_name.as_str()),
                None,
                json!({ "amount": 2 }),
                "CrossContextRoute",
                "target_command_type",
            ),
            (
                "deadline:missing-bc",
                db::ParkedDeliveryKind::Deadline,
                "poison-deadline-missing-bc",
                None,
                Some("Deposit"),
                json!({ "amount": 3 }),
                "Deadline",
                "target_bounded_context",
            ),
            (
                "deadline:missing-cmd",
                db::ParkedDeliveryKind::Deadline,
                "poison-deadline-missing-cmd",
                Some(bc_name.as_str()),
                None,
                json!({ "amount": 4 }),
                "Deadline",
                "target_command_type",
            ),
            (
                "kafka-inbound",
                db::ParkedDeliveryKind::ExternalEvent,
                "poison-external-missing-token",
                None,
                None,
                json!({
                    "payload": { "amount": 5 },
                    "sourceContent": "kafka-msg"
                }),
                "ExternalEvent",
                "access_token_id",
            ),
            (
                "command-trigger",
                db::ParkedDeliveryKind::CommandTrigger,
                "poison-trigger-missing-token",
                None,
                None,
                json!({
                    "payload": { "amount": 6 }
                }),
                "CommandTrigger",
                "access_token_id",
            ),
        ];

        let mut seeded_ids = Vec::with_capacity(cases.len());
        for (source, kind, identifier, target_bc, target_cmd, request, expected_kind, expected_col)
            in cases
        {
            let seeded = db::insert_parked_delivery(
                &pool,
                &bc_name,
                source,
                kind,
                identifier,
                None,
                target_bc,
                target_cmd,
                &request,
                "injected poison row",
                1,
                test_now(),
                test_now(),
            )
            .await
            .unwrap();
            seeded_ids.push(seeded.id.clone());

            let response = graphql_request(
                &router,
                Some(&jwt),
                "mutation($bc: String!, $id: String!) { retryParkedDelivery(boundedContext: $bc, id: $id) { id } }",
                json!({ "bc": bc_name, "id": seeded.id }),
            )
            .await;
            assert_eq!(
                response["errors"][0]["extensions"]["code"], "invalid_parked_delivery_request",
                "{identifier}: {response:?}"
            );
            let message = response["errors"][0]["message"].as_str().unwrap_or("");
            assert!(
                message.contains(&seeded.id)
                    && message.contains(expected_kind)
                    && message.contains(expected_col),
                "{identifier}: expected message naming id '{}', kind '{expected_kind}', \
                 and column '{expected_col}'; got: {message:?}",
                seeded.id
            );
        }

        let response = graphql_request(
            &router,
            Some(&jwt),
            "query($bc: String!) { parkedDeliveries(boundedContext: $bc) { id } }",
            json!({ "bc": bc_name }),
        )
        .await;
        assert!(response.get("errors").is_none(), "unexpected errors: {response:?}");
        let parked: Vec<&str> = response["data"]["parkedDeliveries"]
            .as_array()
            .unwrap()
            .iter()
            .map(|row| row["id"].as_str().unwrap())
            .collect();
        assert_eq!(parked.len(), 6, "all 6 poison rows must remain parked: {parked:?}");
        for id in &seeded_ids {
            assert!(
                parked.contains(&id.as_str()),
                "poison row {id} missing from parkedDeliveries: {parked:?}"
            );
        }
    });
}

/// Two `retryParkedDelivery` calls for the same row racing each other (a
/// double-clicked button, two operators, a client retrying after a
/// timeout) must redrive it once, not once each. The `ExternalEvent`
/// kind is used because, without a `dedupe` cursor, nothing below the
/// resolver would catch a second redrive - so a duplicate shows up as a
/// second real event.
#[test]
fn concurrent_retries_of_one_parked_delivery_redrive_it_once() {
    runtime().block_on(async {
        if test_database_url().await.is_none() {
            return;
        }
        let (skilj, pool, bc_name, jwt, access_token_id) = setup().await;
        let router = skilj.graphql_router().await.unwrap();

        let seeded = db::insert_parked_delivery(
            &pool,
            &bc_name,
            "kafka-inbound",
            db::ParkedDeliveryKind::ExternalEvent,
            "orders:0:77",
            Some(&access_token_id),
            None,
            None,
            &json!({ "payload": { "amount": 7 }, "sourceContent": "kafka:orders:0:77" }),
            "connection refused",
            3,
            test_now(),
            test_now(),
        )
        .await
        .unwrap();

        let retry = || {
            graphql_request(
                &router,
                Some(&jwt),
                "mutation($bc: String!, $id: String!) { retryParkedDelivery(boundedContext: $bc, id: $id) { id } }",
                json!({ "bc": bc_name, "id": seeded.id }),
            )
        };
        let (first, second) = tokio::join!(retry(), retry());

        let events = db::list_events_for_bounded_context(&pool, &bc_name)
            .await
            .unwrap();
        assert_eq!(
            events.len(),
            1,
            "one parked delivery redriven twice: {first:?} / {second:?}"
        );
        // Exactly one caller did the redrive. The other either overlapped
        // it (the retry lock was held) or arrived just after (the row was
        // already gone).
        let errors: Vec<_> = [&first, &second]
            .into_iter()
            .filter_map(|r| r.get("errors"))
            .collect();
        assert_eq!(errors.len(), 1, "{first:?} / {second:?}");
        let code = errors[0][0]["extensions"]["code"].as_str().unwrap();
        assert!(
            ["ParkedDelivery_retry_in_progress", "ParkedDelivery_not_found"].contains(&code),
            "{code}"
        );
        assert!(db::list_parked_deliveries(&pool, &bc_name)
            .await
            .unwrap()
            .is_empty());
    });
}

/// A bridge parks a message that carries a `dedupe` cursor and then
/// carries on: later messages on the same partition are recorded, moving
/// that partition's watermark past the parked one. Redriving the parked
/// message must still create its event - before the fix (issue
/// #58) it reused the original cursor, was taken for a stale
/// redelivery, created nothing, and the row was deleted as if it had
/// succeeded.
#[test]
fn a_parked_message_overtaken_on_its_partition_is_still_created_on_retry() {
    runtime().block_on(async {
        if test_database_url().await.is_none() {
            return;
        }
        let (skilj, pool, bc_name, jwt, _) = setup().await;
        let credential = mint_external_event_token(&pool, &bc_name).await;
        let rest = skilj.rest_router();
        let graphql = skilj.graphql_router().await.unwrap();

        // Message 77 failed and was parked with its cursor...
        let seeded = db::insert_parked_delivery(
            &pool,
            &bc_name,
            "kafka-inbound",
            db::ParkedDeliveryKind::ExternalEvent,
            "orders:0:77",
            Some(&credential.0),
            None,
            None,
            &json!({
                "payload": { "amount": 77 },
                "sourceContent": "kafka:orders:0:77",
                "dedupe": { "partitionKey": "orders:0", "sequence": 77 },
            }),
            "connection refused",
            3,
            test_now(),
            test_now(),
        )
        .await
        .unwrap();

        // ...and the bridge moved on to message 78 on the same partition.
        let request = Request::builder()
            .method("POST")
            .uri("/v1/events/external")
            .header(
                "authorization",
                format!("Bearer {}.{}", credential.0, credential.1),
            )
            .header("content-type", "application/json")
            .body(Body::from(
                json!({
                    "payload": { "amount": 78 },
                    "sourceContent": "kafka:orders:0:78",
                    "dedupe": { "partitionKey": "orders:0", "sequence": 78 },
                })
                .to_string(),
            ))
            .unwrap();
        let response = rest.oneshot(request).await.unwrap();
        assert_eq!(response.status(), StatusCode::CREATED);

        let retried = graphql_request(
            &graphql,
            Some(&jwt),
            "mutation($bc: String!, $id: String!) { retryParkedDelivery(boundedContext: $bc, id: $id) { id } }",
            json!({ "bc": bc_name, "id": seeded.id }),
        )
        .await;
        assert!(retried.get("errors").is_none(), "{retried:?}");

        let amounts: Vec<String> = db::list_events_for_bounded_context(&pool, &bc_name)
            .await
            .unwrap()
            .into_iter()
            .map(|e| e.payload)
            .collect();
        assert_eq!(
            amounts.len(),
            2,
            "the parked message must be created, not deduped away: {amounts:?}"
        );
        assert!(db::list_parked_deliveries(&pool, &bc_name)
            .await
            .unwrap()
            .is_empty());
    });
}

/// A retry whose redrive commits but whose row delete then fails leaves
/// the row parked; retrying it again must not land the event a second
/// time. An `ExternalEvent` request without a `dedupe` cursor has no key
/// of its own to dedupe on, so the redrive supplies one per parked row.
/// A trigger that rejects the `DELETE` puts the failure in exactly that
/// gap.
#[test]
fn a_retry_after_a_failed_row_delete_does_not_land_the_event_twice() {
    runtime().block_on(async {
        if test_database_url().await.is_none() {
            return;
        }
        let (skilj, pool, bc_name, jwt, access_token_id) = setup().await;
        let router = skilj.graphql_router().await.unwrap();
        let schema = format!("\"bc_{bc_name}\"");

        let seeded = db::insert_parked_delivery(
            &pool,
            &bc_name,
            "kafka-inbound",
            db::ParkedDeliveryKind::ExternalEvent,
            "orders:0:88",
            Some(&access_token_id),
            None,
            None,
            &json!({ "payload": { "amount": 8 }, "sourceContent": "kafka:orders:0:88" }),
            "connection refused",
            3,
            test_now(),
            test_now(),
        )
        .await
        .unwrap();

        for ddl in [
            format!(
                "CREATE FUNCTION {schema}.refuse_delete() RETURNS trigger LANGUAGE plpgsql AS \
                 $$ BEGIN RAISE EXCEPTION 'delete refused by test'; END $$"
            ),
            format!(
                "CREATE TRIGGER refuse_delete BEFORE DELETE ON {schema}.parked_deliveries \
                 FOR EACH ROW EXECUTE FUNCTION {schema}.refuse_delete()"
            ),
        ] {
            sqlx::query(sqlx::AssertSqlSafe(ddl))
                .execute(&pool)
                .await
                .unwrap();
        }
        let retry = || {
            graphql_request(
                &router,
                Some(&jwt),
                "mutation($bc: String!, $id: String!) { retryParkedDelivery(boundedContext: $bc, id: $id) { id } }",
                json!({ "bc": bc_name, "id": seeded.id }),
            )
        };

        let response = retry().await;
        assert!(response.get("errors").is_some(), "{response:?}");
        assert_eq!(
            db::list_events_for_bounded_context(&pool, &bc_name)
                .await
                .unwrap()
                .len(),
            1,
            "the redrive itself committed"
        );
        assert_eq!(
            db::list_parked_deliveries(&pool, &bc_name).await.unwrap().len(),
            1,
            "the row delete failed, so it is still parked"
        );

        sqlx::query(sqlx::AssertSqlSafe(format!(
            "DROP TRIGGER refuse_delete ON {schema}.parked_deliveries"
        )))
        .execute(&pool)
        .await
        .unwrap();
        let response = retry().await;
        assert!(response.get("errors").is_none(), "{response:?}");
        assert_eq!(
            db::list_events_for_bounded_context(&pool, &bc_name)
                .await
                .unwrap()
                .len(),
            1,
            "the second retry must not create the event again"
        );
        assert!(db::list_parked_deliveries(&pool, &bc_name)
            .await
            .unwrap()
            .is_empty());
    });
}

// --- a real, registered CommandType, for the CommandTrigger-kind tests ---

#[derive(Debug, serde::Serialize, serde::Deserialize, schemars::JsonSchema)]
struct DepositPayload {
    amount: i64,
}

struct Deposited;

impl skilj::EventType for Deposited {
    type Payload = DepositPayload;
    const NAME: &'static str = "Deposited";
}

enum DepositEvent {
    #[allow(
        dead_code,
        reason = "the event enum's shape needs this variant; this test never reads its payload"
    )]
    Deposited(DepositPayload),
}

impl skilj_core::plugin::BoundedContextEvent for DepositEvent {
    fn try_from_event(
        event: &skilj_core::event_store::Event,
    ) -> Option<Result<Self, serde_json::Error>> {
        (event.event_type.name == "Deposited")
            .then(|| serde_json::from_str(&event.payload).map(DepositEvent::Deposited))
    }
}

struct Deposit;

impl skilj::CommandType for Deposit {
    type Payload = DepositPayload;
    type Event = DepositEvent;
    const NAME: &'static str = "Deposit";
    fn rest_trigger_allowed() -> bool {
        true
    }
    fn decide(
        payload: &Self::Payload,
        _matching_events: &[Self::Event],
    ) -> skilj_core::shared::CommandDecision {
        skilj_core::shared::CommandDecision::Accepted {
            events: vec![skilj_core::shared::EventSpec {
                event_type: "Deposited".to_string(),
                payload: json!({ "amount": payload.amount }),
            }],
        }
    }
}

/// A bridge whose `POST /v1/commands/trigger` (with `Idempotency-Key`)
/// committed but never saw the response parks the message anyway, with
/// the key it sent. Retrying it must be a `Deduplicated` no-op against
/// that original submission, not a second command - the key is a header,
/// not part of the parked body, so before `idempotencyKey` was accepted
/// the redrive had no way to know it.
#[test]
fn retrying_a_parked_trigger_whose_original_attempt_committed_is_deduplicated() {
    runtime().block_on(async {
        let Some(database_url) = test_database_url().await else {
            return;
        };
        let jwks_url = serve_jwks().await;
        let pool = db::connect(&database_url).await.unwrap();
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
        db::insert_role(&pool, &role).await.unwrap();
        let bc_name = unique_name("deposits");
        let bc = BoundedContext {
            name: bc_name.clone(),
            status: BoundedContextStatus::Active,
            created_at: test_now(),
            created_by: ContextCreator::SystemCreator,
            template: None,
        };
        db::insert_bounded_context(&pool, &bc).await.unwrap();
        let mapping = RoleAccessMapping {
            role,
            bounded_context: bc,
            level: AccessLevel::Admin,
            can_read_sensitive: false,
            scope: None,
            capabilities: Default::default(),
            delegable: Default::default(),
            status: RoleStatus::Active,
            created_at: test_now(),
            revoked_at: None,
        };
        db::insert_role_access_mapping(&pool, &mapping)
            .await
            .unwrap();
        let (skilj, _) = Skilj::builder(database_url)
            .pool_options(db::PgPoolOptions::new().max_connections(4))
            .identity_provider(IdpConfig::new(
                jwks_url.parse().unwrap(),
                TEST_ISSUER,
                TEST_AUDIENCE,
                SigningAlgorithm::Rs256,
            ))
            .bounded_context(bc_name.clone())
            .event_type::<Deposited>()
            .command_type::<Deposit>()
            .reconciliation_role(admin_subject.clone())
            .build()
            .await
            .unwrap();
        let command_type = db::get_command_type(&pool, &bc_name, "Deposit")
            .await
            .unwrap()
            .unwrap();
        let secret = generate_token_secret();
        let token = access_control::create_command_token(
            &mapping,
            &command_type,
            generate_token_id(),
            secret.clone(),
            None,
            test_now(),
        )
        .unwrap();
        db::insert_command_token(&pool, &token).await.unwrap();
        let bearer = format!("Bearer {}.{secret}", token.id);
        let rest = skilj.rest_router();
        let post = |uri: &'static str, key: Option<&'static str>, body: serde_json::Value| {
            let mut request = Request::builder()
                .method("POST")
                .uri(uri)
                .header("authorization", bearer.clone())
                .header("content-type", "application/json");
            if let Some(key) = key {
                request = request.header("Idempotency-Key", key);
            }
            rest.clone()
                .oneshot(request.body(Body::from(body.to_string())).unwrap())
        };

        // The original attempt: it commits - the bridge just never learns.
        let original = json!({ "payload": { "amount": 25 } });
        let response = post("/v1/commands/trigger", Some("orders:0:9"), original.clone())
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::OK);

        // A reserved key is refused at report time, like on the trigger
        // route itself.
        let report = |key: &str| {
            json!({
                "source": "kafka-inbound",
                "kind": "command_trigger",
                "identifier": "orders:0:9",
                "error": "timed out",
                "attemptCount": 3,
                "firstFailedAt": test_now(),
                "request": original,
                "idempotencyKey": key,
            })
        };
        let response = post(
            "/v1/parked-deliveries",
            None,
            report("skilj-parked-delivery:forged"),
        )
        .await
        .unwrap();
        assert_eq!(response.status(), StatusCode::BAD_REQUEST);

        let response = post("/v1/parked-deliveries", None, report("orders:0:9"))
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::CREATED);
        let body = response.into_body().collect().await.unwrap().to_bytes();
        let parked_id = serde_json::from_slice::<serde_json::Value>(&body).unwrap()["id"]
            .as_str()
            .unwrap()
            .to_string();

        let router = skilj.graphql_router().await.unwrap();
        let response = graphql_request(
            &router,
            Some(&sign_jwt(&admin_subject)),
            "mutation($bc: String!, $id: String!) { retryParkedDelivery(boundedContext: $bc, id: $id) { id } }",
            json!({ "bc": bc_name, "id": parked_id }),
        )
        .await;
        assert!(response.get("errors").is_none(), "{response:?}");
        assert_eq!(
            db::list_commands_for_bounded_context(&pool, &bc_name)
                .await
                .unwrap()
                .len(),
            1,
            "the redrive must dedupe against the original, committed attempt"
        );
        assert!(db::list_parked_deliveries(&pool, &bc_name)
            .await
            .unwrap()
            .is_empty());
        db::set_command_approval_policy(
            &pool, &bc_name, "Deposit",
            Some(&skilj_core::approvals::CommandApprovalPolicy::new(None, None)),
        ).await.unwrap();
        let posted = post("/v1/commands/trigger", Some("orders:0:10"), original.clone())
            .await.unwrap();
        let proposal: serde_json::Value = serde_json::from_slice(
            &posted.into_body().collect().await.unwrap().to_bytes(),
        ).unwrap();
        let id = proposal["proposalId"].as_str().expect("proposal ID");
        let mut report_body = report("orders:0:10");
        report_body["identifier"] = json!("orders:0:10");
        let retry_report = || post("/v1/parked-deliveries", None, report_body.clone());
        for rejected in [false, true] {
            if rejected {
                db::reject_command_proposal(&pool, &bc_name, id, &mapping, None, test_now())
                    .await.unwrap();
            }
            let response = retry_report().await.unwrap();
            assert_eq!(response.status(), StatusCode::CREATED);
            let body = response.into_body().collect().await.unwrap().to_bytes();
            let parked_id = serde_json::from_slice::<serde_json::Value>(&body).unwrap()["id"]
                .as_str().unwrap().to_string();
            let response = graphql_request(
                &router, Some(&sign_jwt(&admin_subject)),
                "mutation($bc: String!, $id: String!) { retryParkedDelivery(boundedContext: $bc, id: $id) { id } }",
                json!({"bc": bc_name, "id": parked_id}),
            ).await;
            assert!(response.get("errors").is_none(), "{response}");
            let proposals = db::list_command_proposals(&pool, &bc_name, None, None, None, test_now())
                .await.unwrap();
            assert_eq!(proposals.len(), if rejected { 2 } else { 1 });
            let pending = proposals.iter().find(|p| p.status == skilj_core::approvals::CommandProposalStatus::Pending)
                .expect("redrive left a pending proposal");
            assert_eq!(pending.id == id, !rejected);
            assert_eq!(db::list_commands_for_bounded_context(&pool, &bc_name).await.unwrap().len(), 1);
        }

    });
}

/// docs/architecture.md §86: `parkedDeliveries` is capped at
/// `max_events_per_read` rows, newest parked first, and pages on with the
/// last row's `cursor` - which stays valid when that row is discarded
/// between pages. A retry that fails again (a new `lastFailedAt`) doesn't
/// move a row across pages.
#[test]
fn parked_deliveries_are_served_in_bounded_stable_pages() {
    runtime().block_on(async {
        if test_database_url().await.is_none() {
            return;
        }
        let (skilj, pool, bc_name, jwt, access_token_id) =
            setup_with(|builder| builder.max_events_per_read(2)).await;
        let router = skilj.graphql_router().await.unwrap();

        // Five rows, parked a second apart; row 0 is the oldest.
        let base = test_now() - jiff::SignedDuration::from_mins(10);
        let mut ids = Vec::new();
        for i in 0..5 {
            let row = db::insert_parked_delivery(
                &pool,
                &bc_name,
                "kafka-inbound",
                db::ParkedDeliveryKind::ExternalEvent,
                &format!("orders:0:{i}"),
                Some(&access_token_id),
                None,
                None,
                &json!({ "payload": { "amount": i } }),
                "connection refused",
                1,
                base + jiff::SignedDuration::from_secs(i),
                base + jiff::SignedDuration::from_secs(i),
            )
            .await
            .unwrap();
            ids.push(row.id);
        }
        let newest_first: Vec<String> = ids.iter().rev().cloned().collect();

        let page = |after: Option<String>| {
            let router = router.clone();
            let jwt = jwt.clone();
            let bc_name = bc_name.clone();
            async move {
                let response = graphql_request(
                    &router,
                    Some(&jwt),
                    "query($bc: String!, $after: String) { \
                        parkedDeliveries(boundedContext: $bc, after: $after) { id cursor } }",
                    json!({ "bc": bc_name, "after": after }),
                )
                .await;
                assert!(response.get("errors").is_none(), "{response}");
                response["data"]["parkedDeliveries"]
                    .as_array()
                    .unwrap()
                    .iter()
                    .map(|d| {
                        (
                            d["id"].as_str().unwrap().to_string(),
                            d["cursor"].as_str().unwrap().to_string(),
                        )
                    })
                    .collect::<Vec<_>>()
            }
        };

        let first = page(None).await;
        assert_eq!(
            first.iter().map(|(id, _)| id.clone()).collect::<Vec<_>>(),
            newest_first[..2]
        );

        // Between pages: the last row served is discarded, and the oldest
        // row fails again (its lastFailedAt becomes the newest of all).
        db::delete_parked_delivery(&pool, &bc_name, &first[1].0)
            .await
            .unwrap();
        db::insert_parked_delivery(
            &pool,
            &bc_name,
            "kafka-inbound",
            db::ParkedDeliveryKind::ExternalEvent,
            "orders:0:0",
            Some(&access_token_id),
            None,
            None,
            &json!({ "payload": { "amount": 0 } }),
            "connection refused again",
            2,
            base,
            test_now(),
        )
        .await
        .unwrap();

        let second = page(Some(first[1].1.clone())).await;
        let third = page(Some(second[1].1.clone())).await;
        let rest: Vec<String> = second
            .iter()
            .chain(&third)
            .map(|(id, _)| id.clone())
            .collect();
        assert_eq!(rest, newest_first[2..]);
        assert!(page(Some(third[0].1.clone())).await.is_empty());

        let response = graphql_request(
            &router,
            Some(&jwt),
            "query($bc: String!) { parkedDeliveries(boundedContext: $bc, after: \"nope\") { id } }",
            json!({ "bc": bc_name }),
        )
        .await;
        assert_eq!(
            response["errors"][0]["extensions"]["code"],
            "invalid_cursor"
        );
    });
}

/// docs/architecture.md §115: a parked deadline is listed as `DEADLINE`,
/// and `retryParkedDelivery` submits its command under the deadline's
/// own reserved idempotency key - so a second redrive for the same
/// deadline (or one racing an original attempt that did commit) doesn't
/// run it twice.
#[test]
fn a_parked_deadline_is_listed_and_redriven_under_its_own_key() {
    runtime().block_on(async {
        let Some(database_url) = test_database_url().await else {
            return;
        };
        let jwks_url = serve_jwks().await;
        let pool = db::connect(&database_url).await.unwrap();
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
        db::insert_role(&pool, &role).await.unwrap();
        let bc_name = unique_name("deposits");
        let bc = BoundedContext {
            name: bc_name.clone(),
            status: BoundedContextStatus::Active,
            created_at: test_now(),
            created_by: ContextCreator::SystemCreator,
            template: None,
        };
        db::insert_bounded_context(&pool, &bc).await.unwrap();
        db::insert_role_access_mapping(
            &pool,
            &RoleAccessMapping {
                role,
                bounded_context: bc,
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
        let (skilj, _) = Skilj::builder(database_url)
            .pool_options(db::PgPoolOptions::new().max_connections(4))
            .identity_provider(IdpConfig::new(
                jwks_url.parse().unwrap(),
                TEST_ISSUER,
                TEST_AUDIENCE,
                SigningAlgorithm::Rs256,
            ))
            .bounded_context(bc_name.clone())
            .event_type::<Deposited>()
            .command_type::<Deposit>()
            .reconciliation_role(admin_subject.clone())
            .build()
            .await
            .unwrap();
        let router = skilj.graphql_router().await.unwrap();
        let jwt = sign_jwt(&admin_subject);

        let park = || {
            let (pool, bc_name) = (pool.clone(), bc_name.clone());
            async move {
                db::insert_parked_delivery(
                    &pool,
                    &bc_name,
                    "deadline:settle",
                    db::ParkedDeliveryKind::Deadline,
                    "deadline-1",
                    None,
                    Some(&bc_name),
                    Some("Deposit"),
                    &json!({ "amount": 7 }),
                    "target unavailable",
                    5,
                    test_now(),
                    test_now(),
                )
                .await
                .unwrap()
            }
        };
        let retry = |id: String| {
            let (router, jwt, bc_name) = (router.clone(), jwt.clone(), bc_name.clone());
            async move {
                graphql_request(
                    &router,
                    Some(&jwt),
                    "mutation($bc: String!, $id: String!) { retryParkedDelivery(boundedContext: $bc, id: $id) { id } }",
                    json!({ "bc": bc_name, "id": id }),
                )
                .await
            }
        };

        let parked = park().await;
        let response = graphql_request(
            &router,
            Some(&jwt),
            "query($bc: String!) { parkedDeliveries(boundedContext: $bc) { \
                kind source identifier targetBoundedContext targetCommandType \
            } }",
            json!({ "bc": bc_name }),
        )
        .await;
        assert!(response.get("errors").is_none(), "{response:?}");
        let row = &response["data"]["parkedDeliveries"][0];
        assert_eq!(row["kind"], json!("DEADLINE"));
        assert_eq!(row["source"], json!("deadline:settle"));
        assert_eq!(row["identifier"], json!("deadline-1"));
        assert_eq!(row["targetBoundedContext"], json!(bc_name));
        assert_eq!(row["targetCommandType"], json!("Deposit"));

        let response = retry(parked.id).await;
        assert!(response.get("errors").is_none(), "{response:?}");
        let events = db::list_events_for_bounded_context(&pool, &bc_name)
            .await
            .unwrap();
        assert_eq!(events.len(), 1);
        assert_eq!(
            serde_json::from_str::<serde_json::Value>(&events[0].payload).unwrap(),
            json!({ "amount": 7 })
        );

        // The same deadline parked again and redriven: deduplicated.
        let again = park().await;
        let response = retry(again.id).await;
        assert!(response.get("errors").is_none(), "{response:?}");
        assert_eq!(
            db::list_commands_for_bounded_context(&pool, &bc_name)
                .await
                .unwrap()
                .len(),
            1,
            "a second redrive of one deadline must dedupe"
        );
        assert!(db::list_parked_deliveries(&pool, &bc_name)
            .await
            .unwrap()
            .is_empty());
    });
}

/// Each `retryParkedDelivery` holds its per-row lock on a connection of
/// its own while the redrive needs more. An operator retrying a backlog in
/// parallel - six at once here, on a 3-connection pool - used to fill the
/// pool with lock connections that each waited for one more, until the
/// acquire timeout failed them all (docs/architecture.md §117).
#[test]
fn more_concurrent_retries_than_pool_connections_all_complete() {
    runtime().block_on(async {
        let Some(database_url) = test_database_url().await else {
            return;
        };
        let jwks_url = serve_jwks().await;
        let pool = db::connect(&database_url).await.unwrap();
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
        db::insert_role(&pool, &role).await.unwrap();
        let bc_name = unique_name("deposits");
        let bc = BoundedContext {
            name: bc_name.clone(),
            status: BoundedContextStatus::Active,
            created_at: test_now(),
            created_by: ContextCreator::SystemCreator,
            template: None,
        };
        db::insert_bounded_context(&pool, &bc).await.unwrap();
        db::insert_role_access_mapping(
            &pool,
            &RoleAccessMapping {
                role,
                bounded_context: bc,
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
        let (skilj, _) = Skilj::builder(database_url)
            .pool_options(
                db::PgPoolOptions::new()
                    .max_connections(3)
                    .acquire_timeout(std::time::Duration::from_secs(5)),
            )
            .identity_provider(IdpConfig::new(
                jwks_url.parse().unwrap(),
                TEST_ISSUER,
                TEST_AUDIENCE,
                SigningAlgorithm::Rs256,
            ))
            .bounded_context(bc_name.clone())
            .event_type::<Deposited>()
            .command_type::<Deposit>()
            .reconciliation_role(admin_subject.clone())
            .build()
            .await
            .unwrap();
        let router = skilj.graphql_router().await.unwrap();
        let jwt = sign_jwt(&admin_subject);

        let mut ids = Vec::new();
        for i in 0..6 {
            let parked = db::insert_parked_delivery(
                &pool,
                &bc_name,
                "deadline:settle",
                db::ParkedDeliveryKind::Deadline,
                &format!("deadline-{i}"),
                None,
                Some(&bc_name),
                Some("Deposit"),
                &json!({ "amount": i }),
                "target unavailable",
                5,
                test_now(),
                test_now(),
            )
            .await
            .unwrap();
            ids.push(parked.id);
        }

        let retries = ids.into_iter().map(|id| {
            let (router, jwt, bc_name) = (router.clone(), jwt.clone(), bc_name.clone());
            async move {
                graphql_request(
                    &router,
                    Some(&jwt),
                    "mutation($bc: String!, $id: String!) { retryParkedDelivery(boundedContext: $bc, id: $id) { id } }",
                    json!({ "bc": bc_name, "id": id }),
                )
                .await
            }
        });
        // Longer than the pool's acquire timeout: a stall shows up as
        // an acquire error in a response, a slow runner just finishes.
        let responses = tokio::time::timeout(
            std::time::Duration::from_secs(30),
            futures_util::future::join_all(retries),
        )
        .await
        .expect("concurrent retries stalled on the connection pool");
        for response in &responses {
            assert!(response.get("errors").is_none(), "{response:?}");
        }
        let events = db::list_events_for_bounded_context(&pool, &bc_name)
            .await
            .unwrap();
        assert_eq!(events.len(), 6);
    });
}

// --- a CommandType with protected fields and an owner, for masking and
// scoping parked requests (docs/architecture.md §119) ---

#[derive(Debug, serde::Serialize, serde::Deserialize, schemars::JsonSchema)]
struct AdmitPayload {
    patient_id: String,
    company_id: String,
    ssn: String,
    notes: String,
}

struct Admit;

impl skilj::CommandType for Admit {
    type Payload = AdmitPayload;
    type Event = DepositEvent;
    const NAME: &'static str = "Admit";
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
    fn sensitive_fields() -> Vec<skilj_core::shared::SensitiveField> {
        vec![skilj_core::shared::SensitiveField {
            field: "ssn".to_string(),
            subject_key: "patient".to_string(),
            subject_field: "patient_id".to_string(),
        }]
    }
    fn private_fields() -> Vec<skilj_core::shared::PrivateField> {
        vec![skilj_core::shared::PrivateField {
            field: "notes".to_string(),
            kind: skilj_core::shared::PrivateFieldKind::Own,
            capability: None,
            addressee_field: None,
        }]
    }
    fn decide(
        _payload: &Self::Payload,
        _matching_events: &[Self::Event],
    ) -> skilj_core::shared::CommandDecision {
        skilj_core::shared::CommandDecision::Accepted { events: vec![] }
    }
}

/// A parked request was never written, so its sensitive fields were never
/// encrypted, and it has no author Role to be entitled to its private
/// ones. `parkedDeliveries` used to hand every Admin of the context all of
/// it raw, for every owner. Now (docs/architecture.md §119):
/// - a sensitive field is shown only to a grant that may read it, a
///   private field to nobody, and a payload whose type is gone not at all;
/// - a scoped Admin lists, retries and discards only its own owner's rows,
///   and never one whose type can't be resolved.
#[test]
fn parked_requests_are_masked_and_scoped_per_caller() {
    runtime().block_on(async {
        let Some(database_url) = test_database_url().await else {
            return;
        };
        let jwks_url = serve_jwks().await;
        let pool = db::connect(&database_url).await.unwrap();
        let bc_name = unique_name("clinic");
        let bc = BoundedContext {
            name: bc_name.clone(),
            status: BoundedContextStatus::Active,
            created_at: test_now(),
            created_by: ContextCreator::SystemCreator,
            template: None,
        };
        db::insert_bounded_context(&pool, &bc).await.unwrap();
        let admin = |name: &str, can_read_sensitive: bool, scope: Option<&str>| {
            let (pool, bc) = (pool.clone(), bc.clone());
            let subject = unique_name(name);
            let scope = scope.map(str::to_string);
            async move {
                let role = Role {
                    identity_subject_key: None,
                    id: generate_token_id(),
                    external_subject: subject.clone(),
                    name: "Admin".to_string(),
                    superadmin: false,
                    status: RoleStatus::Active,
                    created_at: test_now(),
                    revoked_at: None,
                };
                db::insert_role(&pool, &role).await.unwrap();
                db::insert_role_access_mapping(
                    &pool,
                    &RoleAccessMapping {
                        role,
                        bounded_context: bc,
                        level: AccessLevel::Admin,
                        can_read_sensitive,
                        scope,
                        capabilities: Default::default(),
                        delegable: Default::default(),
                        status: RoleStatus::Active,
                        created_at: test_now(),
                        revoked_at: None,
                    },
                )
                .await
                .unwrap();
                subject
            }
        };
        let plain = admin("plain", false, None).await;
        let reader = admin("reader", true, None).await;
        let acme = admin("acme", false, Some("acme")).await;

        let (skilj, _) = Skilj::builder(database_url)
            .pool_options(db::PgPoolOptions::new().max_connections(4))
            .key_provider(skilj_core::encryption::InMemoryKeyProvider::from_bytes([7; 32]))
            .identity_provider(IdpConfig::new(
                jwks_url.parse().unwrap(),
                TEST_ISSUER,
                TEST_AUDIENCE,
                SigningAlgorithm::Rs256,
            ))
            .bounded_context(bc_name.clone())
            .event_type::<Deposited>()
            .command_type::<Admit>()
            .reconciliation_role(plain.clone())
            .build()
            .await
            .unwrap();
        let router = skilj.graphql_router().await.unwrap();

        let mut ids = std::collections::HashMap::new();
        for (company, command_type) in [("acme", "Admit"), ("globex", "Admit"), ("acme", "Gone")] {
            let parked = db::insert_parked_delivery(
                &pool,
                &bc_name,
                "deadline:admission",
                db::ParkedDeliveryKind::Deadline,
                &format!("{company}-{command_type}"),
                None,
                Some(&bc_name),
                Some(command_type),
                &json!({
                    "patient_id": "p1", "company_id": company, "ssn": "123-45", "notes": "fragile"
                }),
                "target unavailable",
                5,
                test_now(),
                test_now(),
            )
            .await
            .unwrap();
            ids.insert(format!("{company}-{command_type}"), parked.id);
        }

        let list = |subject: String| {
            let (router, bc_name) = (router.clone(), bc_name.clone());
            async move {
                let response = graphql_request(
                    &router,
                    Some(&sign_jwt(&subject)),
                    "query($bc: String!) { parkedDeliveries(boundedContext: $bc) { identifier requestJson } }",
                    json!({ "bc": bc_name }),
                )
                .await;
                assert!(response.get("errors").is_none(), "{response:?}");
                let mut rows: Vec<(String, serde_json::Value)> = response["data"]
                    ["parkedDeliveries"]
                    .as_array()
                    .unwrap()
                    .iter()
                    .map(|row| {
                        (
                            row["identifier"].as_str().unwrap().to_string(),
                            serde_json::from_str(row["requestJson"].as_str().unwrap()).unwrap(),
                        )
                    })
                    .collect();
                rows.sort_by(|a, b| a.0.cmp(&b.0));
                rows
            }
        };
        let request = |company: &str, ssn: serde_json::Value| {
            json!({ "patient_id": "p1", "company_id": company, "ssn": ssn, "notes": null })
        };

        assert_eq!(
            list(plain.clone()).await,
            [
                ("acme-Admit".to_string(), request("acme", json!(null))),
                ("acme-Gone".to_string(), json!(null)),
                ("globex-Admit".to_string(), request("globex", json!(null))),
            ]
        );
        assert_eq!(
            list(reader).await,
            [
                ("acme-Admit".to_string(), request("acme", json!("123-45"))),
                ("acme-Gone".to_string(), json!(null)),
                ("globex-Admit".to_string(), request("globex", json!("123-45"))),
            ]
        );
        assert_eq!(
            list(acme.clone()).await,
            [("acme-Admit".to_string(), request("acme", json!(null)))]
        );

        let mutate = |subject: String, field: &'static str, id: String| {
            let (router, bc_name) = (router.clone(), bc_name.clone());
            async move {
                graphql_request(
                    &router,
                    Some(&sign_jwt(&subject)),
                    &format!(
                        "mutation($bc: String!, $id: String!) {{ {field}(boundedContext: $bc, id: $id) {{ requestJson }} }}"
                    ),
                    json!({ "bc": bc_name, "id": id }),
                )
                .await
            }
        };
        for field in ["retryParkedDelivery", "discardParkedDelivery"] {
            for hidden in ["globex-Admit", "acme-Gone"] {
                let response = mutate(acme.clone(), field, ids[hidden].clone()).await;
                assert_eq!(
                    response["errors"][0]["extensions"]["code"],
                    "ParkedDelivery_not_found",
                    "{field} {hidden}: {response:?}"
                );
            }
        }
        let response = mutate(acme, "discardParkedDelivery", ids["acme-Admit"].clone()).await;
        assert!(response.get("errors").is_none(), "{response:?}");
        assert_eq!(
            serde_json::from_str::<serde_json::Value>(
                response["data"]["discardParkedDelivery"]["requestJson"]
                    .as_str()
                    .unwrap()
            )
            .unwrap(),
            request("acme", json!(null))
        );

        let remaining: Vec<String> = list(plain).await.into_iter().map(|(id, _)| id).collect();
        assert_eq!(remaining, ["acme-Gone", "globex-Admit"]);
    });
}

/// docs/architecture.md §175, over the wire: an external event keyed by
/// `Idempotency-Key` is created once, a repeat names the event it already
/// became, and a request naming both a key and a `dedupe` cursor is
/// refused, at submission and at report time. A message whose keyed
/// original committed without the bridge hearing back, then parked with
/// its key, is not created again when retried.
#[test]
fn retrying_a_parked_external_event_whose_keyed_original_committed_is_deduplicated() {
    runtime().block_on(async {
        if test_database_url().await.is_none() {
            return;
        }
        let (skilj, pool, bc_name, jwt, _) = setup().await;
        let credential = mint_external_event_token(&pool, &bc_name).await;
        let rest = skilj.rest_router();
        let post = |uri: &'static str, key: Option<&'static str>, body: serde_json::Value| {
            let mut request = Request::builder()
                .method("POST")
                .uri(uri)
                .header(
                    "authorization",
                    format!("Bearer {}.{}", credential.0, credential.1),
                )
                .header("content-type", "application/json");
            if let Some(key) = key {
                request = request.header("Idempotency-Key", key);
            }
            let rest = rest.clone();
            async move {
                let response = rest
                    .oneshot(request.body(Body::from(body.to_string())).unwrap())
                    .await
                    .unwrap();
                let status = response.status();
                let bytes = response.into_body().collect().await.unwrap().to_bytes();
                (status, serde_json::from_slice::<serde_json::Value>(&bytes).unwrap())
            }
        };
        let original = json!({ "payload": { "amount": 9 }, "sourceContent": "nats-jetstream" });

        let (status, created) = post("/v1/events/external", Some("ORDERS:9"), original.clone()).await;
        assert_eq!(status, StatusCode::CREATED);
        assert_eq!(created["redelivered"], false);
        let (status, repeated) = post("/v1/events/external", Some("ORDERS:9"), original.clone()).await;
        assert_eq!(status, StatusCode::CREATED);
        assert_eq!(repeated["redelivered"], true);
        assert_eq!(repeated["sequence"], created["sequence"]);

        let mut with_cursor = original.clone();
        with_cursor["dedupe"] = json!({ "partitionKey": "ORDERS", "sequence": 10 });
        // docs/architecture.md §195: with a cursor, the header is ignored -
        // the cursor creates the event and recognises its redelivery,
        // whatever key a gateway put on either request.
        let (status, with_both) =
            post("/v1/events/external", Some("ORDERS:10"), with_cursor.clone()).await;
        assert_eq!(status, StatusCode::CREATED, "{with_both}");
        assert_eq!(with_both["redelivered"], false);
        let long_key: &'static str = Box::leak("k".repeat(300).into_boxed_str());
        let (status, again) =
            post("/v1/events/external", Some(long_key), with_cursor.clone()).await;
        assert_eq!(status, StatusCode::CREATED, "{again}");
        assert_eq!(again["redelivered"], true);

        let report = |request: serde_json::Value| {
            json!({
                "source": "nats-inbound",
                "kind": "external_event",
                "identifier": "ORDERS:9",
                "error": "timed out",
                "attemptCount": 3,
                "firstFailedAt": test_now(),
                "request": request,
                "idempotencyKey": "ORDERS:9",
            })
        };
        let (status, _) = post("/v1/parked-deliveries", None, report(with_cursor)).await;
        assert_eq!(status, StatusCode::BAD_REQUEST);
        let (status, parked) = post("/v1/parked-deliveries", None, report(original)).await;
        assert_eq!(status, StatusCode::CREATED);

        let graphql = skilj.graphql_router().await.unwrap();
        let retried = graphql_request(
            &graphql,
            Some(&jwt),
            "mutation($bc: String!, $id: String!) { retryParkedDelivery(boundedContext: $bc, id: $id) { id } }",
            json!({ "bc": bc_name, "id": parked["id"] }),
        )
        .await;
        assert!(retried.get("errors").is_none(), "{retried:?}");

        let events = db::list_events_for_bounded_context(&pool, &bc_name)
            .await
            .unwrap();
        assert_eq!(
            events.len(),
            2,
            "the keyed original must not be created twice, beside the cursor's one"
        );
        assert!(db::list_parked_deliveries(&pool, &bc_name)
            .await
            .unwrap()
            .is_empty());
    });
}

#[derive(Debug, serde::Serialize, serde::Deserialize, schemars::JsonSchema)]
struct HardenedInboundPayload {
    tenant: String,
    user_id: String,
    email: String,
}

struct SensitiveInbound;
impl skilj::EventType for SensitiveInbound {
    type Payload = HardenedInboundPayload;
    const NAME: &'static str = "SensitiveInbound";
    fn external_creation_allowed() -> bool {
        true
    }
    fn tag_mappings() -> Vec<skilj_core::shared::TagMapping> {
        vec![skilj_core::shared::TagMapping::new("tenant", "tenant")]
    }
    fn owner_tag_key() -> Option<&'static str> {
        Some("tenant")
    }
    fn sensitive_fields() -> Vec<skilj_core::shared::SensitiveField> {
        vec![skilj_core::shared::SensitiveField::new(
            "email", "user", "user_id",
        )]
    }
}

struct PrivateInbound;
impl skilj::EventType for PrivateInbound {
    type Payload = HardenedInboundPayload;
    const NAME: &'static str = "PrivateInbound";
    fn external_creation_allowed() -> bool {
        true
    }
    fn private_fields() -> Vec<skilj_core::shared::PrivateField> {
        vec![skilj_core::shared::PrivateField {
            field: "email".to_string(),
            kind: skilj_core::shared::PrivateFieldKind::Own,
            capability: None,
            addressee_field: None,
        }]
    }
}

#[derive(Debug, serde::Serialize, serde::Deserialize, schemars::JsonSchema)]
struct BlobSubjectInboundPayload {
    tenant: String,
    user_id: String,
    doc: skilj_core::blob::BlobRef,
}

struct BlobSubjectInbound;
impl skilj::EventType for BlobSubjectInbound {
    type Payload = BlobSubjectInboundPayload;
    const NAME: &'static str = "BlobSubjectInbound";
    fn external_creation_allowed() -> bool {
        true
    }
    fn blob_fields() -> Vec<skilj_core::blob::BlobField> {
        vec![skilj_core::blob::BlobField::with_subject(
            "doc", "user", "user_id",
        )]
    }
}

struct PlainInbound;
impl skilj::EventType for PlainInbound {
    type Payload = HardenedInboundPayload;
    const NAME: &'static str = "PlainInbound";
    fn external_creation_allowed() -> bool {
        true
    }
}

struct DisallowedInbound;
impl skilj::EventType for DisallowedInbound {
    type Payload = HardenedInboundPayload;
    const NAME: &'static str = "DisallowedInbound";
}

struct HardenedCommand;
impl skilj::CommandType for HardenedCommand {
    type Payload = HardenedInboundPayload;
    type Event = DepositEvent;
    const NAME: &'static str = "HardenedCommand";
    fn rest_trigger_allowed() -> bool {
        true
    }
    fn tag_mappings() -> Vec<skilj_core::shared::TagMapping> {
        vec![skilj_core::shared::TagMapping::new("tenant", "tenant")]
    }
    fn owner_tag_key() -> Option<&'static str> {
        Some("tenant")
    }
    fn sensitive_fields() -> Vec<skilj_core::shared::SensitiveField> {
        vec![skilj_core::shared::SensitiveField::new(
            "email", "user", "user_id",
        )]
    }
    fn decide(
        _payload: &Self::Payload,
        _matching_events: &[Self::Event],
    ) -> skilj_core::shared::CommandDecision {
        skilj_core::shared::CommandDecision::Accepted {
            events: vec![skilj_core::shared::EventSpec {
                event_type: "Deposited".to_string(),
                payload: json!({ "amount": 1 }),
            }],
        }
    }
}

struct DisallowedCommand;
impl skilj::CommandType for DisallowedCommand {
    type Payload = HardenedInboundPayload;
    type Event = DepositEvent;
    const NAME: &'static str = "DisallowedCommand";
    fn decide(
        _payload: &Self::Payload,
        _matching_events: &[Self::Event],
    ) -> skilj_core::shared::CommandDecision {
        skilj_core::shared::CommandDecision::Accepted { events: vec![] }
    }
}

struct BlobSubjectCommand;
impl skilj::CommandType for BlobSubjectCommand {
    type Payload = BlobSubjectInboundPayload;
    type Event = DepositEvent;
    const NAME: &'static str = "BlobSubjectCommand";
    fn rest_trigger_allowed() -> bool {
        true
    }
    fn blob_fields() -> Vec<skilj_core::blob::BlobField> {
        vec![skilj_core::blob::BlobField::with_subject(
            "doc", "user", "user_id",
        )]
    }
    fn decide(
        _payload: &Self::Payload,
        _matching_events: &[Self::Event],
    ) -> skilj_core::shared::CommandDecision {
        skilj_core::shared::CommandDecision::Accepted {
            events: vec![skilj_core::shared::EventSpec {
                event_type: "Deposited".to_string(),
                payload: json!({ "amount": 1 }),
            }],
        }
    }
}

/// SEC-04 + PLAN-1 + OP-8 + OP-9: `render_parked_delivery` defensively redacts
/// `ExternalEvent` `sourceContent` whenever rules are absent or protect source
/// content (even without `payload` and even for sensitive-granted admins),
/// nulls non-object `request_json` on protected/unresolvable rows without
/// panicking, nulls non-object `payload` on protected types, and nulls object
/// payloads when any declared sensitive/private path fails to resolve.
#[test]
fn render_parked_delivery_defensively_redacts_source_content_and_malformed_payloads() {
    let bc = BoundedContext {
        name: "clinic".to_string(),
        status: BoundedContextStatus::Active,
        created_at: test_now(),
        created_by: ContextCreator::SystemCreator,
        template: None,
    };
    let reader_mapping = RoleAccessMapping {
        role: Role {
            identity_subject_key: None,
            id: "r1".to_string(),
            external_subject: "reader".to_string(),
            name: "Reader".to_string(),
            superadmin: false,
            status: RoleStatus::Active,
            created_at: test_now(),
            revoked_at: None,
        },
        bounded_context: bc,
        level: AccessLevel::Admin,
        can_read_sensitive: true,
        scope: None,
        capabilities: Default::default(),
        delegable: Default::default(),
        status: RoleStatus::Active,
        created_at: test_now(),
        revoked_at: None,
    };
    let make_delivery =
        |kind: db::ParkedDeliveryKind, request_json: serde_json::Value| db::ParkedDelivery {
            id: "pd-1".to_string(),
            source: "kafka-inbound".to_string(),
            kind,
            identifier: "id-1".to_string(),
            access_token_id: Some("tok-1".to_string()),
            target_bounded_context: None,
            target_command_type: None,
            request_json,
            error: "err".to_string(),
            attempt_count: 1,
            first_failed_at: test_now(),
            last_failed_at: test_now(),
        };
    let sensitive_rules = db::ParkedPayloadRules {
        sensitive_fields: vec![skilj_core::shared::SensitiveField::new(
            "user.email",
            "user",
            "user.id",
        )],
        private_fields: Vec::new(),
        blob_fields: Vec::new(),
        tag_mappings: Vec::new(),
        owner_tag_key: None,
    };
    let private_rules = db::ParkedPayloadRules {
        sensitive_fields: Vec::new(),
        private_fields: vec![skilj_core::shared::PrivateField {
            field: "notes".to_string(),
            kind: skilj_core::shared::PrivateFieldKind::Own,
            capability: None,
            addressee_field: None,
        }],
        blob_fields: Vec::new(),
        tag_mappings: Vec::new(),
        owner_tag_key: None,
    };
    let plain_rules = db::ParkedPayloadRules {
        sensitive_fields: Vec::new(),
        private_fields: Vec::new(),
        blob_fields: Vec::new(),
        tag_mappings: Vec::new(),
        owner_tag_key: None,
    };

    // 1. Rules absent: redacts sourceContent even without payload, and nulls payload when present.
    let no_payload = make_delivery(
        db::ParkedDeliveryKind::ExternalEvent,
        json!({ "sourceContent": "raw secret" }),
    );
    let rendered = db::render_parked_delivery(&no_payload, None, &reader_mapping);
    assert_eq!(rendered.request_json["sourceContent"], json!("[redacted]"));

    // 2. Sensitive-granted admin still sees redacted sourceContent on protected type.
    let valid_sensitive = make_delivery(
        db::ParkedDeliveryKind::ExternalEvent,
        json!({
            "payload": { "user": { "id": "u1", "email": "a@b.c" } },
            "sourceContent": "raw secret",
        }),
    );
    let rendered =
        db::render_parked_delivery(&valid_sensitive, Some(&sensitive_rules), &reader_mapping);
    assert_eq!(rendered.request_json["sourceContent"], json!("[redacted]"));
    assert_eq!(
        rendered.request_json["payload"]["user"]["email"],
        json!("a@b.c")
    );

    // 3. Non-object payload (e.g. raw non-JSON string from parked_payload) is nulled on protected types.
    let non_obj_payload = make_delivery(
        db::ParkedDeliveryKind::ExternalEvent,
        json!({ "payload": "raw non-json pii", "sourceContent": "raw secret" }),
    );
    let rendered =
        db::render_parked_delivery(&non_obj_payload, Some(&sensitive_rules), &reader_mapping);
    assert_eq!(rendered.request_json["sourceContent"], json!("[redacted]"));
    assert!(rendered.request_json["payload"].is_null());

    // 4. PLAN-1 + OP-9: non-object request_json is nulled wholesale without panicking when
    //    rules are absent or protect source content, and left intact for unprotected types.
    let non_obj_req = make_delivery(
        db::ParkedDeliveryKind::ExternalEvent,
        json!("legacy non-object row"),
    );
    assert!(
        db::render_parked_delivery(&non_obj_req, None, &reader_mapping)
            .request_json
            .is_null()
    );
    assert!(
        db::render_parked_delivery(&non_obj_req, Some(&sensitive_rules), &reader_mapping)
            .request_json
            .is_null()
    );
    assert_eq!(
        db::render_parked_delivery(&non_obj_req, Some(&plain_rules), &reader_mapping).request_json,
        json!("legacy non-object row")
    );

    // 5. OP-8: mis-shaped/flattened payload object missing declared sensitive/private path nulls whole payload.
    let misshaped_sensitive = make_delivery(
        db::ParkedDeliveryKind::ExternalEvent,
        json!({
            "payload": { "user_email": "leak@example.com", "user": { "id": "u1" } },
            "sourceContent": "raw",
        }),
    );
    let rendered = db::render_parked_delivery(
        &misshaped_sensitive,
        Some(&sensitive_rules),
        &reader_mapping,
    );
    assert_eq!(rendered.request_json["sourceContent"], json!("[redacted]"));
    assert!(rendered.request_json["payload"].is_null());

    let misshaped_private = make_delivery(
        db::ParkedDeliveryKind::CommandTrigger,
        json!({ "payload": { "private_notes": "secret" } }),
    );
    let rendered =
        db::render_parked_delivery(&misshaped_private, Some(&private_rules), &reader_mapping);
    assert!(rendered.request_json["payload"].is_null());

    // 6. Unprotected type preserves sourceContent.
    let plain = make_delivery(
        db::ParkedDeliveryKind::ExternalEvent,
        json!({ "payload": { "amount": 5 }, "sourceContent": "kafka:0:1" }),
    );
    let rendered = db::render_parked_delivery(&plain, Some(&plain_rules), &reader_mapping);
    assert_eq!(rendered.request_json["sourceContent"], json!("kafka:0:1"));
}

async fn setup_hardened_context() -> (Skilj, Pool, String, RoleAccessMapping, String, String) {
    let database_url = test_database_url()
        .await
        .expect("test_database_url() must be Some - caller already checked");
    let jwks_url = serve_jwks().await;
    let pool = db::connect_with(&database_url, db::PgPoolOptions::new().max_connections(2))
        .await
        .unwrap();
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
    db::insert_role(&pool, &role).await.unwrap();
    let bc_name = unique_name("hardened");
    let bc = BoundedContext {
        name: bc_name.clone(),
        status: BoundedContextStatus::Active,
        created_at: test_now(),
        created_by: ContextCreator::SystemCreator,
        template: None,
    };
    db::insert_bounded_context(&pool, &bc).await.unwrap();
    let mapping = RoleAccessMapping {
        role,
        bounded_context: bc,
        level: AccessLevel::Admin,
        can_read_sensitive: true,
        scope: None,
        capabilities: Default::default(),
        delegable: Default::default(),
        status: RoleStatus::Active,
        created_at: test_now(),
        revoked_at: None,
    };
    db::insert_role_access_mapping(&pool, &mapping)
        .await
        .unwrap();

    let (skilj, _) = Skilj::builder(database_url)
        .pool_options(db::PgPoolOptions::new().max_connections(4))
        .key_provider(skilj_core::encryption::InMemoryKeyProvider::from_bytes(
            [7; 32],
        ))
        .identity_provider(IdpConfig::new(
            jwks_url.parse().unwrap(),
            TEST_ISSUER,
            TEST_AUDIENCE,
            SigningAlgorithm::Rs256,
        ))
        .bounded_context(bc_name.clone())
        .event_type::<Deposited>()
        .event_type::<SensitiveInbound>()
        .event_type::<PrivateInbound>()
        .event_type::<BlobSubjectInbound>()
        .event_type::<PlainInbound>()
        .event_type::<DisallowedInbound>()
        .command_type::<HardenedCommand>()
        .command_type::<DisallowedCommand>()
        .command_type::<BlobSubjectCommand>()
        .reconciliation_role(admin_subject.clone())
        .build()
        .await
        .unwrap();

    let jwt = sign_jwt(&admin_subject);
    (skilj, pool, bc_name, mapping, admin_subject, jwt)
}

async fn mint_event_token(
    pool: &Pool,
    mapping: &RoleAccessMapping,
    bc_name: &str,
    event_type_name: &str,
    scope: Option<&str>,
) -> (String, String) {
    let et = db::get_event_type(pool, bc_name, event_type_name)
        .await
        .unwrap()
        .unwrap();
    let secret = generate_token_secret();
    let token = access_control::create_external_event_token(
        mapping,
        &et,
        generate_token_id(),
        secret.clone(),
        scope.map(str::to_string),
        test_now(),
    )
    .unwrap();
    db::insert_external_event_token(pool, &token).await.unwrap();
    (token.id, secret)
}

async fn mint_cmd_token(
    pool: &Pool,
    mapping: &RoleAccessMapping,
    bc_name: &str,
    command_type_name: &str,
    scope: Option<&str>,
) -> (String, String) {
    let ct = db::get_command_type(pool, bc_name, command_type_name)
        .await
        .unwrap()
        .unwrap();
    let secret = generate_token_secret();
    let token = access_control::create_command_token(
        mapping,
        &ct,
        generate_token_id(),
        secret.clone(),
        scope.map(str::to_string),
        test_now(),
    )
    .unwrap();
    db::insert_command_token(pool, &token).await.unwrap();
    (token.id, secret)
}

async fn post_park(
    router: &axum::Router,
    (id, secret): &(String, String),
    kind: &str,
    identifier: &str,
    first_failed_at: jiff::Timestamp,
    request: serde_json::Value,
) -> (StatusCode, serde_json::Value) {
    let req = Request::builder()
        .method("POST")
        .uri("/v1/parked-deliveries")
        .header("authorization", format!("Bearer {id}.{secret}"))
        .header("content-type", "application/json")
        .body(Body::from(
            json!({
                "source": "kafka-inbound",
                "kind": kind,
                "identifier": identifier,
                "error": "refused",
                "attemptCount": 2,
                "firstFailedAt": first_failed_at,
                "request": request,
            })
            .to_string(),
        ))
        .unwrap();
    let resp = router.clone().oneshot(req).await.unwrap();
    let status = resp.status();
    let bytes = resp.into_body().collect().await.unwrap().to_bytes();
    (
        status,
        serde_json::from_slice(&bytes).unwrap_or(serde_json::Value::Null),
    )
}

/// AC1 + AC2: `POST /v1/parked-deliveries` stores `"[redacted]"` in
/// `sourceContent` when the `EventType` declares `sensitive_fields`,
/// `private_fields`, or subject-encrypted `blob_fields` while keeping raw
/// `sourceContent` on unprotected types; GraphQL `parkedDeliveries` also
/// defensively redacts legacy unredacted rows even for sensitive-granted admins.
#[test]
fn post_parked_deliveries_redacts_source_content_for_protected_types_and_preserves_unprotected() {
    runtime().block_on(async {
        if test_database_url().await.is_none() {
            return;
        }
        let (skilj, pool, bc_name, mapping, _admin, jwt) = setup_hardened_context().await;
        let rest = skilj.rest_router();
        let graphql = skilj.graphql_router().await.unwrap();

        let sensitive_tok =
            mint_event_token(&pool, &mapping, &bc_name, "SensitiveInbound", None).await;
        let private_tok = mint_event_token(&pool, &mapping, &bc_name, "PrivateInbound", None).await;
        let blob_tok =
            mint_event_token(&pool, &mapping, &bc_name, "BlobSubjectInbound", None).await;
        let plain_tok = mint_event_token(&pool, &mapping, &bc_name, "PlainInbound", None).await;

        let payload = json!({ "tenant": "acme", "user_id": "u1", "email": "alice@example.com" });
        let blob_payload = json!({
            "tenant": "acme",
            "user_id": "u1",
            "doc": { "$blob": "missing", "sha256": "aa", "size": 1, "media_type": "text/plain" },
        });

        for (tok, id, p) in [
            (&sensitive_tok, "s-1", payload.clone()),
            (&private_tok, "p-1", payload.clone()),
            (&blob_tok, "b-1", blob_payload),
            (&plain_tok, "plain-1", payload.clone()),
        ] {
            let (status, _) = post_park(
                &rest,
                tok,
                "external_event",
                id,
                test_now(),
                json!({ "payload": p, "sourceContent": "raw-pii-secret" }),
            )
            .await;
            assert_eq!(status, StatusCode::CREATED);
        }

        // Seed a legacy unredacted row directly on SensitiveInbound too.
        db::insert_parked_delivery(
            &pool,
            &bc_name,
            "kafka-inbound",
            db::ParkedDeliveryKind::ExternalEvent,
            "legacy-1",
            Some(&sensitive_tok.0),
            None,
            None,
            &json!({ "payload": payload, "sourceContent": "legacy-raw-pii" }),
            "err",
            1,
            test_now(),
            test_now(),
        )
        .await
        .unwrap();

        let stored = db::list_parked_deliveries(&pool, &bc_name).await.unwrap();
        let by_id: std::collections::HashMap<_, _> = stored
            .into_iter()
            .map(|d| (d.identifier.clone(), d.request_json))
            .collect();
        for protected_id in ["s-1", "p-1", "b-1"] {
            assert_eq!(
                by_id[protected_id]["sourceContent"],
                json!("[redacted]"),
                "{protected_id}"
            );
        }
        assert_eq!(by_id["plain-1"]["sourceContent"], json!("raw-pii-secret"));
        assert_eq!(by_id["legacy-1"]["sourceContent"], json!("legacy-raw-pii"));

        // Over GraphQL (even with can_read_sensitive = true), legacy-1 renders redacted!
        let listed = graphql_request(
            &graphql,
            Some(&jwt),
            "query($bc: String!) { parkedDeliveries(boundedContext: $bc) { identifier requestJson } }",
            json!({ "bc": bc_name }),
        )
        .await;
        let items = listed["data"]["parkedDeliveries"].as_array().unwrap();
        let legacy_row = items
            .iter()
            .find(|r| r["identifier"] == "legacy-1")
            .unwrap();
        let rendered_req: serde_json::Value =
            serde_json::from_str(legacy_row["requestJson"].as_str().unwrap()).unwrap();
        assert_eq!(rendered_req["sourceContent"], json!("[redacted]"));
        assert_eq!(rendered_req["payload"]["email"], json!("alice@example.com"));
    });
}

/// AC6 + OP-2: `POST /v1/parked-deliveries` rejects archived contexts
/// (`409 bounded_context_archived`), disabled opt-ins (`403
/// external_creation_not_allowed` / `rest_trigger_not_allowed`), and owner-scope
/// mismatches/missing tags/non-object poison payloads (`403
/// grant_scope_mismatch`, checked before any forgotten-subject DB check).
#[test]
fn post_parked_deliveries_enforces_token_authz_and_owner_scope() {
    runtime().block_on(async {
        if test_database_url().await.is_none() {
            return;
        }
        let (skilj, pool, bc_name, mapping, _admin, jwt) = setup_hardened_context().await;
        let rest = skilj.rest_router();
        let graphql = skilj.graphql_router().await.unwrap();

        let disallowed_et =
            mint_event_token(&pool, &mapping, &bc_name, "DisallowedInbound", None).await;
        let disallowed_ct =
            mint_cmd_token(&pool, &mapping, &bc_name, "DisallowedCommand", None).await;
        let scoped_et =
            mint_event_token(&pool, &mapping, &bc_name, "SensitiveInbound", Some("acme")).await;
        let scoped_ct =
            mint_cmd_token(&pool, &mapping, &bc_name, "HardenedCommand", Some("acme")).await;

        let valid_ev_req = json!({
            "payload": { "tenant": "acme", "user_id": "u1", "email": "a@b.c" },
            "sourceContent": "raw",
        });
        let valid_cmd_req = json!({
            "payload": { "tenant": "acme", "user_id": "u1", "email": "a@b.c" },
        });

        // 1. Disabled opt-in flags.
        let (status, body) = post_park(
            &rest,
            &disallowed_et,
            "external_event",
            "dis-ev",
            test_now(),
            valid_ev_req.clone(),
        )
        .await;
        assert_eq!(status, StatusCode::FORBIDDEN);
        assert_eq!(body["code"], "external_creation_not_allowed");

        let (status, body) = post_park(
            &rest,
            &disallowed_ct,
            "command_trigger",
            "dis-cmd",
            test_now(),
            valid_cmd_req.clone(),
        )
        .await;
        assert_eq!(status, StatusCode::FORBIDDEN);
        assert_eq!(body["code"], "rest_trigger_not_allowed");

        // 2. Scoped tokens: matching owner succeeds even for schema-invalid poison payload;
        //    mismatched owner, missing/null owner, and non-object payload fail closed.
        let (status, _) = post_park(
            &rest,
            &scoped_et,
            "external_event",
            "ok-ev",
            test_now(),
            json!({ "payload": { "tenant": "acme", "broken": true }, "sourceContent": "raw" }),
        )
        .await;
        assert_eq!(status, StatusCode::CREATED);

        let (status, _) = post_park(
            &rest,
            &scoped_ct,
            "command_trigger",
            "ok-cmd",
            test_now(),
            valid_cmd_req,
        )
        .await;
        assert_eq!(status, StatusCode::CREATED);

        // Forget globex-user so we also prove scope runs BEFORE forgotten-subject lookup!
        let key_service = skilj_core::encryption::KeyService::new(
            skilj_core::encryption::InMemoryKeyProvider::from_bytes([7; 32]),
        );
        db::get_or_create_encryption_key(&pool, &bc_name, "user", "globex-user", &key_service)
            .await
            .unwrap();
        let forget_resp = graphql_request(
            &graphql,
            Some(&jwt),
            "mutation($bc: String!, $k: String!, $v: String!) { \
                forgetSubject(boundedContext: $bc, subjectKey: $k, subjectValue: $v) { status } }",
            json!({ "bc": bc_name, "k": "user", "v": "globex-user" }),
        )
        .await;
        assert!(forget_resp.get("errors").is_none(), "{forget_resp:?}");

        for bad_payload in [
            json!({ "tenant": "globex", "user_id": "globex-user", "email": "g@b.c" }),
            json!({ "user_id": "u1", "email": "a@b.c" }),
            json!({ "tenant": null, "user_id": "u1", "email": "a@b.c" }),
            json!("raw non-json poison string"),
        ] {
            let (status, body) = post_park(
                &rest,
                &scoped_et,
                "external_event",
                "bad-ev",
                test_now(),
                json!({ "payload": bad_payload, "sourceContent": "raw" }),
            )
            .await;
            assert_eq!(status, StatusCode::FORBIDDEN, "{bad_payload}: {body}");
            assert_eq!(body["code"], "grant_scope_mismatch");

            let (status, body) = post_park(
                &rest,
                &scoped_ct,
                "command_trigger",
                "bad-cmd",
                test_now(),
                json!({ "payload": bad_payload }),
            )
            .await;
            assert_eq!(status, StatusCode::FORBIDDEN, "{bad_payload}: {body}");
            assert_eq!(body["code"], "grant_scope_mismatch");
        }

        // 3. Archived bounded context rejects both kinds with 409 bounded_context_archived.
        sqlx::query("UPDATE bounded_contexts SET status = 'archived' WHERE name = $1")
            .bind(&bc_name)
            .execute(&pool)
            .await
            .unwrap();

        let (status, body) = post_park(
            &rest,
            &scoped_et,
            "external_event",
            "arch-ev",
            test_now(),
            valid_ev_req,
        )
        .await;
        assert_eq!(status, StatusCode::CONFLICT, "{body}");
        assert_eq!(body["code"], "bounded_context_archived");

        let (status, body) = post_park(
            &rest,
            &scoped_ct,
            "command_trigger",
            "arch-cmd",
            test_now(),
            json!({ "payload": { "tenant": "acme", "user_id": "u1", "email": "a@b.c" } }),
        )
        .await;
        assert_eq!(status, StatusCode::CONFLICT, "{body}");
        assert_eq!(body["code"], "bounded_context_archived");
    });
}

/// AC4 + AC5: `retryParkedDelivery` discards `ExternalEvent` and
/// `CommandTrigger` deliveries (covering both `sensitive_fields` and
/// subject-encrypted `blob_fields`) when a named subject was forgotten at or
/// after `first_failed_at` without creating events/commands/keys, and
/// `POST /v1/parked-deliveries` discards them at park time with `204 No Content`.
#[test]
fn forgotten_subject_discards_external_event_and_command_trigger_at_park_and_redrive() {
    runtime().block_on(async {
        if test_database_url().await.is_none() {
            return;
        }
        let (skilj, pool, bc_name, mapping, _admin, jwt) = setup_hardened_context().await;
        let rest = skilj.rest_router();
        let graphql = skilj.graphql_router().await.unwrap();

        let ev_tok = mint_event_token(&pool, &mapping, &bc_name, "SensitiveInbound", None).await;
        let blob_ev_tok =
            mint_event_token(&pool, &mapping, &bc_name, "BlobSubjectInbound", None).await;
        let cmd_tok = mint_cmd_token(&pool, &mapping, &bc_name, "HardenedCommand", None).await;

        let t0 = test_now() - jiff::SignedDuration::from_secs(60);
        let t1 = test_now() - jiff::SignedDuration::from_secs(30);
        let t2 = test_now();

        let key_service = skilj_core::encryption::KeyService::new(
            skilj_core::encryption::InMemoryKeyProvider::from_bytes([7; 32]),
        );
        db::get_or_create_encryption_key(&pool, &bc_name, "user", "u-gone", &key_service)
            .await
            .unwrap();
        db::get_or_create_encryption_key(&pool, &bc_name, "user", "u-blob-gone", &key_service)
            .await
            .unwrap();

        let ev_payload = json!({ "tenant": "acme", "user_id": "u-gone", "email": "gone@example.com" });
        let blob_payload = json!({
            "tenant": "acme",
            "user_id": "u-blob-gone",
            "doc": { "$blob": "b1", "sha256": "aa", "size": 1, "media_type": "text/plain" },
        });

        let seed_ev = db::insert_parked_delivery(
            &pool,
            &bc_name,
            "kafka-inbound",
            db::ParkedDeliveryKind::ExternalEvent,
            "ev-1",
            Some(&ev_tok.0),
            None,
            None,
            &json!({ "payload": ev_payload, "sourceContent": "[redacted]" }),
            "err",
            1,
            t0,
            t0,
        )
        .await
        .unwrap();
        let seed_blob_ev = db::insert_parked_delivery(
            &pool,
            &bc_name,
            "kafka-inbound",
            db::ParkedDeliveryKind::ExternalEvent,
            "ev-blob-1",
            Some(&blob_ev_tok.0),
            None,
            None,
            &json!({ "payload": blob_payload, "sourceContent": "[redacted]" }),
            "err",
            1,
            t0,
            t0,
        )
        .await
        .unwrap();
        let seed_cmd = db::insert_parked_delivery(
            &pool,
            &bc_name,
            "kafka-inbound",
            db::ParkedDeliveryKind::CommandTrigger,
            "cmd-1",
            Some(&cmd_tok.0),
            None,
            None,
            &json!({ "payload": ev_payload }),
            "err",
            1,
            t0,
            t0,
        )
        .await
        .unwrap();

        // Forget both subjects at t1 (> t0).
        db::destroy_encryption_key(&pool, &bc_name, "user", "u-gone", t1)
            .await
            .unwrap();
        db::destroy_encryption_key(&pool, &bc_name, "user", "u-blob-gone", t1)
            .await
            .unwrap();
        // Provision a fresh active key for u-gone afterwards: pre-forget parked rows
        // must STILL be discarded on redrive!
        db::get_or_create_encryption_key(&pool, &bc_name, "user", "u-gone", &key_service)
            .await
            .unwrap();

        for id in [&seed_ev.id, &seed_blob_ev.id, &seed_cmd.id] {
            let resp = graphql_request(
                &graphql,
                Some(&jwt),
                "mutation($bc: String!, $id: String!) { retryParkedDelivery(boundedContext: $bc, id: $id) { id } }",
                json!({ "bc": bc_name, "id": id }),
            )
            .await;
            assert!(resp.get("errors").is_none(), "{resp:?}");
        }
        assert!(db::list_parked_deliveries(&pool, &bc_name)
            .await
            .unwrap()
            .is_empty());
        assert!(db::list_events_for_bounded_context(&pool, &bc_name)
            .await
            .unwrap()
            .is_empty());
        assert!(db::list_commands_for_bounded_context(&pool, &bc_name)
            .await
            .unwrap()
            .is_empty());
        assert_eq!(
            db::get_active_encryption_key(&pool, &bc_name, "user", "u-blob-gone")
                .await
                .unwrap(),
            None
        );

        // A delivery failing strictly AFTER t1 (at t2) under the new key IS parked & redriven.
        let (status, body) = post_park(
            &rest,
            &ev_tok,
            "external_event",
            "ev-after",
            t2,
            json!({ "payload": ev_payload, "sourceContent": "raw" }),
        )
        .await;
        assert_eq!(status, StatusCode::CREATED, "{body}");
        let resp = graphql_request(
            &graphql,
            Some(&jwt),
            "mutation($bc: String!, $id: String!) { retryParkedDelivery(boundedContext: $bc, id: $id) { id } }",
            json!({ "bc": bc_name, "id": body["id"] }),
        )
        .await;
        assert!(resp.get("errors").is_none(), "{resp:?}");
        assert_eq!(
            db::list_events_for_bounded_context(&pool, &bc_name)
                .await
                .unwrap()
                .len(),
            1
        );

        // Park-time check with firstFailedAt <= destroyed_at returns 204 No Content and inserts nothing.
        for (tok, kind, id, payload) in [
            (&ev_tok, "external_event", "park-ev-gone", json!({ "payload": ev_payload, "sourceContent": "raw" })),
            (&blob_ev_tok, "external_event", "park-blob-gone", json!({ "payload": blob_payload, "sourceContent": "raw" })),
            (&cmd_tok, "command_trigger", "park-cmd-gone", json!({ "payload": ev_payload })),
        ] {
            let (status, body) = post_park(&rest, tok, kind, id, t0, payload).await;
            assert_eq!(status, StatusCode::NO_CONTENT, "{id}: {body}");
        }
        assert!(db::list_parked_deliveries(&pool, &bc_name)
            .await
            .unwrap()
            .is_empty());
    });
}

/// Concurrency: `insert_parked_delivery_holding_blobs` locks `encryption_keys`
/// `FOR SHARE`, so an uncommitted `destroy_encryption_key` blocks it until
/// commit and then resolves to `204 No Content`; conversely, a park that raced
/// ahead of `destroy_encryption_key` blocks `destroy_encryption_key` until
/// commit and is removed by `forgetSubject`'s post-destroy sweep.
#[test]
fn concurrent_park_and_forget_subject_never_leaves_surviving_parked_row() {
    runtime().block_on(async {
        if test_database_url().await.is_none() {
            return;
        }
        let (skilj, pool, bc_name, mapping, _admin, jwt) = setup_hardened_context().await;
        let rest = skilj.rest_router();
        let graphql = skilj.graphql_router().await.unwrap();
        let ev_tok = mint_event_token(&pool, &mapping, &bc_name, "SensitiveInbound", None).await;
        let key_service = skilj_core::encryption::KeyService::new(
            skilj_core::encryption::InMemoryKeyProvider::from_bytes([7; 32]),
        );

        // 1. Deterministic lock ordering: uncommitted destroy holds FOR UPDATE on encryption_keys.
        db::get_or_create_encryption_key(&pool, &bc_name, "user", "u-locked", &key_service)
            .await
            .unwrap();
        let mut tx = pool.begin().await.unwrap();
        let schema = format!("\"bc_{bc_name}\"");
        sqlx::query(sqlx::AssertSqlSafe(format!(
            "UPDATE {schema}.encryption_keys SET status = 'destroyed', destroyed_at = $1, \
             wrapped_key = NULL, wrap_nonce = NULL \
             WHERE subject_key = 'user' AND subject_value = 'u-locked' AND status = 'active'"
        )))
        .bind(jiff_sqlx::ToSqlx::to_sqlx(test_now()))
        .execute(&mut *tx)
        .await
        .unwrap();

        let rest_clone = rest.clone();
        let tok_clone = ev_tok.clone();
        let park_task = tokio::spawn(async move {
            post_park(
                &rest_clone,
                &tok_clone,
                "external_event",
                "locked-1",
                test_now() - jiff::SignedDuration::from_secs(5),
                json!({
                    "payload": { "tenant": "acme", "user_id": "u-locked", "email": "l@b.c" },
                    "sourceContent": "raw",
                }),
            )
            .await
        });

        tokio::time::sleep(std::time::Duration::from_millis(150)).await;
        assert!(
            !park_task.is_finished(),
            "FOR SHARE in park must block while destroy holds FOR UPDATE on encryption_keys"
        );
        db::commit(tx).await.unwrap();
        let (status, _) = park_task.await.unwrap();
        assert_eq!(status, StatusCode::NO_CONTENT);
        assert!(db::list_parked_deliveries(&pool, &bc_name)
            .await
            .unwrap()
            .is_empty());

        // 2. Concurrent race between forgetSubject and POST /v1/parked-deliveries.
        for i in 0..8 {
            let subject = format!("u-race-{i}");
            db::get_or_create_encryption_key(&pool, &bc_name, "user", &subject, &key_service)
                .await
                .unwrap();
            let first_failed_at = test_now() - jiff::SignedDuration::from_secs(10);
            let rest_a = rest.clone();
            let tok_a = ev_tok.clone();
            let subj_a = subject.clone();
            let park_fut = async move {
                post_park(
                    &rest_a,
                    &tok_a,
                    "external_event",
                    &format!("race-{i}"),
                    first_failed_at,
                    json!({
                        "payload": { "tenant": "acme", "user_id": subj_a, "email": "r@b.c" },
                        "sourceContent": "raw",
                    }),
                )
                .await
            };
            let forget_fut = graphql_request(
                &graphql,
                Some(&jwt),
                "mutation($bc: String!, $k: String!, $v: String!) { \
                    forgetSubject(boundedContext: $bc, subjectKey: $k, subjectValue: $v) { status } }",
                json!({ "bc": bc_name, "k": "user", "v": subject }),
            );
            let ((park_status, _), forget_resp) = tokio::join!(park_fut, forget_fut);
            assert!(forget_resp.get("errors").is_none(), "{forget_resp:?}");
            assert!(
                matches!(park_status, StatusCode::CREATED | StatusCode::NO_CONTENT),
                "unexpected park status {park_status}"
            );
        }
        assert!(
            db::list_parked_deliveries(&pool, &bc_name)
                .await
                .unwrap()
                .is_empty(),
            "post-destroy sweep and FOR SHARE check must leave zero parked rows after forgetSubject"
        );
    });
}

async fn upload_subject_blob(
    pool: &Pool,
    bc_name: &str,
    user_id: &str,
    key_service: &skilj_core::encryption::KeyService,
    bytes: &[u8],
) -> skilj_core::blob::BlobRef {
    use futures_util::StreamExt;
    let store = db::PostgresBlobStore::new(pool.clone());
    db::upload_blob(
        pool,
        &store,
        bc_name,
        "text/plain",
        futures_util::stream::iter(vec![Ok(bytes.to_vec())]).boxed(),
        skilj_core::blob::DEFAULT_MAX_BLOB_BYTES,
        Some(db::BlobSubject {
            subject_key: "user",
            subject_value: user_id,
            key_service,
        }),
        test_now(),
    )
    .await
    .unwrap()
}

/// CODE-6: when `protected_subjects` yields no subject on a protected type at
/// park time, `POST /v1/parked-deliveries` falls back to `collect_json_mentions`
/// on `request_json` scoped to the type's declared protected `subject_key`s,
/// dropping matches (`204 No Content`) with no parked row or pinned blobs while
/// preserving positive/non-collision controls (`201 Created`).
#[test]
fn park_time_fallback_drops_malformed_protected_deliveries_without_false_positives() {
    runtime().block_on(async {
        if test_database_url().await.is_none() {
            return;
        }
        let (skilj, pool, bc_name, mapping, _admin, _jwt) = setup_hardened_context().await;
        let rest = skilj.rest_router();
        let schema = format!("\"bc_{bc_name}\"");

        let ev_tok = mint_event_token(&pool, &mapping, &bc_name, "SensitiveInbound", None).await;
        let blob_ev_tok =
            mint_event_token(&pool, &mapping, &bc_name, "BlobSubjectInbound", None).await;
        let cmd_tok = mint_cmd_token(&pool, &mapping, &bc_name, "HardenedCommand", None).await;
        let blob_cmd_tok =
            mint_cmd_token(&pool, &mapping, &bc_name, "BlobSubjectCommand", None).await;
        let plain_tok = mint_event_token(&pool, &mapping, &bc_name, "PlainInbound", None).await;
        let private_tok = mint_event_token(&pool, &mapping, &bc_name, "PrivateInbound", None).await;

        let t0 = test_now() - jiff::SignedDuration::from_secs(60);
        let t1 = test_now() - jiff::SignedDuration::from_secs(30);
        let t2 = test_now();

        let key_service = skilj_core::encryption::KeyService::new(
            skilj_core::encryption::InMemoryKeyProvider::from_bytes([7; 32]),
        );
        for (subj_key, subj_val) in [
            ("user", "u-gone"),
            ("user", "42"),
            ("user", "u-reprov"),
            ("tenant", "t-gone"),
        ] {
            db::get_or_create_encryption_key(&pool, &bc_name, subj_key, subj_val, &key_service)
                .await
                .unwrap();
            db::destroy_encryption_key(&pool, &bc_name, subj_key, subj_val, t1)
                .await
                .unwrap();
        }
        // Re-provision an active key for u-reprov afterwards: pre-forget malformed rows
        // must still be dropped at park time.
        db::get_or_create_encryption_key(&pool, &bc_name, "user", "u-reprov", &key_service)
            .await
            .unwrap();
        // Record a destroyed secret key under the reserved `secret` namespace.
        sqlx::query(sqlx::AssertSqlSafe(format!(
            "INSERT INTO {schema}.encryption_keys \
             (subject_key, subject_value, status, created_at, destroyed_at) \
             VALUES ($1, 'sec-gone', 'destroyed', $2, $3)"
        )))
        .bind(skilj_core::secrets::SUBJECT_KEY)
        .bind(jiff_sqlx::ToSqlx::to_sqlx(t0))
        .bind(jiff_sqlx::ToSqlx::to_sqlx(t1))
        .execute(&pool)
        .await
        .unwrap();

        let active_blob =
            upload_subject_blob(&pool, &bc_name, "u-active", &key_service, b"blob-body").await;

        // 1. Malformed protected requests mentioning forgotten subjects -> 204 No Content,
        //    no parked row, no pinned blobs.
        for (tok, kind, id, req) in [
            (
                &ev_tok,
                "external_event",
                "mal-ev-missing",
                json!({
                    "payload": { "tenant": "acme", "email": "x", "extra": "u-gone" },
                    "sourceContent": "raw",
                }),
            ),
            (
                &blob_ev_tok,
                "external_event",
                "mal-blob-ev-nonscalar",
                json!({
                    "payload": {
                        "tenant": "acme",
                        "user_id": ["nested", "u-gone"],
                        "doc": active_blob,
                    },
                    "sourceContent": "raw",
                }),
            ),
            (
                &cmd_tok,
                "command_trigger",
                "mal-cmd-nonobject",
                json!({ "payload": "u-gone" }),
            ),
            (
                &blob_cmd_tok,
                "command_trigger",
                "mal-blob-cmd-numeric",
                json!({
                    "payload": {
                        "tenant": "acme",
                        "broken": { "id": 42 },
                        "doc": active_blob,
                    },
                }),
            ),
            (
                &ev_tok,
                "external_event",
                "mal-ev-reprov",
                json!({
                    "payload": { "tenant": "acme", "broken": "u-reprov" },
                    "sourceContent": "raw",
                }),
            ),
        ] {
            let (status, body) = post_park(&rest, tok, kind, id, t0, req).await;
            assert_eq!(status, StatusCode::NO_CONTENT, "{id}: {body}");
        }
        assert!(db::list_parked_deliveries(&pool, &bc_name)
            .await
            .unwrap()
            .is_empty());
        let (pin_count,): (i64,) = sqlx::query_as(sqlx::AssertSqlSafe(format!(
            "SELECT count(*) FROM {schema}.blob_pins"
        )))
        .fetch_one(&pool)
        .await
        .unwrap();
        assert_eq!(pin_count, 0, "rolled-back park must pin zero blobs");

        // 2. Positive / non-collision controls -> 201 Created.
        for (tok, kind, id, failed_at, req) in [
            (
                &ev_tok,
                "external_event",
                "ctrl-after-destroy",
                t2,
                json!({
                    "payload": { "tenant": "acme", "broken": "u-gone" },
                    "sourceContent": "raw",
                }),
            ),
            (
                &ev_tok,
                "external_event",
                "ctrl-other-active-subject",
                t0,
                json!({
                    "payload": { "tenant": "acme", "user_id": "u-active", "email": "u-gone" },
                    "sourceContent": "raw",
                    "correlationId": "u-gone",
                }),
            ),
            (
                &plain_tok,
                "external_event",
                "ctrl-unprotected",
                t0,
                json!({
                    "payload": { "note": "u-gone" },
                    "sourceContent": "raw",
                }),
            ),
            (
                &private_tok,
                "external_event",
                "ctrl-private-only",
                t0,
                json!({
                    "payload": { "broken": "u-gone" },
                    "sourceContent": "raw",
                }),
            ),
            (
                &ev_tok,
                "external_event",
                "ctrl-secret-namespace",
                t0,
                json!({
                    "payload": { "tenant": "acme", "broken": "sec-gone" },
                    "sourceContent": "raw",
                }),
            ),
            (
                &ev_tok,
                "external_event",
                "ctrl-unrelated-key-ev",
                t0,
                json!({
                    "payload": { "tenant": "acme", "broken": "t-gone" },
                    "sourceContent": "raw",
                }),
            ),
            (
                &cmd_tok,
                "command_trigger",
                "ctrl-unrelated-key-cmd",
                t0,
                json!({
                    "payload": { "tenant": "acme", "broken": "t-gone" },
                }),
            ),
        ] {
            let (status, body) = post_park(&rest, tok, kind, id, failed_at, req).await;
            assert_eq!(status, StatusCode::CREATED, "{id}: {body}");
        }
        assert_eq!(
            db::list_parked_deliveries(&pool, &bc_name)
                .await
                .unwrap()
                .len(),
            7
        );
    });
}

/// CODE-6 concurrency: `mentioned_subject_forgotten_since` locks candidate
/// `encryption_keys` rows `FOR SHARE`, so an uncommitted `destroy_encryption_key`
/// blocks a malformed subject-less park until commit and then resolves to
/// `204 No Content`, while a park that commits first is removed by
/// `forgetSubject`'s post-destroy sweep.
#[test]
fn concurrent_malformed_park_and_forget_subject_never_leaves_surviving_parked_row() {
    runtime().block_on(async {
        if test_database_url().await.is_none() {
            return;
        }
        let (skilj, pool, bc_name, mapping, _admin, jwt) = setup_hardened_context().await;
        let rest = skilj.rest_router();
        let graphql = skilj.graphql_router().await.unwrap();
        let ev_tok = mint_event_token(&pool, &mapping, &bc_name, "SensitiveInbound", None).await;
        let key_service = skilj_core::encryption::KeyService::new(
            skilj_core::encryption::InMemoryKeyProvider::from_bytes([7; 32]),
        );

        // 1. Deterministic FOR UPDATE -> FOR SHARE blocking on a malformed payload.
        db::get_or_create_encryption_key(&pool, &bc_name, "user", "u-mal-locked", &key_service)
            .await
            .unwrap();
        let mut tx = pool.begin().await.unwrap();
        let schema = format!("\"bc_{bc_name}\"");
        sqlx::query(sqlx::AssertSqlSafe(format!(
            "UPDATE {schema}.encryption_keys SET status = 'destroyed', destroyed_at = $1, \
             wrapped_key = NULL, wrap_nonce = NULL \
             WHERE subject_key = 'user' AND subject_value = 'u-mal-locked' AND status = 'active'"
        )))
        .bind(jiff_sqlx::ToSqlx::to_sqlx(test_now()))
        .execute(&mut *tx)
        .await
        .unwrap();

        let rest_clone = rest.clone();
        let tok_clone = ev_tok.clone();
        let park_task = tokio::spawn(async move {
            post_park(
                &rest_clone,
                &tok_clone,
                "external_event",
                "mal-locked-1",
                test_now() - jiff::SignedDuration::from_secs(5),
                json!({
                    "payload": { "tenant": "acme", "broken": "u-mal-locked" },
                    "sourceContent": "raw",
                }),
            )
            .await
        });

        tokio::time::sleep(std::time::Duration::from_millis(150)).await;
        assert!(
            !park_task.is_finished(),
            "FOR SHARE in fallback park must block while destroy holds FOR UPDATE on encryption_keys"
        );
        db::commit(tx).await.unwrap();
        let (status, _) = park_task.await.unwrap();
        assert_eq!(status, StatusCode::NO_CONTENT);
        assert!(db::list_parked_deliveries(&pool, &bc_name)
            .await
            .unwrap()
            .is_empty());

        // 2. Concurrent race between forgetSubject and malformed POST /v1/parked-deliveries.
        for i in 0..8 {
            let subject = format!("u-mal-race-{i}");
            db::get_or_create_encryption_key(&pool, &bc_name, "user", &subject, &key_service)
                .await
                .unwrap();
            let first_failed_at = test_now() - jiff::SignedDuration::from_secs(10);
            let rest_a = rest.clone();
            let tok_a = ev_tok.clone();
            let subj_a = subject.clone();
            let park_fut = async move {
                post_park(
                    &rest_a,
                    &tok_a,
                    "external_event",
                    &format!("mal-race-{i}"),
                    first_failed_at,
                    json!({
                        "payload": { "tenant": "acme", "broken": subj_a },
                        "sourceContent": "raw",
                    }),
                )
                .await
            };
            let forget_fut = graphql_request(
                &graphql,
                Some(&jwt),
                "mutation($bc: String!, $k: String!, $v: String!) { \
                    forgetSubject(boundedContext: $bc, subjectKey: $k, subjectValue: $v) { status } }",
                json!({ "bc": bc_name, "k": "user", "v": subject }),
            );
            let ((park_status, _), forget_resp) = tokio::join!(park_fut, forget_fut);
            assert!(forget_resp.get("errors").is_none(), "{forget_resp:?}");
            assert!(
                matches!(park_status, StatusCode::CREATED | StatusCode::NO_CONTENT),
                "unexpected park status {park_status}"
            );
        }
        assert!(
            db::list_parked_deliveries(&pool, &bc_name)
                .await
                .unwrap()
                .is_empty(),
            "post-destroy sweep and fallback FOR SHARE check must leave zero parked rows after forgetSubject"
        );
    });
}

/// CODE-3: `retryParkedDelivery` discards `CrossContextRoute` and `Deadline`
/// deliveries targeting `BlobSubjectCommand` (declaring only
/// `BlobField::with_subject(...)`) when the named subject was forgotten at or
/// after `first_failed_at` (including after fresh key re-provisioning), while
/// unforgotten and post-erasure (`first_failed_at > destroyed_at`) rows with
/// real uploaded blobs redrive and create events.
#[test]
fn forgotten_subject_discards_blob_subject_cross_context_route_and_deadline_at_redrive() {
    runtime().block_on(async {
        if test_database_url().await.is_none() {
            return;
        }
        let (skilj, pool, bc_name, _mapping, _admin, jwt) = setup_hardened_context().await;
        let graphql = skilj.graphql_router().await.unwrap();

        let t0 = test_now() - jiff::SignedDuration::from_secs(60);
        let t1 = test_now() - jiff::SignedDuration::from_secs(30);
        let t2 = test_now();

        let key_service = skilj_core::encryption::KeyService::new(
            skilj_core::encryption::InMemoryKeyProvider::from_bytes([7; 32]),
        );

        let dummy_blob = json!({
            "$blob": "b-dummy",
            "sha256": "aa",
            "size": 1,
            "media_type": "text/plain",
        });

        let mut forgotten_ids = Vec::new();
        for (idx, (kind, source, user_id, reprovision)) in [
            (
                db::ParkedDeliveryKind::CrossContextRoute,
                "cross-context-route:r-blob",
                "u-cc-gone",
                false,
            ),
            (
                db::ParkedDeliveryKind::CrossContextRoute,
                "cross-context-route:r-blob",
                "u-cc-reprov",
                true,
            ),
            (
                db::ParkedDeliveryKind::Deadline,
                "deadline:blob",
                "u-dl-gone",
                false,
            ),
            (
                db::ParkedDeliveryKind::Deadline,
                "deadline:blob",
                "u-dl-reprov",
                true,
            ),
        ]
        .into_iter()
        .enumerate()
        {
            db::get_or_create_encryption_key(&pool, &bc_name, "user", user_id, &key_service)
                .await
                .unwrap();
            let parked = db::insert_parked_delivery(
                &pool,
                &bc_name,
                source,
                kind,
                &format!("blob-gone-{idx}"),
                None,
                Some(&bc_name),
                Some("BlobSubjectCommand"),
                &json!({
                    "tenant": "acme",
                    "user_id": user_id,
                    "doc": dummy_blob,
                }),
                "err",
                1,
                t0,
                t0,
            )
            .await
            .unwrap();
            db::destroy_encryption_key(&pool, &bc_name, "user", user_id, t1)
                .await
                .unwrap();
            if reprovision {
                db::get_or_create_encryption_key(&pool, &bc_name, "user", user_id, &key_service)
                    .await
                    .unwrap();
            }
            forgotten_ids.push(parked.id);
        }

        for id in &forgotten_ids {
            let resp = graphql_request(
                &graphql,
                Some(&jwt),
                "mutation($bc: String!, $id: String!) { retryParkedDelivery(boundedContext: $bc, id: $id) { id } }",
                json!({ "bc": bc_name, "id": id }),
            )
            .await;
            assert!(resp.get("errors").is_none(), "{resp:?}");
        }
        assert!(db::list_parked_deliveries(&pool, &bc_name)
            .await
            .unwrap()
            .is_empty());
        assert!(db::list_events_for_bounded_context(&pool, &bc_name)
            .await
            .unwrap()
            .is_empty());
        assert!(db::list_commands_for_bounded_context(&pool, &bc_name)
            .await
            .unwrap()
            .is_empty());
        for user_id in ["u-cc-gone", "u-dl-gone"] {
            assert_eq!(
                db::get_active_encryption_key(&pool, &bc_name, "user", user_id)
                    .await
                    .unwrap(),
                None,
                "discarded redrive must not provision a fresh key for {user_id}"
            );
        }

        // Post-erasure setup for u-after: key destroyed at t1, new key/blobs uploaded at t2 > t1.
        db::get_or_create_encryption_key(&pool, &bc_name, "user", "u-after", &key_service)
            .await
            .unwrap();
        db::destroy_encryption_key(&pool, &bc_name, "user", "u-after", t1)
            .await
            .unwrap();

        let cc_ok_blob =
            upload_subject_blob(&pool, &bc_name, "u-cc-ok", &key_service, b"cc-ok").await;
        let dl_ok_blob =
            upload_subject_blob(&pool, &bc_name, "u-dl-ok", &key_service, b"dl-ok").await;
        let cc_after_blob =
            upload_subject_blob(&pool, &bc_name, "u-after", &key_service, b"cc-after").await;
        let dl_after_blob =
            upload_subject_blob(&pool, &bc_name, "u-after", &key_service, b"dl-after").await;

        let mut ok_ids = Vec::new();
        for (idx, (kind, source, user_id, failed_at, blob)) in [
            (
                db::ParkedDeliveryKind::CrossContextRoute,
                "cross-context-route:r-blob",
                "u-cc-ok",
                t0,
                cc_ok_blob,
            ),
            (
                db::ParkedDeliveryKind::Deadline,
                "deadline:blob",
                "u-dl-ok",
                t0,
                dl_ok_blob,
            ),
            (
                db::ParkedDeliveryKind::CrossContextRoute,
                "cross-context-route:r-blob",
                "u-after",
                t2,
                cc_after_blob,
            ),
            (
                db::ParkedDeliveryKind::Deadline,
                "deadline:blob",
                "u-after",
                t2,
                dl_after_blob,
            ),
        ]
        .into_iter()
        .enumerate()
        {
            let parked = db::insert_parked_delivery(
                &pool,
                &bc_name,
                source,
                kind,
                &format!("blob-ok-{idx}"),
                None,
                Some(&bc_name),
                Some("BlobSubjectCommand"),
                &json!({
                    "tenant": "acme",
                    "user_id": user_id,
                    "doc": blob,
                }),
                "err",
                1,
                failed_at,
                failed_at,
            )
            .await
            .unwrap();
            ok_ids.push(parked.id);
        }

        for id in &ok_ids {
            let resp = graphql_request(
                &graphql,
                Some(&jwt),
                "mutation($bc: String!, $id: String!) { retryParkedDelivery(boundedContext: $bc, id: $id) { id } }",
                json!({ "bc": bc_name, "id": id }),
            )
            .await;
            assert!(resp.get("errors").is_none(), "{resp:?}");
        }
        assert!(db::list_parked_deliveries(&pool, &bc_name)
            .await
            .unwrap()
            .is_empty());
        assert_eq!(
            db::list_events_for_bounded_context(&pool, &bc_name)
                .await
                .unwrap()
                .len(),
            4
        );
    });
}
