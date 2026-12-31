//! End-to-end GraphQL tests for the rebuild/discard race error
//! propagation: when `discardProjectionRebuild` has already removed the
//! pending row, a subsequent `rebuildProjection` must surface
//! `no_projection_rebuild_staged` (G8); when `rebuildProjection` has
//! already transitioned the pending row to building, a subsequent
//! `discardProjectionRebuild` must surface the same error (G9).
//!
//! Same real-HTTP-through-`Skilj::graphql_router()`, real-JWKS-server
//! harness as `skilj/tests/graphql_type_registration.rs` - see its own
//! doc comment for the details.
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
use skilj_core::access_control::{AccessLevel, Role, RoleAccessMapping, RoleStatus};
use skilj_core::bootstrap::ContextCreator;
use skilj_core::db::Pool;
use skilj_core::event_store::{BoundedContext, BoundedContextStatus};
use skilj_core::shared::generate_token_id;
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
const TEST_AUDIENCE: &str = "skilj-test-client";

struct TestDb {
    database_url: String,
}

static TEST_DB: tokio::sync::OnceCell<Option<TestDb>> = tokio::sync::OnceCell::const_new();

fn runtime() -> &'static tokio::runtime::Runtime {
    static RUNTIME: std::sync::OnceLock<tokio::runtime::Runtime> = std::sync::OnceLock::new();
    RUNTIME.get_or_init(|| {
        tokio::runtime::Runtime::new()
            .expect("failed to build a tokio runtime for rebuild_race_graphql tests")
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
    let url = skilj_test_support::database_url("skilj_rebuild_race_graphql_test").await?;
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

async fn setup() -> (Skilj, Pool, String, String) {
    let database_url = test_database_url()
        .await
        .expect("test_database_url() must be Some - caller already checked");
    let jwks_url = serve_jwks().await;

    let (skilj, _report) = Skilj::builder(database_url.clone())
        .identity_provider(IdpConfig::new(
            jwks_url.parse().unwrap(),
            TEST_ISSUER,
            TEST_AUDIENCE,
            SigningAlgorithm::Rs256,
        ))
        .build()
        .await
        .unwrap();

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

    let jwt = sign_jwt(&admin_subject);
    (skilj, pool, bc_name, jwt)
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

const REGISTER_PROJECTION_MUTATION: &str = "\
    mutation($bc: String!, $name: String!) { \
        registerProjection(boundedContext: $bc, name: $name, schema: \"{\\\"properties\\\":{}}\", \
            consumedEventTypes: [], sync: false) { outcome } \
    }";

const STAGE_REBUILD_MUTATION: &str = "\
    mutation($bc: String!, $name: String!) { \
        registerProjection(boundedContext: $bc, name: $name, schema: \"{\\\"properties\\\":{\\\"total\\\":{\\\"type\\\":\\\"number\\\"}}}\", \
            consumedEventTypes: [], sync: false) { outcome rebuild { status } } \
    }";

const REBUILD_PROJECTION_MUTATION: &str = "\
    mutation($bc: String!, $name: String!) { rebuildProjection(boundedContext: $bc, name: $name) { status } }";

const DISCARD_REBUILD_MUTATION: &str = "\
    mutation($bc: String!, $name: String!) { discardProjectionRebuild(boundedContext: $bc, name: $name) { status } }";

/// G8: when the pending row was already discarded, `rebuildProjection`
/// must surface `no_projection_rebuild_staged` rather than a success
/// payload. (Sequential simulation of the race's loser: the discard
/// committed first.)
#[test]
fn rebuild_projection_errors_after_the_rebuild_was_already_discarded() {
    runtime().block_on(async {
        if test_database_url().await.is_none() {
            return;
        }
        let (skilj, _pool, bc_name, jwt) = setup().await;
        let router = skilj.graphql_router().await.unwrap();

        // Register a fresh projection.
        let response = graphql_request(
            &router,
            Some(&jwt),
            REGISTER_PROJECTION_MUTATION,
            json!({ "bc": bc_name, "name": "AccountBalance" }),
        )
        .await;
        assert!(
            response.get("errors").is_none(),
            "unexpected errors: {response:?}"
        );
        assert_eq!(response["data"]["registerProjection"]["outcome"], "CREATED");

        // Stage a rebuild.
        let response = graphql_request(
            &router,
            Some(&jwt),
            STAGE_REBUILD_MUTATION,
            json!({ "bc": bc_name, "name": "AccountBalance" }),
        )
        .await;
        assert!(
            response.get("errors").is_none(),
            "unexpected errors: {response:?}"
        );
        assert_eq!(
            response["data"]["registerProjection"]["outcome"],
            "REBUILD_STAGED"
        );

        // Discard the staged rebuild.
        let response = graphql_request(
            &router,
            Some(&jwt),
            DISCARD_REBUILD_MUTATION,
            json!({ "bc": bc_name, "name": "AccountBalance" }),
        )
        .await;
        assert!(
            response.get("errors").is_none(),
            "unexpected errors: {response:?}"
        );
        assert_eq!(
            response["data"]["discardProjectionRebuild"]["status"],
            "PENDING"
        );

        // rebuildProjection must now fail with no_projection_rebuild_staged.
        let response = graphql_request(
            &router,
            Some(&jwt),
            REBUILD_PROJECTION_MUTATION,
            json!({ "bc": bc_name, "name": "AccountBalance" }),
        )
        .await;
        assert!(
            response["data"]["rebuildProjection"].is_null(),
            "expected an error, not success: {response:?}"
        );
        assert_eq!(
            response["errors"][0]["extensions"]["code"],
            "no_projection_rebuild_staged"
        );
    });
}

/// G9: when the pending row was already transitioned to building,
/// `discardProjectionRebuild` must surface `no_projection_rebuild_staged`
/// rather than a success payload. (Sequential simulation of the race's
/// loser: the transition committed first.)
#[test]
fn discard_projection_rebuild_errors_after_the_rebuild_was_already_transitioned() {
    runtime().block_on(async {
        if test_database_url().await.is_none() {
            return;
        }
        let (skilj, _pool, bc_name, jwt) = setup().await;
        let router = skilj.graphql_router().await.unwrap();

        // Register a fresh projection.
        let response = graphql_request(
            &router,
            Some(&jwt),
            REGISTER_PROJECTION_MUTATION,
            json!({ "bc": bc_name, "name": "AccountBalance" }),
        )
        .await;
        assert!(
            response.get("errors").is_none(),
            "unexpected errors: {response:?}"
        );
        assert_eq!(response["data"]["registerProjection"]["outcome"], "CREATED");

        // Stage a rebuild.
        let response = graphql_request(
            &router,
            Some(&jwt),
            STAGE_REBUILD_MUTATION,
            json!({ "bc": bc_name, "name": "AccountBalance" }),
        )
        .await;
        assert!(
            response.get("errors").is_none(),
            "unexpected errors: {response:?}"
        );
        assert_eq!(
            response["data"]["registerProjection"]["outcome"],
            "REBUILD_STAGED"
        );

        // Transition the pending row to building.
        let response = graphql_request(
            &router,
            Some(&jwt),
            REBUILD_PROJECTION_MUTATION,
            json!({ "bc": bc_name, "name": "AccountBalance" }),
        )
        .await;
        assert!(
            response.get("errors").is_none(),
            "unexpected errors: {response:?}"
        );
        assert_eq!(response["data"]["rebuildProjection"]["status"], "BUILDING");

        // discardProjectionRebuild must now fail with
        // no_projection_rebuild_staged.
        let response = graphql_request(
            &router,
            Some(&jwt),
            DISCARD_REBUILD_MUTATION,
            json!({ "bc": bc_name, "name": "AccountBalance" }),
        )
        .await;
        assert!(
            response["data"]["discardProjectionRebuild"].is_null(),
            "expected an error, not success: {response:?}"
        );
        assert_eq!(
            response["errors"][0]["extensions"]["code"],
            "no_projection_rebuild_staged"
        );
    });
}

/// G4/G8: rebuildProjection happy path through GraphQL - stages a
/// rebuild, transitions it to building, confirms the success payload.
#[test]
fn rebuild_projection_happy_path_via_graphql() {
    runtime().block_on(async {
        if test_database_url().await.is_none() {
            return;
        }
        let (skilj, _pool, bc_name, jwt) = setup().await;
        let router = skilj.graphql_router().await.unwrap();

        let response = graphql_request(
            &router,
            Some(&jwt),
            REGISTER_PROJECTION_MUTATION,
            json!({ "bc": bc_name, "name": "AccountBalance" }),
        )
        .await;
        assert!(
            response.get("errors").is_none(),
            "unexpected errors: {response:?}"
        );

        let response = graphql_request(
            &router,
            Some(&jwt),
            STAGE_REBUILD_MUTATION,
            json!({ "bc": bc_name, "name": "AccountBalance" }),
        )
        .await;
        assert!(
            response.get("errors").is_none(),
            "unexpected errors: {response:?}"
        );
        assert_eq!(
            response["data"]["registerProjection"]["outcome"],
            "REBUILD_STAGED"
        );

        let response = graphql_request(
            &router,
            Some(&jwt),
            REBUILD_PROJECTION_MUTATION,
            json!({ "bc": bc_name, "name": "AccountBalance" }),
        )
        .await;
        assert!(
            response.get("errors").is_none(),
            "unexpected errors: {response:?}"
        );
        assert_eq!(response["data"]["rebuildProjection"]["status"], "BUILDING");
    });
}

/// G5/G9: discardProjectionRebuild happy path through GraphQL - stages a
/// rebuild, discards it, confirms the success payload.
#[test]
fn discard_projection_rebuild_happy_path_via_graphql() {
    runtime().block_on(async {
        if test_database_url().await.is_none() {
            return;
        }
        let (skilj, _pool, bc_name, jwt) = setup().await;
        let router = skilj.graphql_router().await.unwrap();

        let response = graphql_request(
            &router,
            Some(&jwt),
            REGISTER_PROJECTION_MUTATION,
            json!({ "bc": bc_name, "name": "MonthlyReport" }),
        )
        .await;
        assert!(
            response.get("errors").is_none(),
            "unexpected errors: {response:?}"
        );

        let response = graphql_request(
            &router,
            Some(&jwt),
            STAGE_REBUILD_MUTATION,
            json!({ "bc": bc_name, "name": "MonthlyReport" }),
        )
        .await;
        assert!(
            response.get("errors").is_none(),
            "unexpected errors: {response:?}"
        );
        assert_eq!(
            response["data"]["registerProjection"]["outcome"],
            "REBUILD_STAGED"
        );

        let response = graphql_request(
            &router,
            Some(&jwt),
            DISCARD_REBUILD_MUTATION,
            json!({ "bc": bc_name, "name": "MonthlyReport" }),
        )
        .await;
        assert!(
            response.get("errors").is_none(),
            "unexpected errors: {response:?}"
        );
        assert_eq!(
            response["data"]["discardProjectionRebuild"]["status"],
            "PENDING"
        );
    });
}
