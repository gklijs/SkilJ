//! Verifies `server.rs`'s own local JWKS/IdP shortcut actually
//! authenticates a real GraphQL request end to end - a real HTTP POST
//! through `Skilj::graphql_router()`, a JWT signed with the exact
//! mechanism `sign_jwt`/`serve_local_jwks` use, real JWT verification
//! against a real local JWKS server, into a real `AdminAccess`-gated
//! resolver. Same fixed test RSA keypair as `skilj/tests/graphql_admin_console.rs`
//! (that file's own doc comment explains why reusing a fixed, publicly-
//! known key is fine here) - in `support`, shared with `agent_tools.rs`,
//! since `server.rs`'s own copy lives in a binary, not something a test
//! file can pull in.
#![expect(
    clippy::unwrap_used,
    reason = "integration test helpers; allow-unwrap-in-tests skips only #[test] fns and #[cfg(test)] modules"
)]

mod support;

use axum::body::Body;
use axum::http::{Request, StatusCode};
use http_body_util::BodyExt;
use serde_json::json;
use skilj::{IdpConfig, SigningAlgorithm, Skilj};
use support::{runtime, serve_jwks, sign_jwt, test_db, TEST_AUDIENCE, TEST_ISSUER};
use tower::ServiceExt;

async fn graphql_request(router: &axum::Router, jwt: &str, query: &str) -> serde_json::Value {
    let request = Request::builder()
        .method("POST")
        .uri("/graphql")
        .header("authorization", format!("Bearer {jwt}"))
        .header("content-type", "application/json")
        .body(Body::from(json!({ "query": query }).to_string()))
        .unwrap();

    let response = router.clone().oneshot(request).await.unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    let body = response.into_body().collect().await.unwrap().to_bytes();
    serde_json::from_slice(&body).unwrap()
}

#[test]
fn a_jwt_signed_against_the_local_jwks_server_authenticates_a_real_query() {
    runtime().block_on(async {
        let Some((database_url, pool)) = test_db().await else {
            return;
        };
        let mappings = support::seed_admin(&pool).await;
        let external_subject = mappings[0].role.external_subject.clone();
        let jwks_url = serve_jwks().await;

        let (skilj, report) = skilj_demo::register(Skilj::builder(database_url))
            .reconciliation_role(external_subject.clone())
            .identity_provider(IdpConfig::new(
                jwks_url.parse().unwrap(),
                TEST_ISSUER,
                TEST_AUDIENCE,
                SigningAlgorithm::Rs256,
            ))
            .build()
            .await
            .unwrap();
        assert_eq!(report.skipped_no_access, Vec::<String>::new());

        let router = skilj.graphql_router().await.unwrap();
        let jwt = sign_jwt(&external_subject, &[TEST_AUDIENCE]);

        // `queryEvents` is `AdminAccess`-gated - the seeded Role's own
        // `Admin`-level mapping (from `support::seed_admin`) is exactly
        // what it needs, the same level `server.rs`'s own seeded Role
        // gets. Not asserting an empty result: `skilj_demo::banking::BOUNDED_CONTEXT`
        // is a fixed name every test file in this crate shares (see
        // `support`'s own doc comment on why), so `banking.rs`'s own
        // tests may well have already appended real `MoneyDeposited`
        // events here by the time this one runs. What's under test is
        // that this request authenticates at all and the resolver runs
        // for real - not what it happens to return.
        let query = format!(
            "query {{ queryEvents(boundedContext: {:?}, eventTypes: [\"MoneyDeposited\"]) {{ sequence }} }}",
            skilj_demo::banking::BOUNDED_CONTEXT,
        );
        let response = graphql_request(&router, &jwt, &query).await;

        assert!(
            response.get("errors").is_none(),
            "expected no GraphQL errors, got {response:?}"
        );
        assert!(
            response["data"]["queryEvents"].is_array(),
            "expected a real (possibly non-empty) queryEvents array, got {response:?}"
        );
    });
}
