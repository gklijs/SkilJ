//! Verifies `graphql::Client::request` end to end against a small local
//! mock HTTP server: the request it actually sends (method, bearer auth,
//! `{query, variables}` body shape) and how it parses a response back
//! (`data` on success, `errors[]` - including the `code`/`traceId`
//! extensions - into a typed `ClientError::Graphql` on failure).
#![expect(
    clippy::unwrap_used,
    reason = "integration test helpers; allow-unwrap-in-tests skips only #[test] fns and #[cfg(test)] modules"
)]

use serde_json::{json, Value};
use skilj_tui::graphql::{Client, ClientError};
use std::sync::{Arc, Mutex};

async fn serve(response_body: Value, captured: Arc<Mutex<Option<Value>>>) -> reqwest::Url {
    let app = axum::Router::new().route(
        "/graphql",
        axum::routing::post(
            move |headers: axum::http::HeaderMap, axum::Json(body): axum::Json<Value>| {
                let response_body = response_body.clone();
                let captured = captured.clone();
                async move {
                    *captured.lock().unwrap() = Some(json!({
                        "body": body,
                        "authorization": headers
                            .get(axum::http::header::AUTHORIZATION)
                            .and_then(|v| v.to_str().ok())
                            .map(str::to_string),
                    }));
                    axum::Json(response_body)
                }
            },
        ),
    );
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move {
        axum::serve(listener, app).await.unwrap();
    });
    format!("http://{addr}/graphql").parse().unwrap()
}

#[tokio::test]
async fn sends_the_bearer_token_and_the_query_variables_shape() {
    let captured = Arc::new(Mutex::new(None));
    let endpoint = serve(json!({ "data": { "ok": true } }), captured.clone()).await;
    let client = Client::new(endpoint, "test-jwt".to_string());

    let data = client
        .request("query($x: Int!) { thing(x: $x) }", json!({ "x": 1 }))
        .await
        .expect("a well-formed data response should parse as Ok");

    assert_eq!(data, json!({ "ok": true }));
    let captured = captured
        .lock()
        .unwrap()
        .clone()
        .expect("the server should have captured one request");
    assert_eq!(captured["authorization"], "Bearer test-jwt");
    assert_eq!(
        captured["body"]["query"],
        "query($x: Int!) { thing(x: $x) }"
    );
    assert_eq!(captured["body"]["variables"], json!({ "x": 1 }));
}

#[tokio::test]
async fn graphql_errors_carry_their_code_and_trace_id() {
    let captured = Arc::new(Mutex::new(None));
    let endpoint = serve(
        json!({
            "errors": [{
                "message": "no active superadmin",
                "extensions": { "code": "not_superadmin", "traceId": "abc123" },
            }]
        }),
        captured,
    )
    .await;
    let client = Client::new(endpoint, "test-jwt".to_string());

    let error = client
        .request("query { boundedContexts { name } }", Value::Null)
        .await
        .expect_err("a response with a non-empty errors[] should be Err");

    let ClientError::Graphql(errors) = error else {
        panic!("expected ClientError::Graphql, got {error:?}");
    };
    assert_eq!(errors.len(), 1);
    assert_eq!(errors[0].message, "no active superadmin");
    assert_eq!(errors[0].code.as_deref(), Some("not_superadmin"));
    assert_eq!(errors[0].trace_id.as_deref(), Some("abc123"));
}

/// A field left out of the token's schema (docs/architecture.md §265),
/// such as `eventTypes` for a read-only token, fails validation: no
/// `extensions`, `data` null. It is a GraphQL error with its message, not
/// a malformed response.
#[tokio::test]
async fn an_unknown_field_validation_error_is_a_graphql_error_without_a_code() {
    let captured = Arc::new(Mutex::new(None));
    let endpoint = serve(
        json!({
            "data": null,
            "errors": [{
                "message": "Unknown field \"eventTypes\" on type \"Query\".",
                "locations": [{ "line": 1, "column": 21 }],
            }]
        }),
        captured,
    )
    .await;
    let client = Client::new(endpoint, "test-jwt".to_string());

    let error = client
        .request(
            "query($bc: String!) { eventTypes(boundedContext: $bc) { name schema } }",
            json!({ "bc": "banking" }),
        )
        .await
        .expect_err("a validation error should be Err");

    let ClientError::Graphql(errors) = error else {
        panic!("expected ClientError::Graphql, got {error:?}");
    };
    assert_eq!(errors.len(), 1);
    assert_eq!(
        errors[0].message,
        "Unknown field \"eventTypes\" on type \"Query\"."
    );
    assert_eq!(errors[0].code, None);
    assert_eq!(errors[0].trace_id, None);
}

#[tokio::test]
async fn a_response_with_neither_data_nor_errors_is_a_malformed_response_error() {
    let captured = Arc::new(Mutex::new(None));
    let endpoint = serve(json!({}), captured).await;
    let client = Client::new(endpoint, "test-jwt".to_string());

    let error = client
        .request("query { x }", Value::Null)
        .await
        .expect_err("a response with neither data nor errors should be Err");

    assert!(
        matches!(error, ClientError::MalformedResponse(_)),
        "got {error:?}"
    );
}
