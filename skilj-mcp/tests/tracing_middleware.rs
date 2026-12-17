#![cfg(feature = "http")]
//! Verifies `skilj-mcp`'s Streamable HTTP router tracing parity: path-only
//! span attributes (omitting query strings), W3C `traceparent` parent
//! extraction, and `otel.status_description` on 5xx responses.
//!
//! One test per file: `opentelemetry::global::set_text_map_propagator` is
//! process-wide state.

use axum::body::Body;
use axum::http::{HeaderMap, Request, StatusCode};
use opentelemetry::trace::TracerProvider;
use opentelemetry_sdk::propagation::TraceContextPropagator;
use opentelemetry_sdk::testing::trace::new_test_exporter;
use opentelemetry_sdk::trace::SdkTracerProvider;
use serde_json::Value;
use skilj_mcp::http::{presented_credential, router, Backend, Credential, Failure};
use skilj_mcp::protocol::Server;
use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use tower::ServiceExt;
use tracing_subscriber::prelude::*;

type BoxFut<'a, T> = Pin<Box<dyn Future<Output = T> + Send + 'a>>;

struct Stub;

impl Backend for Stub {
    type Caller = ();

    fn authenticate<'a>(&'a self, headers: &'a HeaderMap) -> BoxFut<'a, Result<(), Failure>> {
        Box::pin(async move {
            match presented_credential(headers) {
                Some(Credential::Token { id: "good", .. }) => Ok(()),
                Some(Credential::Token { id: "down", .. }) => Err(Failure::Internal),
                Some(_) => Err(Failure::Unauthenticated { presented: true }),
                None => Err(Failure::Unauthenticated { presented: false }),
            }
        })
    }

    fn server_for<'a>(
        &'a self,
        _caller: &'a (),
        _message: &'a Value,
    ) -> BoxFut<'a, Result<Server, Failure>> {
        Box::pin(async move { Ok(Server::new("stub", "1")) })
    }
}

#[tokio::test]
async fn mcp_router_traces_path_only_extracts_traceparent_and_marks_500() {
    let (exporter, mut rx, _rx_shutdown) = new_test_exporter();
    let provider = SdkTracerProvider::builder()
        .with_simple_exporter(exporter)
        .build();
    opentelemetry::global::set_text_map_propagator(TraceContextPropagator::new());
    let tracer = provider.tracer("test");
    let subscriber =
        tracing_subscriber::registry().with(tracing_opentelemetry::layer().with_tracer(tracer));
    let _guard = tracing::subscriber::set_default(subscriber);

    let app = router("/v1/mcp", Arc::new(Stub), None);
    let injected_trace_id = "4bf92f3577b34da6a3ce929d0e0e4736";

    let err_request = Request::builder()
        .method("POST")
        .uri("/v1/mcp?token=secret-query&subjectValue=alice")
        .header("authorization", "Bearer down.secret")
        .header(
            "traceparent",
            format!("00-{injected_trace_id}-00f067aa0ba902b7-01"),
        )
        .body(Body::from(r#"{"jsonrpc":"2.0","id":1,"method":"ping"}"#))
        .unwrap();
    let err_resp = app.clone().oneshot(err_request).await.unwrap();
    assert_eq!(err_resp.status(), StatusCode::INTERNAL_SERVER_ERROR);

    let not_found = app
        .oneshot(
            Request::builder()
                .method("GET")
                .uri("/v1/nonexistent?secret=leak")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(not_found.status(), StatusCode::NOT_FOUND);

    provider.force_flush().expect("flush succeeds");
    let mut request_spans = Vec::new();
    while let Ok(span_data) = rx.try_recv() {
        if span_data.name == "request" {
            request_spans.push(span_data);
        }
    }
    assert_eq!(request_spans.len(), 2, "expected 2 request spans");

    let span_attr = |span: &opentelemetry_sdk::trace::SpanData, key: &str| {
        span.attributes
            .iter()
            .find(|kv| kv.key.as_str() == key)
            .map(|kv| kv.value.as_str().into_owned())
    };
    for span in &request_spans {
        assert!(
            span_attr(span, "uri").is_none(),
            "span must not emit uri attribute: {:?}",
            span.attributes
        );
        for kv in &span.attributes {
            let val = kv.value.as_str();
            assert!(
                !val.contains("secret-query") && !val.contains("alice") && !val.contains("leak"),
                "query parameter leaked into {}: {val}",
                kv.key
            );
        }
    }

    let mcp_span = request_spans
        .iter()
        .find(|s| span_attr(s, "path").as_deref() == Some("/v1/mcp"))
        .expect("expected request span for /v1/mcp");
    assert_eq!(
        mcp_span.span_context.trace_id().to_string(),
        injected_trace_id
    );
    assert_ne!(
        mcp_span.parent_span_id,
        opentelemetry::trace::SpanId::INVALID
    );
    assert!(
        matches!(mcp_span.status, opentelemetry::trace::Status::Error { .. }),
        "expected Error status for 500 response, got {:?}",
        mcp_span.status
    );

    request_spans
        .iter()
        .find(|s| span_attr(s, "path").as_deref() == Some("/v1/nonexistent"))
        .expect("expected request span for /v1/nonexistent");
}
