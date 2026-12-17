//! Verifies `skilj_graphql::router` emits `path` (omitting query strings)
//! rather than `uri` and extracts W3C `traceparent` headers.
//!
//! One test per file: `opentelemetry::global::set_text_map_propagator` is
//! process-wide state.

use axum::body::Body;
use axum::http::{Request, StatusCode};
use opentelemetry::trace::TracerProvider;
use opentelemetry_sdk::propagation::TraceContextPropagator;
use opentelemetry_sdk::testing::trace::new_test_exporter;
use opentelemetry_sdk::trace::SdkTracerProvider;
use skilj::Skilj;
use skilj_core::db::{self, Pool};
use tower::ServiceExt;
use tracing_subscriber::prelude::*;

async fn provisioned_database_url() -> Option<String> {
    skilj_test_support::database_url("skilj_graphql_router_tracing_test").await
}

#[tokio::test]
async fn graphql_router_traces_path_only_and_extracts_traceparent() {
    let Some(database_url) = provisioned_database_url().await else {
        return;
    };
    let pool: Pool = match db::connect(&database_url).await {
        Ok(pool) => pool,
        Err(e) => {
            eprintln!("skipping: connecting to the test database failed: {e}");
            return;
        }
    };
    db::migrate(&pool)
        .await
        .expect("a migration failing is the code under test failing, never a skip");

    let (skilj, _) = Skilj::builder(database_url).build().await.unwrap();
    let app = skilj.graphql_router().await.unwrap();

    let (exporter, mut rx, _rx_shutdown) = new_test_exporter();
    let provider = SdkTracerProvider::builder()
        .with_simple_exporter(exporter)
        .build();
    opentelemetry::global::set_text_map_propagator(TraceContextPropagator::new());
    let tracer = provider.tracer("test");
    let subscriber =
        tracing_subscriber::registry().with(tracing_opentelemetry::layer().with_tracer(tracer));
    let _guard = tracing::subscriber::set_default(subscriber);

    let injected_trace_id = "4bf92f3577b34da6a3ce929d0e0e4736";
    let gql_resp = app
        .clone()
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/graphql?subjectKey=customer&subjectValue=alice-secret")
                .header("content-type", "application/json")
                .header(
                    "traceparent",
                    format!("00-{injected_trace_id}-00f067aa0ba902b7-01"),
                )
                .body(Body::from(r#"{"query":"{ __typename }"}"#))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(gql_resp.status(), StatusCode::OK);

    let not_found_resp = app
        .oneshot(
            Request::builder()
                .method("GET")
                .uri("/not-graphql?secret=leak")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(not_found_resp.status(), StatusCode::NOT_FOUND);

    provider.force_flush().expect("flush succeeds");
    let mut all_spans = Vec::new();
    while let Ok(span_data) = rx.try_recv() {
        all_spans.push(span_data);
    }

    let span_attr = |span: &opentelemetry_sdk::trace::SpanData, key: &str| {
        span.attributes
            .iter()
            .find(|kv| kv.key.as_str() == key)
            .map(|kv| kv.value.as_str().into_owned())
    };
    for span in &all_spans {
        assert!(
            span_attr(span, "uri").is_none(),
            "span `{}` must not record `uri`: {:?}",
            span.name,
            span.attributes
        );
        for kv in &span.attributes {
            let val = kv.value.as_str();
            assert!(
                !val.contains("alice-secret")
                    && !val.contains("subjectKey")
                    && !val.contains("leak"),
                "query parameter leaked into {}: {val}",
                kv.key
            );
        }
    }

    let http_spans: Vec<_> = all_spans
        .iter()
        .filter(|s| s.name == "request" && span_attr(s, "method").is_some())
        .collect();
    assert_eq!(http_spans.len(), 2, "expected 2 HTTP request spans");

    let gql_span = http_spans
        .iter()
        .find(|s| span_attr(s, "path").as_deref() == Some("/graphql"))
        .expect("expected request span with path=/graphql");
    assert_eq!(
        gql_span.span_context.trace_id().to_string(),
        injected_trace_id
    );
    assert_ne!(
        gql_span.parent_span_id,
        opentelemetry::trace::SpanId::INVALID
    );

    http_spans
        .iter()
        .find(|s| span_attr(s, "path").as_deref() == Some("/not-graphql"))
        .expect("expected request span with path=/not-graphql");
}
