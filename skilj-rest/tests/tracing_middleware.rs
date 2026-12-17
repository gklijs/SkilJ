//! Verifies `skilj-rest`'s own tracing wiring end to end, with no real
//! OTel collector needed - `router()`'s `TraceLayer` produces an HTTP
//! span for every request, and its `extract_trace_context` middleware
//! (`routes::extract_trace_context`) makes a request carrying a W3C
//! `traceparent` header continue that trace rather than starting a new
//! one. Uses `opentelemetry_sdk`'s own `testing` exporter (feature-gated,
//! dev-only - see docs/architecture.md's tracing section) to observe the
//! actually-exported `SpanData`, the same real `tracing-opentelemetry`
//! plumbing a consuming application like `skilj-demo` installs, just
//! pointed at an in-process channel instead of a collector.
//!
//! One test per file (not per crate convention, but deliberate here):
//! `opentelemetry::global::set_text_map_propagator` is process-wide
//! state, and `cargo test` runs every `#[tokio::test]` in one file
//! concurrently by default - a second test setting its own propagator
//! would race this one.

use axum::body::Body;
use axum::http::Request;
use opentelemetry::trace::TracerProvider;
use opentelemetry_sdk::propagation::TraceContextPropagator;
use opentelemetry_sdk::testing::trace::new_test_exporter;
use opentelemetry_sdk::trace::SdkTracerProvider;
use skilj_core::command_batcher::CommandBatcher;
use skilj_core::event_cache::EventCache;
use skilj_core::event_store::{Event, EventBroadcaster};
use skilj_core::plugin::{CommandDispatcher, ProjectionDispatcher, SnapshotDispatcher};
use skilj_core::shared::CommandDecision;
use tower::ServiceExt;
use tracing_subscriber::prelude::*;

struct NoopCommandDispatcher;
impl CommandDispatcher for NoopCommandDispatcher {
    fn dispatch(
        &self,
        _bounded_context: &str,
        _command_type: &str,
        _payload: &str,
        _matching_events: &[Event],
    ) -> Option<skilj_core::error::Result<CommandDecision>> {
        None
    }
    fn required_role(
        &self,
        _bounded_context: &str,
        _command_type: &str,
    ) -> Option<Option<&'static str>> {
        None
    }
    fn snapshot_name(
        &self,
        _bounded_context: &str,
        _command_type: &str,
    ) -> Option<Option<&'static str>> {
        None
    }
    fn dispatch_from_snapshot(
        &self,
        _bounded_context: &str,
        _command_type: &str,
        _payload: &str,
        _snapshot_state_json: &str,
        _events_since_snapshot: &[Event],
        _context: &skilj_core::plugin::DecisionContext,
    ) -> Option<skilj_core::error::Result<CommandDecision>> {
        None
    }
}

struct NoopProjectionDispatcher;
impl ProjectionDispatcher for NoopProjectionDispatcher {
    fn keys(
        &self,
        _bounded_context: &str,
        _projection_name: &str,
        _event: &Event,
    ) -> Option<Vec<String>> {
        None
    }
    fn project(
        &self,
        _bounded_context: &str,
        _projection_name: &str,
        _state_json: &str,
        _event: &Event,
        _key: &str,
    ) -> Option<skilj_core::error::Result<String>> {
        None
    }
    fn default_state(&self, _bounded_context: &str, _projection_name: &str) -> Option<String> {
        None
    }
    fn owner_tag_key(
        &self,
        _bounded_context: &str,
        _projection_name: &str,
    ) -> Option<Option<&'static str>> {
        None
    }

    // `requires_capability` intentionally not overridden - the trait's own default
    // (`None`) already reads identically to what a plain-`None` override
    // here would return.
}

struct NoopSnapshotDispatcher;
impl SnapshotDispatcher for NoopSnapshotDispatcher {
    fn snapshot_names(&self, _bounded_context: &str) -> Vec<&'static str> {
        Vec::new()
    }
    fn tag_key(&self, _bounded_context: &str, _snapshot_name: &str) -> Option<&'static str> {
        None
    }
    fn owner_tag_key(
        &self,
        _bounded_context: &str,
        _snapshot_name: &str,
    ) -> Option<Option<&'static str>> {
        None
    }
    fn version(&self, _bounded_context: &str, _snapshot_name: &str) -> Option<u64> {
        None
    }
    fn fold(
        &self,
        _bounded_context: &str,
        _snapshot_name: &str,
        _state_json: &str,
        _event: &Event,
    ) -> Option<skilj_core::error::Result<String>> {
        None
    }
    fn default_state(&self, _bounded_context: &str, _snapshot_name: &str) -> Option<String> {
        None
    }
}

#[tokio::test]
async fn a_request_with_a_traceparent_header_continues_that_trace() {
    let (exporter, mut rx, _rx_shutdown) = new_test_exporter();
    let provider = SdkTracerProvider::builder()
        .with_simple_exporter(exporter)
        .build();
    opentelemetry::global::set_text_map_propagator(TraceContextPropagator::new());
    let tracer = provider.tracer("test");
    let subscriber =
        tracing_subscriber::registry().with(tracing_opentelemetry::layer().with_tracer(tracer));
    let _guard = tracing::subscriber::set_default(subscriber);

    // `connect_lazy` never actually dials Postgres until a query runs -
    // fine here, since this test only cares about the span the request
    // produces, not a successful response (every route fails auth
    // against an unreachable pool, which is fine: the request's own span
    // still wraps the whole response, error or not). A short
    // `acquire_timeout` keeps that failure fast rather than waiting out
    // sqlx's own 30s default.
    let pool = sqlx::postgres::PgPoolOptions::new()
        .acquire_timeout(std::time::Duration::from_millis(200))
        .connect_lazy("postgres://user:pass@127.0.0.1:1/db")
        .expect("connect_lazy doesn't dial the database, so this can't fail");

    let app = skilj_rest::router(
        pool.clone(),
        std::sync::Arc::new(NoopCommandDispatcher),
        std::sync::Arc::new(NoopProjectionDispatcher),
        std::sync::Arc::new(NoopSnapshotDispatcher),
        None,
        EventBroadcaster::new(4),
        EventCache::new(4),
        jiff::SignedDuration::from_mins(5),
        skilj_core::event_store::DEFAULT_MAX_EVENTS_PER_READ,
        CommandBatcher::new(),
    )
    .merge(skilj_rest::blobs::router(skilj_rest::blobs::BlobRoutes {
        pool: pool.clone(),
        store: std::sync::Arc::new(skilj_core::db::PostgresBlobStore::new(pool)),
        max_blob_bytes: 1024,
        key_service: None,
        identity: None,
    }));

    let events_trace_id = "4bf92f3577b34da6a3ce929d0e0e4736";
    let blobs_trace_id = "7bf92f3577b34da6a3ce929d0e0e4799";
    let events_request = Request::builder()
        .method("GET")
        .uri("/v1/events?subjectKey=customer&subjectValue=alice-secret")
        .header("authorization", "Bearer fake-id.fake-secret")
        .header(
            "traceparent",
            format!("00-{events_trace_id}-00f067aa0ba902b7-01"),
        )
        .body(Body::empty())
        .unwrap();
    let blobs_request = Request::builder()
        .method("GET")
        .uri("/v1/blobs/bc_test/blob_42?subjectKey=customer&subjectValue=bob-secret")
        .header("authorization", "Bearer fake-id.fake-secret")
        .header(
            "traceparent",
            format!("00-{blobs_trace_id}-00f067aa0ba902b8-01"),
        )
        .body(Body::empty())
        .unwrap();
    let unmatched_request = Request::builder()
        .method("GET")
        .uri("/v1/nonexistent?leak=super-secret")
        .body(Body::empty())
        .unwrap();

    let _ = app.clone().oneshot(events_request).await.unwrap();
    let _ = app.clone().oneshot(blobs_request).await.unwrap();
    let not_found_resp = app.oneshot(unmatched_request).await.unwrap();
    assert_eq!(not_found_resp.status(), axum::http::StatusCode::NOT_FOUND);

    provider
        .force_flush()
        .expect("the simple exporter's own export is synchronous - nothing to flush should fail");
    // Collect every exported outer `"request"` span by order emitted.
    let mut request_spans = Vec::new();
    while let Ok(span_data) = rx.try_recv() {
        if span_data.name == "request" {
            request_spans.push(span_data);
        }
    }
    assert_eq!(
        request_spans.len(),
        3,
        "expected three outer \"request\" spans (events, blobs, unmatched 404)"
    );

    let span_attr = |span: &opentelemetry_sdk::trace::SpanData, key: &str| {
        span.attributes
            .iter()
            .find(|kv| kv.key.as_str() == key)
            .map(|kv| kv.value.as_str().into_owned())
    };
    for span in &request_spans {
        assert!(
            span_attr(span, "uri").is_none(),
            "request span must not log `uri` attribute with query strings: {:?}",
            span.attributes
        );
        for kv in &span.attributes {
            let val = kv.value.as_str();
            assert!(
                !val.contains("alice-secret")
                    && !val.contains("bob-secret")
                    && !val.contains("super-secret")
                    && !val.contains("subjectKey"),
                "query string leaked into span attribute {}: {val}",
                kv.key
            );
        }
    }

    let events_span = request_spans
        .iter()
        .find(|s| span_attr(s, "path").as_deref() == Some("/v1/events"))
        .expect("expected request span with path=/v1/events");
    assert_eq!(
        events_span.span_context.trace_id().to_string(),
        events_trace_id
    );
    assert_ne!(
        events_span.parent_span_id,
        opentelemetry::trace::SpanId::INVALID
    );
    assert!(matches!(
        events_span.status,
        opentelemetry::trace::Status::Error { .. }
    ));

    let blobs_span = request_spans
        .iter()
        .find(|s| span_attr(s, "path").as_deref() == Some("/v1/blobs/bc_test/blob_42"))
        .expect("expected request span with path=/v1/blobs/bc_test/blob_42");
    assert_eq!(
        blobs_span.span_context.trace_id().to_string(),
        blobs_trace_id
    );
    assert_ne!(
        blobs_span.parent_span_id,
        opentelemetry::trace::SpanId::INVALID
    );
    assert!(
        matches!(
            blobs_span.status,
            opentelemetry::trace::Status::Error { .. }
        ),
        "expected Error status for 500 blob route, got {:?}",
        blobs_span.status
    );

    request_spans
        .iter()
        .find(|s| span_attr(s, "path").as_deref() == Some("/v1/nonexistent"))
        .expect("expected request span with path=/v1/nonexistent");
}
