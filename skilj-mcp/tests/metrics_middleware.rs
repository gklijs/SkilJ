#![cfg(feature = "http")]
//! Verifies `skilj-mcp`'s Streamable HTTP router records
//! `http.server.request.duration` using `MatchedPath` for `http.route` and
//! omits `http.route` on unmatched 404 requests.
//!
//! One test per file: `opentelemetry::global::set_meter_provider` is
//! process-wide state.

use axum::body::Body;
use axum::http::{HeaderMap, Request, StatusCode};
use opentelemetry_sdk::metrics::data::{AggregatedMetrics, MetricData};
use opentelemetry_sdk::metrics::{InMemoryMetricExporter, PeriodicReader, SdkMeterProvider};
use serde_json::Value;
use skilj_mcp::http::{presented_credential, router, Backend, Credential, Failure};
use skilj_mcp::protocol::Server;
use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use tower::ServiceExt;

type BoxFut<'a, T> = Pin<Box<dyn Future<Output = T> + Send + 'a>>;

struct Stub;

impl Backend for Stub {
    type Caller = ();

    fn authenticate<'a>(&'a self, headers: &'a HeaderMap) -> BoxFut<'a, Result<(), Failure>> {
        Box::pin(async move {
            match presented_credential(headers) {
                Some(Credential::Token { id: "good", .. }) => Ok(()),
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
async fn mcp_router_records_http_server_request_duration_with_matched_path() {
    let exporter = InMemoryMetricExporter::default();
    let reader = PeriodicReader::builder(exporter.clone()).build();
    let meter_provider = SdkMeterProvider::builder().with_reader(reader).build();
    opentelemetry::global::set_meter_provider(meter_provider.clone());

    let app = router("/v1/mcp", Arc::new(Stub), None);
    let ok_resp = app
        .clone()
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/v1/mcp?secret=omit")
                .header("authorization", "Bearer good.secret")
                .body(Body::from(r#"{"jsonrpc":"2.0","id":1,"method":"ping"}"#))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(ok_resp.status(), StatusCode::OK);

    let missing_resp = app
        .oneshot(
            Request::builder()
                .method("GET")
                .uri("/v1/missing?secret=omit")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(missing_resp.status(), StatusCode::NOT_FOUND);

    meter_provider.force_flush().expect("flush succeeds");
    let finished = exporter.get_finished_metrics().expect("finished metrics");

    let matched = finished
        .iter()
        .flat_map(|rm| rm.scope_metrics())
        .flat_map(|sm| sm.metrics())
        .filter(|m| m.name() == "http.server.request.duration")
        .any(|m| {
            let AggregatedMetrics::F64(MetricData::Histogram(histogram)) = m.data() else {
                return false;
            };
            histogram.data_points().any(|dp| {
                dp.count() >= 1
                    && dp.attributes().any(|kv| {
                        kv.key.as_str() == "http.request.method"
                            && kv.value.as_str().as_ref() == "POST"
                    })
                    && dp.attributes().any(|kv| {
                        kv.key.as_str() == "http.route" && kv.value.as_str().as_ref() == "/v1/mcp"
                    })
                    && dp.attributes().any(|kv| {
                        kv.key.as_str() == "http.response.status_code"
                            && matches!(kv.value, opentelemetry::Value::I64(200))
                    })
            })
        });
    assert!(
        matched,
        "expected http.server.request.duration data point for POST /v1/mcp"
    );

    let leaked_404_route = finished
        .iter()
        .flat_map(|rm| rm.scope_metrics())
        .flat_map(|sm| sm.metrics())
        .filter(|m| m.name() == "http.server.request.duration")
        .any(|m| {
            let AggregatedMetrics::F64(MetricData::Histogram(histogram)) = m.data() else {
                return false;
            };
            histogram.data_points().any(|dp| {
                dp.attributes().any(|kv| {
                    kv.key.as_str() == "http.response.status_code"
                        && matches!(kv.value, opentelemetry::Value::I64(404))
                }) && dp.attributes().any(|kv| kv.key.as_str() == "http.route")
            })
        });
    assert!(
        !leaked_404_route,
        "unmatched 404 responses must omit http.route"
    );
}
