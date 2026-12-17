//! Verifies `skilj_graphql::router` records `http.server.request.duration`
//! with `MatchedPath` `/graphql` and omits `http.route` on 404 requests.
//!
//! One test per file: `opentelemetry::global::set_meter_provider` is
//! process-wide state.

use axum::body::Body;
use axum::http::{Request, StatusCode};
use opentelemetry_sdk::metrics::data::{AggregatedMetrics, MetricData};
use opentelemetry_sdk::metrics::{InMemoryMetricExporter, PeriodicReader, SdkMeterProvider};
use skilj::Skilj;
use skilj_core::db::{self, Pool};
use tower::ServiceExt;

async fn provisioned_database_url() -> Option<String> {
    skilj_test_support::database_url("skilj_graphql_router_metrics_test").await
}

#[tokio::test]
async fn graphql_router_records_http_server_request_duration_with_matched_path() {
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

    let exporter = InMemoryMetricExporter::default();
    let reader = PeriodicReader::builder(exporter.clone()).build();
    let meter_provider = SdkMeterProvider::builder().with_reader(reader).build();
    opentelemetry::global::set_meter_provider(meter_provider.clone());

    let (skilj, _) = Skilj::builder(database_url).build().await.unwrap();
    let app = skilj.graphql_router().await.unwrap();

    let gql_resp = app
        .clone()
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/graphql?secret=omit")
                .header("content-type", "application/json")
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
                .uri("/not-graphql?secret=omit")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(not_found_resp.status(), StatusCode::NOT_FOUND);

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
                        kv.key.as_str() == "http.route" && kv.value.as_str().as_ref() == "/graphql"
                    })
            })
        });
    assert!(
        matched,
        "expected http.server.request.duration data point for POST /graphql"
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
