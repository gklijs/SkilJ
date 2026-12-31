//! Throughput benchmarks for `skilj_temporal::poll_once` against a real
//! ephemeral `temporal-test-server` and a mock skilj consume/ack HTTP
//! endpoint that models a 2 ms per-ack round-trip and durable
//! `UPDATE read_cursors` commit cost (issue #276, part 2).
//!
//! Run with `--release --ignored --nocapture`.
//!
//! `SKILJ_BENCH_RECORD`, `SKILJ_BENCH_ROUNDS`, and `SKILJ_BENCH_SLOWDOWN_US`
//! are `skilj_test_support::bench`'s (docs/performance.md, "Comparing two
//! commits").
#![expect(
    clippy::unwrap_used,
    reason = "integration test helpers; allow-unwrap-in-tests skips only #[test] fns and #[cfg(test)] modules"
)]

use axum::extract::State;
use axum::http::{HeaderMap, StatusCode};
use axum::routing::{get, post};
use axum::{Json, Router};
use serde_json::{json, Value};
use skilj_temporal::{http_client, poll_once, EventTypeMapping, MappingAction};
use skilj_test_support::bench;
use std::collections::VecDeque;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};
use temporalio_client::{
    Client, ClientOptions, Connection, ConnectionOptions, WorkflowStartOptions,
};
use temporalio_common::data_converters::{PayloadConverter, RawValue};
use temporalio_common::UntypedWorkflow;

const BENCH_VERSION: u32 = 1;
const BENCH_EPOCH: &str = "bench-epoch";
const BENCH_ACK_LATENCY: Duration = Duration::from_millis(2);
const BENCH_TOKEN: &str = "bench-signal-token";
const BENCH_EVENT_TYPE: &str = "PaymentConfirmed";
const BENCH_CONTEXT: &str = "bench-orders";

fn runtime() -> &'static tokio::runtime::Runtime {
    static RUNTIME: std::sync::OnceLock<tokio::runtime::Runtime> = std::sync::OnceLock::new();
    RUNTIME.get_or_init(|| {
        tokio::runtime::Runtime::new().expect("failed to build a tokio runtime for benchmarks")
    })
}

struct TemporalServer {
    target: String,
    _child: tokio::process::Child,
}

async fn start_temporal() -> Result<TemporalServer, String> {
    let exe = match std::env::var("SKILJ_TEMPORAL_TEST_SERVER") {
        Ok(path) => {
            let path = std::path::PathBuf::from(path);
            if !path.exists() {
                return Err(format!(
                    "SKILJ_TEMPORAL_TEST_SERVER={} does not exist",
                    path.display()
                ));
            }
            path
        }
        Err(_) => cached_test_server().await.map_err(|e| {
            format!(
                "downloading the ephemeral Temporal test server failed \
                 (no network egress to temporal.download, most likely): {e}"
            )
        })?,
    };

    let port = free_port()
        .map_err(|e| format!("no free TCP port for the ephemeral Temporal test server: {e}"))?;
    let mut child = tokio::process::Command::new(&exe)
        .arg(port.to_string())
        .stdin(std::process::Stdio::null())
        .stdout(std::process::Stdio::null())
        .stderr(std::process::Stdio::null())
        .kill_on_drop(true)
        .spawn()
        .map_err(|e| format!("starting {} failed: {e}", exe.display()))?;

    let target = format!("127.0.0.1:{port}");
    let options = ConnectionOptions::new(
        format!("http://{target}")
            .parse::<temporalio_client::Url>()
            .unwrap(),
    )
    .build();
    for _ in 0..50 {
        tokio::time::sleep(Duration::from_millis(100)).await;
        if Connection::connect(options.clone()).await.is_ok() {
            return Ok(TemporalServer {
                target,
                _child: child,
            });
        }
    }
    let _ = child.kill().await;
    Err(format!(
        "the ephemeral Temporal test server at {target} did not become ready"
    ))
}

fn cache_dir() -> std::path::PathBuf {
    let home = std::env::var("HOME").expect("HOME must be set");
    std::path::PathBuf::from(home).join(".cache/skilj-temporal-test-server")
}

fn cache_path() -> std::path::PathBuf {
    let ext = if cfg!(windows) { ".exe" } else { "" };
    cache_dir().join(format!("temporal-test-server-sdk-rust-0.1.0{ext}"))
}

fn free_port() -> std::io::Result<u16> {
    Ok(std::net::TcpListener::bind(("0.0.0.0", 0))?
        .local_addr()?
        .port())
}

#[derive(serde::Deserialize)]
#[serde(rename_all = "camelCase")]
struct DownloadInfo {
    archive_url: String,
    file_to_extract: String,
}

async fn cached_test_server() -> Result<std::path::PathBuf, String> {
    static CELL: tokio::sync::OnceCell<Result<std::path::PathBuf, String>> =
        tokio::sync::OnceCell::const_new();
    CELL.get_or_init(download_test_server).await.clone()
}

async fn download_test_server() -> Result<std::path::PathBuf, String> {
    let dest = cache_path();
    if let Ok(mtime) = std::fs::metadata(&dest).and_then(|m| m.modified()) {
        if mtime.elapsed().unwrap_or_default() < Duration::from_secs(60 * 60 * 24 * 15) {
            return Ok(dest);
        }
        let _ = std::fs::remove_file(&dest);
    }

    let arch = match std::env::consts::ARCH {
        "x86_64" => "amd64",
        "arm" | "aarch64" => "arm64",
        other => return Err(format!("unsupported architecture: {other}")),
    };
    let platform = match std::env::consts::OS {
        "windows" => "windows",
        "macos" => "darwin",
        _ => "linux",
    };
    let client = reqwest::Client::builder()
        .build()
        .map_err(|e| format!("could not build the download client: {e}"))?;
    let info: DownloadInfo = client
        .get(format!(
            "https://temporal.download/temporal-test-server/default\
             ?arch={arch}&platform={platform}&sdk-name=sdk-rust&sdk-version=0.1.0"
        ))
        .send()
        .await
        .map_err(|e| format!("could not reach temporal.download: {e}"))?
        .error_for_status()
        .map_err(|e| format!("temporal.download rejected the request: {e}"))?
        .json()
        .await
        .map_err(|e| format!("could not parse the temporal.download response: {e}"))?;

    let bytes = client
        .get(&info.archive_url)
        .send()
        .await
        .map_err(|e| format!("could not download {}: {e}", info.archive_url))?
        .error_for_status()
        .map_err(|e| format!("downloading {} failed: {e}", info.archive_url))?
        .bytes()
        .await
        .map_err(|e| format!("could not read {}: {e}", info.archive_url))?;

    if let Some(parent) = dest.parent() {
        std::fs::create_dir_all(parent)
            .map_err(|e| format!("could not create {}: {e}", parent.display()))?;
    }
    extract_server(&info.archive_url, &info.file_to_extract, &bytes, &dest)
        .map_err(|e| format!("could not extract {}: {e}", info.file_to_extract))?;
    Ok(dest)
}

#[cfg(unix)]
fn extract_server(
    archive_url: &str,
    file_to_extract: &str,
    bytes: &[u8],
    dest: &std::path::Path,
) -> Result<(), String> {
    use std::os::unix::fs::OpenOptionsExt;

    if !archive_url.ends_with(".tar.gz") {
        return Err(format!("unsupported archive format: {archive_url}"));
    }
    let mut archive = tar::Archive::new(flate2::read::GzDecoder::new(bytes));
    for entry in archive.entries().map_err(|e| e.to_string())? {
        let mut entry = entry.map_err(|e| e.to_string())?;
        if entry.path().map_err(|e| e.to_string())?.as_ref()
            == std::path::Path::new(file_to_extract)
        {
            let mut out = std::fs::OpenOptions::new()
                .create(true)
                .truncate(true)
                .write(true)
                .mode(0o755)
                .open(dest)
                .map_err(|e| e.to_string())?;
            std::io::copy(&mut entry, &mut out).map_err(|e| e.to_string())?;
            return Ok(());
        }
    }
    Err(format!("{file_to_extract} not found in {archive_url}"))
}

#[cfg(windows)]
fn extract_server(
    archive_url: &str,
    file_to_extract: &str,
    bytes: &[u8],
    dest: &std::path::Path,
) -> Result<(), String> {
    if !archive_url.ends_with(".zip") {
        return Err(format!("unsupported archive format: {archive_url}"));
    }
    let mut archive =
        zip::ZipArchive::new(std::io::Cursor::new(bytes)).map_err(|e| e.to_string())?;
    let mut entry = archive
        .by_name(file_to_extract)
        .map_err(|e| e.to_string())?;
    let mut out = std::fs::File::create(dest).map_err(|e| e.to_string())?;
    std::io::copy(&mut entry, &mut out).map_err(|e| e.to_string())?;
    Ok(())
}

async fn connect_temporal(target: &str) -> Client {
    let connection = Connection::connect(
        ConnectionOptions::new(target.parse::<temporalio_client::Url>().unwrap())
            .keep_alive(None)
            .build(),
    )
    .await
    .expect("connecting to the ephemeral Temporal test server must succeed");
    Client::new(connection, ClientOptions::new("default").build())
        .expect("building a Client from a fresh connection must succeed")
}

#[derive(Clone, Default)]
struct BenchState {
    queue: Arc<Mutex<VecDeque<Value>>>,
    cursor: Arc<Mutex<i64>>,
    ack_count: Arc<Mutex<usize>>,
}

fn require_bearer(headers: &HeaderMap) {
    let auth = headers
        .get("authorization")
        .expect("authorization header required")
        .to_str()
        .expect("valid authorization header");
    assert_eq!(auth, format!("Bearer {BENCH_TOKEN}"));
}

async fn bench_consume(State(state): State<BenchState>, headers: HeaderMap) -> Json<Value> {
    require_bearer(&headers);
    let events: Vec<Value> = state.queue.lock().unwrap().drain(..).collect();
    Json(json!({
        "events": events,
        "eventTypeName": BENCH_EVENT_TYPE,
        "epoch": BENCH_EPOCH,
    }))
}

async fn bench_ack(
    State(state): State<BenchState>,
    headers: HeaderMap,
    Json(body): Json<Value>,
) -> (StatusCode, Json<Value>) {
    require_bearer(&headers);
    let epoch = body["epoch"].as_str();
    if epoch != Some(BENCH_EPOCH) {
        return (
            StatusCode::CONFLICT,
            Json(json!({ "code": "epoch_changed" })),
        );
    }
    let sequence = body["sequence"].as_i64().expect("integer sequence");
    {
        let mut cursor = state.cursor.lock().unwrap();
        if sequence < *cursor {
            return (
                StatusCode::CONFLICT,
                Json(json!({ "code": "acknowledgement_regresses" })),
            );
        }
        *cursor = sequence;
    }
    tokio::time::sleep(BENCH_ACK_LATENCY).await;
    *state.ack_count.lock().unwrap() += 1;
    (StatusCode::OK, Json(json!({})))
}

async fn serve_bench_skilj(state: BenchState) -> String {
    let app = Router::new()
        .route("/v1/events/consume", get(bench_consume))
        .route("/v1/events/consume/ack", post(bench_ack))
        .with_state(state);
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move {
        axum::serve(listener, app).await.unwrap();
    });
    format!("http://{addr}")
}

async fn start_workflow(temporal: &Client, order_id: &str) {
    let converter = PayloadConverter::default();
    let raw = RawValue::from_value(&json!({ "orderId": order_id }), &converter);
    temporal
        .start_workflow(
            UntypedWorkflow::new("OrderFulfillment".to_string()),
            raw,
            WorkflowStartOptions::new(
                "bench-orders".to_string(),
                format!("{BENCH_CONTEXT}:order:{order_id}"),
            )
            .build(),
        )
        .await
        .expect("pre-starting benchmark workflow must succeed");
}

fn signal_mapping() -> EventTypeMapping {
    EventTypeMapping {
        event_type: BENCH_EVENT_TYPE.to_string(),
        credential: BENCH_TOKEN.to_string(),
        correlation_tag_key: "order".to_string(),
        action: MappingAction::Signal {
            signal_name: "paymentConfirmed".to_string(),
        },
    }
}

fn signal_event(sequence: i64, order_id: &str) -> Value {
    json!({
        "sequence": sequence,
        "eventType": BENCH_EVENT_TYPE,
        "payload": { "orderId": order_id, "amount": sequence },
        "tags": [{ "key": "order", "value": order_id }],
    })
}

fn median(mut samples: Vec<f64>) -> f64 {
    samples.sort_by(f64::total_cmp);
    samples[samples.len() / 2]
}

#[test]
#[ignore = "throughput benchmark; run with --release --ignored --nocapture"]
fn temporal_ack_bench() {
    const PAGE50_WARMUP_PAGES: usize = 1;
    const PAGE50_TIMED_PAGES: usize = 7;
    const PAGE50_EVENTS_PER_PAGE: usize = 50;
    const PAGE1_WARMUP_PAGES: usize = 10;
    const PAGE1_TIMED_BATCHES: usize = 9;
    const PAGE1_PAGES_PER_BATCH: usize = 10;

    let recorder = bench::Recorder::from_env("temporal_ack_bench", BENCH_VERSION);
    runtime().block_on(async {
        let temporal_server = match start_temporal().await {
            Ok(server) => server,
            Err(reason) => {
                recorder.skip(&reason);
                return;
            }
        };
        let rounds = bench::rounds(2);
        let temporal = connect_temporal(&format!("http://{}", temporal_server.target)).await;
        let state = BenchState::default();
        let skilj_base_url = serve_bench_skilj(state.clone()).await;
        let http = http_client();
        let mapping = signal_mapping();

        let mut next_sequence: i64 = 1;
        let mut expected_acks: usize = 0;

        // Warm up page-50 (1 page of 50 events) and page-1 (10 single-event pages).
        for page in 0..PAGE50_WARMUP_PAGES {
            let order_id = format!("bench-50-warmup-{page}");
            start_workflow(&temporal, &order_id).await;
            let events: Vec<Value> = (0..PAGE50_EVENTS_PER_PAGE)
                .map(|_| {
                    let seq = next_sequence;
                    next_sequence += 1;
                    signal_event(seq, &order_id)
                })
                .collect();
            state.queue.lock().unwrap().extend(events);
            let served = poll_once(&http, &skilj_base_url, &temporal, BENCH_CONTEXT, &mapping)
                .await
                .expect("warmup 50-event page must succeed");
            assert_eq!(served, PAGE50_EVENTS_PER_PAGE);
            expected_acks += 1;
        }

        let warmup_order = "bench-1-warmup";
        start_workflow(&temporal, warmup_order).await;
        for _ in 0..PAGE1_WARMUP_PAGES {
            let seq = next_sequence;
            next_sequence += 1;
            state
                .queue
                .lock()
                .unwrap()
                .push_back(signal_event(seq, warmup_order));
            let served = poll_once(&http, &skilj_base_url, &temporal, BENCH_CONTEXT, &mapping)
                .await
                .expect("warmup single-event page must succeed");
            assert_eq!(served, 1);
            expected_acks += 1;
        }

        for round in 1..=rounds {
            // Scenario: page-50 (7 pages x 50 = 350 events).
            let mut page50_latencies = Vec::with_capacity(PAGE50_TIMED_PAGES);
            let mut page50_rates = Vec::with_capacity(PAGE50_TIMED_PAGES);
            for page in 0..PAGE50_TIMED_PAGES {
                let order_id = format!("bench-50-r{round}-p{page}");
                start_workflow(&temporal, &order_id).await;
                let events: Vec<Value> = (0..PAGE50_EVENTS_PER_PAGE)
                    .map(|_| {
                        let seq = next_sequence;
                        next_sequence += 1;
                        signal_event(seq, &order_id)
                    })
                    .collect();
                state.queue.lock().unwrap().extend(events);

                let started = Instant::now();
                bench::slowdown().await;
                let served = poll_once(&http, &skilj_base_url, &temporal, BENCH_CONTEXT, &mapping)
                    .await
                    .expect("50-event benchmark page must succeed");
                let elapsed = started.elapsed();
                assert_eq!(served, PAGE50_EVENTS_PER_PAGE);
                expected_acks += 1;
                page50_rates.push(PAGE50_EVENTS_PER_PAGE as f64 / elapsed.as_secs_f64());
                page50_latencies.push(elapsed);
            }
            let page50_elapsed: Duration = page50_latencies.iter().sum();
            let page50_ops = PAGE50_TIMED_PAGES * PAGE50_EVENTS_PER_PAGE;
            println!(
                "INFO temporal_ack_bench round={round}/{rounds} scenario=page-50 \
                 pages={PAGE50_TIMED_PAGES} events_per_page={PAGE50_EVENTS_PER_PAGE} \
                 median_events_per_s={:.2}",
                median(page50_rates)
            );
            recorder.scenario(bench::Scenario {
                name: "page-50".to_string(),
                round,
                unit: "event",
                operations: page50_ops,
                expected_operations: page50_ops,
                elapsed: page50_elapsed,
                samples: &page50_latencies,
                settings: serde_json::json!({
                    "pages": PAGE50_TIMED_PAGES,
                    "events_per_page": PAGE50_EVENTS_PER_PAGE,
                })
                .to_string(),
                extra: Vec::new(),
            });

            // Scenario: page-1 (9 batches x 10 = 90 single-event pages).
            let mut page1_latencies =
                Vec::with_capacity(PAGE1_TIMED_BATCHES * PAGE1_PAGES_PER_BATCH);
            let mut page1_rates = Vec::with_capacity(PAGE1_TIMED_BATCHES);
            for batch in 0..PAGE1_TIMED_BATCHES {
                let order_id = format!("bench-1-r{round}-b{batch}");
                start_workflow(&temporal, &order_id).await;
                let mut batch_elapsed = Duration::ZERO;
                for _ in 0..PAGE1_PAGES_PER_BATCH {
                    let seq = next_sequence;
                    next_sequence += 1;
                    state
                        .queue
                        .lock()
                        .unwrap()
                        .push_back(signal_event(seq, &order_id));
                    let started = Instant::now();
                    bench::slowdown().await;
                    let served =
                        poll_once(&http, &skilj_base_url, &temporal, BENCH_CONTEXT, &mapping)
                            .await
                            .expect("single-event benchmark page must succeed");
                    let page_elapsed = started.elapsed();
                    assert_eq!(served, 1);
                    expected_acks += 1;
                    batch_elapsed += page_elapsed;
                    page1_latencies.push(page_elapsed);
                }
                page1_rates.push(PAGE1_PAGES_PER_BATCH as f64 / batch_elapsed.as_secs_f64());
            }
            let page1_elapsed: Duration = page1_latencies.iter().sum();
            let page1_ops = PAGE1_TIMED_BATCHES * PAGE1_PAGES_PER_BATCH;
            println!(
                "INFO temporal_ack_bench round={round}/{rounds} scenario=page-1 \
                 batches={PAGE1_TIMED_BATCHES} pages_per_batch={PAGE1_PAGES_PER_BATCH} \
                 median_events_per_s={:.2}",
                median(page1_rates)
            );
            recorder.scenario(bench::Scenario {
                name: "page-1".to_string(),
                round,
                unit: "event",
                operations: page1_ops,
                expected_operations: page1_ops,
                elapsed: page1_elapsed,
                samples: &page1_latencies,
                settings: serde_json::json!({
                    "batches": PAGE1_TIMED_BATCHES,
                    "pages_per_batch": PAGE1_PAGES_PER_BATCH,
                })
                .to_string(),
                extra: Vec::new(),
            });
        }

        let last_sequence = next_sequence - 1;
        let final_cursor = *state.cursor.lock().unwrap();
        let ack_count = *state.ack_count.lock().unwrap();
        assert_eq!(final_cursor, last_sequence);
        assert_eq!(ack_count, expected_acks);

        recorder.complete(
            serde_json::json!({
                "rounds": rounds,
                "ack_latency_ms": BENCH_ACK_LATENCY.as_millis(),
                "warmup": "1 page of 50 events and 10 single-event pages",
                "boundary": "skilj_temporal::poll_once against ephemeral temporal-test-server and mock consume/ack HTTP server",
            })
            .to_string(),
        );
        let _ = temporal_server;
    });
}
