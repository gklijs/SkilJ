//! Throughput benchmarks for `skilj_temporal::poll_once` against a real
//! ephemeral `temporal-test-server` and a mock skilj consume/ack HTTP
//! endpoint that models a 2 ms per-ack round-trip and durable
//! `UPDATE read_cursors` commit cost (issue #276, part 2).
//!
//! Run with `--release --ignored --nocapture`.

use axum::extract::State;
use axum::http::{HeaderMap, StatusCode};
use axum::routing::{get, post};
use axum::{Json, Router};
use serde_json::{json, Value};
use skilj_temporal::{http_client, poll_once, EventTypeMapping, MappingAction};
use std::collections::VecDeque;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};
use temporalio_client::{
    Client, ClientOptions, Connection, ConnectionOptions, WorkflowStartOptions,
};
use temporalio_common::data_converters::{PayloadConverter, RawValue};
use temporalio_common::UntypedWorkflow;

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

async fn start_temporal() -> Option<TemporalServer> {
    let exe = match std::env::var("SKILJ_TEMPORAL_TEST_SERVER") {
        Ok(path) => {
            let path = std::path::PathBuf::from(path);
            if !path.exists() {
                eprintln!(
                    "skipping: SKILJ_TEMPORAL_TEST_SERVER={} does not exist",
                    path.display()
                );
                return None;
            }
            path
        }
        Err(_) => match cached_test_server().await {
            Ok(path) => path,
            Err(e) => {
                eprintln!(
                    "skipping: downloading the ephemeral Temporal test server failed \
                     (no network egress to temporal.download, most likely): {e}"
                );
                return None;
            }
        },
    };

    let port = match free_port() {
        Ok(port) => port,
        Err(e) => {
            eprintln!("skipping: no free TCP port for the ephemeral Temporal test server: {e}");
            return None;
        }
    };
    let mut child = match tokio::process::Command::new(&exe)
        .arg(port.to_string())
        .stdin(std::process::Stdio::null())
        .stdout(std::process::Stdio::null())
        .stderr(std::process::Stdio::null())
        .kill_on_drop(true)
        .spawn()
    {
        Ok(child) => child,
        Err(e) => {
            eprintln!("skipping: starting {} failed: {e}", exe.display());
            return None;
        }
    };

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
            return Some(TemporalServer {
                target,
                _child: child,
            });
        }
    }
    let _ = child.kill().await;
    eprintln!("skipping: the ephemeral Temporal test server at {target} did not become ready");
    None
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
fn bench_poll_once_50_events_per_page() {
    const WARMUP_PAGES: usize = 1;
    const TIMED_PAGES: usize = 7;
    const EVENTS_PER_PAGE: usize = 50;

    runtime().block_on(async {
        let Some(temporal_server) = start_temporal().await else {
            return;
        };
        let temporal = connect_temporal(&format!("http://{}", temporal_server.target)).await;
        let state = BenchState::default();
        let skilj_base_url = serve_bench_skilj(state.clone()).await;
        let http = http_client();
        let mapping = signal_mapping();

        let mut next_sequence: i64 = 1;
        let mut samples = Vec::with_capacity(TIMED_PAGES);
        for page in 0..(WARMUP_PAGES + TIMED_PAGES) {
            let order_id = format!("bench-50-p{page}");
            start_workflow(&temporal, &order_id).await;
            let events: Vec<Value> = (0..EVENTS_PER_PAGE)
                .map(|_| {
                    let seq = next_sequence;
                    next_sequence += 1;
                    signal_event(seq, &order_id)
                })
                .collect();
            state.queue.lock().unwrap().extend(events);

            let started = Instant::now();
            let served = poll_once(&http, &skilj_base_url, &temporal, BENCH_CONTEXT, &mapping)
                .await
                .expect("50-event benchmark page must succeed");
            let elapsed = started.elapsed();
            assert_eq!(served, EVENTS_PER_PAGE);

            if page >= WARMUP_PAGES {
                samples.push(EVENTS_PER_PAGE as f64 / elapsed.as_secs_f64());
            }
        }

        let last_sequence = next_sequence - 1;
        let final_cursor = *state.cursor.lock().unwrap();
        let ack_count = *state.ack_count.lock().unwrap();
        assert_eq!(final_cursor, last_sequence);
        assert!(ack_count > 0);

        let throughput = median(samples);
        println!(
            "INFO bench_poll_once_50_events_per_page: pages={TIMED_PAGES} \
             events_per_page={EVENTS_PER_PAGE} median_events_per_s={throughput:.2} \
             ack_count={ack_count} final_cursor={final_cursor}"
        );
        println!("BENCH temporal_poll_50_events_per_s={throughput:.2}");
        let _ = temporal_server;
    });
}

#[test]
#[ignore = "throughput guard benchmark; run with --release --ignored --nocapture"]
fn bench_poll_once_single_event_page() {
    const WARMUP_PAGES: usize = 10;
    const TIMED_BATCHES: usize = 9;
    const PAGES_PER_BATCH: usize = 10;

    runtime().block_on(async {
        let Some(temporal_server) = start_temporal().await else {
            return;
        };
        let temporal = connect_temporal(&format!("http://{}", temporal_server.target)).await;
        let state = BenchState::default();
        let skilj_base_url = serve_bench_skilj(state.clone()).await;
        let http = http_client();
        let mapping = signal_mapping();

        let mut next_sequence: i64 = 1;
        let warmup_order = "bench-1-warmup";
        start_workflow(&temporal, warmup_order).await;
        for _ in 0..WARMUP_PAGES {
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
        }

        let mut samples = Vec::with_capacity(TIMED_BATCHES);
        for batch in 0..TIMED_BATCHES {
            let order_id = format!("bench-1-b{batch}");
            start_workflow(&temporal, &order_id).await;
            let mut batch_elapsed = Duration::ZERO;
            for _ in 0..PAGES_PER_BATCH {
                let seq = next_sequence;
                next_sequence += 1;
                state
                    .queue
                    .lock()
                    .unwrap()
                    .push_back(signal_event(seq, &order_id));
                let started = Instant::now();
                let served = poll_once(&http, &skilj_base_url, &temporal, BENCH_CONTEXT, &mapping)
                    .await
                    .expect("single-event benchmark page must succeed");
                batch_elapsed += started.elapsed();
                assert_eq!(served, 1);
            }
            samples.push(PAGES_PER_BATCH as f64 / batch_elapsed.as_secs_f64());
        }

        let last_sequence = next_sequence - 1;
        let final_cursor = *state.cursor.lock().unwrap();
        let ack_count = *state.ack_count.lock().unwrap();
        assert_eq!(final_cursor, last_sequence);
        assert_eq!(ack_count, WARMUP_PAGES + TIMED_BATCHES * PAGES_PER_BATCH);

        let throughput = median(samples);
        println!(
            "INFO bench_poll_once_single_event_page: batches={TIMED_BATCHES} \
             pages_per_batch={PAGES_PER_BATCH} median_events_per_s={throughput:.2} \
             ack_count={ack_count} final_cursor={final_cursor}"
        );
        println!("BENCH temporal_poll_1_event_per_s={throughput:.2}");
        let _ = temporal_server;
    });
}
