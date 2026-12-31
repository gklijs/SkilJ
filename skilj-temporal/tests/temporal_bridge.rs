//! End-to-end proof of `skilj_temporal::poll_once` against two real
//! systems, neither mocked at the protocol level it matters for: a real,
//! ephemeral Temporal service (a `temporal-test-server` this file
//! downloads and launches itself, dev-only - see this crate's own
//! Cargo.toml) receives the actual `StartWorkflowExecution`/
//! `SignalWorkflowExecution` calls this crate makes, and proves they
//! really take effect there, not just that no error was returned. The
//! skilj *side* is a small local mock server, the same "wire protocol
//! only, no real skilj crate" treatment `skilj-tui`'s own
//! `tests/subscription.rs` already gives its GraphQL half - skilj's own
//! `GET /v1/events/consume`/`POST /v1/events/consume/ack` contract is
//! already exhaustively tested against a real server elsewhere
//! (`skilj/tests/event_fetch_rest.rs` and friends); this crate's own
//! job is proving it *calls* that contract correctly, not re-proving
//! skilj's own implementation of it.
//!
//! Downloads a small (~25MB) test-server binary on first run, cached
//! under `~/.cache/skilj-temporal-test-server` (never `/tmp` - see
//! CONTRIBUTING.md's own note on that directory's tmpfs-fill history)
//! for 15 days. Skips gracefully, the same register every other real-
//! external-service test in this workspace already uses (`DATABASE_URL`-
//! then-embedded-Postgres-then-skip), if that download can't reach the
//! network in a given environment.
//! `SKILJ_TEMPORAL_TEST_SERVER=/path/to/temporal-test-server` runs that
//! binary instead of downloading one; the Java SDK's GitHub releases
//! publish it too (`temporal-test-server_<version>_linux_amd64.tar.gz`).
#![expect(
    clippy::unwrap_used,
    reason = "integration test helpers; allow-unwrap-in-tests skips only #[test] fns and #[cfg(test)] modules"
)]

use axum::extract::State;
use axum::http::{HeaderMap, StatusCode};
use axum::routing::{get, post};
use axum::{Json, Router};
use serde_json::{json, Value};
use skilj_temporal::{
    poll_once, run_until_with_retry, BridgeError, EventTypeMapping, MappingAction,
};
use std::collections::{HashMap, VecDeque};
use std::sync::{Arc, Mutex};
use std::time::Duration;
use temporalio_client::{
    Client, ClientOptions, Connection, ConnectionOptions, WorkflowStartOptions,
};
use temporalio_common::data_converters::{PayloadConverter, RawValue};
use temporalio_common::UntypedWorkflow;

fn runtime() -> &'static tokio::runtime::Runtime {
    static RUNTIME: std::sync::OnceLock<tokio::runtime::Runtime> = std::sync::OnceLock::new();
    RUNTIME.get_or_init(|| {
        tokio::runtime::Runtime::new().expect("failed to build a tokio runtime for these tests")
    })
}

/// A launched `temporal-test-server`, stopped when this is dropped.
struct TemporalServer {
    /// gRPC target host:port of the server frontend.
    target: String,
    /// Held only for its `kill_on_drop` - dropping this struct stops the
    /// server, the same lifecycle `temporalio-sdk-core`'s own
    /// `EphemeralServer` used to give us.
    _child: tokio::process::Child,
}

/// Starts a real, ephemeral Temporal service - `None` (skip) if the
/// one-time binary download can't reach the network here, the same
/// tolerance this workspace's own embedded-Postgres tests already have
/// for their own external dependency.
///
/// This used to be `temporalio-sdk-core`'s own `ephemeral-server`
/// feature, but that dependency's `zip = "^8.4"` cannot be resolved any
/// more: crates.io yanked every `zip` release before 9.0.3 after three
/// HIGH archive-extraction advisories (Oct 2026), and no fixed 8.x
/// exists. So the provisioning is done here, mirroring what that feature
/// did - ask `temporal.download` which archive to fetch, cache the
/// extracted executable, launch it on a free port, wait for its gRPC
/// frontend - with the archive unpacked by `tar`/`flate2` (Unix) or the
/// fixed `zip` 9 (Windows) instead of the vulnerable 8.x line.
async fn start_temporal() -> Option<TemporalServer> {
    // `SKILJ_TEMPORAL_TEST_SERVER` names a `temporal-test-server` binary to
    // run instead of downloading one - for a network that blocks
    // temporal.download. It is also published with the Java SDK's GitHub
    // releases (`temporal-test-server_<version>_linux_amd64.tar.gz`).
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
    // Try to connect every 100ms for 5s, the same readiness check
    // `EphemeralServer` used.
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

/// Never `/tmp` - see this file's own doc comment.
fn cache_dir() -> std::path::PathBuf {
    let home = std::env::var("HOME").expect("HOME must be set");
    std::path::PathBuf::from(home).join(".cache/skilj-temporal-test-server")
}

/// The extracted test-server executable for this platform.
fn cache_path() -> std::path::PathBuf {
    let ext = if cfg!(windows) { ".exe" } else { "" };
    cache_dir().join(format!("temporal-test-server-sdk-rust-0.1.0{ext}"))
}

/// A TCP port the OS reports as free, the same `get_free_port` the SDK's
/// own ephemeral server used.
fn free_port() -> std::io::Result<u16> {
    Ok(std::net::TcpListener::bind(("0.0.0.0", 0))?
        .local_addr()?
        .port())
}

/// What `temporal.download` answers with: the archive to fetch and the
/// path of the executable inside it.
#[derive(serde::Deserialize)]
#[serde(rename_all = "camelCase")]
struct DownloadInfo {
    archive_url: String,
    file_to_extract: String,
}

/// Downloads and extracts the platform's test server, reusing the cached
/// copy (15 days, the SDK's own TTL) when it is still fresh. Guarded by a
/// `OnceCell` so the parallel test threads share one download instead of
/// racing each other into the same cache file.
async fn cached_test_server() -> Result<std::path::PathBuf, String> {
    static CELL: tokio::sync::OnceCell<Result<std::path::PathBuf, String>> =
        tokio::sync::OnceCell::const_new();
    CELL.get_or_init(download_test_server).await.clone()
}

/// The body of `cached_test_server`, run at most once per test process.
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
            // Mode 0o755, the same one the SDK's own downloader used - the
            // archive's own entry mode is not copied by `io::copy`.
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

type AckAttempt = (String, i64, Option<String>);
type StopOnAck = (String, i64, tokio::sync::oneshot::Sender<()>);

#[derive(Clone)]
struct MockSkiljState {
    /// Keyed by the bearer credential each `EventTypeMapping` carries -
    /// simulates `EventReadToken` scoping (one token, one event type's
    /// own stream) without a real skilj server.
    queues: Arc<Mutex<HashMap<String, VecDeque<Value>>>>,
    /// Same keying - the `EventType::NAME` a real `EventReadToken` would
    /// be scoped to, echoed back as `ConsumeResponse::event_type_name`
    /// (`poll_once`'s own mismatch check against `EventTypeMapping::
    /// event_type`).
    event_types: Arc<Mutex<HashMap<String, String>>>,
    acked: Arc<Mutex<Vec<(String, i64)>>>,
    /// Current database epoch returned by `GET /v1/events/consume` and
    /// validated by `POST /v1/events/consume/ack` (docs/architecture.md §176).
    epoch: Arc<Mutex<String>>,
    /// When set, the next non-empty consume serves events under the old epoch
    /// and then flips `epoch` to this value and swaps `post_failover_queues`
    /// into `queues` so the subsequent ack hits `409 epoch_changed`.
    fail_over_to: Arc<Mutex<Option<String>>>,
    /// Replacement queues activated when `fail_over_to` triggers.
    post_failover_queues: Arc<Mutex<HashMap<String, VecDeque<Value>>>>,
    /// Number of upcoming ack requests that return HTTP 500.
    fail_acks: Arc<Mutex<usize>>,
    /// Number of `GET /v1/events/consume` requests received per token.
    consumes: Arc<Mutex<HashMap<String, usize>>>,
    /// Highest accepted cursor sequence per token (monotonic check per §75).
    cursors: Arc<Mutex<HashMap<String, i64>>>,
    /// Every ack attempt received: `(token, sequence, epoch)`.
    ack_attempts: Arc<Mutex<Vec<AckAttempt>>>,
    /// Optional shutdown trigger fired immediately before returning 200 OK
    /// for the matching `(token, sequence)`.
    stop_on_ack: Arc<Mutex<Option<StopOnAck>>>,
}

impl Default for MockSkiljState {
    fn default() -> Self {
        Self {
            queues: Arc::new(Mutex::new(HashMap::new())),
            event_types: Arc::new(Mutex::new(HashMap::new())),
            acked: Arc::new(Mutex::new(Vec::new())),
            epoch: Arc::new(Mutex::new("epoch-1".to_string())),
            fail_over_to: Arc::new(Mutex::new(None)),
            post_failover_queues: Arc::new(Mutex::new(HashMap::new())),
            fail_acks: Arc::new(Mutex::new(0)),
            consumes: Arc::new(Mutex::new(HashMap::new())),
            cursors: Arc::new(Mutex::new(HashMap::new())),
            ack_attempts: Arc::new(Mutex::new(Vec::new())),
            stop_on_ack: Arc::new(Mutex::new(None)),
        }
    }
}

async fn get_events_consume(
    State(state): State<MockSkiljState>,
    headers: HeaderMap,
) -> Json<Value> {
    let token = bearer_token(&headers);
    *state
        .consumes
        .lock()
        .unwrap()
        .entry(token.clone())
        .or_insert(0) += 1;
    let mut queues = state.queues.lock().unwrap();
    let events: Vec<Value> = queues
        .get_mut(&token)
        .map(|q| q.drain(..).collect())
        .unwrap_or_default();
    let mut epoch = state.epoch.lock().unwrap();
    let response_epoch = epoch.clone();
    if !events.is_empty() {
        if let Some(next_epoch) = state.fail_over_to.lock().unwrap().take() {
            *epoch = next_epoch;
            let mut post_failover = state.post_failover_queues.lock().unwrap();
            *queues = std::mem::take(&mut *post_failover);
        }
    }
    drop(epoch);
    drop(queues);
    let event_type_name = state
        .event_types
        .lock()
        .unwrap()
        .get(&token)
        .cloned()
        .unwrap_or_default();
    Json(json!({
        "events": events,
        "eventTypeName": event_type_name,
        "epoch": response_epoch,
    }))
}

async fn post_events_consume_ack(
    State(state): State<MockSkiljState>,
    headers: HeaderMap,
    Json(body): Json<Value>,
) -> (StatusCode, Json<Value>) {
    let token = bearer_token(&headers);
    let sequence = body["sequence"].as_i64().unwrap();
    let req_epoch = body["epoch"].as_str().map(str::to_string);
    state
        .ack_attempts
        .lock()
        .unwrap()
        .push((token.clone(), sequence, req_epoch.clone()));

    {
        let mut fail_acks = state.fail_acks.lock().unwrap();
        if *fail_acks > 0 {
            *fail_acks -= 1;
            return (
                StatusCode::INTERNAL_SERVER_ERROR,
                Json(json!({ "code": "internal_error" })),
            );
        }
    }

    let current_epoch = state.epoch.lock().unwrap().clone();
    if req_epoch.as_deref().is_some_and(|e| e != current_epoch) {
        return (
            StatusCode::CONFLICT,
            Json(json!({ "code": "epoch_changed" })),
        );
    }

    {
        let mut cursors = state.cursors.lock().unwrap();
        if let Some(&cursor) = cursors.get(&token) {
            if sequence < cursor {
                return (
                    StatusCode::CONFLICT,
                    Json(json!({ "code": "acknowledgement_regresses" })),
                );
            }
        }
        cursors.insert(token.clone(), sequence);
    }

    state.acked.lock().unwrap().push((token.clone(), sequence));
    let notify = {
        let mut stop_on_ack = state.stop_on_ack.lock().unwrap();
        match stop_on_ack.as_ref() {
            Some((target_token, target_seq, _))
                if target_token == &token && *target_seq == sequence =>
            {
                stop_on_ack.take().map(|(_, _, tx)| tx)
            }
            _ => None,
        }
    };
    if let Some(tx) = notify {
        let _ = tx.send(());
    }
    (StatusCode::OK, Json(json!({})))
}

/// Registers `token` as scoped to `event_type` (mirroring a real
/// `EventReadToken`'s own fixed scope) and queues `events` for it in one
/// call, so every test site sets up both halves the mismatch check in
/// `poll_once` needs together.
fn enqueue(
    state: &MockSkiljState,
    token: &str,
    event_type: &str,
    events: impl Into<VecDeque<Value>>,
) {
    state
        .event_types
        .lock()
        .unwrap()
        .insert(token.to_string(), event_type.to_string());
    state
        .queues
        .lock()
        .unwrap()
        .insert(token.to_string(), events.into());
}

fn bearer_token(headers: &HeaderMap) -> String {
    headers
        .get("authorization")
        .unwrap()
        .to_str()
        .unwrap()
        .strip_prefix("Bearer ")
        .unwrap()
        .to_string()
}

async fn serve_mock_skilj(state: MockSkiljState) -> String {
    let app = Router::new()
        .route("/v1/events/consume", get(get_events_consume))
        .route("/v1/events/consume/ack", post(post_events_consume_ack))
        .with_state(state);
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move {
        axum::serve(listener, app).await.unwrap();
    });
    format!("http://{addr}")
}

/// The scenario [docs/architecture.md §34](../../docs/architecture.md#skilj-temporal-plan) phase 2/3 exists for: an
/// `OrderPlaced` event starts a fresh Temporal workflow run, correlated
/// by the fixed `"{bounded_context}:{tag_key}:{tag_value}"` convention -
/// then a later `PaymentConfirmed` event, carrying the identical tag
/// value, signals that *same* running execution rather than starting a
/// second one or being misrouted, proving the correlation convention
/// actually threads two independently-mapped event types to one
/// workflow id.
#[test]
fn an_order_placed_event_starts_a_workflow_and_a_later_payment_confirmed_event_signals_it() {
    runtime().block_on(async {
        let Some(temporal_server) = start_temporal().await else {
            return;
        };
        let temporal = connect_temporal(&format!("http://{}", temporal_server.target)).await;

        let mock_state = MockSkiljState::default();
        let skilj_base_url = serve_mock_skilj(mock_state.clone()).await;

        let start_token = "start-token".to_string();
        let signal_token = "signal-token".to_string();
        enqueue(
            &mock_state,
            &start_token,
            "OrderPlaced",
            [json!({
                "sequence": 1,
                "eventType": "OrderPlaced",
                "payload": { "orderId": "o-42" },
                "tags": [{ "key": "order", "value": "o-42" }],
            })],
        );
        enqueue(
            &mock_state,
            &signal_token,
            "PaymentConfirmed",
            [json!({
                "sequence": 2,
                "eventType": "PaymentConfirmed",
                "payload": { "orderId": "o-42", "amount": 30 },
                "tags": [{ "key": "order", "value": "o-42" }],
            })],
        );

        let start_mapping = EventTypeMapping {
            event_type: "OrderPlaced".to_string(),
            credential: start_token.clone(),
            correlation_tag_key: "order".to_string(),
            action: MappingAction::Start {
                workflow_type: "OrderFulfillment".to_string(),
                task_queue: "orders".to_string(),
            },
        };
        let signal_mapping = EventTypeMapping {
            event_type: "PaymentConfirmed".to_string(),
            credential: signal_token.clone(),
            correlation_tag_key: "order".to_string(),
            action: MappingAction::Signal {
                signal_name: "paymentConfirmed".to_string(),
            },
        };

        let http = reqwest::Client::new();

        let served = poll_once(&http, &skilj_base_url, &temporal, "orders", &start_mapping)
            .await
            .expect("starting the workflow must succeed");
        assert_eq!(served, 1);

        // Real proof, not just "no error": the workflow execution
        // actually exists in Temporal's own server, under the id the
        // correlation convention derives.
        let description = temporal
            .get_workflow_handle::<UntypedWorkflow>("orders:order:o-42".to_string())
            .describe(Default::default())
            .await
            .expect("the started workflow must be describable");
        assert_eq!(description.id(), "orders:order:o-42");

        let served = poll_once(&http, &skilj_base_url, &temporal, "orders", &signal_mapping)
            .await
            .expect("signaling the already-running workflow must succeed");
        assert_eq!(served, 1);

        let acked = mock_state.acked.lock().unwrap().clone();
        assert_eq!(
            acked,
            vec![(start_token, 1), (signal_token, 2),],
            "both events must have been acknowledged, by their own token, after dispatch"
        );

        let _ = temporal_server; // keep alive until here; dropped (and the process killed) at scope end
    });
}

/// The negative case backing the correlation convention's own
/// `bounded_context` component: an event whose tag value matches but
/// whose bounded context doesn't derives a *different* workflow id, so
/// it starts an independent execution rather than colliding with the
/// first test's `"o-42"`.
#[test]
fn a_different_bounded_context_with_the_same_tag_value_starts_a_different_workflow() {
    runtime().block_on(async {
        let Some(temporal_server) = start_temporal().await else {
            return;
        };
        let temporal = connect_temporal(&format!("http://{}", temporal_server.target)).await;

        let mock_state = MockSkiljState::default();
        let skilj_base_url = serve_mock_skilj(mock_state.clone()).await;
        let token = "token".to_string();
        enqueue(
            &mock_state,
            &token,
            "OrderPlaced",
            [json!({
                "sequence": 1,
                "eventType": "OrderPlaced",
                "payload": { "orderId": "o-1" },
                "tags": [{ "key": "order", "value": "o-1" }],
            })],
        );
        let mapping = EventTypeMapping {
            event_type: "OrderPlaced".to_string(),
            credential: token,
            correlation_tag_key: "order".to_string(),
            action: MappingAction::Start {
                workflow_type: "OrderFulfillment".to_string(),
                task_queue: "orders".to_string(),
            },
        };
        let http = reqwest::Client::new();
        poll_once(&http, &skilj_base_url, &temporal, "returns", &mapping)
            .await
            .unwrap();

        let description = temporal
            .get_workflow_handle::<UntypedWorkflow>("returns:order:o-1".to_string())
            .describe(Default::default())
            .await
            .expect("the workflow must exist under the bounded-context-qualified id");
        assert_eq!(description.id(), "returns:order:o-1");

        let _ = temporal_server;
    });
}

/// `BridgeError::NoCorrelationTag`'s own design point (this crate's own
/// `poll_once` doc comment): an event whose declared `correlation_tag_key`
/// isn't present among its own tags is still acknowledged - not left to
/// redeliver forever chasing a value the event itself never carried -
/// and, just as importantly, never reaches Temporal at all for that
/// event (no workflow is started under some nonsensical id).
#[test]
fn an_event_with_no_matching_correlation_tag_is_acknowledged_but_never_dispatched() {
    runtime().block_on(async {
        let Some(temporal_server) = start_temporal().await else {
            return;
        };
        let temporal = connect_temporal(&format!("http://{}", temporal_server.target)).await;

        let mock_state = MockSkiljState::default();
        let skilj_base_url = serve_mock_skilj(mock_state.clone()).await;
        let token = "token".to_string();
        enqueue(
            &mock_state,
            &token,
            "OrderPlaced",
            [json!({
                "sequence": 7,
                "eventType": "OrderPlaced",
                "payload": { "orderId": "o-9" },
                // No "order" tag at all - the declared correlation_tag_key
                // below can't find anything to derive a workflow id from.
                "tags": [{ "key": "company", "value": "acme" }],
            })],
        );
        let mapping = EventTypeMapping {
            event_type: "OrderPlaced".to_string(),
            credential: token.clone(),
            correlation_tag_key: "order".to_string(),
            action: MappingAction::Start {
                workflow_type: "OrderFulfillment".to_string(),
                task_queue: "orders".to_string(),
            },
        };
        let http = reqwest::Client::new();
        let served = poll_once(&http, &skilj_base_url, &temporal, "orders", &mapping)
            .await
            .expect("an unmapped correlation tag must not surface as an error");
        assert_eq!(served, 1);

        assert_eq!(
            mock_state.acked.lock().unwrap().clone(),
            vec![(token, 7)],
            "the event must still be acknowledged even though it was never dispatched"
        );

        // No workflow was ever started - describing any id this event
        // could plausibly have derived finds nothing.
        let result = temporal
            .get_workflow_handle::<UntypedWorkflow>("orders:order:o-9".to_string())
            .describe(Default::default())
            .await;
        assert!(
            result.is_err(),
            "no workflow should exist - the event was never dispatched"
        );

        let _ = temporal_server;
    });
}

/// A code-review finding this crate's own history is worth pinning down
/// as a regression test: a `Start` redelivered while the original
/// execution is *still running* must not error - `id_conflict_policy`
/// (`WorkflowIdConflictPolicy::UseExisting`) is what makes that so. (The
/// sibling case - redelivered *after* the original already closed,
/// where `id_reuse_policy`'s `RejectDuplicate` plus `dispatch`'s own
/// `AlreadyStarted` handling is what keeps that a no-op too - would need
/// a real Worker actually completing the workflow to exercise, which
/// would pull in the worker/Activity-authoring SDK this crate
/// deliberately depends on for tests only, not production; verified by
/// reading Temporal's own enum documentation instead. See this crate's
/// own `dispatch` doc comment.)
#[test]
fn a_redelivered_start_while_the_workflow_is_still_running_does_not_error() {
    runtime().block_on(async {
        let Some(temporal_server) = start_temporal().await else {
            return;
        };
        let temporal = connect_temporal(&format!("http://{}", temporal_server.target)).await;

        let mock_state = MockSkiljState::default();
        let skilj_base_url = serve_mock_skilj(mock_state.clone()).await;
        let token = "token".to_string();
        let event = json!({
            "sequence": 1,
            "eventType": "OrderPlaced",
            "payload": { "orderId": "o-redelivered" },
            "tags": [{ "key": "order", "value": "o-redelivered" }],
        });
        let mapping = EventTypeMapping {
            event_type: "OrderPlaced".to_string(),
            credential: token.clone(),
            correlation_tag_key: "order".to_string(),
            action: MappingAction::Start {
                workflow_type: "OrderFulfillment".to_string(),
                task_queue: "orders".to_string(),
            },
        };
        let http = reqwest::Client::new();

        enqueue(&mock_state, &token, "OrderPlaced", [event.clone()]);
        poll_once(&http, &skilj_base_url, &temporal, "orders", &mapping)
            .await
            .expect("the first Start must succeed");

        // Redeliver the identical event - same sequence, same tags, same
        // derived workflow id. Nothing is running a Worker against this
        // workflow's own task queue, so the first execution is still
        // open when this second Start attempt lands.
        enqueue(&mock_state, &token, "OrderPlaced", [event]);
        poll_once(&http, &skilj_base_url, &temporal, "orders", &mapping)
            .await
            .expect("a Start redelivered while the workflow is still running must not error");

        let _ = temporal_server;
    });
}

/// `poll_once`'s own mismatch check: an `EventTypeMapping` whose
/// `event_type` doesn't match what its `credential` is actually scoped
/// to - a real `EventReadToken` mixup - is rejected outright rather than
/// silently misrouting whatever events the credential really serves.
#[test]
fn a_mapping_whose_event_type_does_not_match_its_credential_is_rejected() {
    runtime().block_on(async {
        let Some(temporal_server) = start_temporal().await else {
            return;
        };
        let temporal = connect_temporal(&format!("http://{}", temporal_server.target)).await;

        let mock_state = MockSkiljState::default();
        let skilj_base_url = serve_mock_skilj(mock_state.clone()).await;
        let token = "token".to_string();
        // The token is actually scoped to PaymentConfirmed...
        enqueue(&mock_state, &token, "PaymentConfirmed", []);
        // ...but this mapping declares OrderPlaced.
        let mapping = EventTypeMapping {
            event_type: "OrderPlaced".to_string(),
            credential: token,
            correlation_tag_key: "order".to_string(),
            action: MappingAction::Start {
                workflow_type: "OrderFulfillment".to_string(),
                task_queue: "orders".to_string(),
            },
        };
        let http = reqwest::Client::new();
        let error = poll_once(&http, &skilj_base_url, &temporal, "orders", &mapping)
            .await
            .expect_err("a declared/actual event_type mismatch must be rejected");
        assert!(error.to_string().contains("OrderPlaced"));
        assert!(error.to_string().contains("PaymentConfirmed"));

        let _ = temporal_server;
    });
}

/// docs/architecture.md §99: a manual-ack consume claims what it serves,
/// so an event whose dispatch failed isn't served again until the claim
/// lapses (five minutes by default) - this mock never serves it again at
/// all. `run` keeps it and retries it next cycle. Here the `Signal`
/// mapping is polled before the `Start` one, so the signal's first attempt
/// fails (no workflow yet) and must still be delivered once it exists.
#[test]
fn run_retries_a_failed_dispatch_without_consuming_it_again() {
    runtime().block_on(async {
        let Some(temporal_server) = start_temporal().await else {
            return;
        };
        let temporal = connect_temporal(&format!("http://{}", temporal_server.target)).await;

        let mock_state = MockSkiljState::default();
        let skilj_base_url = serve_mock_skilj(mock_state.clone()).await;
        enqueue(
            &mock_state,
            "start-token",
            "OrderPlaced",
            [json!({
                "sequence": 1,
                "eventType": "OrderPlaced",
                "payload": { "orderId": "o-race" },
                "tags": [{ "key": "order", "value": "o-race" }],
            })],
        );
        enqueue(
            &mock_state,
            "signal-token",
            "PaymentConfirmed",
            [json!({
                "sequence": 2,
                "eventType": "PaymentConfirmed",
                "payload": { "orderId": "o-race", "amount": 30 },
                "tags": [{ "key": "order", "value": "o-race" }],
            })],
        );
        let mappings = vec![
            EventTypeMapping {
                event_type: "PaymentConfirmed".to_string(),
                credential: "signal-token".to_string(),
                correlation_tag_key: "order".to_string(),
                action: MappingAction::Signal {
                    signal_name: "paymentConfirmed".to_string(),
                },
            },
            EventTypeMapping {
                event_type: "OrderPlaced".to_string(),
                credential: "start-token".to_string(),
                correlation_tag_key: "order".to_string(),
                action: MappingAction::Start {
                    workflow_type: "OrderFulfillment".to_string(),
                    task_queue: "orders".to_string(),
                },
            },
        ];
        let target = temporal_server.target.clone();
        tokio::spawn(async move {
            let temporal = connect_temporal(&format!("http://{target}")).await;
            skilj_temporal::run(
                &skilj_base_url,
                &temporal,
                "rescue",
                &mappings,
                Duration::from_millis(100),
            )
            .await;
        });

        let mut acked = Vec::new();
        for _ in 0..150 {
            tokio::time::sleep(Duration::from_millis(100)).await;
            acked = mock_state.acked.lock().unwrap().clone();
            if acked.contains(&("signal-token".to_string(), 2)) {
                break;
            }
        }
        assert!(
            acked.contains(&("signal-token".to_string(), 2)),
            "the signal whose first dispatch failed was never retried: {acked:?}"
        );
        let _ = temporal;
        let _ = temporal_server;
    });
}

/// `run_until` returns once asked (docs/architecture.md §129): it starts
/// the workflow for the event it was served and acks it, then - idle, a
/// 60 s poll interval ahead - stops at once.
#[test]
fn run_until_stops_when_asked() {
    runtime().block_on(async {
        let Some(temporal_server) = start_temporal().await else {
            return;
        };
        let mock_state = MockSkiljState::default();
        let skilj_base_url = serve_mock_skilj(mock_state.clone()).await;
        enqueue(
            &mock_state,
            "start-token",
            "OrderPlaced",
            [json!({
                "sequence": 1,
                "eventType": "OrderPlaced",
                "payload": { "orderId": "o-stop" },
                "tags": [{ "key": "order", "value": "o-stop" }],
            })],
        );
        let mappings = vec![EventTypeMapping {
            event_type: "OrderPlaced".to_string(),
            credential: "start-token".to_string(),
            correlation_tag_key: "order".to_string(),
            action: MappingAction::Start {
                workflow_type: "OrderFulfillment".to_string(),
                task_queue: "orders".to_string(),
            },
        }];
        let target = temporal_server.target.clone();
        let (stop, stopped) = tokio::sync::oneshot::channel::<()>();
        let run = tokio::spawn(async move {
            let temporal = connect_temporal(&format!("http://{target}")).await;
            skilj_temporal::run_until(
                &skilj_base_url,
                &temporal,
                "stopping",
                &mappings,
                Duration::from_secs(60),
                async {
                    let _ = stopped.await;
                },
            )
            .await;
        });
        for _ in 0..150 {
            if !mock_state.acked.lock().unwrap().is_empty() {
                break;
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
        assert_eq!(
            mock_state.acked.lock().unwrap().as_slice(),
            &[("start-token".to_string(), 1)]
        );
        stop.send(()).unwrap();
        tokio::time::timeout(Duration::from_secs(5), run)
            .await
            .expect("run_until must return once asked")
            .unwrap();
        let _ = temporal_server;
    });
}

/// docs/architecture.md §147: a `Signal` for a workflow that doesn't
/// exist (never started, or already completed) fails on every attempt.
/// With a bounded `retry_policy` it's skipped - acknowledged - once the
/// policy is exhausted, and the event behind it gets its turn instead of
/// waiting forever.
#[test]
fn run_with_a_bounded_policy_skips_an_event_that_keeps_failing() {
    runtime().block_on(async {
        let Some(temporal_server) = start_temporal().await else {
            return;
        };
        let mock_state = MockSkiljState::default();
        let skilj_base_url = serve_mock_skilj(mock_state.clone()).await;
        enqueue(
            &mock_state,
            "signal-token",
            "PaymentConfirmed",
            [1, 2].map(|sequence| {
                json!({
                    "sequence": sequence,
                    "eventType": "PaymentConfirmed",
                    "payload": { "orderId": format!("o-gone-{sequence}") },
                    "tags": [{ "key": "order", "value": format!("o-gone-{sequence}") }],
                })
            }),
        );
        let mappings = vec![EventTypeMapping {
            event_type: "PaymentConfirmed".to_string(),
            credential: "signal-token".to_string(),
            correlation_tag_key: "order".to_string(),
            action: MappingAction::Signal {
                signal_name: "paymentConfirmed".to_string(),
            },
        }];
        let target = temporal_server.target.clone();
        tokio::spawn(async move {
            let temporal = connect_temporal(&format!("http://{target}")).await;
            skilj_temporal::run_with_retry(
                &skilj_base_url,
                &temporal,
                "skipping",
                &mappings,
                Duration::from_millis(50),
                &skilj_retry::RetryPolicy::bounded(
                    Duration::from_millis(10),
                    1.0,
                    Duration::from_millis(10),
                    2,
                ),
            )
            .await;
        });

        let both = [
            ("signal-token".to_string(), 1),
            ("signal-token".to_string(), 2),
        ];
        let mut acked = Vec::new();
        for _ in 0..150 {
            tokio::time::sleep(Duration::from_millis(100)).await;
            acked = mock_state.acked.lock().unwrap().clone();
            if both.iter().all(|a| acked.contains(a)) {
                break;
            }
        }
        assert!(
            both.iter().all(|a| acked.contains(a)),
            "both undeliverable signals must have been skipped: {acked:?}"
        );
        let _ = temporal_server;
    });
}

async fn start_workflow(temporal: &Client, bounded_context: &str, order_id: &str) {
    let converter = PayloadConverter::default();
    let raw = RawValue::from_value(&json!({ "orderId": order_id }), &converter);
    temporal
        .start_workflow(
            UntypedWorkflow::new("OrderFulfillment".to_string()),
            raw,
            WorkflowStartOptions::new(
                "orders".to_string(),
                format!("{bounded_context}:order:{order_id}"),
            )
            .build(),
        )
        .await
        .expect("pre-starting test workflow must succeed");
}

fn order_event(sequence: i64, event_type: &str, order_id: &str) -> Value {
    json!({
        "sequence": sequence,
        "eventType": event_type,
        "payload": { "orderId": order_id },
        "tags": [{ "key": "order", "value": order_id }],
    })
}

fn untagged_event(sequence: i64, event_type: &str) -> Value {
    json!({
        "sequence": sequence,
        "eventType": event_type,
        "payload": { "orderId": "untagged" },
        "tags": [{ "key": "company", "value": "acme" }],
    })
}

fn start_mapping(token: &str) -> EventTypeMapping {
    EventTypeMapping {
        event_type: "OrderPlaced".to_string(),
        credential: token.to_string(),
        correlation_tag_key: "order".to_string(),
        action: MappingAction::Start {
            workflow_type: "OrderFulfillment".to_string(),
            task_queue: "orders".to_string(),
        },
    }
}

fn signal_mapping(token: &str) -> EventTypeMapping {
    EventTypeMapping {
        event_type: "PaymentConfirmed".to_string(),
        credential: token.to_string(),
        correlation_tag_key: "order".to_string(),
        action: MappingAction::Signal {
            signal_name: "paymentConfirmed".to_string(),
        },
    }
}

fn arm_stop_on_ack(
    state: &MockSkiljState,
    token: &str,
    sequence: i64,
) -> tokio::sync::oneshot::Receiver<()> {
    let (tx, rx) = tokio::sync::oneshot::channel();
    *state.stop_on_ack.lock().unwrap() = Some((token.to_string(), sequence, tx));
    rx
}

#[test]
fn ack_coalescing_batches_contiguous_page_into_one_ack() {
    runtime().block_on(async {
        let Some(temporal_server) = start_temporal().await else {
            return;
        };
        let temporal = connect_temporal(&format!("http://{}", temporal_server.target)).await;
        let mock_state = MockSkiljState::default();
        let skilj_base_url = serve_mock_skilj(mock_state.clone()).await;
        let http = reqwest::Client::new();

        // Contiguous Start + NoCorrelationTag + Start batch coalesces to one ack.
        let start_token = "start-batch-token";
        enqueue(
            &mock_state,
            start_token,
            "OrderPlaced",
            [
                order_event(1, "OrderPlaced", "o-1"),
                untagged_event(2, "OrderPlaced"),
                order_event(3, "OrderPlaced", "o-3"),
            ],
        );
        let served = poll_once(
            &http,
            &skilj_base_url,
            &temporal,
            "coalesce-batch",
            &start_mapping(start_token),
        )
        .await
        .expect("contiguous Start batch must succeed");
        assert_eq!(served, 3);
        assert!(temporal
            .get_workflow_handle::<UntypedWorkflow>("coalesce-batch:order:o-1".to_string())
            .describe(Default::default())
            .await
            .is_ok());
        assert!(temporal
            .get_workflow_handle::<UntypedWorkflow>("coalesce-batch:order:o-3".to_string())
            .describe(Default::default())
            .await
            .is_ok());
        assert!(temporal
            .get_workflow_handle::<UntypedWorkflow>("coalesce-batch:order:untagged".to_string())
            .describe(Default::default())
            .await
            .is_err());

        // Contiguous Signal + NoCorrelationTag + Signal batch also coalesces to one ack.
        let signal_token = "signal-batch-token";
        enqueue(
            &mock_state,
            signal_token,
            "PaymentConfirmed",
            [
                order_event(10, "PaymentConfirmed", "o-1"),
                untagged_event(11, "PaymentConfirmed"),
                order_event(12, "PaymentConfirmed", "o-3"),
            ],
        );
        let served = poll_once(
            &http,
            &skilj_base_url,
            &temporal,
            "coalesce-batch",
            &signal_mapping(signal_token),
        )
        .await
        .expect("contiguous Signal batch must succeed");
        assert_eq!(served, 3);

        assert_eq!(
            mock_state.ack_attempts.lock().unwrap().as_slice(),
            &[
                (start_token.to_string(), 3, Some("epoch-1".to_string())),
                (signal_token.to_string(), 12, Some("epoch-1".to_string())),
            ],
            "each contiguous page must issue exactly one ack at its final sequence with epoch"
        );
        assert_eq!(
            mock_state.acked.lock().unwrap().as_slice(),
            &[(start_token.to_string(), 3), (signal_token.to_string(), 12),]
        );
        let _ = temporal_server;
    });
}

#[test]
fn ack_coalescing_sends_no_ack_for_empty_page() {
    runtime().block_on(async {
        let Some(temporal_server) = start_temporal().await else {
            return;
        };
        let temporal = connect_temporal(&format!("http://{}", temporal_server.target)).await;
        let mock_state = MockSkiljState::default();
        let skilj_base_url = serve_mock_skilj(mock_state.clone()).await;
        let token = "empty-token";
        enqueue(&mock_state, token, "OrderPlaced", []);

        let http = reqwest::Client::new();
        let served = poll_once(
            &http,
            &skilj_base_url,
            &temporal,
            "coalesce-empty",
            &start_mapping(token),
        )
        .await
        .expect("empty page must succeed");
        assert_eq!(served, 0);
        assert!(mock_state.ack_attempts.lock().unwrap().is_empty());
        assert!(mock_state.acked.lock().unwrap().is_empty());
        let _ = temporal_server;
    });
}

#[test]
fn ack_coalescing_flushes_preceding_run_before_dispatch_failure() {
    runtime().block_on(async {
        let Some(temporal_server) = start_temporal().await else {
            return;
        };
        let temporal = connect_temporal(&format!("http://{}", temporal_server.target)).await;
        let mock_state = MockSkiljState::default();
        let skilj_base_url = serve_mock_skilj(mock_state.clone()).await;
        let http = reqwest::Client::new();
        let bc = "coalesce-fail";
        start_workflow(&temporal, bc, "w-1").await;
        start_workflow(&temporal, bc, "w-4").await;

        // Failure at k = 3: events 1..=2 coalesce into a single ack for sequence 2.
        let token_mid = "signal-fail-mid";
        enqueue(
            &mock_state,
            token_mid,
            "PaymentConfirmed",
            [
                order_event(1, "PaymentConfirmed", "w-1"),
                untagged_event(2, "PaymentConfirmed"),
                order_event(3, "PaymentConfirmed", "missing-3"),
                order_event(4, "PaymentConfirmed", "w-4"),
            ],
        );
        let err = poll_once(
            &http,
            &skilj_base_url,
            &temporal,
            bc,
            &signal_mapping(token_mid),
        )
        .await
        .expect_err("signal to missing workflow must fail");
        assert!(matches!(err, BridgeError::TemporalSignal(_)), "got {err:?}");
        assert_eq!(
            mock_state.ack_attempts.lock().unwrap().as_slice(),
            &[(token_mid.to_string(), 2, Some("epoch-1".to_string()))],
            "must send exactly one coalesced ack at k - 1 and never past k"
        );
        assert_eq!(
            mock_state.acked.lock().unwrap().as_slice(),
            &[(token_mid.to_string(), 2)]
        );

        // Failure at k = 1: nothing handled beforehand, so zero acks are sent.
        let token_first = "signal-fail-first";
        enqueue(
            &mock_state,
            token_first,
            "PaymentConfirmed",
            [
                order_event(1, "PaymentConfirmed", "missing-1"),
                order_event(2, "PaymentConfirmed", "w-1"),
            ],
        );
        let err = poll_once(
            &http,
            &skilj_base_url,
            &temporal,
            bc,
            &signal_mapping(token_first),
        )
        .await
        .expect_err("signal to missing workflow at head must fail");
        assert!(matches!(err, BridgeError::TemporalSignal(_)), "got {err:?}");
        assert_eq!(
            mock_state.ack_attempts.lock().unwrap().as_slice(),
            &[(token_mid.to_string(), 2, Some("epoch-1".to_string()))],
            "failure at k = 1 must issue zero acks"
        );
        let _ = temporal_server;
    });
}

#[test]
fn ack_coalescing_flushes_preceding_run_before_retry_backoff() {
    runtime().block_on(async {
        let Some(temporal_server) = start_temporal().await else {
            return;
        };
        let temporal = connect_temporal(&format!("http://{}", temporal_server.target)).await;
        let mock_state = MockSkiljState::default();
        let skilj_base_url = serve_mock_skilj(mock_state.clone()).await;
        let bc = "coalesce-backoff";
        start_workflow(&temporal, bc, "w-1").await;
        start_workflow(&temporal, bc, "w-4").await;

        let token = "signal-backoff-token";
        enqueue(
            &mock_state,
            token,
            "PaymentConfirmed",
            [
                order_event(1, "PaymentConfirmed", "w-1"),
                untagged_event(2, "PaymentConfirmed"),
                order_event(3, "PaymentConfirmed", "missing-3"),
                order_event(4, "PaymentConfirmed", "w-4"),
            ],
        );

        let mappings = vec![signal_mapping(token)];
        let policy = skilj_retry::RetryPolicy::bounded(
            Duration::from_secs(60),
            1.0,
            Duration::from_secs(60),
            3,
        );
        let target = temporal_server.target.clone();
        let (stop, stopped) = tokio::sync::oneshot::channel::<()>();
        let run = tokio::spawn(async move {
            let temporal = connect_temporal(&format!("http://{target}")).await;
            run_until_with_retry(
                &skilj_base_url,
                &temporal,
                bc,
                &mappings,
                Duration::from_millis(20),
                &policy,
                async {
                    let _ = stopped.await;
                },
            )
            .await;
        });

        let mut saw_ack_2 = false;
        for _ in 0..250 {
            if mock_state
                .acked
                .lock()
                .unwrap()
                .contains(&(token.to_string(), 2))
            {
                saw_ack_2 = true;
                break;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        assert!(
            saw_ack_2,
            "preceding run must be flushed to sequence 2 ahead of backoff: {:?}",
            mock_state.ack_attempts.lock().unwrap()
        );

        // Wait longer than 7 poll intervals to confirm sequence 3 stays in backoff.
        tokio::time::sleep(Duration::from_millis(150)).await;
        let _ = stop.send(());
        tokio::time::timeout(Duration::from_secs(5), run)
            .await
            .expect("run_until_with_retry must stop cleanly")
            .unwrap();

        assert_eq!(
            mock_state.ack_attempts.lock().unwrap().as_slice(),
            &[(token.to_string(), 2, Some("epoch-1".to_string()))],
            "must send exactly one coalesced ack for k - 1 before backoff and never ack past k"
        );
        assert_eq!(
            mock_state.acked.lock().unwrap().as_slice(),
            &[(token.to_string(), 2)]
        );
        assert_eq!(
            mock_state.consumes.lock().unwrap().get(token).copied(),
            Some(1),
            "must not re-consume while event 3 sits in backoff"
        );
        let _ = temporal_server;
    });
}

#[test]
fn ack_coalescing_flushes_before_backoff_then_coalesces_exhausted_tail() {
    runtime().block_on(async {
        let Some(temporal_server) = start_temporal().await else {
            return;
        };
        let temporal = connect_temporal(&format!("http://{}", temporal_server.target)).await;
        let mock_state = MockSkiljState::default();
        let skilj_base_url = serve_mock_skilj(mock_state.clone()).await;
        let bc = "coalesce-backoff-tail";
        start_workflow(&temporal, bc, "w-1").await;
        start_workflow(&temporal, bc, "w-3").await;

        let token = "signal-backoff-tail-token";
        enqueue(
            &mock_state,
            token,
            "PaymentConfirmed",
            [
                order_event(1, "PaymentConfirmed", "w-1"),
                order_event(2, "PaymentConfirmed", "missing-2"),
                order_event(3, "PaymentConfirmed", "w-3"),
            ],
        );
        let stopped = arm_stop_on_ack(&mock_state, token, 3);
        let mappings = vec![signal_mapping(token)];
        let policy = skilj_retry::RetryPolicy::bounded(
            Duration::from_millis(50),
            1.0,
            Duration::from_millis(50),
            2,
        );
        let target = temporal_server.target.clone();
        let run = tokio::spawn(async move {
            let temporal = connect_temporal(&format!("http://{target}")).await;
            run_until_with_retry(
                &skilj_base_url,
                &temporal,
                bc,
                &mappings,
                Duration::from_millis(20),
                &policy,
                async {
                    let _ = stopped.await;
                },
            )
            .await;
        });

        tokio::time::timeout(Duration::from_secs(5), run)
            .await
            .expect("must flush seq 1, exhaust seq 2, and coalesce through seq 3")
            .unwrap();

        assert_eq!(
            mock_state.ack_attempts.lock().unwrap().as_slice(),
            &[
                (token.to_string(), 1, Some("epoch-1".to_string())),
                (token.to_string(), 3, Some("epoch-1".to_string())),
            ],
            "must never acknowledge exhausted sequence 2 separately"
        );
        assert_eq!(
            mock_state.acked.lock().unwrap().as_slice(),
            &[(token.to_string(), 1), (token.to_string(), 3)]
        );
        let _ = temporal_server;
    });
}

#[test]
fn ack_coalescing_includes_exhausted_retry_skip_in_run() {
    runtime().block_on(async {
        let Some(temporal_server) = start_temporal().await else {
            return;
        };
        let temporal = connect_temporal(&format!("http://{}", temporal_server.target)).await;
        let mock_state = MockSkiljState::default();
        let skilj_base_url = serve_mock_skilj(mock_state.clone()).await;
        let bc = "coalesce-exhausted-skip";
        start_workflow(&temporal, bc, "w-3").await;

        let token = "signal-exhausted-token";
        enqueue(
            &mock_state,
            token,
            "PaymentConfirmed",
            [
                untagged_event(1, "PaymentConfirmed"),
                order_event(2, "PaymentConfirmed", "missing-2"),
                order_event(3, "PaymentConfirmed", "w-3"),
            ],
        );
        let stopped = arm_stop_on_ack(&mock_state, token, 3);
        let mappings = vec![signal_mapping(token)];
        let policy = skilj_retry::RetryPolicy::bounded(
            Duration::from_secs(60),
            1.0,
            Duration::from_secs(60),
            1,
        );
        let target = temporal_server.target.clone();
        let run = tokio::spawn(async move {
            let temporal = connect_temporal(&format!("http://{target}")).await;
            run_until_with_retry(
                &skilj_base_url,
                &temporal,
                bc,
                &mappings,
                Duration::from_millis(20),
                &policy,
                async {
                    let _ = stopped.await;
                },
            )
            .await;
        });

        tokio::time::timeout(Duration::from_secs(5), run)
            .await
            .expect("exhausted skip must coalesce with surrounding events")
            .unwrap();

        assert_eq!(
            mock_state.ack_attempts.lock().unwrap().as_slice(),
            &[(token.to_string(), 3, Some("epoch-1".to_string()))]
        );
        assert_eq!(
            mock_state.acked.lock().unwrap().as_slice(),
            &[(token.to_string(), 3)]
        );
        assert_eq!(
            mock_state.consumes.lock().unwrap().get(token).copied(),
            Some(1)
        );
        let _ = temporal_server;
    });
}

#[test]
fn ack_coalescing_retries_transient_ack_failure_without_charging_retry_state() {
    runtime().block_on(async {
        let Some(temporal_server) = start_temporal().await else {
            return;
        };
        let mock_state = MockSkiljState::default();
        *mock_state.fail_acks.lock().unwrap() = 3;
        let skilj_base_url = serve_mock_skilj(mock_state.clone()).await;

        let token = "start-ack-retry-token";
        enqueue(
            &mock_state,
            token,
            "OrderPlaced",
            [
                order_event(1, "OrderPlaced", "w-1"),
                order_event(2, "OrderPlaced", "w-2"),
            ],
        );
        let stopped = arm_stop_on_ack(&mock_state, token, 2);
        let mappings = vec![start_mapping(token)];
        let policy = skilj_retry::RetryPolicy::bounded(
            Duration::from_secs(60),
            1.0,
            Duration::from_secs(60),
            2,
        );
        #[derive(Clone, Default)]
        struct StartWorkflowRecorder(Arc<Mutex<Vec<String>>>);
        impl temporalio_client::ClientInterceptor for StartWorkflowRecorder {
            fn start_workflow<'a>(
                &'a self,
                input: temporalio_client::StartWorkflowInput,
                next: temporalio_client::Next<
                    'a,
                    temporalio_client::StartWorkflowInput,
                    std::pin::Pin<
                        Box<
                            dyn std::future::Future<
                                    Output = Result<
                                        temporalio_client::StartWorkflowOutput,
                                        temporalio_client::errors::WorkflowStartError,
                                    >,
                                > + Send
                                + 'a,
                        >,
                    >,
                >,
            ) -> std::pin::Pin<
                Box<
                    dyn std::future::Future<
                            Output = Result<
                                temporalio_client::StartWorkflowOutput,
                                temporalio_client::errors::WorkflowStartError,
                            >,
                        > + Send
                        + 'a,
                >,
            > {
                self.0
                    .lock()
                    .unwrap()
                    .push(input.options.workflow_id.clone());
                next.run(input)
            }
        }
        let started_workflows = StartWorkflowRecorder::default();
        let started_workflows_task = started_workflows.clone();
        let target = temporal_server.target.clone();
        let run = tokio::spawn(async move {
            let connection = Connection::connect(
                ConnectionOptions::new(format!("http://{target}").parse::<temporalio_client::Url>().unwrap())
                    .keep_alive(None)
                    .build(),
            )
            .await
            .expect("connecting to the ephemeral Temporal test server must succeed");
            let temporal = Client::new(
                connection,
                ClientOptions::new("default")
                    .client_interceptors(vec![Arc::new(started_workflows_task)])
                    .build(),
            )
            .expect("building a recording Client from a fresh connection must succeed");
            run_until_with_retry(
                &skilj_base_url,
                &temporal,
                "coalesce-ack-retry",
                &mappings,
                Duration::from_millis(20),
                &policy,
                async {
                    let _ = stopped.await;
                },
            )
            .await;
        });

        tokio::time::timeout(Duration::from_secs(5), run)
            .await
            .expect("transient ack failures must retry on poll_interval without 60s backoff")
            .unwrap();

        assert_eq!(
            mock_state.consumes.lock().unwrap().get(token).copied(),
            Some(1),
            "must not re-consume across transient ack failures"
        );
        let expected_attempt = (token.to_string(), 2, Some("epoch-1".to_string()));
        assert_eq!(
            mock_state.ack_attempts.lock().unwrap().as_slice(),
            &[
                expected_attempt.clone(),
                expected_attempt.clone(),
                expected_attempt.clone(),
                expected_attempt,
            ],
            "all four ack attempts must target the coalesced final sequence with epoch"
        );
        assert_eq!(
            mock_state.acked.lock().unwrap().as_slice(),
            &[(token.to_string(), 2)]
        );
        assert_eq!(
            started_workflows.0.lock().unwrap().as_slice(),
            &[
                "coalesce-ack-retry:order:w-1".to_string(),
                "coalesce-ack-retry:order:w-2".to_string(),
            ],
            "retained unacked Start events must never be re-dispatched across transient ack failures"
        );
        let _ = temporal_server;
    });
}

#[test]
fn ack_coalescing_drops_pending_on_epoch_changed_without_re_acking() {
    runtime().block_on(async {
        let Some(temporal_server) = start_temporal().await else {
            return;
        };
        let mock_state = MockSkiljState::default();
        let skilj_base_url = serve_mock_skilj(mock_state.clone()).await;

        let token = "start-epoch-token";
        enqueue(
            &mock_state,
            token,
            "OrderPlaced",
            [
                order_event(1, "OrderPlaced", "w-1"),
                order_event(2, "OrderPlaced", "w-2"),
            ],
        );
        *mock_state.fail_over_to.lock().unwrap() = Some("epoch-2".to_string());
        mock_state.post_failover_queues.lock().unwrap().insert(
            token.to_string(),
            VecDeque::from([order_event(3, "OrderPlaced", "w-3")]),
        );
        let stopped = arm_stop_on_ack(&mock_state, token, 3);
        let mappings = vec![start_mapping(token)];
        let policy = skilj_retry::RetryPolicy::bounded(
            Duration::from_secs(60),
            1.0,
            Duration::from_secs(60),
            2,
        );
        let target = temporal_server.target.clone();
        let run = tokio::spawn(async move {
            let temporal = connect_temporal(&format!("http://{target}")).await;
            run_until_with_retry(
                &skilj_base_url,
                &temporal,
                "coalesce-epoch",
                &mappings,
                Duration::from_millis(20),
                &policy,
                async {
                    let _ = stopped.await;
                },
            )
            .await;
        });

        tokio::time::timeout(Duration::from_secs(5), run)
            .await
            .expect("must drop stale epoch batch and resume on epoch-2")
            .unwrap();

        assert_eq!(
            mock_state.ack_attempts.lock().unwrap().as_slice(),
            &[
                (token.to_string(), 2, Some("epoch-1".to_string())),
                (token.to_string(), 3, Some("epoch-2".to_string())),
            ],
            "must drop stale batch without re-acking sequence 2 and ack sequence 3 under epoch-2"
        );
        assert_eq!(
            mock_state.acked.lock().unwrap().as_slice(),
            &[(token.to_string(), 3)]
        );
        assert_eq!(
            mock_state.consumes.lock().unwrap().get(token).copied(),
            Some(2)
        );
        let _ = temporal_server;
    });
}

#[test]
fn ack_coalescing_preserves_ack_error_on_poll_once() {
    runtime().block_on(async {
        let Some(temporal_server) = start_temporal().await else {
            return;
        };
        let temporal = connect_temporal(&format!("http://{}", temporal_server.target)).await;
        let mock_state = MockSkiljState::default();
        *mock_state.fail_acks.lock().unwrap() = 1;
        let skilj_base_url = serve_mock_skilj(mock_state.clone()).await;

        let token = "poll-once-ack-err-token";
        enqueue(
            &mock_state,
            token,
            "OrderPlaced",
            [
                order_event(1, "OrderPlaced", "w-1"),
                order_event(2, "OrderPlaced", "w-2"),
            ],
        );
        let http = reqwest::Client::new();
        let err = poll_once(
            &http,
            &skilj_base_url,
            &temporal,
            "coalesce-poll-err",
            &start_mapping(token),
        )
        .await
        .expect_err("poll_once must surface ack HTTP 500");
        assert!(
            matches!(
                err,
                BridgeError::SkiljStatus {
                    status: StatusCode::INTERNAL_SERVER_ERROR,
                    ..
                }
            ),
            "expected SkiljStatus 500, got {err:?}"
        );
        assert_eq!(
            mock_state.ack_attempts.lock().unwrap().as_slice(),
            &[(token.to_string(), 2, Some("epoch-1".to_string()))]
        );
        assert!(mock_state.acked.lock().unwrap().is_empty());
        let _ = temporal_server;
    });
}

#[test]
fn ack_coalescing_overlapping_second_instance_after_lease_expiry_deduplicates_and_resyncs() {
    struct LeaseInner {
        event_type: String,
        expected_token: String,
        a_first_page: Option<Vec<Value>>,
        b_page: Option<Vec<Value>>,
        shared_tail: VecDeque<Value>,
        cursor: i64,
        a_ack_attempts: Vec<AckAttempt>,
        b_ack_attempts: Vec<AckAttempt>,
        a_consumes: usize,
        b_consumes: usize,
        stop_on_a_ack_5: Option<tokio::sync::oneshot::Sender<()>>,
        a_first_consume_started: Option<tokio::sync::oneshot::Sender<()>>,
    }

    #[derive(Clone)]
    struct LeaseMock {
        inner: Arc<Mutex<LeaseInner>>,
        b_acked_4: Arc<tokio::sync::Notify>,
    }

    async fn serve_lease_mock(
        event_type: &str,
        token: &str,
        a_first_page: Vec<Value>,
        b_page: Vec<Value>,
        tail_event: Value,
    ) -> (
        String,
        LeaseMock,
        tokio::sync::oneshot::Receiver<()>,
        tokio::sync::oneshot::Receiver<()>,
    ) {
        let (started_tx, started_rx) = tokio::sync::oneshot::channel();
        let (stop_tx, stop_rx) = tokio::sync::oneshot::channel();
        let mock = LeaseMock {
            inner: Arc::new(Mutex::new(LeaseInner {
                event_type: event_type.to_string(),
                expected_token: token.to_string(),
                a_first_page: Some(a_first_page),
                b_page: Some(b_page),
                shared_tail: VecDeque::from([tail_event]),
                cursor: 0,
                a_ack_attempts: Vec::new(),
                b_ack_attempts: Vec::new(),
                a_consumes: 0,
                b_consumes: 0,
                stop_on_a_ack_5: Some(stop_tx),
                a_first_consume_started: Some(started_tx),
            })),
            b_acked_4: Arc::new(tokio::sync::Notify::new()),
        };

        async fn consume_a(State(mock): State<LeaseMock>, headers: HeaderMap) -> Json<Value> {
            let token = bearer_token(&headers);
            let (event_type, events, hold_for_lease_expiry) = {
                let mut inner = mock.inner.lock().unwrap();
                assert_eq!(token, inner.expected_token);
                inner.a_consumes += 1;
                if let Some(first) = inner.a_first_page.take() {
                    if let Some(tx) = inner.a_first_consume_started.take() {
                        let _ = tx.send(());
                    }
                    (inner.event_type.clone(), first, true)
                } else {
                    let events = inner.shared_tail.drain(..).collect();
                    (inner.event_type.clone(), events, false)
                }
            };
            if hold_for_lease_expiry {
                mock.b_acked_4.notified().await;
            }
            Json(json!({
                "events": events,
                "eventTypeName": event_type,
                "epoch": "epoch-1",
            }))
        }

        async fn consume_b(State(mock): State<LeaseMock>, headers: HeaderMap) -> Json<Value> {
            let token = bearer_token(&headers);
            let (event_type, events) = {
                let mut inner = mock.inner.lock().unwrap();
                assert_eq!(token, inner.expected_token);
                inner.b_consumes += 1;
                let events = inner.b_page.take().unwrap_or_default();
                (inner.event_type.clone(), events)
            };
            Json(json!({
                "events": events,
                "eventTypeName": event_type,
                "epoch": "epoch-1",
            }))
        }

        async fn ack_a(
            State(mock): State<LeaseMock>,
            headers: HeaderMap,
            Json(body): Json<Value>,
        ) -> (StatusCode, Json<Value>) {
            let token = bearer_token(&headers);
            let sequence = body["sequence"].as_i64().unwrap();
            let req_epoch = body["epoch"].as_str().map(str::to_string);
            let notify = {
                let mut inner = mock.inner.lock().unwrap();
                assert_eq!(token, inner.expected_token);
                inner
                    .a_ack_attempts
                    .push((token, sequence, req_epoch.clone()));
                if sequence < inner.cursor {
                    return (
                        StatusCode::CONFLICT,
                        Json(json!({ "code": "acknowledgement_regresses" })),
                    );
                }
                inner.cursor = sequence;
                if sequence == 5 {
                    inner.stop_on_a_ack_5.take()
                } else {
                    None
                }
            };
            if let Some(tx) = notify {
                let _ = tx.send(());
            }
            (StatusCode::OK, Json(json!({})))
        }

        async fn ack_b(
            State(mock): State<LeaseMock>,
            headers: HeaderMap,
            Json(body): Json<Value>,
        ) -> (StatusCode, Json<Value>) {
            let token = bearer_token(&headers);
            let sequence = body["sequence"].as_i64().unwrap();
            let req_epoch = body["epoch"].as_str().map(str::to_string);
            {
                let mut inner = mock.inner.lock().unwrap();
                assert_eq!(token, inner.expected_token);
                inner
                    .b_ack_attempts
                    .push((token, sequence, req_epoch.clone()));
                if sequence < inner.cursor {
                    return (
                        StatusCode::CONFLICT,
                        Json(json!({ "code": "acknowledgement_regresses" })),
                    );
                }
                inner.cursor = sequence;
            }
            (StatusCode::OK, Json(json!({})))
        }

        let app = Router::new()
            .route("/a/v1/events/consume", get(consume_a))
            .route("/a/v1/events/consume/ack", post(ack_a))
            .route("/b/v1/events/consume", get(consume_b))
            .route("/b/v1/events/consume/ack", post(ack_b))
            .with_state(mock.clone());
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move {
            axum::serve(listener, app).await.unwrap();
        });
        (format!("http://{addr}"), mock, started_rx, stop_rx)
    }

    runtime().block_on(async {
        let Some(temporal_server) = start_temporal().await else {
            return;
        };
        let temporal = connect_temporal(&format!("http://{}", temporal_server.target)).await;
        let http = reqwest::Client::new();
        let bc = "coalesce-lease-overlap";
        let policy = skilj_retry::RetryPolicy::bounded(
            Duration::from_secs(60),
            1.0,
            Duration::from_secs(60),
            2,
        );

        // Phase 1: overlapping Start batch after simulated checkout-lease expiry.
        let start_token = "lease-start-token";
        let (start_base, start_mock, start_a_started, start_stopped) = serve_lease_mock(
            "OrderPlaced",
            start_token,
            vec![
                order_event(1, "OrderPlaced", "o-1"),
                order_event(2, "OrderPlaced", "o-2"),
                order_event(3, "OrderPlaced", "o-3"),
            ],
            vec![
                order_event(1, "OrderPlaced", "o-1"),
                order_event(2, "OrderPlaced", "o-2"),
                order_event(3, "OrderPlaced", "o-3"),
                order_event(4, "OrderPlaced", "o-4"),
            ],
            order_event(5, "OrderPlaced", "o-5"),
        )
        .await;
        let start_a_url = format!("{start_base}/a");
        let start_b_url = format!("{start_base}/b");
        let target = temporal_server.target.clone();
        let run_a_start = tokio::spawn(async move {
            let temporal = connect_temporal(&format!("http://{target}")).await;
            let mappings = vec![start_mapping(start_token)];
            run_until_with_retry(
                &start_a_url,
                &temporal,
                bc,
                &mappings,
                Duration::from_millis(20),
                &policy,
                async {
                    let _ = start_stopped.await;
                },
            )
            .await;
        });

        tokio::time::timeout(Duration::from_secs(5), start_a_started)
            .await
            .expect("instance A must consume its first Start batch")
            .unwrap();
        let served_b = poll_once(
            &http,
            &start_b_url,
            &temporal,
            bc,
            &start_mapping(start_token),
        )
        .await
        .expect("instance B must dispatch overlapping Start batch");
        assert_eq!(served_b, 4);

        let mut start_run_ids = Vec::new();
        for order_id in ["o-1", "o-2", "o-3"] {
            let desc = temporal
                .get_workflow_handle::<UntypedWorkflow>(format!("{bc}:order:{order_id}"))
                .describe(Default::default())
                .await
                .expect("workflow started by instance B must exist");
            start_run_ids.push(desc.run_id().to_string());
        }

        // Release instance A so it dispatches overlapping [1..=3], hits 409
        // acknowledgement_regresses on ack(3), drops the stale batch, and
        // resyncs to consume and ack sequence 5.
        start_mock.b_acked_4.notify_one();
        tokio::time::timeout(Duration::from_secs(5), run_a_start)
            .await
            .expect("instance A must drop superseded Start batch and resync to sequence 5")
            .unwrap();

        for (order_id, expected_run_id) in ["o-1", "o-2", "o-3"].iter().zip(start_run_ids.iter()) {
            let desc = temporal
                .get_workflow_handle::<UntypedWorkflow>(format!("{bc}:order:{order_id}"))
                .describe(Default::default())
                .await
                .expect("workflow must remain intact after duplicate Start");
            assert_eq!(desc.run_id(), expected_run_id.as_str());
        }
        assert!(temporal
            .get_workflow_handle::<UntypedWorkflow>(format!("{bc}:order:o-5"))
            .describe(Default::default())
            .await
            .is_ok());
        {
            let inner = start_mock.inner.lock().unwrap();
            assert_eq!(inner.cursor, 5);
            assert_eq!(inner.a_consumes, 2);
            assert_eq!(inner.b_consumes, 1);
            assert_eq!(
                inner.a_ack_attempts.as_slice(),
                &[
                    (start_token.to_string(), 3, Some("epoch-1".to_string())),
                    (start_token.to_string(), 5, Some("epoch-1".to_string())),
                ],
                "instance A must drop superseded Start batch on 409 acknowledgement_regresses without retrying ack(3)"
            );
            assert_eq!(
                inner.b_ack_attempts.as_slice(),
                &[(start_token.to_string(), 4, Some("epoch-1".to_string()))]
            );
        }

        // Phase 2: overlapping Signal batch against the same real workflows.
        // Note: `temporal-test-server-sdk-rust-0.1.0` drops `request_id` and
        // `identity` when recording `WorkflowExecutionSignaledEventAttributes`
        // and does not deduplicate signals server-side (unlike a full Temporal
        // server, `request_response.proto:927-928`), so this phase records the
        // outgoing `WorkflowSignalOptions::request_id` from both clients via a
        // `ClientInterceptor` to prove identical `request_id`s are transmitted
        // for overlapping deliveries while also proving `409
        // acknowledgement_regresses` drops the stale batch and resyncs.
        type RecordedSignal = (String, String, Option<String>);
        #[derive(Clone, Default)]
        struct SignalRequestIdRecorder(Arc<Mutex<Vec<RecordedSignal>>>);
        impl temporalio_client::ClientInterceptor for SignalRequestIdRecorder {
            fn signal_workflow<'a>(
                &'a self,
                input: temporalio_client::SignalWorkflowInput,
                next: temporalio_client::Next<
                    'a,
                    temporalio_client::SignalWorkflowInput,
                    std::pin::Pin<
                        Box<
                            dyn std::future::Future<
                                    Output = Result<
                                        (),
                                        temporalio_client::errors::WorkflowInteractionError,
                                    >,
                                > + Send
                                + 'a,
                        >,
                    >,
                >,
            ) -> std::pin::Pin<
                Box<
                    dyn std::future::Future<
                            Output = Result<
                                (),
                                temporalio_client::errors::WorkflowInteractionError,
                            >,
                        > + Send
                        + 'a,
                >,
            > {
                self.0.lock().unwrap().push((
                    input.workflow_id.clone(),
                    input.signal_name.clone(),
                    input.options.request_id.clone(),
                ));
                next.run(input)
            }
        }
        async fn connect_recording(target: &str, recorder: SignalRequestIdRecorder) -> Client {
            let connection = Connection::connect(
                ConnectionOptions::new(target.parse::<temporalio_client::Url>().unwrap())
                    .keep_alive(None)
                    .build(),
            )
            .await
            .expect("connecting to the ephemeral Temporal test server must succeed");
            Client::new(
                connection,
                ClientOptions::new("default")
                    .client_interceptors(vec![Arc::new(recorder)])
                    .build(),
            )
            .expect("building a recording Client from a fresh connection must succeed")
        }

        let signal_token = "lease-signal-token";
        let (signal_base, signal_mock, signal_a_started, signal_stopped) = serve_lease_mock(
            "PaymentConfirmed",
            signal_token,
            vec![
                order_event(1, "PaymentConfirmed", "o-1"),
                order_event(2, "PaymentConfirmed", "o-2"),
                order_event(3, "PaymentConfirmed", "o-3"),
            ],
            vec![
                order_event(1, "PaymentConfirmed", "o-1"),
                order_event(2, "PaymentConfirmed", "o-2"),
                order_event(3, "PaymentConfirmed", "o-3"),
                order_event(4, "PaymentConfirmed", "o-4"),
            ],
            order_event(5, "PaymentConfirmed", "o-5"),
        )
        .await;
        let signal_a_url = format!("{signal_base}/a");
        let signal_b_url = format!("{signal_base}/b");
        let recorder_a = SignalRequestIdRecorder::default();
        let recorder_b = SignalRequestIdRecorder::default();
        let recorder_a_task = recorder_a.clone();
        let target = temporal_server.target.clone();
        let run_a_signal = tokio::spawn(async move {
            let temporal_a = connect_recording(&format!("http://{target}"), recorder_a_task).await;
            let mappings = vec![signal_mapping(signal_token)];
            run_until_with_retry(
                &signal_a_url,
                &temporal_a,
                bc,
                &mappings,
                Duration::from_millis(20),
                &policy,
                async {
                    let _ = signal_stopped.await;
                },
            )
            .await;
        });

        tokio::time::timeout(Duration::from_secs(5), signal_a_started)
            .await
            .expect("instance A must consume its first Signal batch")
            .unwrap();
        let temporal_b = connect_recording(
            &format!("http://{}", temporal_server.target),
            recorder_b.clone(),
        )
        .await;
        let served_b = poll_once(
            &http,
            &signal_b_url,
            &temporal_b,
            bc,
            &signal_mapping(signal_token),
        )
        .await
        .expect("instance B must dispatch overlapping Signal batch");
        assert_eq!(served_b, 4);

        let o5_history_before = temporal
            .get_workflow_handle::<UntypedWorkflow>(format!("{bc}:order:o-5"))
            .describe(Default::default())
            .await
            .expect("o-5 workflow must exist")
            .history_length();

        signal_mock.b_acked_4.notify_one();
        tokio::time::timeout(Duration::from_secs(5), run_a_signal)
            .await
            .expect("instance A must drop superseded Signal batch and resync to sequence 5")
            .unwrap();

        let expected_b_signals: Vec<RecordedSignal> = (1..=4)
            .map(|seq| {
                (
                    format!("{bc}:order:o-{seq}"),
                    "paymentConfirmed".to_string(),
                    Some(format!("{bc}:PaymentConfirmed:{seq}")),
                )
            })
            .collect();
        let expected_a_signals: Vec<RecordedSignal> = [1, 2, 3, 5]
            .into_iter()
            .map(|seq| {
                (
                    format!("{bc}:order:o-{seq}"),
                    "paymentConfirmed".to_string(),
                    Some(format!("{bc}:PaymentConfirmed:{seq}")),
                )
            })
            .collect();
        assert_eq!(recorder_b.0.lock().unwrap().as_slice(), expected_b_signals);
        assert_eq!(
            recorder_a.0.lock().unwrap().as_slice(),
            expected_a_signals,
            "instance A must transmit identical Signal request_ids for overlapping sequences 1..=3 and unique request_id for resynced sequence 5"
        );
        let o5_history_after = temporal
            .get_workflow_handle::<UntypedWorkflow>(format!("{bc}:order:o-5"))
            .describe(Default::default())
            .await
            .expect("o-5 workflow must exist after signal 5")
            .history_length();
        assert!(
            o5_history_after > o5_history_before,
            "resynced signal 5 must be delivered to o-5 ({o5_history_before} -> {o5_history_after})"
        );
        {
            let inner = signal_mock.inner.lock().unwrap();
            assert_eq!(inner.cursor, 5);
            assert_eq!(inner.a_consumes, 2);
            assert_eq!(inner.b_consumes, 1);
            assert_eq!(
                inner.a_ack_attempts.as_slice(),
                &[
                    (signal_token.to_string(), 3, Some("epoch-1".to_string())),
                    (signal_token.to_string(), 5, Some("epoch-1".to_string())),
                ],
                "instance A must drop superseded Signal batch on 409 acknowledgement_regresses without retrying ack(3)"
            );
            assert_eq!(
                inner.b_ack_attempts.as_slice(),
                &[(signal_token.to_string(), 4, Some("epoch-1".to_string()))]
            );
        }
        let _ = temporal_server;
    });
}

#[test]
fn ack_coalescing_retries_mid_page_transient_ack_without_redispatching_handled_events() {
    type RecordedSignal = (String, Option<String>);
    #[derive(Clone, Default)]
    struct SignalDispatchRecorder(Arc<Mutex<Vec<RecordedSignal>>>);
    impl temporalio_client::ClientInterceptor for SignalDispatchRecorder {
        fn signal_workflow<'a>(
            &'a self,
            input: temporalio_client::SignalWorkflowInput,
            next: temporalio_client::Next<
                'a,
                temporalio_client::SignalWorkflowInput,
                std::pin::Pin<
                    Box<
                        dyn std::future::Future<
                                Output = Result<
                                    (),
                                    temporalio_client::errors::WorkflowInteractionError,
                                >,
                            > + Send
                            + 'a,
                    >,
                >,
            >,
        ) -> std::pin::Pin<
            Box<
                dyn std::future::Future<
                        Output = Result<(), temporalio_client::errors::WorkflowInteractionError>,
                    > + Send
                    + 'a,
            >,
        > {
            self.0
                .lock()
                .unwrap()
                .push((input.workflow_id.clone(), input.options.request_id.clone()));
            next.run(input)
        }
    }

    runtime().block_on(async {
        let Some(temporal_server) = start_temporal().await else {
            return;
        };
        let temporal = connect_temporal(&format!("http://{}", temporal_server.target)).await;
        let mock_state = MockSkiljState::default();
        *mock_state.fail_acks.lock().unwrap() = 2;
        let skilj_base_url = serve_mock_skilj(mock_state.clone()).await;
        let bc = "coalesce-mid-ack-retry";
        start_workflow(&temporal, bc, "w-1").await;
        start_workflow(&temporal, bc, "w-4").await;

        let token = "mid-ack-retry-token";
        enqueue(
            &mock_state,
            token,
            "PaymentConfirmed",
            [
                order_event(1, "PaymentConfirmed", "w-1"),
                untagged_event(2, "PaymentConfirmed"),
                order_event(3, "PaymentConfirmed", "missing-3"),
                order_event(4, "PaymentConfirmed", "w-4"),
            ],
        );

        let mappings = vec![signal_mapping(token)];
        let policy = skilj_retry::RetryPolicy::bounded(
            Duration::from_secs(60),
            1.0,
            Duration::from_secs(60),
            3,
        );
        let recorder = SignalDispatchRecorder::default();
        let recorder_task = recorder.clone();
        let target = temporal_server.target.clone();
        let (stop, stopped) = tokio::sync::oneshot::channel::<()>();
        let run = tokio::spawn(async move {
            let connection = Connection::connect(
                ConnectionOptions::new(
                    format!("http://{target}")
                        .parse::<temporalio_client::Url>()
                        .unwrap(),
                )
                .keep_alive(None)
                .build(),
            )
            .await
            .expect("connecting to the ephemeral Temporal test server must succeed");
            let temporal = Client::new(
                connection,
                ClientOptions::new("default")
                    .client_interceptors(vec![Arc::new(recorder_task)])
                    .build(),
            )
            .expect("building a recording Client from a fresh connection must succeed");
            run_until_with_retry(
                &skilj_base_url,
                &temporal,
                bc,
                &mappings,
                Duration::from_millis(20),
                &policy,
                async {
                    let _ = stopped.await;
                },
            )
            .await;
        });

        let mut saw_ack_2 = false;
        for _ in 0..250 {
            if mock_state
                .acked
                .lock()
                .unwrap()
                .contains(&(token.to_string(), 2))
            {
                saw_ack_2 = true;
                break;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        assert!(
            saw_ack_2,
            "mid-page run must flush sequence 2 once transient ack failures clear: {:?}",
            mock_state.ack_attempts.lock().unwrap()
        );

        // Hold longer than 7 poll intervals so sequence 3 stays in 60s backoff
        // after ack(2) succeeds without re-consuming or re-acking sequence 2.
        tokio::time::sleep(Duration::from_millis(150)).await;
        let _ = stop.send(());
        tokio::time::timeout(Duration::from_secs(5), run)
            .await
            .expect("run_until_with_retry must stop cleanly")
            .unwrap();

        assert_eq!(
            mock_state.consumes.lock().unwrap().get(token).copied(),
            Some(1),
            "must not re-consume across mid-page transient ack failures"
        );
        let expected_ack = (token.to_string(), 2, Some("epoch-1".to_string()));
        assert_eq!(
            mock_state.ack_attempts.lock().unwrap().as_slice(),
            &[expected_ack.clone(), expected_ack.clone(), expected_ack],
            "must retry ack(2) twice and never send ack(2) again after it succeeds"
        );
        assert_eq!(
            mock_state.acked.lock().unwrap().as_slice(),
            &[(token.to_string(), 2)]
        );
        assert_eq!(
            recorder.0.lock().unwrap().as_slice(),
            &[
                (
                    format!("{bc}:order:w-1"),
                    Some(format!("{bc}:PaymentConfirmed:1")),
                ),
                (
                    format!("{bc}:order:missing-3"),
                    Some(format!("{bc}:PaymentConfirmed:3")),
                ),
                (
                    format!("{bc}:order:missing-3"),
                    Some(format!("{bc}:PaymentConfirmed:3")),
                ),
            ],
            "handled event 1 must never be re-dispatched across transient ack failures"
        );
        let _ = temporal_server;
    });
}
