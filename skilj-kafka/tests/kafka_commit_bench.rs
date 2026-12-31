//! Throughput and `__consumer_offsets` write-count benchmarks for
//! `skilj_kafka::run_inbound_until_with` against a real ephemeral KRaft Kafka
//! broker and an in-process mock skilj HTTP server (issue #276, part 3).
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
use axum::http::StatusCode;
use axum::routing::post;
use axum::{Json, Router};
use futures_util::future::try_join_all;
use rdkafka::admin::{AdminClient, AdminOptions, NewTopic, TopicReplication};
use rdkafka::consumer::{BaseConsumer, Consumer, StreamConsumer};
use rdkafka::error::KafkaError;
use rdkafka::producer::{FutureProducer, FutureRecord};
use rdkafka::{ClientConfig, Message, Offset, TopicPartitionList};
use serde_json::{json, Value};
use skilj_kafka::{
    http_client, run_inbound_until_with, InboundAction, InboundBatching, InboundMapping,
};
use skilj_test_support::bench;
use std::borrow::Cow;
use std::collections::HashMap;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};
use testcontainers_modules::kafka::apache;
use testcontainers_modules::testcontainers::core::{ContainerPort, ExecCommand, WaitFor};
use testcontainers_modules::testcontainers::runners::AsyncRunner;
use testcontainers_modules::testcontainers::Image;

const BENCH_VERSION: u32 = 1;
const PARTITIONS: i32 = 4;
const MSGS_PER_PARTITION: usize = 256;
const TOTAL_MSGS: usize = PARTITIONS as usize * MSGS_PER_PARTITION;
const BENCH_HTTP_LATENCY: Duration = Duration::from_millis(2);
const COMMIT_POLL_INTERVAL: Duration = Duration::from_millis(5);

fn runtime() -> &'static tokio::runtime::Runtime {
    static RUNTIME: std::sync::OnceLock<tokio::runtime::Runtime> = std::sync::OnceLock::new();
    RUNTIME.get_or_init(|| {
        tokio::runtime::Runtime::new().expect("failed to build a tokio runtime for benchmarks")
    })
}

struct TestKafka {
    bootstrap_servers: String,
    _container: testcontainers_modules::testcontainers::ContainerAsync<ReachableKafka>,
}

static TEST_KAFKA: tokio::sync::OnceCell<Option<TestKafka>> = tokio::sync::OnceCell::const_new();

async fn test_kafka() -> Option<&'static str> {
    TEST_KAFKA
        .get_or_init(provision_kafka)
        .await
        .as_ref()
        .map(|k| k.bootstrap_servers.as_str())
}

const KAFKA_START_SCRIPT: &str = "/tmp/skilj_kafka_bench_start.sh";

#[derive(Debug, Clone, Default)]
struct ReachableKafka(apache::Kafka);

impl Image for ReachableKafka {
    fn name(&self) -> &str {
        self.0.name()
    }

    fn tag(&self) -> &str {
        self.0.tag()
    }

    fn ready_conditions(&self) -> Vec<WaitFor> {
        Vec::new()
    }

    fn entrypoint(&self) -> Option<&str> {
        Some("bash")
    }

    fn env_vars(
        &self,
    ) -> impl IntoIterator<Item = (impl Into<Cow<'_, str>>, impl Into<Cow<'_, str>>)> {
        self.0.env_vars()
    }

    fn cmd(&self) -> impl IntoIterator<Item = impl Into<Cow<'_, str>>> {
        [
            "-c".to_string(),
            format!(
                "while [ ! -f {KAFKA_START_SCRIPT} ]; do sleep 0.1; done; bash {KAFKA_START_SCRIPT}"
            ),
        ]
    }

    fn expose_ports(&self) -> &[ContainerPort] {
        self.0.expose_ports()
    }
}

async fn provision_kafka() -> Option<TestKafka> {
    let node = match ReachableKafka::default().start().await {
        Ok(node) => {
            skilj_test_support::remove_container_on_exit(node.id());
            node
        }
        Err(e) => {
            eprintln!(
                "skipping: starting the ephemeral Kafka container failed \
                 (no reachable Docker daemon, most likely): {e}"
            );
            return None;
        }
    };
    let host = match node.get_host().await {
        Ok(host) => host,
        Err(e) => {
            eprintln!("skipping: getting the Kafka container host failed: {e}");
            return None;
        }
    };
    let port = match node.get_host_port_ipv4(apache::KAFKA_PORT).await {
        Ok(port) => port,
        Err(e) => {
            eprintln!("skipping: getting the Kafka container mapped port failed: {e}");
            return None;
        }
    };
    let bootstrap_servers = format!("{host}:{port}");
    let start_script = format!(
        "printf '%s\\n' 'export KAFKA_ADVERTISED_LISTENERS=PLAINTEXT://{bootstrap_servers},BROKER://localhost:9093' \
         'exec /etc/kafka/docker/run' > {KAFKA_START_SCRIPT}"
    );
    let started = node
        .exec(
            ExecCommand::new(["sh".to_string(), "-c".to_string(), start_script])
                .with_container_ready_conditions(vec![WaitFor::message_on_stdout(
                    "Kafka Server started",
                )]),
        )
        .await;
    if let Err(e) = started {
        eprintln!("skipping: starting Kafka in its container failed: {e}");
        return None;
    }
    Some(TestKafka {
        bootstrap_servers,
        _container: node,
    })
}

fn unique_id(prefix: &str) -> String {
    static SEQ: AtomicU64 = AtomicU64::new(0);
    let seq = SEQ.fetch_add(1, Ordering::Relaxed);
    format!(
        "{prefix}-{}-{seq}",
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    )
}

async fn create_topic_with_partitions(bootstrap_servers: &str, topic: &str, partitions: i32) {
    let admin: AdminClient<_> = ClientConfig::new()
        .set("bootstrap.servers", bootstrap_servers)
        .create()
        .unwrap();
    let new_topic = NewTopic::new(topic, partitions, TopicReplication::Fixed(1));
    let opts = AdminOptions::new().operation_timeout(Some(Duration::from_secs(30)));
    let mut backoff = Duration::from_millis(500);
    for attempt in 1..=6 {
        let outcome = match admin.create_topics([&new_topic], &opts).await {
            Ok(results) => match results.into_iter().next() {
                Some(Ok(_)) => return,
                Some(Err((_, rdkafka::types::RDKafkaErrorCode::TopicAlreadyExists))) => return,
                Some(Err((_, code))) => format!("{code:?}"),
                None => "no result for the topic".to_string(),
            },
            Err(e) => e.to_string(),
        };
        assert!(
            attempt < 6,
            "creating topic {topic} failed after {attempt} attempts: {outcome}"
        );
        eprintln!("creating topic {topic} failed (attempt {attempt}), retrying: {outcome}");
        tokio::time::sleep(backoff).await;
        backoff = (backoff * 2).min(Duration::from_secs(8));
    }
}

#[derive(Clone)]
struct BenchState {
    batch_calls: Arc<Mutex<usize>>,
    delivered_by_partition: Arc<Mutex<HashMap<i32, Vec<String>>>>,
    delivered_total: Arc<Mutex<usize>>,
    all_delivered: Arc<tokio::sync::Notify>,
}

impl Default for BenchState {
    fn default() -> Self {
        Self {
            batch_calls: Arc::new(Mutex::new(0)),
            delivered_by_partition: Arc::new(Mutex::new(HashMap::new())),
            delivered_total: Arc::new(Mutex::new(0)),
            all_delivered: Arc::new(tokio::sync::Notify::new()),
        }
    }
}

fn record_delivery(state: &BenchState, body: &Value) -> Value {
    let partition = body["payload"]["partition"]
        .as_i64()
        .expect("payload.partition must be an integer") as i32;
    let order_id = body["payload"]["orderId"]
        .as_str()
        .expect("payload.orderId must be a string")
        .to_string();
    state
        .delivered_by_partition
        .lock()
        .unwrap()
        .entry(partition)
        .or_default()
        .push(order_id);
    let mut total = state.delivered_total.lock().unwrap();
    *total += 1;
    let sequence = *total as i64;
    if *total >= TOTAL_MSGS {
        state.all_delivered.notify_waiters();
    }
    json!({ "sequence": sequence, "redelivered": false })
}

async fn post_events_external(
    State(state): State<BenchState>,
    Json(body): Json<Value>,
) -> (StatusCode, Json<Value>) {
    bench::slowdown().await;
    tokio::time::sleep(BENCH_HTTP_LATENCY).await;
    let outcome = record_delivery(&state, &body);
    (StatusCode::CREATED, Json(outcome))
}

async fn post_events_external_batch(
    State(state): State<BenchState>,
    Json(body): Json<Value>,
) -> Json<Value> {
    assert_eq!(body["stopAtFirstFailure"], true);
    *state.batch_calls.lock().unwrap() += 1;
    let events = body["events"].as_array().cloned().unwrap_or_default();
    for _ in 0..events.len() {
        bench::slowdown().await;
    }
    tokio::time::sleep(BENCH_HTTP_LATENCY).await;
    let outcomes: Vec<Value> = events
        .iter()
        .map(|item| record_delivery(&state, item))
        .collect();
    Json(json!({ "outcomes": outcomes }))
}

async fn serve_bench_skilj(state: BenchState) -> String {
    let app = Router::new()
        .route("/v1/events/external", post(post_events_external))
        .route(
            "/v1/events/external/batch",
            post(post_events_external_batch),
        )
        .with_state(state);
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move {
        axum::serve(listener, app).await.unwrap();
    });
    format!("http://{addr}")
}

fn decode_offset_commit_key(key: &[u8]) -> Option<(&str, &str, i32)> {
    if key.len() < 2 {
        return None;
    }
    let version = i16::from_be_bytes([key[0], key[1]]);
    if version != 0 && version != 1 {
        return None;
    }
    let mut pos = 2;
    let read_string = |pos: &mut usize| -> Option<&str> {
        let len_bytes = key.get(*pos..pos.checked_add(2)?)?;
        let len = i16::from_be_bytes([len_bytes[0], len_bytes[1]]);
        if len < 0 {
            return None;
        }
        *pos += 2;
        let end = pos.checked_add(len as usize)?;
        let value = std::str::from_utf8(key.get(*pos..end)?).ok()?;
        *pos = end;
        Some(value)
    };
    let group = read_string(&mut pos)?;
    let topic = read_string(&mut pos)?;
    let partition_bytes = key.get(pos..pos.checked_add(4)?)?;
    let partition = i32::from_be_bytes([
        partition_bytes[0],
        partition_bytes[1],
        partition_bytes[2],
        partition_bytes[3],
    ]);
    pos += 4;
    if pos != key.len() {
        return None;
    }
    Some((group, topic, partition))
}

async fn snapshot_consumer_offsets_watermarks(bootstrap_servers: &str) -> HashMap<i32, i64> {
    let bootstrap = bootstrap_servers.to_string();
    tokio::task::spawn_blocking(move || {
        let consumer: BaseConsumer = ClientConfig::new()
            .set("bootstrap.servers", &bootstrap)
            .set("group.id", unique_id("bench-offset-watermark"))
            .set("enable.auto.commit", "false")
            .set("allow.auto.create.topics", "false")
            .create()
            .expect("creating __consumer_offsets metadata inspector failed");
        let timeout = Duration::from_secs(10);
        let metadata = match consumer.fetch_metadata(Some("__consumer_offsets"), timeout) {
            Ok(m) => m,
            Err(_) => return HashMap::new(),
        };
        let Some(topic) = metadata
            .topics()
            .iter()
            .find(|t| t.name() == "__consumer_offsets")
        else {
            return HashMap::new();
        };
        if topic.error().is_some() || topic.partitions().is_empty() {
            return HashMap::new();
        }
        let mut watermarks = HashMap::new();
        for partition in topic.partitions() {
            let id = partition.id();
            if let Ok((_, high)) = consumer.fetch_watermarks("__consumer_offsets", id, timeout) {
                watermarks.insert(id, high);
            }
        }
        watermarks
    })
    .await
    .expect("snapshotting __consumer_offsets watermarks panicked")
}

async fn read_consumer_offsets_commit_count(
    bootstrap_servers: &str,
    group_id: &str,
    topic: &str,
    before: &HashMap<i32, i64>,
) -> usize {
    let bootstrap = bootstrap_servers.to_string();
    let before = before.clone();
    let ranges: Vec<(i32, i64, i64)> = tokio::task::spawn_blocking(move || {
        let inspector: BaseConsumer = ClientConfig::new()
            .set("bootstrap.servers", &bootstrap)
            .set("group.id", unique_id("bench-offset-range"))
            .set("enable.auto.commit", "false")
            .set("allow.auto.create.topics", "false")
            .create()
            .expect("creating __consumer_offsets range inspector failed");
        let timeout = Duration::from_secs(10);
        let metadata = match inspector.fetch_metadata(Some("__consumer_offsets"), timeout) {
            Ok(m) => m,
            Err(_) => return Vec::new(),
        };
        let Some(meta_topic) = metadata
            .topics()
            .iter()
            .find(|t| t.name() == "__consumer_offsets")
        else {
            return Vec::new();
        };
        if meta_topic.error().is_some() {
            return Vec::new();
        }
        let mut ranges = Vec::new();
        for partition in meta_topic.partitions() {
            let id = partition.id();
            let before_high = before.get(&id).copied().unwrap_or(0);
            if let Ok((low, high)) = inspector.fetch_watermarks("__consumer_offsets", id, timeout) {
                if high > before_high {
                    ranges.push((id, before_high.max(low), high));
                }
            }
        }
        ranges
    })
    .await
    .expect("inspecting __consumer_offsets ranges panicked");

    if ranges.is_empty() {
        return 0;
    }

    let reader: StreamConsumer = ClientConfig::new()
        .set("bootstrap.servers", bootstrap_servers)
        .set("group.id", unique_id("bench-offset-reader"))
        .set("enable.auto.commit", "false")
        .set("enable.partition.eof", "true")
        .set("allow.auto.create.topics", "false")
        .create()
        .expect("creating __consumer_offsets record reader failed");
    let mut tpl = TopicPartitionList::new();
    let mut remaining = HashMap::new();
    for (partition, start, high) in ranges {
        tpl.add_partition_offset("__consumer_offsets", partition, Offset::Offset(start))
            .unwrap();
        remaining.insert(partition, high);
    }
    reader.assign(&tpl).unwrap();

    let mut count = 0usize;
    let deadline = tokio::time::Instant::now() + Duration::from_secs(20);
    while !remaining.is_empty() {
        let left = deadline.saturating_duration_since(tokio::time::Instant::now());
        assert!(
            left > Duration::ZERO,
            "timed out scanning __consumer_offsets partitions: {remaining:?}"
        );
        match tokio::time::timeout(left, reader.recv()).await {
            Ok(Ok(msg)) => {
                let partition = msg.partition();
                let Some(&target_high) = remaining.get(&partition) else {
                    continue;
                };
                if msg.offset() < target_high
                    && msg.payload().is_some()
                    && msg.key().and_then(decode_offset_commit_key).is_some_and(
                        |(record_group, record_topic, _)| {
                            record_group == group_id && record_topic == topic
                        },
                    )
                {
                    count += 1;
                }
                if msg.offset() + 1 >= target_high {
                    remaining.remove(&partition);
                }
            }
            Ok(Err(KafkaError::PartitionEOF(partition))) => {
                remaining.remove(&partition);
            }
            Ok(Err(e)) => {
                eprintln!("transient __consumer_offsets read error, retrying: {e}");
            }
            Err(_) => {
                panic!("timed out scanning __consumer_offsets partitions: {remaining:?}");
            }
        }
    }
    count
}

async fn wait_for_assignment(consumer: &StreamConsumer, expected_count: usize, timeout: Duration) {
    let deadline = tokio::time::Instant::now() + timeout;
    loop {
        if let Ok(assignment) = consumer.assignment() {
            if assignment.count() == expected_count {
                return;
            }
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "timed out waiting for consumer assignment of {expected_count} partitions"
        );
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
}

async fn wait_for_all_delivered(state: &BenchState, timeout: Duration) {
    tokio::time::timeout(timeout, async {
        loop {
            let notified = state.all_delivered.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();
            if *state.delivered_total.lock().unwrap() >= TOTAL_MSGS {
                return;
            }
            notified.await;
        }
    })
    .await
    .expect("timed out waiting for all benchmark messages to be delivered");
}

async fn wait_for_all_partitions_committed(
    consumer: Arc<StreamConsumer>,
    topic: &str,
    expected_offset: i64,
    timeout: Duration,
) {
    let deadline = tokio::time::Instant::now() + timeout;
    let mut last_seen = HashMap::new();
    loop {
        let mut tpl = TopicPartitionList::new();
        for partition in 0..PARTITIONS {
            tpl.add_partition(topic, partition);
        }
        let consumer_ref = consumer.clone();
        let fetched = tokio::task::spawn_blocking(move || {
            consumer_ref.committed_offsets(tpl, Duration::from_secs(2))
        })
        .await
        .expect("committed_offsets task panicked");
        if let Ok(list) = fetched {
            last_seen.clear();
            for elem in list.elements() {
                last_seen.insert(elem.partition(), elem.offset());
            }
            let done = (0..PARTITIONS).all(|partition| {
                matches!(last_seen.get(&partition), Some(Offset::Offset(current)) if *current >= expected_offset)
            });
            if done {
                for partition in 0..PARTITIONS {
                    assert_eq!(
                        last_seen.get(&partition),
                        Some(&Offset::Offset(expected_offset)),
                        "unexpected committed offset on {topic}:{partition}"
                    );
                }
                return;
            }
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "timed out waiting for committed offset {expected_offset} on all {PARTITIONS} partitions; last seen {last_seen:?}"
        );
        tokio::time::sleep(COMMIT_POLL_INTERVAL).await;
    }
}

struct RoundResult {
    msgs_per_s: f64,
    elapsed: Duration,
    batch_calls: usize,
    commit_writes: usize,
}

async fn run_bench_round(bootstrap_servers: &str, batching: InboundBatching) -> RoundResult {
    let topic = unique_id("bench-inbound");
    let group_id = unique_id("bench-inbound-group");
    create_topic_with_partitions(bootstrap_servers, &topic, PARTITIONS).await;

    let consumer: Arc<StreamConsumer> = Arc::new(
        ClientConfig::new()
            .set("group.id", &group_id)
            .set("bootstrap.servers", bootstrap_servers)
            .set("session.timeout.ms", "6000")
            .set("enable.auto.commit", "false")
            .set("auto.offset.reset", "earliest")
            .create()
            .unwrap(),
    );
    consumer.subscribe(&[topic.as_str()]).unwrap();
    // Drive the consumer group rebalance before producing so `recv()` advances
    // partition assignment while the topic is empty (rdkafka's `recv()` is
    // cancellation-safe and does not leave the group when dropped).
    let drive_rebalance = async {
        loop {
            match consumer.recv().await {
                Ok(msg) => panic!(
                    "expected empty topic while waiting for assignment, got {}:{}",
                    msg.partition(),
                    msg.offset()
                ),
                Err(e) => {
                    eprintln!("transient error while waiting for benchmark assignment: {e}");
                    tokio::time::sleep(Duration::from_millis(25)).await;
                }
            }
        }
    };
    tokio::select! {
        () = drive_rebalance => unreachable!(),
        () = wait_for_assignment(&consumer, PARTITIONS as usize, Duration::from_secs(20)) => {}
    }

    let producer: FutureProducer = ClientConfig::new()
        .set("bootstrap.servers", bootstrap_servers)
        .set("message.timeout.ms", "10000")
        .set("linger.ms", "0")
        .create()
        .unwrap();

    // Produce partitions concurrently while keeping each partition's own offsets ordered.
    let produce_tasks = (0..PARTITIONS).map(|partition| {
        let producer = producer.clone();
        let topic = topic.clone();
        async move {
            for seq in 0..MSGS_PER_PARTITION {
                let payload = json!({
                    "partition": partition,
                    "orderId": format!("p{partition}-o{seq}"),
                })
                .to_string();
                let key = format!("p{partition}");
                producer
                    .send(
                        FutureRecord::to(&topic)
                            .payload(&payload)
                            .key(&key)
                            .partition(partition),
                        Duration::from_secs(10),
                    )
                    .await
                    .map_err(|(e, _)| e)?;
            }
            Ok::<(), KafkaError>(())
        }
    });
    try_join_all(produce_tasks)
        .await
        .expect("pre-producing benchmark messages must succeed");

    let before = snapshot_consumer_offsets_watermarks(bootstrap_servers).await;

    let state = BenchState::default();
    let skilj_base_url = serve_bench_skilj(state.clone()).await;

    let mut mappings = HashMap::new();
    mappings.insert(
        topic.clone(),
        InboundMapping {
            blobs: None,
            credential: "bench-token".to_string(),
            action: InboundAction::Record {
                event_type: "OrderPlaced".to_string(),
            },
        },
    );
    let http = http_client();
    let retry_policy = skilj_retry::RetryPolicy::bounded(
        Duration::from_millis(20),
        1.0,
        Duration::from_millis(20),
        10,
    );
    let (stop_tx, stop_rx) = tokio::sync::oneshot::channel::<()>();

    let started = Instant::now();
    let task = tokio::spawn({
        let consumer = consumer.clone();
        async move {
            run_inbound_until_with(
                &consumer,
                &http,
                &skilj_base_url,
                &mappings,
                &retry_policy,
                batching,
                async {
                    let _ = stop_rx.await;
                },
            )
            .await;
        }
    });

    wait_for_all_delivered(&state, Duration::from_secs(60)).await;
    wait_for_all_partitions_committed(
        consumer.clone(),
        &topic,
        MSGS_PER_PARTITION as i64,
        Duration::from_secs(30),
    )
    .await;
    let elapsed = started.elapsed();

    stop_tx.send(()).unwrap();
    tokio::time::timeout(Duration::from_secs(5), task)
        .await
        .expect("run_inbound_until_with must stop promptly")
        .unwrap();

    let total_delivered = *state.delivered_total.lock().unwrap();
    assert_eq!(total_delivered, TOTAL_MSGS);
    {
        let delivered_by_partition = state.delivered_by_partition.lock().unwrap();
        for partition in 0..PARTITIONS {
            let expected: Vec<String> = (0..MSGS_PER_PARTITION)
                .map(|seq| format!("p{partition}-o{seq}"))
                .collect();
            assert_eq!(
                delivered_by_partition.get(&partition),
                Some(&expected),
                "partition {partition} messages must arrive exactly once in offset order"
            );
        }
    }

    let batch_calls = *state.batch_calls.lock().unwrap();
    let commit_writes =
        read_consumer_offsets_commit_count(bootstrap_servers, &group_id, &topic, &before).await;

    RoundResult {
        msgs_per_s: TOTAL_MSGS as f64 / elapsed.as_secs_f64(),
        elapsed,
        batch_calls,
        commit_writes,
    }
}

#[test]
#[ignore = "throughput and commit-write benchmark; run with --release --ignored --nocapture"]
fn kafka_commit_bench() {
    let recorder = bench::Recorder::from_env("kafka_commit_bench", BENCH_VERSION);
    runtime().block_on(async {
        let Some(bootstrap_servers) = test_kafka().await else {
            recorder.skip("no reachable Docker Kafka broker");
            return;
        };
        let rounds = bench::rounds(2);
        let batching = InboundBatching {
            max_items: 64,
            linger: Duration::from_millis(50),
        };

        // Warm up once per mode before timed rounds.
        let warmup_batched = run_bench_round(bootstrap_servers, batching).await;
        assert!(warmup_batched.batch_calls > 0, "expected batched HTTP calls");
        assert!(
            warmup_batched.commit_writes > 0,
            "expected __consumer_offsets writes"
        );
        let warmup_single = run_bench_round(bootstrap_servers, InboundBatching::off()).await;
        assert_eq!(
            warmup_single.batch_calls, 0,
            "InboundBatching::off must not call batch route"
        );
        assert!(
            warmup_single.commit_writes > 0,
            "expected __consumer_offsets writes"
        );

        for round in 1..=rounds {
            let batched = run_bench_round(bootstrap_servers, batching).await;
            assert!(batched.batch_calls > 0, "expected batched HTTP calls");
            assert!(
                batched.commit_writes > 0,
                "expected __consumer_offsets writes"
            );
            println!(
                "INFO kafka_commit_bench round={round}/{rounds} scenario=batched-4p \
                 elapsed_ms={:.2} msgs_per_s={:.2} batch_calls={} commit_writes={}",
                batched.elapsed.as_secs_f64() * 1000.0,
                batched.msgs_per_s,
                batched.batch_calls,
                batched.commit_writes
            );
            recorder.scenario(bench::Scenario {
                name: "batched-4p".to_string(),
                round,
                unit: "message",
                operations: TOTAL_MSGS,
                expected_operations: TOTAL_MSGS,
                elapsed: batched.elapsed,
                samples: &[batched.elapsed],
                settings: serde_json::json!({
                    "partitions": PARTITIONS,
                    "messages_per_partition": MSGS_PER_PARTITION,
                    "max_items": batching.max_items,
                    "linger_ms": batching.linger.as_millis(),
                })
                .to_string(),
                extra: vec![
                    ("commit_writes", batched.commit_writes.to_string()),
                    ("batch_calls", batched.batch_calls.to_string()),
                ],
            });

            let single = run_bench_round(bootstrap_servers, InboundBatching::off()).await;
            assert_eq!(
                single.batch_calls, 0,
                "InboundBatching::off must not call batch route"
            );
            assert!(
                single.commit_writes > 0,
                "expected __consumer_offsets writes"
            );
            println!(
                "INFO kafka_commit_bench round={round}/{rounds} scenario=single-off \
                 elapsed_ms={:.2} msgs_per_s={:.2} batch_calls={} commit_writes={}",
                single.elapsed.as_secs_f64() * 1000.0,
                single.msgs_per_s,
                single.batch_calls,
                single.commit_writes
            );
            recorder.scenario(bench::Scenario {
                name: "single-off".to_string(),
                round,
                unit: "message",
                operations: TOTAL_MSGS,
                expected_operations: TOTAL_MSGS,
                elapsed: single.elapsed,
                samples: &[single.elapsed],
                settings: serde_json::json!({
                    "partitions": PARTITIONS,
                    "messages_per_partition": MSGS_PER_PARTITION,
                    "max_items": 1,
                    "linger_ms": 0,
                })
                .to_string(),
                extra: vec![
                    ("commit_writes", single.commit_writes.to_string()),
                    ("batch_calls", single.batch_calls.to_string()),
                ],
            });
        }

        recorder.complete(
            serde_json::json!({
                "rounds": rounds,
                "http_latency_ms": BENCH_HTTP_LATENCY.as_millis(),
                "partitions": PARTITIONS,
                "messages_per_partition": MSGS_PER_PARTITION,
                "warmup": "1 batched-4p round and 1 single-off round",
                "boundary": "skilj_kafka::run_inbound_until_with against ephemeral KRaft Kafka broker and mock skilj HTTP endpoints",
            })
            .to_string(),
        );
    });
}
