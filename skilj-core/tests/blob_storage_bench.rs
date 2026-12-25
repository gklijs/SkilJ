//! Standalone benchmark comparing PostgreSQL blob storage read and write
//! throughput between the baseline (`STORAGE EXTENDED`) and candidate
//! (`STORAGE EXTERNAL`) binaries (issue #276).
//!
//! Each run creates a fresh database and bounded context through
//! `skilj-core`'s own provisioning so the baseline binary creates
//! `blob_bytes.bytes` with PostgreSQL's default `STORAGE EXTENDED` and the
//! candidate binary creates it with `STORAGE EXTERNAL`.
//!
//! Run explicitly with:
//! `cargo test --release -p skilj-core --test blob_storage_bench -- --ignored --nocapture bench_get_32mib_compressible_blob`
//! `cargo test --release -p skilj-core --test blob_storage_bench -- --ignored --nocapture bench_put_32mib_compressible_blob`

use std::io;
use std::time::{Duration, Instant};

use futures_util::StreamExt;
use jiff::{Timestamp, TimestampRound, Unit};
use skilj_core::blob::{BlobStore, ByteStream};
use skilj_core::bootstrap::ContextCreator;
use skilj_core::db::{self, Pool, PostgresBlobStore};
use skilj_core::event_store::{BoundedContext, BoundedContextStatus};
use skilj_core::shared::generate_token_id;

const BLOB_BYTES: usize = 32 * 1024 * 1024;
const BLOB_MIB: f64 = (BLOB_BYTES as f64) / (1024.0 * 1024.0);
const TIMED_ITERATIONS: usize = 9;
const VERIFY_STRIDE: usize = 4096;
const PATTERN_LINE: &[u8] =
    b"{\"kind\":\"audit\",\"status\":\"ok\",\"service\":\"skilj-blob-bench\",\"detail\":\"compressible-repeating-payload-0123456789abcdef\"}\n";

fn compressible_payload(len: usize) -> Vec<u8> {
    let mut payload = Vec::with_capacity(len);
    while payload.len() < len {
        let remaining = len - payload.len();
        let take = remaining.min(PATTERN_LINE.len());
        payload.extend_from_slice(&PATTERN_LINE[..take]);
    }
    payload
}

fn byte_stream(bytes: Vec<u8>) -> ByteStream<'static> {
    futures_util::stream::once(async move { Ok::<Vec<u8>, io::Error>(bytes) }).boxed()
}

fn median_duration(mut samples: Vec<Duration>) -> Duration {
    assert!(!samples.is_empty());
    samples.sort();
    samples[samples.len() / 2]
}

fn mib_per_sec(elapsed: Duration) -> f64 {
    let secs = elapsed.as_secs_f64();
    assert!(secs > 0.0, "elapsed duration must be positive");
    BLOB_MIB / secs
}

fn now_micros() -> Timestamp {
    Timestamp::now()
        .round(
            TimestampRound::new()
                .smallest(Unit::Microsecond)
                .mode(jiff::RoundMode::Trunc),
        )
        .expect("timestamp rounds to microseconds")
}

async fn setup_bench_context(db_name: &str) -> Option<(Pool, String)> {
    let url = skilj_test_support::database_url(db_name).await?;
    let pool = match db::connect(&url).await {
        Ok(pool) => pool,
        Err(err) => {
            eprintln!("skipping: connecting to PostgreSQL failed: {err}");
            return None;
        }
    };
    db::migrate(&pool)
        .await
        .expect("a migration failing is the code under test failing, never a skip");
    let bc_name = format!("blobbench_{}", generate_token_id());
    db::insert_bounded_context(
        &pool,
        &BoundedContext {
            name: bc_name.clone(),
            status: BoundedContextStatus::Active,
            created_at: now_micros(),
            created_by: ContextCreator::SystemCreator,
            template: None,
        },
    )
    .await
    .expect("inserting benchmark bounded context succeeds");
    Some((pool, bc_name))
}

async fn read_and_verify(
    store: &PostgresBlobStore,
    bc_name: &str,
    storage_key: &str,
    expected: &[u8],
) -> Duration {
    let start = Instant::now();
    let mut stream = store
        .get(bc_name, storage_key)
        .await
        .expect("blob get succeeds");
    let mut total = 0usize;
    let mut head = Vec::with_capacity(1024);
    let mut tail = Vec::with_capacity(1024);
    let mut next_sample = 0usize;
    let mut sampled_mismatch = false;
    while let Some(chunk) = stream.next().await {
        let chunk = chunk.expect("blob chunk reads cleanly");
        let chunk_end = total + chunk.len();
        if head.len() < 1024 {
            let take = (1024 - head.len()).min(chunk.len());
            head.extend_from_slice(&chunk[..take]);
        }
        if chunk.len() >= 1024 {
            tail.clear();
            tail.extend_from_slice(&chunk[chunk.len() - 1024..]);
        } else {
            let keep = (tail.len() + chunk.len()).saturating_sub(1024);
            if keep > 0 {
                tail.drain(..keep);
            }
            tail.extend_from_slice(&chunk);
        }
        while next_sample < chunk_end && next_sample < expected.len() {
            if chunk[next_sample - total] != expected[next_sample] {
                sampled_mismatch = true;
            }
            next_sample += VERIFY_STRIDE;
        }
        total = chunk_end;
    }
    let elapsed = start.elapsed();

    assert_eq!(total, expected.len(), "streamed byte count mismatch");
    assert_eq!(head.as_slice(), &expected[..1024], "blob head mismatch");
    assert_eq!(
        tail.as_slice(),
        &expected[expected.len() - 1024..],
        "blob tail mismatch"
    );
    assert!(!sampled_mismatch, "blob sampled byte mismatch");
    elapsed
}

#[test]
#[ignore = "benchmark run explicitly by skilj-proof comparing baseline vs candidate"]
fn bench_get_32mib_compressible_blob() {
    let rt = tokio::runtime::Runtime::new().expect("tokio runtime builds");
    rt.block_on(async {
        let Some((pool, bc_name)) = setup_bench_context("skilj_core_blob_storage_bench_get").await
        else {
            return;
        };
        let store = PostgresBlobStore::new(pool);
        let payload = compressible_payload(BLOB_BYTES);
        let storage_key = format!("bench-get-{}", generate_token_id());
        let stored = store
            .put(
                &bc_name,
                &storage_key,
                byte_stream(payload.clone()),
                BLOB_BYTES as u64,
            )
            .await
            .expect("initial blob put succeeds");
        assert_eq!(stored.size, BLOB_BYTES as u64);

        // Warm up the connection and shared buffers once before timing.
        let _ = read_and_verify(&store, &bc_name, &storage_key, &payload).await;

        let mut samples = Vec::with_capacity(TIMED_ITERATIONS);
        for _ in 0..TIMED_ITERATIONS {
            samples.push(read_and_verify(&store, &bc_name, &storage_key, &payload).await);
        }
        store
            .delete(&bc_name, &storage_key)
            .await
            .expect("benchmark cleanup delete succeeds");

        let median = median_duration(samples);
        let mib_s = mib_per_sec(median);
        println!("BENCH blob_get_32mib_mib_s={mib_s:.3}");
    });
}

#[test]
#[ignore = "guard benchmark run explicitly by skilj-proof comparing baseline vs candidate"]
fn bench_put_32mib_compressible_blob() {
    let rt = tokio::runtime::Runtime::new().expect("tokio runtime builds");
    rt.block_on(async {
        let Some((pool, bc_name)) = setup_bench_context("skilj_core_blob_storage_bench_put").await
        else {
            return;
        };
        let store = PostgresBlobStore::new(pool);
        let payload = compressible_payload(BLOB_BYTES);

        // Warm up once before timing.
        let warmup_key = format!("bench-put-warmup-{}", generate_token_id());
        let stored = store
            .put(
                &bc_name,
                &warmup_key,
                byte_stream(payload.clone()),
                BLOB_BYTES as u64,
            )
            .await
            .expect("warmup blob put succeeds");
        assert_eq!(stored.size, BLOB_BYTES as u64);
        store
            .delete(&bc_name, &warmup_key)
            .await
            .expect("warmup blob delete succeeds");

        let mut samples = Vec::with_capacity(TIMED_ITERATIONS);
        for i in 0..TIMED_ITERATIONS {
            let key = format!("bench-put-{i}-{}", generate_token_id());
            let stream = byte_stream(payload.clone());
            let start = Instant::now();
            let stored = store
                .put(&bc_name, &key, stream, BLOB_BYTES as u64)
                .await
                .expect("timed blob put succeeds");
            let elapsed = start.elapsed();
            assert_eq!(stored.size, BLOB_BYTES as u64);
            store
                .delete(&bc_name, &key)
                .await
                .expect("timed blob delete succeeds");
            samples.push(elapsed);
        }

        let median = median_duration(samples);
        let mib_s = mib_per_sec(median);
        println!("BENCH blob_put_32mib_mib_s={mib_s:.3}");
    });
}
