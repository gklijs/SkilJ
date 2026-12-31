//! Regression test for the `PARTITION_COUNT` rolling-deploy corruption bug.
//!
//! During a rolling deploy in which instances run different
//! `Projection::PARTITION_COUNT` values, partition watermark rows — keyed
//! only by `partition_index` — are reinterpreted under the new count's
//! key→partition mapping. A partition that inherits a watermark higher than
//! what was actually folded for the keys it now owns skips those events
//! forever, and the `MIN` rollup advances `caught_up_to` past them — silent,
//! permanent projection state corruption.
//!
//! The fix records the writing instance's `PARTITION_COUNT` alongside each
//! progress row (`projection_partition_progress.partition_count`) and, when an
//! instance observes a stored count different from its own, deletes the
//! inherited watermarks and re-seeds at `parent_caught_up`, forcing a re-fold
//! under the correct mapping before any rollup advance.
//!
//! This test drives the real `db::catch_up_bounded_context` →
//! `catch_up_partitioned_projection` with `PARTITION_COUNT` 4 (old deploy)
//! then 2 (new deploy) and a lagging partition watermark handover, verifying
//! the fix prevents the permanent event loss the bug would otherwise cause.
//!
//! Same `DATABASE_URL`-then-embedded-Postgres-then-skip harness as
//! `async_projections.rs` — see its own doc comment for the details.
#![expect(
    clippy::unwrap_used,
    reason = "integration test helpers; allow-unwrap-in-tests skips only #[test] fns and #[cfg(test)] modules"
)]

use jiff::Timestamp;
use skilj_core::bootstrap::ContextCreator;
use skilj_core::db::{self, Pool};
use skilj_core::event_store::{
    BoundedContext, BoundedContextStatus, Event, EventOrigin, EventType,
};
use skilj_core::plugin::ProjectionDispatcher;
use skilj_core::shared::{generate_token_id, Metadata};

/// A dispatcher whose only difference from `async_projections::TestDispatcher`
/// is a configurable `PARTITION_COUNT` for `"PartitionedAccountBalances"`,
/// simulating two instances of a rolling deploy running different counts.
struct RollingDeployDispatcher {
    count: u32,
}

impl ProjectionDispatcher for RollingDeployDispatcher {
    fn live_fold_compatible(&self, _bounded_context: &str, _projection_name: &str) -> bool {
        true
    }

    fn keys(
        &self,
        _bounded_context: &str,
        projection_name: &str,
        event: &Event,
    ) -> Option<Vec<String>> {
        match projection_name {
            "PartitionedAccountBalances" if event.event_type.name == "MoneyDeposited" => {
                let payload: serde_json::Value =
                    serde_json::from_str(&event.payload).expect("test payload is always JSON");
                let account = payload["account"]
                    .as_str()
                    .expect("keyed test events always carry an account field")
                    .to_string();
                Some(vec![account])
            }
            "PartitionedAccountBalances" => Some(Vec::new()),
            _ => None,
        }
    }

    fn project(
        &self,
        _bounded_context: &str,
        projection_name: &str,
        state_json: &str,
        event: &Event,
        _key: &str,
    ) -> Option<skilj_core::error::Result<String>> {
        match projection_name {
            "PartitionedAccountBalances" => {
                if event.event_type.name != "MoneyDeposited" {
                    return Some(Ok(state_json.to_string()));
                }
                let current: i64 = state_json
                    .parse()
                    .expect("test state is always a plain i64");
                let payload: serde_json::Value =
                    serde_json::from_str(&event.payload).expect("test payload is always JSON");
                let amount = payload["amount"].as_i64().unwrap_or(0);
                Some(Ok((current + amount).to_string()))
            }
            _ => None,
        }
    }

    fn default_state(&self, _bounded_context: &str, projection_name: &str) -> Option<String> {
        match projection_name {
            "PartitionedAccountBalances" => Some("0".to_string()),
            _ => None,
        }
    }

    fn owner_tag_key(
        &self,
        _bounded_context: &str,
        projection_name: &str,
    ) -> Option<Option<&'static str>> {
        match projection_name {
            "PartitionedAccountBalances" => Some(None),
            _ => None,
        }
    }

    fn partition_count(&self, _bounded_context: &str, projection_name: &str) -> Option<u32> {
        match projection_name {
            "PartitionedAccountBalances" => Some(self.count),
            _ => None,
        }
    }
}

// --- provisioning: DATABASE_URL, else embedded Postgres, else skip ---

struct TestDb {
    pool: Pool,
}

static TEST_DB: tokio::sync::OnceCell<Option<TestDb>> = tokio::sync::OnceCell::const_new();

fn runtime() -> &'static tokio::runtime::Runtime {
    static RUNTIME: std::sync::OnceLock<tokio::runtime::Runtime> = std::sync::OnceLock::new();
    RUNTIME.get_or_init(|| {
        tokio::runtime::Runtime::new()
            .expect("failed to build a tokio runtime for partition_count_rolling_deploy tests")
    })
}

async fn test_pool() -> Option<Pool> {
    TEST_DB
        .get_or_init(provision)
        .await
        .as_ref()
        .map(|db| db.pool.clone())
}

async fn provision() -> Option<TestDb> {
    let url = skilj_test_support::database_url("skilj_partition_count_rolling_deploy_test").await?;
    let pool = match db::connect(&url).await {
        Ok(pool) => pool,
        Err(e) => {
            eprintln!("skipping: connecting to the test database failed: {e}");
            return None;
        }
    };
    db::migrate(&pool)
        .await
        .expect("a migration failing is the code under test failing, never a skip");
    Some(TestDb { pool })
}

fn unique_name(prefix: &str) -> String {
    format!("{prefix}_{}", generate_token_id())
}

fn test_now() -> jiff::Timestamp {
    Timestamp::now()
        .round(
            jiff::TimestampRound::new()
                .smallest(jiff::Unit::Microsecond)
                .mode(jiff::RoundMode::Trunc),
        )
        .unwrap()
}

async fn seed_bounded_context(pool: &Pool) -> BoundedContext {
    let bc = BoundedContext {
        name: unique_name("bc"),
        status: BoundedContextStatus::Active,
        created_at: test_now(),
        created_by: ContextCreator::SystemCreator,
        template: None,
    };
    db::insert_bounded_context(pool, &bc).await.unwrap();
    bc
}

async fn seed_event_type(pool: &Pool, bc: &BoundedContext, name: &str) -> EventType {
    let et = EventType {
        bounded_context: bc.clone(),
        name: name.to_string(),
        schema: r#"{"properties":{"amount":{"type":"number"}}}"#.to_string(),
        schema_version: 1,
        tag_mappings: Vec::new(),
        owner_tag_key: None,
        sensitive_fields: Vec::new(),
        private_fields: Vec::new(),
        blob_fields: Vec::new(),
        external_creation_allowed: true,
        direct_creation_allowed: true,
        system_triggered_allowed: false,
        system_triggered_schedule: None,
        missed_occurrence_policy: None,
        schedule_position: None,
        last_fired_at: None,
        event_read_allowed: true,
    };
    db::upsert_event_type(pool, &et).await.unwrap();
    et
}

async fn seed_async_projection(
    pool: &Pool,
    bc: &BoundedContext,
    name: &str,
    consumed: Vec<EventType>,
) {
    let projection = skilj_core::projections::Projection {
        bounded_context: bc.clone(),
        name: name.to_string(),
        schema: r#"{"properties":{}}"#.to_string(),
        schema_version: 1,
        consumed_event_types: consumed,
        sync: false,
        caught_up_to: None,
        owner_tag_key: None,
        requires_capability: None,
    };
    db::upsert_projection(pool, &projection).await.unwrap();
}

fn keyed_event(
    bc: &BoundedContext,
    et: &EventType,
    sequence: i64,
    account: &str,
    amount: i64,
) -> Event {
    Event {
        bounded_context: bc.clone(),
        event_type: et.clone(),
        payload: format!(r#"{{"account":"{account}","amount":{amount}}}"#),
        metadata: Metadata {
            r#type: et.name.clone(),
            version: et.schema_version,
            client_id: "someone".to_string(),
            created_at: test_now(),
            correlation_id: None,
            causation_id: None,
        },
        sequence,
        tags: Vec::new(),
        encryption_keys: Vec::new(),
        origin: EventOrigin::DirectlyCreated,
    }
}

/// The key whose partition index changes across `PARTITION_COUNT` 4 → 2.
/// Under count 4 it hashes to partition 2 (the lagging one); under count 2
/// it hashes to partition 0 (which inherits partition 0's high watermark).
const ROLLING_KEY: &str = "acc-3";

/// Inserts `count` events, with the event at index `key_idx` (0-based)
/// being a keyed event for `ROLLING_KEY` with `key_amount`, and all others
/// being keyed events for a different account (`"other"`). Returns the
/// sequence of the key event and the latest sequence.
async fn insert_events_with_keyed_gap(
    pool: &Pool,
    bc: &BoundedContext,
    et: &EventType,
    count: i64,
    key_idx: i64,
    key_amount: i64,
) -> (i64, i64) {
    let mut key_seq = -1;
    let mut latest = -1;
    for i in 0..count {
        let seq = db::next_sequence(pool, &bc.name).await.unwrap();
        let event = if i == key_idx {
            key_seq = seq;
            keyed_event(bc, et, seq, ROLLING_KEY, key_amount)
        } else {
            keyed_event(bc, et, seq, "other", 1)
        };
        db::insert_event(pool, &event, None).await.unwrap();
        latest = seq;
    }
    (key_seq, latest)
}

/// Simulates the lagging-partition handover state: count-4 progress rows
/// with partitions 0 and 1 at `high`, partitions 2 and 3 at `low`,
/// `caught_up_to = low`, and no `projection_state` row for `ROLLING_KEY`.
async fn setup_lagging_handover(pool: &Pool, bc: &BoundedContext, high: i64, low: i64) {
    let schema = format!("\"bc_{}\"", bc.name);
    // Seed all 4 partition rows at `low`, then advance 0 and 1 to `high`.
    sqlx::query(sqlx::AssertSqlSafe(format!(
        "INSERT INTO {schema}.projection_partition_progress \
         (projection_name, partition_index, caught_up_to, partition_count, updated_at) \
         SELECT 'PartitionedAccountBalances', gs, $1, 4, now() \
         FROM generate_series(0, 3) AS gs \
         ON CONFLICT (projection_name, partition_index) DO UPDATE SET \
            caught_up_to = EXCLUDED.caught_up_to, partition_count = EXCLUDED.partition_count"
    )))
    .bind(low)
    .execute(pool)
    .await
    .unwrap();
    sqlx::query(sqlx::AssertSqlSafe(format!(
        "UPDATE {schema}.projection_partition_progress SET caught_up_to = $1 \
         WHERE projection_name = 'PartitionedAccountBalances' AND partition_index IN (0, 1)"
    )))
    .bind(high)
    .execute(pool)
    .await
    .unwrap();
    // Set parent caught_up_to to `low` — the pre-tick value the rollup
    // hadn't yet advanced past (the old instance died mid-tick before the
    // rollup, so partitions 0-1 committed but the rollup didn't run).
    sqlx::query(sqlx::AssertSqlSafe(format!(
        "UPDATE {schema}.projections SET caught_up_to = $1 WHERE name = 'PartitionedAccountBalances'"
    )))
    .bind(low)
    .execute(pool)
    .await
    .unwrap();
    // Delete any projection_state row for the rolling key — it hasn't
    // been folded yet (partition 2 was lagging at `low` and hadn't
    // reached the key's event at `key_seq`).
    sqlx::query(sqlx::AssertSqlSafe(format!(
        "DELETE FROM {schema}.projection_state \
         WHERE projection_name = 'PartitionedAccountBalances' AND key = $1"
    )))
    .bind(ROLLING_KEY)
    .execute(pool)
    .await
    .unwrap();
}

#[test]
fn partition_count_mismatch_resets_watermarks_and_refolds_skipped_events() {
    runtime().block_on(async {
        let Some(pool) = test_pool().await else {
            return;
        };
        let pool1 = db::PgPoolOptions::new()
            .max_connections(1)
            .connect_with((*pool.connect_options()).clone())
            .await
            .unwrap();
        let bc = seed_bounded_context(&pool1).await;
        let et = seed_event_type(&pool1, &bc, "MoneyDeposited").await;
        seed_async_projection(&pool1, &bc, "PartitionedAccountBalances", vec![et.clone()]).await;
        let schema = format!("\"bc_{}\"", bc.name);

        // 100 events, with the key's event (amount 950) at index 95.
        let (key_seq, latest) = insert_events_with_keyed_gap(&pool1, &bc, &et, 100, 95, 950).await;
        let low = key_seq - 1;

        // Simulate the lagging handover: partitions 0,1 at `latest`, partitions
        // 2,3 at `low`, caught_up_to = low, no projection_state for the rolling key.
        setup_lagging_handover(&pool1, &bc, latest, low).await;

        // The new count-2 instance's first tick. Without the fix, this would
        // advance caught_up_to to 99 while never folding the seq-95 event for
        // the rolling key (which moved from partition 2 under count 4 to
        // partition 0 under count 2, inheriting partition 0's watermark of 99).
        db::catch_up_bounded_context(&pool1, &bc.name, &RollingDeployDispatcher { count: 2 })
            .await
            .unwrap();

        // The rolling key's state must include the seq-95 event (amount 950).
        let state =
            db::get_projection_state(&pool1, &bc.name, "PartitionedAccountBalances", ROLLING_KEY)
                .await
                .unwrap();
        assert_eq!(
            state,
            Some("950".to_string()),
            "the seq-95 event must be folded after the count mismatch reset"
        );

        // caught_up_to must have advanced (the re-fold under the correct
        // mapping should have caught up).
        let projection = db::get_projection(&pool1, &bc.name, "PartitionedAccountBalances")
            .await
            .unwrap()
            .unwrap();
        assert_eq!(
            projection.caught_up_to,
            Some(latest),
            "caught_up_to should advance to latest after the re-fold"
        );

        // A subsequent event must fold correctly on top of the recovered state.
        let seq100 = db::next_sequence(&pool1, &bc.name).await.unwrap();
        let e = keyed_event(&bc, &et, seq100, ROLLING_KEY, 1200);
        db::insert_event(&pool1, &e, None).await.unwrap();
        db::catch_up_bounded_context(&pool1, &bc.name, &RollingDeployDispatcher { count: 2 })
            .await
            .unwrap();
        let state_after =
            db::get_projection_state(&pool1, &bc.name, "PartitionedAccountBalances", ROLLING_KEY)
                .await
                .unwrap();
        assert_eq!(
            state_after,
            Some("2150".to_string()),
            "950 + 1200 = 2150 — the recovered state plus the new event"
        );
        let _ = schema;
    });
}

#[test]
fn partition_count_mismatch_refolds_even_when_caught_up_to_already_advanced() {
    runtime().block_on(async {
        let Some(pool) = test_pool().await else {
            return;
        };
        let pool1 = db::PgPoolOptions::new()
            .max_connections(1)
            .connect_with((*pool.connect_options()).clone())
            .await
            .unwrap();
        let bc = seed_bounded_context(&pool1).await;
        let et = seed_event_type(&pool1, &bc, "MoneyDeposited").await;
        seed_async_projection(&pool1, &bc, "PartitionedAccountBalances", vec![et.clone()]).await;

        // 100 events, with the key's event (amount 500) at index 50.
        insert_events_with_keyed_gap(&pool1, &bc, &et, 100, 50, 500).await;

        // Fold everything correctly under count 4.
        db::catch_up_bounded_context(&pool1, &bc.name, &RollingDeployDispatcher { count: 4 })
            .await
            .unwrap();

        // Verify the state is correct before the count change.
        let state_before =
            db::get_projection_state(&pool1, &bc.name, "PartitionedAccountBalances", ROLLING_KEY)
                .await
                .unwrap();
        assert_eq!(state_before, Some("500".to_string()));

        // A new event arrives after the count change.
        let seq100 = db::next_sequence(&pool1, &bc.name).await.unwrap();
        let e = keyed_event(&bc, &et, seq100, ROLLING_KEY, 300);
        db::insert_event(&pool1, &e, None).await.unwrap();

        // The new count-2 instance's tick detects the mismatch (progress rows
        // have partition_count = 4) and resets, then folds the new event.
        db::catch_up_bounded_context(&pool1, &bc.name, &RollingDeployDispatcher { count: 2 })
            .await
            .unwrap();

        // The state must be 500 + 300 = 800 (the old fold plus the new one).
        let state_after =
            db::get_projection_state(&pool1, &bc.name, "PartitionedAccountBalances", ROLLING_KEY)
                .await
                .unwrap();
        assert_eq!(
            state_after,
            Some("800".to_string()),
            "the prior fold must be preserved and the new event folded on top"
        );
    });
}

#[test]
fn partition_count_unchanged_across_redeploys_does_not_reset() {
    runtime().block_on(async {
        let Some(pool) = test_pool().await else {
            return;
        };
        let pool1 = db::PgPoolOptions::new()
            .max_connections(1)
            .connect_with((*pool.connect_options()).clone())
            .await
            .unwrap();
        let bc = seed_bounded_context(&pool1).await;
        let et = seed_event_type(&pool1, &bc, "MoneyDeposited").await;
        seed_async_projection(&pool1, &bc, "PartitionedAccountBalances", vec![et.clone()]).await;
        let schema = format!("\"bc_{}\"", bc.name);

        insert_events_with_keyed_gap(&pool1, &bc, &et, 50, 25, 750).await;
        db::catch_up_bounded_context(&pool1, &bc.name, &RollingDeployDispatcher { count: 4 })
            .await
            .unwrap();
        let state1 =
            db::get_projection_state(&pool1, &bc.name, "PartitionedAccountBalances", ROLLING_KEY)
                .await
                .unwrap();
        assert_eq!(state1, Some("750".to_string()));

        // A "redeploy" with the SAME count must not reset watermarks —
        // the existing state must be preserved.
        let seq50 = db::next_sequence(&pool1, &bc.name).await.unwrap();
        let e = keyed_event(&bc, &et, seq50, ROLLING_KEY, 250);
        db::insert_event(&pool1, &e, None).await.unwrap();
        db::catch_up_bounded_context(&pool1, &bc.name, &RollingDeployDispatcher { count: 4 })
            .await
            .unwrap();
        let state2 =
            db::get_projection_state(&pool1, &bc.name, "PartitionedAccountBalances", ROLLING_KEY)
                .await
                .unwrap();
        assert_eq!(state2, Some("1000".to_string()));

        // Verify the progress rows were NOT deleted (no reset).
        let progress_count: i64 = sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
            "SELECT count(*) FROM {schema}.projection_partition_progress \
             WHERE projection_name = 'PartitionedAccountBalances'"
        )))
        .fetch_one(&pool1)
        .await
        .unwrap();
        assert_eq!(
            progress_count, 4,
            "progress rows should not be reset when the count is unchanged"
        );
    });
}
