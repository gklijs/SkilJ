//! Tests for `db::resolve_snapshot_context`/`db::catch_up_snapshots` -
//! [docs/architecture.md §19](../../docs/architecture.md#optional-snapshotting-matching-events)'s "Problem 2". Same "test the layer in
//! isolation" shape `skilj-core/tests/submit_command.rs`/`tag_indexed_events.rs`
//! already use - see either file's own doc comment for the harness
//! details, not repeated a third time here. `skilj-demo/tests/snapshot.rs`
//! is the real end-to-end proof (a genuine `Snapshot`/`CommandType`
//! adopter, real HTTP, a tampered stored row proving `decide_from_snapshot`
//! is actually read from, not silently bypassed) - this file is the
//! narrower unit-level one, for the DB/dispatcher plumbing underneath it.
#![expect(
    clippy::unwrap_used,
    reason = "integration test helpers; allow-unwrap-in-tests skips only #[test] fns and #[cfg(test)] modules"
)]

use jiff::Timestamp;
use serde::{Deserialize, Serialize};
use skilj_core::bootstrap::ContextCreator;
use skilj_core::db::{self, Pool};
use skilj_core::event_store::{
    BoundedContext, BoundedContextStatus, Event, EventOrigin, EventType,
};
use skilj_core::plugin::SnapshotDispatcher;
use skilj_core::shared::{generate_token_id, Metadata, Tag, TagMapping};

#[derive(Debug, Default, Serialize, Deserialize)]
struct BalanceState {
    balance: i64,
}

/// One registered snapshot, `"Balance"`, scoped to `tag_key` - a plain
/// struct field rather than a hardcoded `"account"` so
/// `a_stored_row_at_an_old_version_is_treated_as_absent` can construct a
/// second dispatcher instance at a different `version` over the same
/// stored data, proving the version check without a second compiled
/// `Snapshot` type.
struct TestSnapshotDispatcher {
    tag_key: &'static str,
    version: u64,
}

impl SnapshotDispatcher for TestSnapshotDispatcher {
    fn snapshot_names(&self, _bounded_context: &str) -> Vec<&'static str> {
        vec!["Balance"]
    }

    fn tag_key(&self, _bounded_context: &str, snapshot_name: &str) -> Option<&'static str> {
        (snapshot_name == "Balance").then_some(self.tag_key)
    }

    fn owner_tag_key(
        &self,
        _bounded_context: &str,
        snapshot_name: &str,
    ) -> Option<Option<&'static str>> {
        (snapshot_name == "Balance").then_some(None)
    }

    fn version(&self, _bounded_context: &str, snapshot_name: &str) -> Option<u64> {
        (snapshot_name == "Balance").then_some(self.version)
    }

    fn fold(
        &self,
        _bounded_context: &str,
        snapshot_name: &str,
        state_json: &str,
        event: &Event,
    ) -> Option<skilj_core::error::Result<String>> {
        if snapshot_name != "Balance" {
            return None;
        }
        let mut state: BalanceState = match serde_json::from_str(state_json) {
            Ok(s) => s,
            Err(e) => {
                return Some(Err(skilj_core::event_store::Error::PayloadDecodeFailed(
                    e.to_string(),
                )
                .into()))
            }
        };
        let amount: i64 = serde_json::from_str::<serde_json::Value>(&event.payload)
            .ok()
            .and_then(|v| v.get("amount").and_then(|a| a.as_i64()))
            .unwrap_or(0);
        match event.event_type.name.as_str() {
            "Deposited" => state.balance += amount,
            "Withdrawn" => state.balance -= amount,
            _ => {}
        }
        Some(Ok(serde_json::to_string(&state).unwrap()))
    }

    fn default_state(&self, _bounded_context: &str, snapshot_name: &str) -> Option<String> {
        (snapshot_name == "Balance")
            .then(|| serde_json::to_string(&BalanceState::default()).unwrap())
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
            .expect("failed to build a tokio runtime for snapshot_context tests")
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
    let url = skilj_test_support::database_url("skilj_snapshot_context_test").await?;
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

async fn seed_event_type(pool: &Pool, bc: &BoundedContext, name: &str, tag_key: &str) -> EventType {
    let et = EventType {
        bounded_context: bc.clone(),
        name: name.to_string(),
        schema: r#"{"properties":{"account_id":{"type":"string"},"amount":{"type":"integer"}}}"#
            .to_string(),
        schema_version: 1,
        tag_mappings: vec![TagMapping {
            key: tag_key.to_string(),
            field: "account_id".to_string(),
            blind: false,
        }],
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

async fn insert_money_event(
    pool: &Pool,
    bc: &BoundedContext,
    et: &EventType,
    tag_key: &str,
    tag_value: &str,
    amount: i64,
) -> i64 {
    let seq = db::next_sequence(pool, &bc.name).await.unwrap();
    let e = Event {
        bounded_context: bc.clone(),
        event_type: et.clone(),
        payload: serde_json::json!({ "account_id": tag_value, "amount": amount }).to_string(),
        metadata: Metadata {
            r#type: et.name.clone(),
            version: et.schema_version,
            client_id: "test".to_string(),
            created_at: test_now(),
            correlation_id: None,
            causation_id: None,
        },
        sequence: seq,
        tags: vec![Tag {
            key: tag_key.to_string(),
            value: Some(tag_value.to_string()),
        }],
        encryption_keys: Vec::new(),
        origin: EventOrigin::DirectlyCreated,
    };
    db::insert_event(pool, &e, None).await.unwrap();
    seq
}

fn tag(key: &str, value: &str) -> Tag {
    Tag {
        key: key.to_string(),
        value: Some(value.to_string()),
    }
}

#[test]
fn falls_back_when_consistency_tags_dont_match_the_snapshots_tag_key() {
    runtime().block_on(async {
        let Some(pool) = test_pool().await else {
            return;
        };
        let bc = seed_bounded_context(&pool).await;
        let dispatcher = TestSnapshotDispatcher {
            tag_key: "account",
            version: 1,
        };

        let resolved = db::resolve_snapshot_context(
            &pool,
            &bc.name,
            &dispatcher,
            "Balance",
            &[tag("order", "A")],
        )
        .await
        .unwrap();

        assert!(resolved.is_none());
    });
}

#[test]
fn falls_back_for_multi_tag_commands_even_when_one_tag_matches() {
    runtime().block_on(async {
        let Some(pool) = test_pool().await else {
            return;
        };
        let bc = seed_bounded_context(&pool).await;
        let dispatcher = TestSnapshotDispatcher {
            tag_key: "account",
            version: 1,
        };

        let resolved = db::resolve_snapshot_context(
            &pool,
            &bc.name,
            &dispatcher,
            "Balance",
            &[tag("account", "A"), tag("order", "B")],
        )
        .await
        .unwrap();

        assert!(resolved.is_none());
    });
}

#[test]
fn resolves_to_a_cold_default_when_nothing_stored_yet() {
    runtime().block_on(async {
        let Some(pool) = test_pool().await else {
            return;
        };
        let bc = seed_bounded_context(&pool).await;
        let dispatcher = TestSnapshotDispatcher {
            tag_key: "account",
            version: 1,
        };

        let resolved = db::resolve_snapshot_context(
            &pool,
            &bc.name,
            &dispatcher,
            "Balance",
            &[tag("account", "never-touched")],
        )
        .await
        .unwrap()
        .expect("a registered, tag-matching snapshot always resolves to Some");

        assert_eq!(resolved.as_of_sequence, -1);
        let state: BalanceState = serde_json::from_str(&resolved.state_json).unwrap();
        assert_eq!(state.balance, 0);
    });
}

#[test]
fn catch_up_snapshots_folds_real_events_and_resolve_snapshot_context_reads_them_back() {
    runtime().block_on(async {
        let Some(pool) = test_pool().await else {
            return;
        };
        let bc = seed_bounded_context(&pool).await;
        let deposited = seed_event_type(&pool, &bc, "Deposited", "account").await;
        let withdrawn = seed_event_type(&pool, &bc, "Withdrawn", "account").await;
        let dispatcher = TestSnapshotDispatcher {
            tag_key: "account",
            version: 1,
        };
        let account = unique_name("account");

        insert_money_event(&pool, &bc, &deposited, "account", &account, 100).await;
        let last_seq = insert_money_event(&pool, &bc, &withdrawn, "account", &account, 30).await;

        db::catch_up_snapshots(&pool, &bc.name, &dispatcher)
            .await
            .unwrap();

        let resolved = db::resolve_snapshot_context(
            &pool,
            &bc.name,
            &dispatcher,
            "Balance",
            &[tag("account", &account)],
        )
        .await
        .unwrap()
        .expect("a real row now exists");

        assert_eq!(resolved.as_of_sequence, last_seq);
        let state: BalanceState = serde_json::from_str(&resolved.state_json).unwrap();
        assert_eq!(state.balance, 70);
    });
}

#[test]
fn a_stored_row_at_an_old_version_is_treated_as_absent() {
    runtime().block_on(async {
        let Some(pool) = test_pool().await else {
            return;
        };
        let bc = seed_bounded_context(&pool).await;
        let deposited = seed_event_type(&pool, &bc, "Deposited", "account").await;
        let account = unique_name("account");
        let dispatcher_v1 = TestSnapshotDispatcher {
            tag_key: "account",
            version: 1,
        };

        insert_money_event(&pool, &bc, &deposited, "account", &account, 100).await;
        db::catch_up_snapshots(&pool, &bc.name, &dispatcher_v1)
            .await
            .unwrap();

        // Confirm the real row exists at version 1 first - otherwise a
        // failure below would be indistinguishable from "there was never
        // a row to begin with".
        let resolved_v1 = db::resolve_snapshot_context(
            &pool,
            &bc.name,
            &dispatcher_v1,
            "Balance",
            &[tag("account", &account)],
        )
        .await
        .unwrap()
        .unwrap();
        assert!(
            resolved_v1.as_of_sequence >= 0,
            "must be a real, non-cold row"
        );
        let state_v1: BalanceState = serde_json::from_str(&resolved_v1.state_json).unwrap();
        assert_eq!(state_v1.balance, 100);

        // The model changed - fold()'s own logic (or State's shape) is
        // now at version 2. The stored version-1 row must be treated as
        // if it doesn't exist, not read and misinterpreted.
        let dispatcher_v2 = TestSnapshotDispatcher {
            tag_key: "account",
            version: 2,
        };
        let resolved_v2 = db::resolve_snapshot_context(
            &pool,
            &bc.name,
            &dispatcher_v2,
            "Balance",
            &[tag("account", &account)],
        )
        .await
        .unwrap()
        .expect("a registered, tag-matching snapshot always resolves to Some");

        assert_eq!(
            resolved_v2.as_of_sequence, -1,
            "must be treated as cold, not the real stored 100"
        );
        let state_v2: BalanceState = serde_json::from_str(&resolved_v2.state_json).unwrap();
        assert_eq!(state_v2.balance, 0);
    });
}

/// Investigation prompted by scoping partitioned/parallel catch-up for
/// `Snapshot` (following issue #25/docs/architecture.md §51's
/// `Projection` work): before building anything on top of `Snapshot`'s
/// existing `as_of_sequence` guard (`catch_up_snapshots`'s own
/// pre-fold check, mirroring the guard §50 had to *add* for
/// `Projection`), prove directly that it already holds under a real
/// concurrent race - no test in this file (or anywhere else in the
/// repo) had done so before this one. `tokio::join!`, the same
/// real-concurrency pattern `async_projections.rs`'s
/// `two_concurrent_instances_never_double_fold_the_same_event` uses:
/// two simultaneous `catch_up_snapshots` calls, simulating two
/// instances' own background pollers, against one account's `Deposited`
/// event. A double-fold would land the balance on `200`, not `100`.
#[test]
fn two_concurrent_instances_never_double_fold_the_same_snapshot_row() {
    runtime().block_on(async {
        let Some(pool) = test_pool().await else {
            return;
        };
        let bc = seed_bounded_context(&pool).await;
        let deposited = seed_event_type(&pool, &bc, "Deposited", "account").await;
        let dispatcher = TestSnapshotDispatcher {
            tag_key: "account",
            version: 1,
        };
        let account = unique_name("account");

        insert_money_event(&pool, &bc, &deposited, "account", &account, 100).await;

        let (r1, r2) = tokio::join!(
            db::catch_up_snapshots(&pool, &bc.name, &dispatcher),
            db::catch_up_snapshots(&pool, &bc.name, &dispatcher),
        );
        r1.unwrap();
        r2.unwrap();

        let resolved = db::resolve_snapshot_context(
            &pool,
            &bc.name,
            &dispatcher,
            "Balance",
            &[tag("account", &account)],
        )
        .await
        .unwrap()
        .expect("a real row now exists");
        let state: BalanceState = serde_json::from_str(&resolved.state_json).unwrap();
        assert_eq!(state.balance, 100, "double-fold detected!");
    });
}

/// issue #25 (docs/architecture.md §52) -
/// `TestSnapshotDispatcher`'s own partitioned twin, delegating
/// everything except `partition_count` so the tests below don't need
/// to touch `TestSnapshotDispatcher` or any of its existing
/// construction sites at all (the trait's own default `partition_count`,
/// `None` i.e. unpartitioned, already covers every test above
/// unchanged).
struct PartitionedTestSnapshotDispatcher {
    inner: TestSnapshotDispatcher,
    partition_count: u32,
}

impl SnapshotDispatcher for PartitionedTestSnapshotDispatcher {
    fn snapshot_names(&self, bounded_context: &str) -> Vec<&'static str> {
        self.inner.snapshot_names(bounded_context)
    }

    fn tag_key(&self, bounded_context: &str, snapshot_name: &str) -> Option<&'static str> {
        self.inner.tag_key(bounded_context, snapshot_name)
    }

    fn owner_tag_key(
        &self,
        bounded_context: &str,
        snapshot_name: &str,
    ) -> Option<Option<&'static str>> {
        self.inner.owner_tag_key(bounded_context, snapshot_name)
    }

    fn version(&self, bounded_context: &str, snapshot_name: &str) -> Option<u64> {
        self.inner.version(bounded_context, snapshot_name)
    }

    fn fold(
        &self,
        bounded_context: &str,
        snapshot_name: &str,
        state_json: &str,
        event: &Event,
    ) -> Option<skilj_core::error::Result<String>> {
        self.inner
            .fold(bounded_context, snapshot_name, state_json, event)
    }

    fn default_state(&self, bounded_context: &str, snapshot_name: &str) -> Option<String> {
        self.inner.default_state(bounded_context, snapshot_name)
    }

    fn partition_count(&self, _bounded_context: &str, snapshot_name: &str) -> Option<u32> {
        (snapshot_name == "Balance").then_some(self.partition_count)
    }
}

/// issue #25 - the `Snapshot` twin of
/// `partitioned_projection_concurrent_instances_fold_every_key_exactly_once`:
/// three concurrent instances (`tokio::join!`), `PARTITION_COUNT = 4`,
/// three distinct accounts (tag values). Every account's final balance
/// must be exactly its own deposits/withdrawals' net - no loss, no
/// double-fold.
#[test]
fn partitioned_snapshot_concurrent_instances_fold_every_tag_value_exactly_once() {
    runtime().block_on(async {
        let Some(pool) = test_pool().await else {
            return;
        };
        let bc = seed_bounded_context(&pool).await;
        let deposited = seed_event_type(&pool, &bc, "Deposited", "account").await;
        let dispatcher = PartitionedTestSnapshotDispatcher {
            inner: TestSnapshotDispatcher {
                tag_key: "account",
                version: 1,
            },
            partition_count: 4,
        };
        let acc_a = unique_name("account");
        let acc_b = unique_name("account");
        let acc_c = unique_name("account");

        insert_money_event(&pool, &bc, &deposited, "account", &acc_a, 10).await;
        insert_money_event(&pool, &bc, &deposited, "account", &acc_b, 20).await;
        insert_money_event(&pool, &bc, &deposited, "account", &acc_a, 5).await;
        insert_money_event(&pool, &bc, &deposited, "account", &acc_c, 7).await;
        insert_money_event(&pool, &bc, &deposited, "account", &acc_b, 3).await;
        insert_money_event(&pool, &bc, &deposited, "account", &acc_c, 1).await;

        let (r1, r2, r3) = tokio::join!(
            db::catch_up_snapshots(&pool, &bc.name, &dispatcher),
            db::catch_up_snapshots(&pool, &bc.name, &dispatcher),
            db::catch_up_snapshots(&pool, &bc.name, &dispatcher),
        );
        r1.unwrap();
        r2.unwrap();
        r3.unwrap();

        // A partition a losing instance's tick never claimed simply
        // isn't caught up yet after just one round - a second tick,
        // standing in for the next scheduled poll, is what a real fleet
        // would give it anyway.
        db::catch_up_snapshots(&pool, &bc.name, &dispatcher)
            .await
            .unwrap();

        for (account, expected) in [(&acc_a, 15), (&acc_b, 23), (&acc_c, 8)] {
            let resolved = db::resolve_snapshot_context(
                &pool,
                &bc.name,
                &dispatcher,
                "Balance",
                &[tag("account", account)],
            )
            .await
            .unwrap()
            .expect("a real row now exists");
            let state: BalanceState = serde_json::from_str(&resolved.state_json).unwrap();
            assert_eq!(state.balance, expected, "wrong balance for {account}");
        }
    });
}

/// issue #25 - proves a partitioned snapshot's own per-row
/// `as_of_sequence` reaches the latest committed sequence across several
/// ticks interleaved with new events, mirroring
/// `partitioned_projection_caught_up_to_never_regresses_and_reaches_latest`.
#[test]
fn partitioned_snapshot_as_of_sequence_reaches_latest_across_ticks() {
    runtime().block_on(async {
        let Some(pool) = test_pool().await else {
            return;
        };
        let bc = seed_bounded_context(&pool).await;
        let deposited = seed_event_type(&pool, &bc, "Deposited", "account").await;
        let dispatcher = PartitionedTestSnapshotDispatcher {
            inner: TestSnapshotDispatcher {
                tag_key: "account",
                version: 1,
            },
            partition_count: 4,
        };
        let account = unique_name("account");

        insert_money_event(&pool, &bc, &deposited, "account", &account, 1).await;
        db::catch_up_snapshots(&pool, &bc.name, &dispatcher)
            .await
            .unwrap();

        let last_seq = insert_money_event(&pool, &bc, &deposited, "account", &account, 2).await;
        for _ in 0..3 {
            db::catch_up_snapshots(&pool, &bc.name, &dispatcher)
                .await
                .unwrap();
        }

        let resolved = db::resolve_snapshot_context(
            &pool,
            &bc.name,
            &dispatcher,
            "Balance",
            &[tag("account", &account)],
        )
        .await
        .unwrap()
        .expect("a real row now exists");
        assert_eq!(resolved.as_of_sequence, last_seq);
        let state: BalanceState = serde_json::from_str(&resolved.state_json).unwrap();
        assert_eq!(state.balance, 3);
    });
}

/// issue #25 - `PARTITION_COUNT = 4` with only one real tag
/// value touched: three of the four partitions have no matching tag
/// value in any event, proving idle partitions still advance their own
/// progress (so the rollup can still reach `latest`) purely from
/// scanning the batch, mirroring
/// `partitioned_projection_uneven_key_distribution_converges`.
#[test]
fn partitioned_snapshot_uneven_tag_distribution_converges() {
    runtime().block_on(async {
        let Some(pool) = test_pool().await else {
            return;
        };
        let bc = seed_bounded_context(&pool).await;
        let deposited = seed_event_type(&pool, &bc, "Deposited", "account").await;
        let dispatcher = PartitionedTestSnapshotDispatcher {
            inner: TestSnapshotDispatcher {
                tag_key: "account",
                version: 1,
            },
            partition_count: 4,
        };
        let account = unique_name("account");

        insert_money_event(&pool, &bc, &deposited, "account", &account, 4).await;
        insert_money_event(&pool, &bc, &deposited, "account", &account, 6).await;
        let last_seq = insert_money_event(&pool, &bc, &deposited, "account", &account, 1).await;

        for _ in 0..2 {
            db::catch_up_snapshots(&pool, &bc.name, &dispatcher)
                .await
                .unwrap();
        }

        let resolved = db::resolve_snapshot_context(
            &pool,
            &bc.name,
            &dispatcher,
            "Balance",
            &[tag("account", &account)],
        )
        .await
        .unwrap()
        .expect("a real row now exists");
        assert_eq!(resolved.as_of_sequence, last_seq);
        let state: BalanceState = serde_json::from_str(&resolved.state_json).unwrap();
        assert_eq!(state.balance, 11);
    });
}

/// docs/architecture.md §152: after a `Snapshot::VERSION` bump, the next
/// event for a tag value used to reset that row to the default state and
/// fold *only that event* into it, at the new version - so the row claimed
/// to be current as of that event while having seen nothing before it,
/// and `decide_from_snapshot` (which trusts a row at the current version
/// and fetches only what came after it) decided on that. Whatever the row
/// holds afterwards, it must never be a current-version state that has
/// lost the history: either absent (a full replay) or the whole balance.
#[test]
fn a_version_bump_never_leaves_a_current_row_missing_history() {
    runtime().block_on(async {
        let Some(pool) = test_pool().await else {
            return;
        };
        let bc = seed_bounded_context(&pool).await;
        let deposited = seed_event_type(&pool, &bc, "Deposited", "account").await;
        let withdrawn = seed_event_type(&pool, &bc, "Withdrawn", "account").await;
        let account = unique_name("account");
        let v1 = TestSnapshotDispatcher {
            tag_key: "account",
            version: 1,
        };
        insert_money_event(&pool, &bc, &deposited, "account", &account, 100).await;
        insert_money_event(&pool, &bc, &withdrawn, "account", &account, 30).await;
        db::catch_up_snapshots(&pool, &bc.name, &v1).await.unwrap();

        // The model changed; the next deposit arrives and is caught up at
        // the new version.
        let v2 = TestSnapshotDispatcher {
            tag_key: "account",
            version: 2,
        };
        insert_money_event(&pool, &bc, &deposited, "account", &account, 5).await;
        for _ in 0..3 {
            db::catch_up_snapshots(&pool, &bc.name, &v2).await.unwrap();
        }

        let resolved = db::resolve_snapshot_context(
            &pool,
            &bc.name,
            &v2,
            "Balance",
            &[tag("account", &account)],
        )
        .await
        .unwrap()
        .unwrap();
        let state: BalanceState = serde_json::from_str(&resolved.state_json).unwrap();
        assert!(
            resolved.as_of_sequence == -1 || state.balance == 75,
            "a current-version row must hold the whole history (75) or be absent, got \
             balance {} as of {}",
            state.balance,
            resolved.as_of_sequence
        );
    });
}

/// `a_version_bump_never_leaves_a_current_row_missing_history`, through
/// the partitioned catch-up (`Snapshot::PARTITION_COUNT` > 1), which
/// resets and folds rows the same way.
#[test]
fn a_version_bump_never_leaves_a_partitioned_row_missing_history() {
    runtime().block_on(async {
        let Some(pool) = test_pool().await else {
            return;
        };
        let bc = seed_bounded_context(&pool).await;
        let deposited = seed_event_type(&pool, &bc, "Deposited", "account").await;
        let withdrawn = seed_event_type(&pool, &bc, "Withdrawn", "account").await;
        let account = unique_name("account");
        let at = |version| PartitionedTestSnapshotDispatcher {
            inner: TestSnapshotDispatcher {
                tag_key: "account",
                version,
            },
            partition_count: 4,
        };
        insert_money_event(&pool, &bc, &deposited, "account", &account, 100).await;
        insert_money_event(&pool, &bc, &withdrawn, "account", &account, 30).await;
        db::catch_up_snapshots(&pool, &bc.name, &at(1))
            .await
            .unwrap();

        insert_money_event(&pool, &bc, &deposited, "account", &account, 5).await;
        for _ in 0..3 {
            db::catch_up_snapshots(&pool, &bc.name, &at(2))
                .await
                .unwrap();
        }

        let resolved = db::resolve_snapshot_context(
            &pool,
            &bc.name,
            &at(2),
            "Balance",
            &[tag("account", &account)],
        )
        .await
        .unwrap()
        .unwrap();
        let state: BalanceState = serde_json::from_str(&resolved.state_json).unwrap();
        assert!(
            resolved.as_of_sequence == -1 || state.balance == 75,
            "got balance {} as of {}",
            state.balance,
            resolved.as_of_sequence
        );
    });
}

/// docs/architecture.md §197: one tick folds up to 1000 events, 100 per
/// transaction. 250 events over seven accounts - new ones and ones a
/// previous tick already holds - take three chunks, and every row must
/// end with each of its events folded exactly once, as of its last one.
#[test]
fn a_chunked_catch_up_folds_every_event_once_across_chunks() {
    runtime().block_on(async {
        let Some(pool) = test_pool().await else {
            return;
        };
        let bc = seed_bounded_context(&pool).await;
        let deposited = seed_event_type(&pool, &bc, "Deposited", "account").await;
        let dispatcher = TestSnapshotDispatcher {
            tag_key: "account",
            version: 1,
        };
        let accounts: Vec<String> = (0..7).map(|_| unique_name("account")).collect();
        for account in &accounts[..3] {
            insert_money_event(&pool, &bc, &deposited, "account", account, 1000).await;
        }
        db::catch_up_snapshots(&pool, &bc.name, &dispatcher)
            .await
            .unwrap();

        let mut last = std::collections::HashMap::new();
        for i in 0..250 {
            let account = &accounts[i % accounts.len()];
            let seq = insert_money_event(&pool, &bc, &deposited, "account", account, 1).await;
            last.insert(account.clone(), seq);
        }
        db::catch_up_snapshots(&pool, &bc.name, &dispatcher)
            .await
            .unwrap();

        for (i, account) in accounts.iter().enumerate() {
            let resolved = db::resolve_snapshot_context(
                &pool,
                &bc.name,
                &dispatcher,
                "Balance",
                &[tag("account", account)],
            )
            .await
            .unwrap()
            .unwrap();
            let state: BalanceState = serde_json::from_str(&resolved.state_json).unwrap();
            let deposits = (250 / accounts.len() + usize::from(i < 250 % accounts.len())) as i64;
            let opening = if i < 3 { 1000 } else { 0 };
            assert_eq!(state.balance, opening + deposits, "balance of account {i}");
            assert_eq!(
                resolved.as_of_sequence, last[account],
                "position of account {i}"
            );
        }
    });
}

/// `TestSnapshotDispatcher`, failing to fold any `Poison` event.
struct PoisonedTestSnapshotDispatcher(TestSnapshotDispatcher);

impl SnapshotDispatcher for PoisonedTestSnapshotDispatcher {
    fn snapshot_names(&self, bounded_context: &str) -> Vec<&'static str> {
        self.0.snapshot_names(bounded_context)
    }

    fn tag_key(&self, bounded_context: &str, snapshot_name: &str) -> Option<&'static str> {
        self.0.tag_key(bounded_context, snapshot_name)
    }

    fn owner_tag_key(
        &self,
        bounded_context: &str,
        snapshot_name: &str,
    ) -> Option<Option<&'static str>> {
        self.0.owner_tag_key(bounded_context, snapshot_name)
    }

    fn version(&self, bounded_context: &str, snapshot_name: &str) -> Option<u64> {
        self.0.version(bounded_context, snapshot_name)
    }

    fn fold(
        &self,
        bounded_context: &str,
        snapshot_name: &str,
        state_json: &str,
        event: &Event,
    ) -> Option<skilj_core::error::Result<String>> {
        if event.event_type.name == "Poison" {
            return Some(Err(skilj_core::event_store::Error::PayloadDecodeFailed(
                "poison".to_string(),
            )
            .into()));
        }
        self.0
            .fold(bounded_context, snapshot_name, state_json, event)
    }

    fn default_state(&self, bounded_context: &str, snapshot_name: &str) -> Option<String> {
        self.0.default_state(bounded_context, snapshot_name)
    }
}

/// docs/architecture.md §197: with one transaction per event, an event
/// whose fold fails left every event before it committed. A chunk keeps
/// that: the events before the failing one are folded again on their
/// own and committed, and the error is returned.
#[test]
fn a_failing_event_mid_chunk_keeps_the_progress_before_it() {
    runtime().block_on(async {
        let Some(pool) = test_pool().await else {
            return;
        };
        let bc = seed_bounded_context(&pool).await;
        let deposited = seed_event_type(&pool, &bc, "Deposited", "account").await;
        let poison = seed_event_type(&pool, &bc, "Poison", "account").await;
        let dispatcher = PoisonedTestSnapshotDispatcher(TestSnapshotDispatcher {
            tag_key: "account",
            version: 1,
        });
        let account = unique_name("account");
        let other = unique_name("account");
        insert_money_event(&pool, &bc, &deposited, "account", &account, 10).await;
        insert_money_event(&pool, &bc, &deposited, "account", &other, 7).await;
        let before = insert_money_event(&pool, &bc, &deposited, "account", &account, 5).await;
        insert_money_event(&pool, &bc, &poison, "account", &account, 0).await;
        insert_money_event(&pool, &bc, &deposited, "account", &account, 1).await;

        db::catch_up_snapshots(&pool, &bc.name, &dispatcher)
            .await
            .expect_err("the poison event fails its fold");

        let resolved = db::resolve_snapshot_context(
            &pool,
            &bc.name,
            &dispatcher,
            "Balance",
            &[tag("account", &account)],
        )
        .await
        .unwrap()
        .unwrap();
        let state: BalanceState = serde_json::from_str(&resolved.state_json).unwrap();
        assert_eq!(state.balance, 15);
        assert_eq!(resolved.as_of_sequence, before);
        let resolved = db::resolve_snapshot_context(
            &pool,
            &bc.name,
            &dispatcher,
            "Balance",
            &[tag("account", &other)],
        )
        .await
        .unwrap()
        .unwrap();
        let state: BalanceState = serde_json::from_str(&resolved.state_json).unwrap();
        assert_eq!(state.balance, 7);
    });
}

/// `insert_money_event` with the event's tags given in full, so one event
/// can carry several values of the snapshot's tag key.
async fn insert_tagged_event(
    pool: &Pool,
    bc: &BoundedContext,
    et: &EventType,
    tags: Vec<Tag>,
    amount: i64,
) -> i64 {
    let seq = db::next_sequence(pool, &bc.name).await.unwrap();
    let e = Event {
        bounded_context: bc.clone(),
        event_type: et.clone(),
        payload: serde_json::json!({ "amount": amount }).to_string(),
        metadata: Metadata {
            r#type: et.name.clone(),
            version: et.schema_version,
            client_id: "test".to_string(),
            created_at: test_now(),
            correlation_id: None,
            causation_id: None,
        },
        sequence: seq,
        tags,
        encryption_keys: Vec::new(),
        origin: EventOrigin::DirectlyCreated,
    };
    db::insert_event(pool, &e, None).await.unwrap();
    seq
}

/// A `VERSION` bump refolds a row over its whole history, read a page of
/// 1000 events at a time from `event_tags`, one row per tag. Here every
/// event carries two values of the snapshot's key - a transfer between
/// two accounts - so the history has twice as many tag rows as events.
/// Counting rows ended the paging after the first page, and the rows were
/// marked current while missing the rest. An event folds into every
/// value of the key it carries (docs/architecture.md §202), so each
/// account holds every transfer, whichever it lists first.
#[test]
fn a_version_bump_refolds_every_page_when_events_carry_two_values() {
    runtime().block_on(async {
        let Some(pool) = test_pool().await else {
            return;
        };
        let bc = seed_bounded_context(&pool).await;
        let transferred = seed_event_type(&pool, &bc, "Deposited", "account").await;
        let a = unique_name("account");
        let b = unique_name("account");
        let at = |version| TestSnapshotDispatcher {
            tag_key: "account",
            version,
        };
        for i in 0..1200 {
            let tags = if i % 2 == 0 {
                vec![tag("account", &a), tag("account", &b)]
            } else {
                vec![tag("account", &b), tag("account", &a)]
            };
            insert_tagged_event(&pool, &bc, &transferred, tags, 1).await;
        }
        for _ in 0..3 {
            db::catch_up_snapshots(&pool, &bc.name, &at(1))
                .await
                .unwrap();
        }

        insert_tagged_event(
            &pool,
            &bc,
            &transferred,
            vec![tag("account", &a), tag("account", &b)],
            1,
        )
        .await;
        let last = insert_tagged_event(
            &pool,
            &bc,
            &transferred,
            vec![tag("account", &b), tag("account", &a)],
            1,
        )
        .await;
        for _ in 0..3 {
            db::catch_up_snapshots(&pool, &bc.name, &at(2))
                .await
                .unwrap();
        }

        for account in [&a, &b] {
            let resolved = db::resolve_snapshot_context(
                &pool,
                &bc.name,
                &at(2),
                "Balance",
                &[tag("account", account)],
            )
            .await
            .unwrap()
            .unwrap();
            let state: BalanceState = serde_json::from_str(&resolved.state_json).unwrap();
            assert_eq!(state.balance, 1202, "every event carrying it");
            assert!(resolved.as_of_sequence >= last - 1);
        }
    });
}

/// A chunk can fail at a later event before an earlier one: a new row's
/// history is refolded before the other rows are folded, so its failing
/// event is met first. The run before the later failure then fails again
/// at the earlier one, and is shortened again, so the events before the
/// earliest failure still commit (docs/architecture.md §200). Here `a` is
/// new and fails at index 10, `b` is held and fails at index 5.
#[test]
fn the_earliest_of_two_failing_events_bounds_the_committed_progress() {
    runtime().block_on(async {
        let Some(pool) = test_pool().await else {
            return;
        };
        let bc = seed_bounded_context(&pool).await;
        let deposited = seed_event_type(&pool, &bc, "Deposited", "account").await;
        let poison = seed_event_type(&pool, &bc, "Poison", "account").await;
        let dispatcher = PoisonedTestSnapshotDispatcher(TestSnapshotDispatcher {
            tag_key: "account",
            version: 1,
        });
        let a = unique_name("account");
        let b = unique_name("account");
        insert_money_event(&pool, &bc, &deposited, "account", &b, 100).await;
        db::catch_up_snapshots(&pool, &bc.name, &dispatcher)
            .await
            .unwrap();

        let mut sequences = Vec::new();
        for (i, (account, event_type)) in [
            (&b, &deposited),
            (&a, &deposited),
            (&b, &deposited),
            (&a, &deposited),
            (&b, &deposited),
            (&b, &poison),
            (&a, &deposited),
            (&a, &deposited),
            (&a, &deposited),
            (&a, &deposited),
            (&a, &poison),
            (&a, &deposited),
        ]
        .into_iter()
        .enumerate()
        {
            sequences.push(
                insert_money_event(&pool, &bc, event_type, "account", account, i as i64 + 1).await,
            );
        }

        db::catch_up_snapshots(&pool, &bc.name, &dispatcher)
            .await
            .expect_err("the poison events fail their folds");

        let balance = |account: String| {
            let pool = pool.clone();
            let bc = bc.name.clone();
            let dispatcher = &dispatcher;
            async move {
                let resolved = db::resolve_snapshot_context(
                    &pool,
                    &bc,
                    dispatcher,
                    "Balance",
                    &[tag("account", &account)],
                )
                .await
                .unwrap()
                .unwrap();
                let state: BalanceState = serde_json::from_str(&resolved.state_json).unwrap();
                (state.balance, resolved.as_of_sequence)
            }
        };
        assert_eq!(balance(b.clone()).await, (100 + 1 + 3 + 5, sequences[4]));
        assert_eq!(balance(a.clone()).await, (2 + 4, sequences[3]));
    });
}

async fn one_conn_pool(pool: &Pool) -> Pool {
    db::PgPoolOptions::new()
        .max_connections(1)
        .connect_with((*pool.connect_options()).clone())
        .await
        .unwrap()
}

async fn table_stats(pool: &Pool, bc_name: &str, table: &str) -> (i64, i64, i64) {
    sqlx::query("SELECT pg_stat_force_next_flush()")
        .execute(pool)
        .await
        .unwrap();
    let row: Option<(i64, i64, i64)> = sqlx::query_as(
        "SELECT COALESCE(seq_scan, 0)::bigint + COALESCE(idx_scan, 0)::bigint, \
         COALESCE(n_tup_ins, 0)::bigint, COALESCE(n_tup_upd, 0)::bigint \
         FROM pg_stat_user_tables WHERE schemaname = $1 AND relname = $2",
    )
    .bind(format!("bc_{bc_name}"))
    .bind(table)
    .fetch_optional(pool)
    .await
    .unwrap();
    row.unwrap_or((0, 0, 0))
}

#[test]
fn partitioned_snapshot_idle_fast_path_and_convergence() {
    runtime().block_on(async {
        let Some(pool) = test_pool().await else {
            return;
        };
        let pool1 = one_conn_pool(&pool).await;
        let bc = seed_bounded_context(&pool1).await;
        let deposited = seed_event_type(&pool1, &bc, "Deposited", "account").await;
        let dispatcher = PartitionedTestSnapshotDispatcher {
            inner: TestSnapshotDispatcher {
                tag_key: "account",
                version: 1,
            },
            partition_count: 4,
        };

        // 1. Empty context: 0 scans/writes on snapshot_partition_progress and 0 writes on snapshot_progress.
        let before_part = table_stats(&pool1, &bc.name, "snapshot_partition_progress").await;
        let before_prog = table_stats(&pool1, &bc.name, "snapshot_progress").await;
        for _ in 0..3 {
            db::catch_up_snapshots(&pool1, &bc.name, &dispatcher)
                .await
                .unwrap();
        }
        assert_eq!(
            table_stats(&pool1, &bc.name, "snapshot_partition_progress").await,
            before_part
        );
        let after_prog = table_stats(&pool1, &bc.name, "snapshot_progress").await;
        assert_eq!((after_prog.1, after_prog.2), (before_prog.1, before_prog.2));
        assert!(after_prog.0 - before_prog.0 <= 3);

        // 2. Fold an event, then idle ticks skip cleanly.
        let account = unique_name("account");
        let first_seq = insert_money_event(&pool1, &bc, &deposited, "account", &account, 10).await;
        db::catch_up_snapshots(&pool1, &bc.name, &dispatcher)
            .await
            .unwrap();
        let schema = format!("\"bc_{}\"", bc.name);
        let prog_seq: i64 = sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
            "SELECT caught_up_to FROM {schema}.snapshot_progress WHERE snapshot_name = 'Balance'"
        )))
        .fetch_one(&pool1)
        .await
        .unwrap();
        assert_eq!(prog_seq, first_seq);

        let before_part = table_stats(&pool1, &bc.name, "snapshot_partition_progress").await;
        let before_prog = table_stats(&pool1, &bc.name, "snapshot_progress").await;
        for _ in 0..3 {
            db::catch_up_snapshots(&pool1, &bc.name, &dispatcher)
                .await
                .unwrap();
        }
        assert_eq!(
            table_stats(&pool1, &bc.name, "snapshot_partition_progress").await,
            before_part
        );
        let after_prog = table_stats(&pool1, &bc.name, "snapshot_progress").await;
        assert_eq!((after_prog.1, after_prog.2), (before_prog.1, before_prog.2));
        assert!(after_prog.0 - before_prog.0 <= 3);

        // 3. Lagging parent rollup converges when partition progress already equals latest.
        sqlx::query(sqlx::AssertSqlSafe(format!(
            "UPDATE {schema}.snapshot_progress SET caught_up_to = -1 WHERE snapshot_name = 'Balance'"
        )))
        .execute(&pool1)
        .await
        .unwrap();
        db::catch_up_snapshots(&pool1, &bc.name, &dispatcher)
            .await
            .unwrap();
        let prog_seq: i64 = sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
            "SELECT caught_up_to FROM {schema}.snapshot_progress WHERE snapshot_name = 'Balance'"
        )))
        .fetch_one(&pool1)
        .await
        .unwrap();
        assert_eq!(prog_seq, first_seq);

        // 4. Raising PARTITION_COUNT from 1 to 4: idle skips, active seeds missing partitions at parent_caught_up.
        let bc2 = seed_bounded_context(&pool1).await;
        let dep2 = seed_event_type(&pool1, &bc2, "Deposited", "account").await;
        let acc2 = unique_name("account");
        insert_money_event(&pool1, &bc2, &dep2, "account", &acc2, 40).await;
        let prev = insert_money_event(&pool1, &bc2, &dep2, "account", &acc2, 60).await;
        let single = PartitionedTestSnapshotDispatcher {
            inner: TestSnapshotDispatcher {
                tag_key: "account",
                version: 1,
            },
            partition_count: 1,
        };
        db::catch_up_snapshots(&pool1, &bc2.name, &single)
            .await
            .unwrap();
        let before_part2 = table_stats(&pool1, &bc2.name, "snapshot_partition_progress").await;
        db::catch_up_snapshots(&pool1, &bc2.name, &dispatcher)
            .await
            .unwrap();
        assert_eq!(
            table_stats(&pool1, &bc2.name, "snapshot_partition_progress").await,
            before_part2
        );

        let next = insert_money_event(&pool1, &bc2, &dep2, "account", &acc2, 7).await;
        db::catch_up_snapshots(&pool1, &bc2.name, &dispatcher)
            .await
            .unwrap();
        let resolved = db::resolve_snapshot_context(
            &pool1,
            &bc2.name,
            &dispatcher,
            "Balance",
            &[tag("account", &acc2)],
        )
        .await
        .unwrap()
        .unwrap();
        let state: BalanceState = serde_json::from_str(&resolved.state_json).unwrap();
        assert_eq!(state.balance, 107);
        assert_eq!(resolved.as_of_sequence, next);
        let schema2 = format!("\"bc_{}\"", bc2.name);
        let part_seqs: Vec<i64> = sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
            "SELECT caught_up_to FROM {schema2}.snapshot_partition_progress \
             WHERE snapshot_name = 'Balance' ORDER BY partition_index"
        )))
        .fetch_all(&pool1)
        .await
        .unwrap();
        assert_eq!(part_seqs, vec![next; 4]);
        let _ = prev;
    });
}

struct OwnerSnapshotDispatcher {
    version: u64,
    owner_tag_key: Option<&'static str>,
}

impl SnapshotDispatcher for OwnerSnapshotDispatcher {
    fn snapshot_names(&self, _bounded_context: &str) -> Vec<&'static str> {
        vec!["Balance"]
    }

    fn tag_key(&self, _bounded_context: &str, snapshot_name: &str) -> Option<&'static str> {
        (snapshot_name == "Balance").then_some("account")
    }

    fn owner_tag_key(
        &self,
        _bounded_context: &str,
        snapshot_name: &str,
    ) -> Option<Option<&'static str>> {
        (snapshot_name == "Balance").then_some(self.owner_tag_key)
    }

    fn version(&self, _bounded_context: &str, snapshot_name: &str) -> Option<u64> {
        (snapshot_name == "Balance").then_some(self.version)
    }

    fn fold(
        &self,
        bounded_context: &str,
        snapshot_name: &str,
        state_json: &str,
        event: &Event,
    ) -> Option<skilj_core::error::Result<String>> {
        TestSnapshotDispatcher {
            tag_key: "account",
            version: self.version,
        }
        .fold(bounded_context, snapshot_name, state_json, event)
    }

    fn default_state(&self, _bounded_context: &str, snapshot_name: &str) -> Option<String> {
        (snapshot_name == "Balance")
            .then(|| serde_json::to_string(&BalanceState::default()).unwrap())
    }
}

#[test]
fn snapshot_folds_are_single_write_and_enforce_option_b_version_and_sequence_guards() {
    runtime().block_on(async {
        let Some(pool) = test_pool().await else {
            return;
        };
        let pool1 = one_conn_pool(&pool).await;

        for partitioned in [false, true] {
            let bc = seed_bounded_context(&pool1).await;
            let deposited = seed_event_type(&pool1, &bc, "Deposited", "account").await;
            let doubted = seed_event_type(
                &pool1,
                &bc,
                skilj_core::retraction::DOUBTED_EVENT_TYPE,
                "account",
            )
            .await;
            let account = unique_name("account");
            let schema = format!("\"bc_{}\"", bc.name);
            let make_disp = |version: u64| -> Box<dyn SnapshotDispatcher> {
                if partitioned {
                    Box::new(PartitionedTestSnapshotDispatcher {
                        inner: TestSnapshotDispatcher {
                            tag_key: "account",
                            version,
                        },
                        partition_count: 4,
                    })
                } else {
                    Box::new(TestSnapshotDispatcher {
                        tag_key: "account",
                        version,
                    })
                }
            };

            // New key -> (1 ins, 0 upd)
            insert_money_event(&pool1, &bc, &deposited, "account", &account, 100).await;
            let before = table_stats(&pool1, &bc.name, "snapshots").await;
            db::catch_up_snapshots(&pool1, &bc.name, &*make_disp(1))
                .await
                .unwrap();
            let after = table_stats(&pool1, &bc.name, "snapshots").await;
            assert_eq!((after.1 - before.1, after.2 - before.2), (1, 0), "partitioned={partitioned}");

            // Existing key -> (0 ins, 1 upd) and ctid advances by 1 slot
            let ctid1: String = sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
                "SELECT ctid::text FROM {schema}.snapshots WHERE snapshot_name = 'Balance' AND tag_value = $1"
            )))
            .bind(&account)
            .fetch_one(&pool1)
            .await
            .unwrap();
            let seq1 = insert_money_event(&pool1, &bc, &deposited, "account", &account, 50).await;
            let before = table_stats(&pool1, &bc.name, "snapshots").await;
            db::catch_up_snapshots(&pool1, &bc.name, &*make_disp(1))
                .await
                .unwrap();
            let after = table_stats(&pool1, &bc.name, "snapshots").await;
            assert_eq!((after.1 - before.1, after.2 - before.2), (0, 1), "partitioned={partitioned}");
            let ctid2: String = sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
                "SELECT ctid::text FROM {schema}.snapshots WHERE snapshot_name = 'Balance' AND tag_value = $1"
            )))
            .bind(&account)
            .fetch_one(&pool1)
            .await
            .unwrap();
            assert_ne!(ctid1, ctid2);

            // Already-folded key (progress behind snapshots.as_of_sequence) -> (0 ins, 0 upd)
            sqlx::query(sqlx::AssertSqlSafe(format!(
                "UPDATE {schema}.snapshot_progress SET caught_up_to = $1 WHERE snapshot_name = 'Balance'"
            )))
            .bind(seq1 - 1)
            .execute(&pool1)
            .await
            .unwrap();
            if partitioned {
                sqlx::query(sqlx::AssertSqlSafe(format!(
                    "UPDATE {schema}.snapshot_partition_progress SET caught_up_to = $1 WHERE snapshot_name = 'Balance'"
                )))
                .bind(seq1 - 1)
                .execute(&pool1)
                .await
                .unwrap();
            }
            let before = table_stats(&pool1, &bc.name, "snapshots").await;
            db::catch_up_snapshots(&pool1, &bc.name, &*make_disp(1))
                .await
                .unwrap();
            let after = table_stats(&pool1, &bc.name, "snapshots").await;
            assert_eq!((after.1 - before.1, after.2 - before.2), (0, 0), "partitioned={partitioned}");
            let ctid3: String = sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
                "SELECT ctid::text FROM {schema}.snapshots WHERE snapshot_name = 'Balance' AND tag_value = $1"
            )))
            .bind(&account)
            .fetch_one(&pool1)
            .await
            .unwrap();
            assert_eq!(ctid2, ctid3);

            // Doubt event advances as_of_sequence in (0 ins, 1 upd) without changing balance
            let doubt_seq = insert_tagged_event(
                &pool1,
                &bc,
                &doubted,
                vec![tag("account", &account)],
                999,
            )
            .await;
            let before = table_stats(&pool1, &bc.name, "snapshots").await;
            db::catch_up_snapshots(&pool1, &bc.name, &*make_disp(1))
                .await
                .unwrap();
            let after = table_stats(&pool1, &bc.name, "snapshots").await;
            assert_eq!((after.1 - before.1, after.2 - before.2), (0, 1), "doubt write");
            let resolved_doubt = db::resolve_snapshot_context(
                &pool1,
                &bc.name,
                &*make_disp(1),
                "Balance",
                &[tag("account", &account)],
            )
            .await
            .unwrap()
            .unwrap();
            let state_doubt: BalanceState = serde_json::from_str(&resolved_doubt.state_json).unwrap();
            assert_eq!(state_doubt.balance, 150);
            assert_eq!(resolved_doubt.as_of_sequence, doubt_seq);

            // Version bump 1 -> 2 refolds in (0 ins, 1 upd)
            insert_money_event(&pool1, &bc, &deposited, "account", &account, 25).await;
            let before = table_stats(&pool1, &bc.name, "snapshots").await;
            db::catch_up_snapshots(&pool1, &bc.name, &*make_disp(2))
                .await
                .unwrap();
            let after = table_stats(&pool1, &bc.name, "snapshots").await;
            assert_eq!((after.1 - before.1, after.2 - before.2), (0, 1), "v1->v2 bump");
            let resolved_v2 = db::resolve_snapshot_context(
                &pool1,
                &bc.name,
                &*make_disp(2),
                "Balance",
                &[tag("account", &account)],
            )
            .await
            .unwrap()
            .unwrap();
            let state_v2: BalanceState = serde_json::from_str(&resolved_v2.state_json).unwrap();
            assert_eq!(state_v2.balance, 175);

            // Option B permanent rollback 2 -> 1 resets and persists at version 1 in (0 ins, 1 upd), no loop when idle
            let seq_rb = insert_money_event(&pool1, &bc, &deposited, "account", &account, 5).await;
            let before = table_stats(&pool1, &bc.name, "snapshots").await;
            db::catch_up_snapshots(&pool1, &bc.name, &*make_disp(1))
                .await
                .unwrap();
            let after = table_stats(&pool1, &bc.name, "snapshots").await;
            assert_eq!((after.1 - before.1, after.2 - before.2), (0, 1), "v2->v1 rollback");
            let resolved_rb = db::resolve_snapshot_context(
                &pool1,
                &bc.name,
                &*make_disp(1),
                "Balance",
                &[tag("account", &account)],
            )
            .await
            .unwrap()
            .unwrap();
            let state_rb: BalanceState = serde_json::from_str(&resolved_rb.state_json).unwrap();
            assert_eq!(state_rb.balance, 180);
            assert_eq!(resolved_rb.as_of_sequence, seq_rb);

            let before = table_stats(&pool1, &bc.name, "snapshots").await;
            db::catch_up_snapshots(&pool1, &bc.name, &*make_disp(1))
                .await
                .unwrap();
            let after = table_stats(&pool1, &bc.name, "snapshots").await;
            assert_eq!((after.1 - before.1, after.2 - before.2), (0, 0), "post-rollback idle tick");
        }

        // Owner preservation on version bump and clear when OWNER_TAG_KEY removed
        let bc_own = seed_bounded_context(&pool1).await;
        let dep_own = seed_event_type(&pool1, &bc_own, "Deposited", "account").await;
        let acc_own = unique_name("account");
        insert_tagged_event(
            &pool1,
            &bc_own,
            &dep_own,
            vec![tag("account", &acc_own), tag("company", "acme")],
            10,
        )
        .await;
        insert_tagged_event(&pool1, &bc_own, &dep_own, vec![tag("account", &acc_own)], 5).await;
        db::catch_up_snapshots(
            &pool1,
            &bc_own.name,
            &OwnerSnapshotDispatcher {
                version: 1,
                owner_tag_key: Some("company"),
            },
        )
        .await
        .unwrap();
        let (_, owner1) = db::get_snapshot_state_and_owner(
            &pool1,
            &bc_own.name,
            "Balance",
            "account",
            &acc_own,
        )
        .await
        .unwrap()
        .unwrap();
        assert_eq!(owner1.as_deref(), Some("acme"));

        // Version bump with non-owner event still re-derives "acme" from history.
        insert_tagged_event(&pool1, &bc_own, &dep_own, vec![tag("account", &acc_own)], 3).await;
        db::catch_up_snapshots(
            &pool1,
            &bc_own.name,
            &OwnerSnapshotDispatcher {
                version: 2,
                owner_tag_key: Some("company"),
            },
        )
        .await
        .unwrap();
        let ((ver2, _, _, _), owner2) = db::get_snapshot_state_and_owner(
            &pool1,
            &bc_own.name,
            "Balance",
            "account",
            &acc_own,
        )
        .await
        .unwrap()
        .unwrap();
        assert_eq!(ver2, 2);
        assert_eq!(owner2.as_deref(), Some("acme"));

        // Version bump removing owner_tag_key clears owner cleanly.
        insert_tagged_event(&pool1, &bc_own, &dep_own, vec![tag("account", &acc_own)], 2).await;
        db::catch_up_snapshots(
            &pool1,
            &bc_own.name,
            &OwnerSnapshotDispatcher {
                version: 3,
                owner_tag_key: None,
            },
        )
        .await
        .unwrap();
        let ((ver3, _, _, _), owner3) = db::get_snapshot_state_and_owner(
            &pool1,
            &bc_own.name,
            "Balance",
            "account",
            &acc_own,
        )
        .await
        .unwrap()
        .unwrap();
        assert_eq!(ver3, 3);
        assert_eq!(owner3, None);
    });
}

struct BlockingSnapshotDispatcher {
    armed: std::sync::atomic::AtomicBool,
    arrived: (std::sync::Mutex<bool>, std::sync::Condvar),
    release: (std::sync::Mutex<bool>, std::sync::Condvar),
}

impl BlockingSnapshotDispatcher {
    fn new() -> Self {
        Self {
            armed: std::sync::atomic::AtomicBool::new(true),
            arrived: (std::sync::Mutex::new(false), std::sync::Condvar::new()),
            release: (std::sync::Mutex::new(false), std::sync::Condvar::new()),
        }
    }

    fn wait_until_arrived(&self) {
        let (lock, cvar) = &self.arrived;
        let guard = lock.lock().unwrap();
        let (guard, timeout) = cvar
            .wait_timeout_while(guard, std::time::Duration::from_secs(10), |a| !*a)
            .unwrap();
        assert!(
            !timeout.timed_out() && *guard,
            "snapshot fold never entered fold()"
        );
    }

    fn release(&self) {
        let (lock, cvar) = &self.release;
        *lock.lock().unwrap() = true;
        cvar.notify_all();
    }
}

impl SnapshotDispatcher for BlockingSnapshotDispatcher {
    fn snapshot_names(&self, _bounded_context: &str) -> Vec<&'static str> {
        vec!["Balance"]
    }

    fn tag_key(&self, _bounded_context: &str, snapshot_name: &str) -> Option<&'static str> {
        (snapshot_name == "Balance").then_some("account")
    }

    fn owner_tag_key(
        &self,
        _bounded_context: &str,
        snapshot_name: &str,
    ) -> Option<Option<&'static str>> {
        (snapshot_name == "Balance").then_some(None)
    }

    fn version(&self, _bounded_context: &str, snapshot_name: &str) -> Option<u64> {
        (snapshot_name == "Balance").then_some(1)
    }

    fn fold(
        &self,
        bounded_context: &str,
        snapshot_name: &str,
        state_json: &str,
        event: &Event,
    ) -> Option<skilj_core::error::Result<String>> {
        if snapshot_name == "Balance" && self.armed.swap(false, std::sync::atomic::Ordering::SeqCst)
        {
            {
                let (lock, cvar) = &self.arrived;
                *lock.lock().unwrap() = true;
                cvar.notify_all();
            }
            tokio::task::block_in_place(|| {
                let (lock, cvar) = &self.release;
                let guard = lock.lock().unwrap();
                let (_guard, timeout) = cvar
                    .wait_timeout_while(guard, std::time::Duration::from_secs(15), |released| {
                        !*released
                    })
                    .unwrap();
                assert!(!timeout.timed_out(), "timed out waiting for release");
            });
        }
        TestSnapshotDispatcher {
            tag_key: "account",
            version: 1,
        }
        .fold(bounded_context, snapshot_name, state_json, event)
    }

    fn default_state(&self, _bounded_context: &str, snapshot_name: &str) -> Option<String> {
        (snapshot_name == "Balance")
            .then(|| serde_json::to_string(&BalanceState::default()).unwrap())
    }
}

#[test]
fn concurrent_stale_snapshot_insert_never_overwrites_higher_as_of_sequence() {
    let Some(shared_pool) = runtime().block_on(test_pool()) else {
        return;
    };
    let dedicated_rt = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(4)
        .enable_all()
        .build()
        .unwrap();
    dedicated_rt.block_on(async {
        let pool = db::PgPoolOptions::new()
            .max_connections(8)
            .connect_with((*shared_pool.connect_options()).clone())
            .await
            .unwrap();
        let bc = seed_bounded_context(&pool).await;
        let deposited = seed_event_type(&pool, &bc, "Deposited", "account").await;
        let account = unique_name("account");
        insert_money_event(&pool, &bc, &deposited, "account", &account, 100).await;

        let blocker = std::sync::Arc::new(BlockingSnapshotDispatcher::new());
        let stale_task = tokio::spawn({
            let pool = pool.clone();
            let bc_name = bc.name.clone();
            let blocker = blocker.clone();
            async move { db::catch_up_snapshots(&pool, &bc_name, &*blocker).await }
        });

        tokio::task::spawn_blocking({
            let blocker = blocker.clone();
            move || blocker.wait_until_arrived()
        })
        .await
        .unwrap();

        let seq1 = insert_money_event(&pool, &bc, &deposited, "account", &account, 50).await;
        let current_disp = TestSnapshotDispatcher {
            tag_key: "account",
            version: 1,
        };
        db::catch_up_snapshots(&pool, &bc.name, &current_disp)
            .await
            .unwrap();

        blocker.release();
        stale_task.await.unwrap().unwrap();

        let resolved = db::resolve_snapshot_context(
            &pool,
            &bc.name,
            &current_disp,
            "Balance",
            &[tag("account", &account)],
        )
        .await
        .unwrap()
        .unwrap();
        let state: BalanceState = serde_json::from_str(&resolved.state_json).unwrap();
        assert_eq!(state.balance, 150, "stale write overwrote newer snapshot");
        assert_eq!(resolved.as_of_sequence, seq1);
    });
}
