//! Tests for retraction x snapshot owner interaction
//! (docs/architecture.md §235, §276): when a retraction triggers a
//! snapshot row's reset + refold, the refold re-derives `owner` from
//! surviving history. The upsert must treat a refold's derived `owner`
//! — `None` included — as authoritative, not as "unknown" (which would
//! resurrect a stale pre-retraction owner via `COALESCE`).
//!
//! Modeled on `snapshot_owner_scoping.rs` — same `TestSnapshotDispatcher`
//! and provisioning harness, plus a retraction event type and insertion
//! helper that writes a retraction the way the store does (target's
//! tags copied, `RETRACTS_TAG_KEY` added).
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
use skilj_core::retraction::{
    RetractionGround, RetractionPayload, RETRACTED_EVENT_TYPE, RETRACTS_TAG_KEY,
};
use skilj_core::shared::{generate_token_id, Metadata, Tag, TagMapping};

#[derive(Debug, Default, Serialize, Deserialize)]
struct TotalState {
    total: i64,
}

/// One registered snapshot, `"Total"`, keyed by `"account"` — same
/// dispatcher as `snapshot_owner_scoping.rs`, so an owner-scoped and an
/// unscoped dispatcher can be constructed over the same stored data.
struct TestSnapshotDispatcher {
    owner_tag_key: Option<&'static str>,
}

impl SnapshotDispatcher for TestSnapshotDispatcher {
    fn snapshot_names(&self, _bounded_context: &str) -> Vec<&'static str> {
        vec!["Total"]
    }

    fn tag_key(&self, _bounded_context: &str, snapshot_name: &str) -> Option<&'static str> {
        (snapshot_name == "Total").then_some("account")
    }

    fn owner_tag_key(
        &self,
        _bounded_context: &str,
        snapshot_name: &str,
    ) -> Option<Option<&'static str>> {
        (snapshot_name == "Total").then_some(self.owner_tag_key)
    }

    fn version(&self, _bounded_context: &str, snapshot_name: &str) -> Option<u64> {
        (snapshot_name == "Total").then_some(1)
    }

    fn fold(
        &self,
        _bounded_context: &str,
        snapshot_name: &str,
        state_json: &str,
        event: &Event,
    ) -> Option<skilj_core::error::Result<String>> {
        if snapshot_name != "Total" {
            return None;
        }
        let mut state: TotalState = match serde_json::from_str(state_json) {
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
        state.total += amount;
        Some(Ok(serde_json::to_string(&state).unwrap()))
    }

    fn default_state(&self, _bounded_context: &str, snapshot_name: &str) -> Option<String> {
        (snapshot_name == "Total").then(|| serde_json::to_string(&TotalState::default()).unwrap())
    }
}

// --- provisioning: same harness as snapshot_owner_scoping.rs ---

struct TestDb {
    pool: Pool,
}

static TEST_DB: tokio::sync::OnceCell<Option<TestDb>> = tokio::sync::OnceCell::const_new();

fn runtime() -> &'static tokio::runtime::Runtime {
    static RUNTIME: std::sync::OnceLock<tokio::runtime::Runtime> = std::sync::OnceLock::new();
    RUNTIME.get_or_init(|| {
        tokio::runtime::Runtime::new()
            .expect("failed to build a tokio runtime for retraction_owner_repro tests")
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
    let url = skilj_test_support::database_url("skilj_retraction_owner_repro_test").await?;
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

async fn seed_deposit_event_type(pool: &Pool, bc: &BoundedContext) -> EventType {
    let et = EventType {
        bounded_context: bc.clone(),
        name: "Deposited".to_string(),
        schema: r#"{"properties":{"account_id":{"type":"string"},"company_id":{"type":"string"},"amount":{"type":"integer"}}}"#
            .to_string(),
        schema_version: 1,
        tag_mappings: vec![
            TagMapping {
                key: "account".to_string(),
                field: "account_id".to_string(),
                blind: false,
            },
            TagMapping {
                key: "company".to_string(),
                field: "company_id".to_string(),
                blind: false,
            },
        ],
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

/// Registers the built-in retraction event type with the schema
/// [`retraction_schema`] returns — the same shape the store registers it
/// with.
async fn seed_retraction_event_type(pool: &Pool, bc: &BoundedContext) -> EventType {
    let et = EventType {
        bounded_context: bc.clone(),
        name: RETRACTED_EVENT_TYPE.to_string(),
        schema: serde_json::to_string(&skilj_core::retraction::retraction_schema()).unwrap(),
        schema_version: 1,
        tag_mappings: Vec::new(),
        owner_tag_key: None,
        sensitive_fields: Vec::new(),
        private_fields: Vec::new(),
        blob_fields: Vec::new(),
        external_creation_allowed: false,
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

/// Inserts a deposit event tagged `account` and optionally `company`,
/// returning its sequence.
async fn insert_deposit(
    pool: &Pool,
    bc: &BoundedContext,
    et: &EventType,
    account: &str,
    company: Option<&str>,
    amount: i64,
) -> i64 {
    let seq = db::next_sequence(pool, &bc.name).await.unwrap();
    let mut tags = vec![Tag {
        key: "account".to_string(),
        value: Some(account.to_string()),
    }];
    if let Some(company) = company {
        tags.push(Tag {
            key: "company".to_string(),
            value: Some(company.to_string()),
        });
    }
    let e = Event {
        bounded_context: bc.clone(),
        event_type: et.clone(),
        payload: serde_json::json!({
            "account_id": account,
            "company_id": company,
            "amount": amount,
        })
        .to_string(),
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

/// Inserts a retraction of `target_seq`, carrying the target's tags plus
/// `RETRACTS_TAG_KEY` — the same shape the store writes when a command's
/// decision emits [`retract`].
async fn insert_retraction(
    pool: &Pool,
    bc: &BoundedContext,
    retraction_et: &EventType,
    target_seq: i64,
    target_tags: Vec<Tag>,
) {
    let seq = db::next_sequence(pool, &bc.name).await.unwrap();
    let payload = RetractionPayload {
        position: target_seq,
        ground: RetractionGround::WrongDataSubmitted,
        reason: "test retraction".to_string(),
        retracted_event_type: Some("Deposited".to_string()),
        owner: None,
    };
    let mut tags = target_tags;
    tags.push(Tag {
        key: RETRACTS_TAG_KEY.to_string(),
        value: Some(target_seq.to_string()),
    });
    let e = Event {
        bounded_context: bc.clone(),
        event_type: retraction_et.clone(),
        payload: serde_json::to_string(&payload).unwrap(),
        metadata: Metadata {
            r#type: retraction_et.name.clone(),
            version: retraction_et.schema_version,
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
}

// ---------------------------------------------------------------------
// Tests
// ---------------------------------------------------------------------

/// The bug report's exact scenario: retracting the only event that
/// carried the owner tag must clear `owner` to `NULL` (fail closed), not
/// resurrect the stale pre-retraction value via `COALESCE`.
#[test]
fn retraction_of_the_only_owner_event_leaves_a_stale_owner() {
    runtime().block_on(async {
        let Some(pool) = test_pool().await else {
            return;
        };
        let bc = seed_bounded_context(&pool).await;
        let deposit_et = seed_deposit_event_type(&pool, &bc).await;
        let retraction_et = seed_retraction_event_type(&pool, &bc).await;
        let dispatcher = TestSnapshotDispatcher {
            owner_tag_key: Some("company"),
        };
        let account = unique_name("account");

        let deposit_seq =
            insert_deposit(&pool, &bc, &deposit_et, &account, Some("company-x"), 100).await;

        db::catch_up_snapshots(&pool, &bc.name, &dispatcher)
            .await
            .unwrap();

        let ((_, _, state_json, _), owner) =
            db::get_snapshot_state_and_owner(&pool, &bc.name, "Total", "account", &account)
                .await
                .unwrap()
                .unwrap();
        let state: TotalState = serde_json::from_str(&state_json).unwrap();
        assert_eq!(state.total, 100);
        assert_eq!(owner.as_deref(), Some("company-x"));

        insert_retraction(
            &pool,
            &bc,
            &retraction_et,
            deposit_seq,
            vec![
                Tag {
                    key: "account".to_string(),
                    value: Some(account.clone()),
                },
                Tag {
                    key: "company".to_string(),
                    value: Some("company-x".to_string()),
                },
            ],
        )
        .await;

        db::catch_up_snapshots(&pool, &bc.name, &dispatcher)
            .await
            .unwrap();

        let ((_, _, state_json, _), owner) =
            db::get_snapshot_state_and_owner(&pool, &bc.name, "Total", "account", &account)
                .await
                .unwrap()
                .unwrap();
        let state: TotalState = serde_json::from_str(&state_json).unwrap();
        assert_eq!(
            state.total, 0,
            "the retracted deposit was removed from the state"
        );
        assert_eq!(
            owner, None,
            "the retraction removed the only event carrying the owner tag, \
             so the snapshot row must fail closed with owner = None"
        );
    });
}

/// Retracting one of two events that both carry the owner tag must keep
/// the surviving owner — the refold re-derives it from the surviving
/// event.
#[test]
fn retraction_of_one_of_two_owner_events_keeps_the_surviving_owner() {
    runtime().block_on(async {
        let Some(pool) = test_pool().await else {
            return;
        };
        let bc = seed_bounded_context(&pool).await;
        let deposit_et = seed_deposit_event_type(&pool, &bc).await;
        let retraction_et = seed_retraction_event_type(&pool, &bc).await;
        let dispatcher = TestSnapshotDispatcher {
            owner_tag_key: Some("company"),
        };
        let account = unique_name("account");

        let deposit1_seq =
            insert_deposit(&pool, &bc, &deposit_et, &account, Some("company-x"), 100).await;
        let _deposit2_seq =
            insert_deposit(&pool, &bc, &deposit_et, &account, Some("company-x"), 50).await;

        db::catch_up_snapshots(&pool, &bc.name, &dispatcher)
            .await
            .unwrap();

        let ((_, _, state_json, _), owner) =
            db::get_snapshot_state_and_owner(&pool, &bc.name, "Total", "account", &account)
                .await
                .unwrap()
                .unwrap();
        let state: TotalState = serde_json::from_str(&state_json).unwrap();
        assert_eq!(state.total, 150);
        assert_eq!(owner.as_deref(), Some("company-x"));

        insert_retraction(
            &pool,
            &bc,
            &retraction_et,
            deposit1_seq,
            vec![
                Tag {
                    key: "account".to_string(),
                    value: Some(account.clone()),
                },
                Tag {
                    key: "company".to_string(),
                    value: Some("company-x".to_string()),
                },
            ],
        )
        .await;

        db::catch_up_snapshots(&pool, &bc.name, &dispatcher)
            .await
            .unwrap();

        let ((_, _, state_json, _), owner) =
            db::get_snapshot_state_and_owner(&pool, &bc.name, "Total", "account", &account)
                .await
                .unwrap()
                .unwrap();
        let state: TotalState = serde_json::from_str(&state_json).unwrap();
        assert_eq!(state.total, 50, "only the surviving deposit remains");
        assert_eq!(
            owner.as_deref(),
            Some("company-x"),
            "the surviving event still carries the owner tag"
        );
    });
}

/// Regression: an ordinary fold (no retraction, no refold) whose event
/// lacks the owner tag must not clear an established owner — the
/// `COALESCE` contract for `history_through = None` rows. Two separate
/// catch-up calls, so the second event is an ordinary fold, not a refold.
#[test]
fn ordinary_fold_preserves_an_established_owner_when_a_later_chunk_lacks_the_tag() {
    runtime().block_on(async {
        let Some(pool) = test_pool().await else {
            return;
        };
        let bc = seed_bounded_context(&pool).await;
        let deposit_et = seed_deposit_event_type(&pool, &bc).await;
        let dispatcher = TestSnapshotDispatcher {
            owner_tag_key: Some("company"),
        };
        let account = unique_name("account");

        insert_deposit(&pool, &bc, &deposit_et, &account, Some("company-a"), 100).await;
        db::catch_up_snapshots(&pool, &bc.name, &dispatcher)
            .await
            .unwrap();

        let (_, owner) =
            db::get_snapshot_state_and_owner(&pool, &bc.name, "Total", "account", &account)
                .await
                .unwrap()
                .unwrap();
        assert_eq!(owner.as_deref(), Some("company-a"));

        insert_deposit(&pool, &bc, &deposit_et, &account, None, 50).await;
        db::catch_up_snapshots(&pool, &bc.name, &dispatcher)
            .await
            .unwrap();

        let ((_, _, state_json, _), owner) =
            db::get_snapshot_state_and_owner(&pool, &bc.name, "Total", "account", &account)
                .await
                .unwrap()
                .unwrap();
        let state: TotalState = serde_json::from_str(&state_json).unwrap();
        assert_eq!(state.total, 150);
        assert_eq!(
            owner.as_deref(),
            Some("company-a"),
            "an ordinary fold's event lacking the tag must not clear an established owner"
        );
    });
}

/// Retracting the only owner-tag-carrying event when a surviving non-owner
/// event exists must clear `owner` to `None` while keeping the surviving
/// event's contribution to the state — the exact state where the old
/// `COALESCE` kept the stale owner alongside a correctly refolded non-zero
/// state.
#[test]
fn retraction_of_the_only_owner_event_clears_owner_with_surviving_non_owner_events() {
    runtime().block_on(async {
        let Some(pool) = test_pool().await else {
            return;
        };
        let bc = seed_bounded_context(&pool).await;
        let deposit_et = seed_deposit_event_type(&pool, &bc).await;
        let retraction_et = seed_retraction_event_type(&pool, &bc).await;
        let dispatcher = TestSnapshotDispatcher {
            owner_tag_key: Some("company"),
        };
        let account = unique_name("account");

        let deposit1_seq =
            insert_deposit(&pool, &bc, &deposit_et, &account, Some("company-x"), 100).await;
        let _deposit2_seq = insert_deposit(&pool, &bc, &deposit_et, &account, None, 50).await;

        db::catch_up_snapshots(&pool, &bc.name, &dispatcher)
            .await
            .unwrap();

        let ((_, _, state_json, _), owner) =
            db::get_snapshot_state_and_owner(&pool, &bc.name, "Total", "account", &account)
                .await
                .unwrap()
                .unwrap();
        let state: TotalState = serde_json::from_str(&state_json).unwrap();
        assert_eq!(state.total, 150);
        assert_eq!(owner.as_deref(), Some("company-x"));

        insert_retraction(
            &pool,
            &bc,
            &retraction_et,
            deposit1_seq,
            vec![
                Tag {
                    key: "account".to_string(),
                    value: Some(account.clone()),
                },
                Tag {
                    key: "company".to_string(),
                    value: Some("company-x".to_string()),
                },
            ],
        )
        .await;

        db::catch_up_snapshots(&pool, &bc.name, &dispatcher)
            .await
            .unwrap();

        let ((_, _, state_json, _), owner) =
            db::get_snapshot_state_and_owner(&pool, &bc.name, "Total", "account", &account)
                .await
                .unwrap()
                .unwrap();
        let state: TotalState = serde_json::from_str(&state_json).unwrap();
        assert_eq!(
            state.total, 50,
            "only the un-retracted non-owner deposit remains in the state"
        );
        assert_eq!(
            owner, None,
            "the only event carrying the owner tag was retracted, \
             so owner must fail closed to None even with surviving non-owner events"
        );
    });
}
