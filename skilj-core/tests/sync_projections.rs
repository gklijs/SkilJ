//! Tests for `db::insert_event_and_update_sync_projections` and
//! `db::get_projection_state` - the real, transactional half of [§8](../../docs/architecture.md#open-for-a-future-pass) item 6
//! (`project()`, sync case only), now also covering [§9](../../docs/architecture.md#next-steps)'s "keyed /
//! multi-row Projections" pass - see `docs/architecture.md`'s own
//! write-up and the plan at
//! `/home/gklijs/.claude/plans/serene-puzzling-pinwheel.md`. No
//! `skilj-graphql`/`skilj-rest` involved - a hand-rolled
//! `ProjectionDispatcher` test double exercises the persistence
//! mechanism directly, the same "test the layer in isolation" shape
//! `skilj-core/tests/persistence.rs`'s other round-trip tests already
//! use. Same `DATABASE_URL`-then-embedded-Postgres-then-skip harness as
//! that file - see its own doc comment for the details, not repeated a
//! third time here.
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
use skilj_core::projections::Projection;
use skilj_core::shared::{generate_token_id, Metadata};

/// A minimal `ProjectionDispatcher` test double - three registered
/// projections: `"AccountBalance"` (sums `amount` from `"MoneyDeposited"`
/// events only, single implicit key) and `"EventCount"` (increments on
/// every event, regardless of type, single implicit key) - enough to
/// exercise both "state actually changes" and "state passes through
/// unchanged, `caught_up_to` still advances" in the same harness; and
/// `"TransferBalances"` (keyed by account id - a `"Transferred"` event's
/// own `from`/`to` fields, crediting one and debiting the other from a
/// single fold) exercising [§9](../../docs/architecture.md#next-steps)'s "keyed / multi-row Projections" pass -
/// one event updating two independent rows.
struct TestDispatcher;

impl ProjectionDispatcher for TestDispatcher {
    fn keys(
        &self,
        _bounded_context: &str,
        projection_name: &str,
        event: &Event,
    ) -> Option<Vec<String>> {
        match projection_name {
            "AccountBalance" if event.event_type.name == "MoneyDeposited" => {
                Some(vec![String::new()])
            }
            "AccountBalance" => Some(Vec::new()),
            "EventCount" => Some(vec![String::new()]),
            "TransferBalances" if event.event_type.name == "Transferred" => {
                let payload: serde_json::Value =
                    serde_json::from_str(&event.payload).expect("test payload is always JSON");
                Some(vec![
                    payload["from"].as_str().unwrap_or_default().to_string(),
                    payload["to"].as_str().unwrap_or_default().to_string(),
                ])
            }
            "TransferBalances" => Some(Vec::new()),
            _ => None,
        }
    }

    fn project(
        &self,
        _bounded_context: &str,
        projection_name: &str,
        state_json: &str,
        event: &Event,
        key: &str,
    ) -> Option<skilj_core::error::Result<String>> {
        match projection_name {
            "AccountBalance" => {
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
            "EventCount" => {
                let current: i64 = state_json
                    .parse()
                    .expect("test state is always a plain i64");
                Some(Ok((current + 1).to_string()))
            }
            "TransferBalances" => {
                if event.event_type.name != "Transferred" {
                    return Some(Ok(state_json.to_string()));
                }
                let current: i64 = state_json
                    .parse()
                    .expect("test state is always a plain i64");
                let payload: serde_json::Value =
                    serde_json::from_str(&event.payload).expect("test payload is always JSON");
                let amount = payload["amount"].as_i64().unwrap_or(0);
                let from = payload["from"].as_str().unwrap_or_default();
                let to = payload["to"].as_str().unwrap_or_default();
                if key == from {
                    Some(Ok((current - amount).to_string()))
                } else if key == to {
                    Some(Ok((current + amount).to_string()))
                } else {
                    Some(Ok(state_json.to_string()))
                }
            }
            _ => None,
        }
    }

    fn default_state(&self, _bounded_context: &str, projection_name: &str) -> Option<String> {
        match projection_name {
            "AccountBalance" | "EventCount" | "TransferBalances" => Some("0".to_string()),
            _ => None,
        }
    }

    fn owner_tag_key(
        &self,
        _bounded_context: &str,
        projection_name: &str,
    ) -> Option<Option<&'static str>> {
        match projection_name {
            "AccountBalance" | "EventCount" | "TransferBalances" => Some(None),
            _ => None,
        }
    }

    fn requires_capability(
        &self,
        _bounded_context: &str,
        projection_name: &str,
    ) -> Option<Option<&'static str>> {
        match projection_name {
            "AccountBalance" | "EventCount" | "TransferBalances" => Some(None),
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
            .expect("failed to build a tokio runtime for sync_projections tests")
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
    let url = skilj_test_support::database_url("skilj_sync_projections_test").await?;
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

/// Registers a `sync = true` `Projection` consuming `consumed` - no
/// `projection_state` seeding anymore ([§9](../../docs/architecture.md#next-steps)'s "keyed / multi-row
/// Projections" pass): each instance's own row is created lazily, on
/// first touch, starting from `TestDispatcher::default_state`'s own
/// `"0"`, the same shape `SkiljBuilder::projection::<T>()`'s own
/// reconciliation gives a real `T::State::default()`.
async fn seed_sync_projection(
    pool: &Pool,
    bc: &BoundedContext,
    name: &str,
    consumed: Vec<EventType>,
) -> Projection {
    let projection = Projection {
        bounded_context: bc.clone(),
        name: name.to_string(),
        schema: r#"{"properties":{}}"#.to_string(),
        schema_version: 1,
        consumed_event_types: consumed,
        sync: true,
        caught_up_to: None,
        owner_tag_key: None,
        requires_capability: None,
    };
    db::upsert_projection(pool, &projection).await.unwrap();
    projection
}

fn event(bc: &BoundedContext, et: &EventType, sequence: i64, amount: i64) -> Event {
    Event {
        bounded_context: bc.clone(),
        event_type: et.clone(),
        payload: format!(r#"{{"amount":{amount}}}"#),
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

#[test]
fn a_consumed_event_updates_both_state_and_caught_up_to() {
    runtime().block_on(async {
        let Some(pool) = test_pool().await else {
            return;
        };
        let bc = seed_bounded_context(&pool).await;
        let et = seed_event_type(&pool, &bc, "MoneyDeposited").await;
        seed_sync_projection(&pool, &bc, "AccountBalance", vec![et.clone()]).await;

        let seq = db::next_sequence(&pool, &bc.name).await.unwrap();
        let e = event(&bc, &et, seq, 20);
        db::insert_event_and_update_sync_projections(
            &pool,
            &e,
            None,
            &TestDispatcher,
            &[],
            &skilj_core::event_store::EventBroadcaster::new(16),
            &skilj_core::event_cache::EventCache::new(1000),
        )
        .await
        .unwrap();

        let state = db::get_projection_state(&pool, &bc.name, "AccountBalance", "")
            .await
            .unwrap();
        assert_eq!(state, Some("20".to_string()));

        let projection = db::get_projection(&pool, &bc.name, "AccountBalance")
            .await
            .unwrap()
            .unwrap();
        assert_eq!(projection.caught_up_to, Some(seq));
    });
}

/// A non-consumed event still advances `caught_up_to` - "advances that
/// projection's own caught_up_to to the event's sequence either way"
/// (the note above the rules) - but touches no instance at all: `keys()`
/// itself returns none for an event type it doesn't consume, so no row
/// is even lazily created ([§9](../../docs/architecture.md#next-steps)'s "keyed / multi-row Projections" pass -
/// unlike the old always-pre-seeded schema, `get_projection_state` for a
/// key nothing has ever touched is genuinely `None`, not a default-valued
/// row; `resolvers::projection_query`'s own `default_state` fallback is
/// what a real caller sees instead of this raw `None`).
#[test]
fn an_unconsumed_event_advances_caught_up_to_but_touches_no_instance() {
    runtime().block_on(async {
        let Some(pool) = test_pool().await else {
            return;
        };
        let bc = seed_bounded_context(&pool).await;
        let money_deposited = seed_event_type(&pool, &bc, "MoneyDeposited").await;
        let other = seed_event_type(&pool, &bc, "SomethingElseHappened").await;
        seed_sync_projection(&pool, &bc, "AccountBalance", vec![money_deposited]).await;

        let seq = db::next_sequence(&pool, &bc.name).await.unwrap();
        let e = event(&bc, &other, seq, 999);
        db::insert_event_and_update_sync_projections(
            &pool,
            &e,
            None,
            &TestDispatcher,
            &[],
            &skilj_core::event_store::EventBroadcaster::new(16),
            &skilj_core::event_cache::EventCache::new(1000),
        )
        .await
        .unwrap();

        let state = db::get_projection_state(&pool, &bc.name, "AccountBalance", "")
            .await
            .unwrap();
        assert_eq!(state, None);

        let projection = db::get_projection(&pool, &bc.name, "AccountBalance")
            .await
            .unwrap()
            .unwrap();
        assert_eq!(projection.caught_up_to, Some(seq));
    });
}

/// One event, two rows: a transfer event credits the receiver's own row
/// and debits the giver's, each independently, from a single fold -
/// [§9](../../docs/architecture.md#next-steps)'s own worked example ("keyed / multi-row Projections").
#[test]
fn a_transfer_event_updates_both_accounts_own_row_from_one_fold() {
    runtime().block_on(async {
        let Some(pool) = test_pool().await else {
            return;
        };
        let bc = seed_bounded_context(&pool).await;
        let et = EventType {
            bounded_context: bc.clone(),
            name: "Transferred".to_string(),
            schema: r#"{"properties":{"from":{"type":"string"},"to":{"type":"string"},"amount":{"type":"number"}}}"#.to_string(),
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
        db::upsert_event_type(&pool, &et).await.unwrap();
        seed_sync_projection(&pool, &bc, "TransferBalances", vec![et.clone()]).await;

        let seq = db::next_sequence(&pool, &bc.name).await.unwrap();
        let e = Event {
            bounded_context: bc.clone(),
            event_type: et.clone(),
            payload: r#"{"from":"alice","to":"bob","amount":15}"#.to_string(),
            metadata: Metadata {
                r#type: et.name.clone(),
                version: et.schema_version,
                client_id: "someone".to_string(),
                created_at: test_now(),
                correlation_id: None,
                causation_id: None,
            },
            sequence: seq,
            tags: Vec::new(),
            encryption_keys: Vec::new(),
            origin: EventOrigin::DirectlyCreated,
        };
        db::insert_event_and_update_sync_projections(
            &pool,
            &e,
            None,
            &TestDispatcher,
            &[],
            &skilj_core::event_store::EventBroadcaster::new(16),
            &skilj_core::event_cache::EventCache::new(1000),
        )
        .await
        .unwrap();

        assert_eq!(
            db::get_projection_state(&pool, &bc.name, "TransferBalances", "alice")
                .await
                .unwrap(),
            Some("-15".to_string())
        );
        assert_eq!(
            db::get_projection_state(&pool, &bc.name, "TransferBalances", "bob")
                .await
                .unwrap(),
            Some("15".to_string())
        );
        // A key nothing named - not touched, not even lazily created.
        assert_eq!(
            db::get_projection_state(&pool, &bc.name, "TransferBalances", "carol")
                .await
                .unwrap(),
            None
        );
    });
}

/// Two sync projections in the same bounded context both update off one
/// event write, in the same transaction.
#[test]
fn two_sync_projections_both_update_from_one_event() {
    runtime().block_on(async {
        let Some(pool) = test_pool().await else {
            return;
        };
        let bc = seed_bounded_context(&pool).await;
        let et = seed_event_type(&pool, &bc, "MoneyDeposited").await;
        seed_sync_projection(&pool, &bc, "AccountBalance", vec![et.clone()]).await;
        seed_sync_projection(&pool, &bc, "EventCount", vec![et.clone()]).await;

        let seq = db::next_sequence(&pool, &bc.name).await.unwrap();
        let e = event(&bc, &et, seq, 30);
        db::insert_event_and_update_sync_projections(
            &pool,
            &e,
            None,
            &TestDispatcher,
            &[],
            &skilj_core::event_store::EventBroadcaster::new(16),
            &skilj_core::event_cache::EventCache::new(1000),
        )
        .await
        .unwrap();

        assert_eq!(
            db::get_projection_state(&pool, &bc.name, "AccountBalance", "")
                .await
                .unwrap(),
            Some("30".to_string())
        );
        assert_eq!(
            db::get_projection_state(&pool, &bc.name, "EventCount", "")
                .await
                .unwrap(),
            Some("1".to_string())
        );
    });
}

/// docs/architecture.md §160: a sync projection this instance's
/// dispatcher doesn't declare - a newer version's, mid rolling deploy -
/// can't be folded here. An event it consumes is refused, not committed
/// with the projection skipping it for good; an event it doesn't consume
/// is written as usual, and advances it as usual.
#[test]
fn an_event_a_sync_projection_this_instance_does_not_declare_consumes_is_refused() {
    use skilj_core::error::SkiljRejection;
    runtime().block_on(async {
        let Some(pool) = test_pool().await else {
            return;
        };
        let bc = seed_bounded_context(&pool).await;
        let money_deposited = seed_event_type(&pool, &bc, "MoneyDeposited").await;
        let other = seed_event_type(&pool, &bc, "SomethingElseHappened").await;
        seed_sync_projection(
            &pool,
            &bc,
            "NewerVersionsBalance",
            vec![money_deposited.clone()],
        )
        .await;
        let insert = |e: Event| {
            let pool = pool.clone();
            async move {
                db::insert_event_and_update_sync_projections(
                    &pool,
                    &e,
                    None,
                    &TestDispatcher,
                    &[],
                    &skilj_core::event_store::EventBroadcaster::new(16),
                    &skilj_core::event_cache::EventCache::new(1000),
                )
                .await
            }
        };

        let seq = db::next_sequence(&pool, &bc.name).await.unwrap();
        match insert(event(&bc, &money_deposited, seq, 5)).await {
            Err(err) => assert_eq!(err.code(), "sync_projection_not_declared"),
            Ok(()) => panic!("an event the undeclared projection consumes was written"),
        }
        let projection = db::get_projection(&pool, &bc.name, "NewerVersionsBalance")
            .await
            .unwrap()
            .unwrap();
        assert_eq!(projection.caught_up_to, None);

        let seq = db::next_sequence(&pool, &bc.name).await.unwrap();
        insert(event(&bc, &other, seq, 5)).await.unwrap();
        let projection = db::get_projection(&pool, &bc.name, "NewerVersionsBalance")
            .await
            .unwrap()
            .unwrap();
        assert_eq!(projection.caught_up_to, Some(seq));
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

struct SyncSingleWriteDispatcher;

impl ProjectionDispatcher for SyncSingleWriteDispatcher {
    fn keys(&self, bc: &str, projection_name: &str, event: &Event) -> Option<Vec<String>> {
        match projection_name {
            "DupKeys" => Some(vec!["dup".to_string(), "dup".to_string()]),
            "OwnerPassThrough" => Some(vec![String::new()]),
            _ => TestDispatcher.keys(bc, projection_name, event),
        }
    }

    fn project(
        &self,
        bc: &str,
        projection_name: &str,
        state_json: &str,
        event: &Event,
        key: &str,
    ) -> Option<skilj_core::error::Result<String>> {
        match projection_name {
            "DupKeys" => {
                let current: i64 = state_json.parse().unwrap();
                Some(Ok((current + 1).to_string()))
            }
            "OwnerPassThrough" => None,
            _ => TestDispatcher.project(bc, projection_name, state_json, event, key),
        }
    }

    fn default_state(&self, bc: &str, projection_name: &str) -> Option<String> {
        match projection_name {
            "DupKeys" => Some("0".to_string()),
            "OwnerPassThrough" => Some("init".to_string()),
            _ => TestDispatcher.default_state(bc, projection_name),
        }
    }

    fn owner_tag_key(&self, bc: &str, projection_name: &str) -> Option<Option<&'static str>> {
        match projection_name {
            "DupKeys" => Some(None),
            "OwnerPassThrough" => Some(Some("company")),
            _ => TestDispatcher.owner_tag_key(bc, projection_name),
        }
    }
}

#[test]
fn sync_single_event_folds_are_single_write_per_modified_key() {
    runtime().block_on(async {
        let Some(pool) = test_pool().await else {
            return;
        };
        let pool1 = one_conn_pool(&pool).await;
        let bc = seed_bounded_context(&pool1).await;
        let et_transfer = EventType {
            bounded_context: bc.clone(),
            name: "Transferred".to_string(),
            schema: r#"{"properties":{"from":{"type":"string"},"to":{"type":"string"},"amount":{"type":"number"}}}"#.to_string(),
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
        db::upsert_event_type(&pool1, &et_transfer).await.unwrap();
        seed_sync_projection(&pool1, &bc, "TransferBalances", vec![et_transfer.clone()]).await;

        let insert_with = |e: Event| {
            let pool1 = pool1.clone();
            async move {
                db::insert_event_and_update_sync_projections(
                    &pool1,
                    &e,
                    None,
                    &SyncSingleWriteDispatcher,
                    &[],
                    &skilj_core::event_store::EventBroadcaster::new(16),
                    &skilj_core::event_cache::EventCache::new(1000),
                )
                .await
                .unwrap();
            }
        };

        // 1. Multi-key new rows: 2 inserts (dummy lock-step) + 2 updates (write)
        let seq0 = db::next_sequence(&pool1, &bc.name).await.unwrap();
        let mut e0 = event(&bc, &et_transfer, seq0, 0);
        e0.payload = r#"{"from":"alice","to":"bob","amount":15}"#.to_string();
        let before = table_stats(&pool1, &bc.name, "projection_state").await;
        insert_with(e0).await;
        let after = table_stats(&pool1, &bc.name, "projection_state").await;
        assert_eq!((after.1 - before.1, after.2 - before.2), (2, 2));

        // 2. Multi-key existing rows: 0 inserts, 2 updates, ctid advances by 1 slot
        let schema = format!("\"bc_{}\"", bc.name);
        let ctid_alice_0: String = sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
            "SELECT ctid::text FROM {schema}.projection_state WHERE projection_name = 'TransferBalances' AND key = 'alice'"
        )))
        .fetch_one(&pool1)
        .await
        .unwrap();
        let seq1 = db::next_sequence(&pool1, &bc.name).await.unwrap();
        let mut e1 = event(&bc, &et_transfer, seq1, 0);
        e1.payload = r#"{"from":"alice","to":"bob","amount":5}"#.to_string();
        let before = table_stats(&pool1, &bc.name, "projection_state").await;
        insert_with(e1).await;
        let after = table_stats(&pool1, &bc.name, "projection_state").await;
        assert_eq!((after.1 - before.1, after.2 - before.2), (0, 2));
        let ctid_alice_1: String = sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
            "SELECT ctid::text FROM {schema}.projection_state WHERE projection_name = 'TransferBalances' AND key = 'alice'"
        )))
        .fetch_one(&pool1)
        .await
        .unwrap();
        assert_ne!(ctid_alice_0, ctid_alice_1);

        // 3. Duplicate key in one event + project() returning None + owner preservation
        let bc2 = seed_bounded_context(&pool1).await;
        let et2 = seed_event_type(&pool1, &bc2, "MoneyDeposited").await;
        seed_sync_projection(&pool1, &bc2, "DupKeys", vec![et2.clone()]).await;
        seed_sync_projection(&pool1, &bc2, "OwnerPassThrough", vec![et2.clone()]).await;

        let seq_a = db::next_sequence(&pool1, &bc2.name).await.unwrap();
        let mut ea = event(&bc2, &et2, seq_a, 1);
        ea.tags.push(skilj_core::shared::Tag {
            key: "company".to_string(),
            value: Some("acme".to_string()),
        });
        let before = table_stats(&pool1, &bc2.name, "projection_state").await;
        db::insert_event_and_update_sync_projections(
            &pool1,
            &ea,
            None,
            &SyncSingleWriteDispatcher,
            &[],
            &skilj_core::event_store::EventBroadcaster::new(16),
            &skilj_core::event_cache::EventCache::new(1000),
        )
        .await
        .unwrap();
        let after = table_stats(&pool1, &bc2.name, "projection_state").await;
        assert_eq!((after.1 - before.1, after.2 - before.2), (2, 2));
        assert_eq!(
            db::get_projection_state(&pool1, &bc2.name, "DupKeys", "dup")
                .await
                .unwrap(),
            Some("1".to_string()),
            "duplicate key in one event must fold only once"
        );

        let seq_b = db::next_sequence(&pool1, &bc2.name).await.unwrap();
        let eb = event(&bc2, &et2, seq_b, 1);
        let before = table_stats(&pool1, &bc2.name, "projection_state").await;
        db::insert_event_and_update_sync_projections(
            &pool1,
            &eb,
            None,
            &SyncSingleWriteDispatcher,
            &[],
            &skilj_core::event_store::EventBroadcaster::new(16),
            &skilj_core::event_cache::EventCache::new(1000),
        )
        .await
        .unwrap();
        let after = table_stats(&pool1, &bc2.name, "projection_state").await;
        assert_eq!((after.1 - before.1, after.2 - before.2), (0, 2));
        assert_eq!(
            db::get_projection_state(&pool1, &bc2.name, "DupKeys", "dup")
                .await
                .unwrap(),
            Some("2".to_string())
        );
        let pass_row = db::get_stored_projection_row(&pool1, &bc2.name, "OwnerPassThrough", "")
            .await
            .unwrap()
            .unwrap();
        assert_eq!(pass_row.state, "init");
        assert_eq!(pass_row.owner.as_deref(), Some("acme"));
        assert_eq!(pass_row.as_of_sequence, seq_b);
    });
}

// --- skilj-274: batched sync-projection lock & READ COMMITTED EvalPlanQual ---

async fn scan_count(pool: &Pool, bc_name: &str, table: &str) -> i64 {
    sqlx::query("SELECT pg_stat_force_next_flush()")
        .execute(pool)
        .await
        .unwrap();
    sqlx::query_scalar::<_, Option<i64>>(
        "SELECT COALESCE(seq_scan, 0)::bigint + COALESCE(idx_scan, 0)::bigint \
         FROM pg_stat_user_tables WHERE schemaname = $1 AND relname = $2",
    )
    .bind(format!("bc_{bc_name}"))
    .bind(table)
    .fetch_optional(pool)
    .await
    .unwrap()
    .flatten()
    .unwrap_or(0)
}

struct ConfigurableSyncDispatcher {
    beta_compatible: bool,
    beta_schema: Option<String>,
    declare_gamma: bool,
}

impl ProjectionDispatcher for ConfigurableSyncDispatcher {
    fn keys(&self, _bc: &str, name: &str, event: &Event) -> Option<Vec<String>> {
        match name {
            "Alpha" | "Beta" => Some(if event.event_type.name == "MoneyDeposited" {
                vec![String::new()]
            } else {
                Vec::new()
            }),
            "Gamma" if self.declare_gamma => Some(if event.event_type.name == "MoneyDeposited" {
                vec![String::new()]
            } else {
                Vec::new()
            }),
            _ => None,
        }
    }

    fn project(
        &self,
        _bc: &str,
        name: &str,
        state_json: &str,
        event: &Event,
        _key: &str,
    ) -> Option<skilj_core::error::Result<String>> {
        match name {
            "Alpha" | "Beta" | "Gamma" if event.event_type.name == "MoneyDeposited" => {
                let cur: i64 = state_json.parse().unwrap();
                let v: serde_json::Value = serde_json::from_str(&event.payload).unwrap();
                Some(Ok((cur + v["amount"].as_i64().unwrap()).to_string()))
            }
            "Alpha" | "Beta" | "Gamma" => Some(Ok(state_json.to_string())),
            _ => None,
        }
    }

    fn default_state(&self, _bc: &str, name: &str) -> Option<String> {
        match name {
            "Alpha" | "Beta" => Some("0".to_string()),
            "Gamma" if self.declare_gamma => Some("0".to_string()),
            _ => None,
        }
    }

    fn owner_tag_key(&self, _bc: &str, name: &str) -> Option<Option<&'static str>> {
        match name {
            "Alpha" | "Beta" => Some(None),
            "Gamma" if self.declare_gamma => Some(None),
            _ => None,
        }
    }

    fn state_schema(&self, _bc: &str, name: &str) -> Option<&str> {
        if name == "Beta" {
            self.beta_schema.as_deref()
        } else {
            None
        }
    }

    fn live_fold_compatible(&self, _bc: &str, name: &str) -> bool {
        match name {
            "Alpha" | "Gamma" => true,
            "Beta" => self.beta_compatible,
            _ => false,
        }
    }
}

/// skilj-274 (PLAN-1): `fold_events_into_sync_projections_in_tx` locks active
/// sync projections together in `ORDER BY name FOR NO KEY UPDATE`, skips the
/// `projection_rebuilds` statement completely (0 scans) when every locked
/// projection is either `live_fold_compatible` or already mismatched on
/// `state_schema`, enforces `LiveFoldPaused` when a matching/unknown schema has
/// a staged rebuild, and still enforces `SyncProjectionNotDeclared`.
#[test]
fn multi_sync_projections_fold_and_skip_rebuild_check_when_compatible_or_mismatched() {
    use skilj_core::error::SkiljRejection;
    use skilj_core::projections::{ProjectionRebuild, ProjectionRebuildStatus};

    runtime().block_on(async {
        let Some(pool) = test_pool().await else {
            return;
        };
        let pool1 = one_conn_pool(&pool).await;
        let bc = seed_bounded_context(&pool1).await;
        let et = seed_event_type(&pool1, &bc, "MoneyDeposited").await;
        let other = seed_event_type(&pool1, &bc, "OtherEvent").await;
        let _alpha = seed_sync_projection(&pool1, &bc, "Alpha", vec![et.clone()]).await;
        let beta = seed_sync_projection(&pool1, &bc, "Beta", vec![et.clone()]).await;
        let _gamma = seed_sync_projection(&pool1, &bc, "Gamma", vec![et.clone()]).await;

        // Stage a rebuild for Beta.
        db::upsert_projection_rebuild(
            &pool1,
            &ProjectionRebuild {
                projection: beta.clone(),
                schema: r#"{"properties":{"v":{"type":"number"}}}"#.to_string(),
                schema_version: 2,
                consumed_event_types: vec![et.clone()],
                sync: true,
                caught_up_to: None,
                status: ProjectionRebuildStatus::Pending,
            },
        )
        .await
        .unwrap();

        // 1. All compatible: folds cleanly with 0 scans on `projection_rebuilds`.
        let compat_disp = ConfigurableSyncDispatcher {
            beta_compatible: true,
            beta_schema: None,
            declare_gamma: true,
        };
        let seq = db::next_sequence(&pool1, &bc.name).await.unwrap();
        let before = scan_count(&pool1, &bc.name, "projection_rebuilds").await;
        db::insert_event_and_update_sync_projections(
            &pool1,
            &event(&bc, &et, seq, 10),
            None,
            &compat_disp,
            &[],
            &skilj_core::event_store::EventBroadcaster::new(16),
            &skilj_core::event_cache::EventCache::new(1000),
        )
        .await
        .unwrap();
        let after = scan_count(&pool1, &bc.name, "projection_rebuilds").await;
        assert_eq!(
            after - before,
            0,
            "compatible sync projections must not query projection_rebuilds"
        );
        for name in ["Alpha", "Beta", "Gamma"] {
            assert_eq!(
                db::get_projection_state(&pool1, &bc.name, name, "")
                    .await
                    .unwrap(),
                Some("10".to_string())
            );
        }

        // 2. Beta incompatible with mismatched compiled state_schema: pauses
        // immediately with `live_fold_paused` and 0 scans on `projection_rebuilds`.
        let mismatch_disp = ConfigurableSyncDispatcher {
            beta_compatible: false,
            beta_schema: Some(r#"{"properties":{"different":{"type":"string"}}}"#.to_string()),
            declare_gamma: true,
        };
        let seq2 = db::next_sequence(&pool1, &bc.name).await.unwrap();
        let before = scan_count(&pool1, &bc.name, "projection_rebuilds").await;
        let err = db::insert_event_and_update_sync_projections(
            &pool1,
            &event(&bc, &et, seq2, 5),
            None,
            &mismatch_disp,
            &[],
            &skilj_core::event_store::EventBroadcaster::new(16),
            &skilj_core::event_cache::EventCache::new(1000),
        )
        .await
        .unwrap_err();
        let after = scan_count(&pool1, &bc.name, "projection_rebuilds").await;
        assert_eq!(err.code(), "live_fold_paused");
        assert!(err.to_string().contains("Beta"));
        assert_eq!(
            after - before,
            0,
            "mismatched state_schema must skip projection_rebuilds query"
        );

        // 3. Beta incompatible with matching compiled state_schema and staged
        // rebuild: queries `projection_rebuilds` and refuses with `live_fold_paused`.
        let match_disp = ConfigurableSyncDispatcher {
            beta_compatible: false,
            beta_schema: Some(beta.schema.clone()),
            declare_gamma: true,
        };
        let seq3 = db::next_sequence(&pool1, &bc.name).await.unwrap();
        let err = db::insert_event_and_update_sync_projections(
            &pool1,
            &event(&bc, &et, seq3, 5),
            None,
            &match_disp,
            &[],
            &skilj_core::event_store::EventBroadcaster::new(16),
            &skilj_core::event_cache::EventCache::new(1000),
        )
        .await
        .unwrap_err();
        assert_eq!(err.code(), "live_fold_paused");
        assert!(err.to_string().contains("Beta"));

        // 4. Gamma undeclared refuses consumed event, allows unconsumed event.
        let undecl_disp = ConfigurableSyncDispatcher {
            beta_compatible: true,
            beta_schema: None,
            declare_gamma: false,
        };
        let seq4 = db::next_sequence(&pool1, &bc.name).await.unwrap();
        let err = db::insert_event_and_update_sync_projections(
            &pool1,
            &event(&bc, &et, seq4, 5),
            None,
            &undecl_disp,
            &[],
            &skilj_core::event_store::EventBroadcaster::new(16),
            &skilj_core::event_cache::EventCache::new(1000),
        )
        .await
        .unwrap_err();
        assert_eq!(err.code(), "sync_projection_not_declared");
        assert!(err.to_string().contains("Gamma"));

        let seq5 = db::next_sequence(&pool1, &bc.name).await.unwrap();
        db::insert_event_and_update_sync_projections(
            &pool1,
            &event(&bc, &other, seq5, 0),
            None,
            &undecl_disp,
            &[],
            &skilj_core::event_store::EventBroadcaster::new(16),
            &skilj_core::event_cache::EventCache::new(1000),
        )
        .await
        .unwrap();
        assert_eq!(
            db::get_projection(&pool1, &bc.name, "Gamma")
                .await
                .unwrap()
                .unwrap()
                .caught_up_to,
            Some(seq5)
        );
        pool1.close().await;
    });
}

/// skilj-274 (docs/architecture.md §276): under `READ COMMITTED`, a staged
/// `projection_rebuilds` row committed concurrently while the writer waits on
/// `{schema}.projections ... FOR NO KEY UPDATE` (without updating the
/// `projections` row itself) MUST still be observed by the separate
/// `projection_rebuilds` query under the held lock, returning `LiveFoldPaused`
/// instead of folding stale state. Runs on the binary's shared multi-worker
/// Tokio runtime so `TEST_DB` is never bound to a dropped per-test runtime.
#[test]
fn sync_projection_concurrent_staged_rebuild_pauses_live_fold_under_read_committed() {
    use skilj_core::error::SkiljRejection;

    runtime().block_on(async {
        let Some(pool) = test_pool().await else {
            return;
        };
        let bc = seed_bounded_context(&pool).await;
        let schema = format!("\"bc_{}\"", bc.name);
        let et = seed_event_type(&pool, &bc, "MoneyDeposited").await;
        seed_sync_projection(&pool, &bc, "Alpha", vec![et.clone()]).await;
        let beta = seed_sync_projection(&pool, &bc, "Beta", vec![et.clone()]).await;

        let disp = std::sync::Arc::new(ConfigurableSyncDispatcher {
            beta_compatible: false,
            beta_schema: None,
            declare_gamma: true,
        });

        let seq0 = db::next_sequence(&pool, &bc.name).await.unwrap();
        db::insert_event_and_update_sync_projections(
            &pool,
            &event(&bc, &et, seq0, 10),
            None,
            disp.as_ref(),
            &[],
            &skilj_core::event_store::EventBroadcaster::new(16),
            &skilj_core::event_cache::EventCache::new(1000),
        )
        .await
        .unwrap();

        // Session 1 holds `FOR NO KEY UPDATE` on Beta and stages a rebuild
        // without updating `{schema}.projections` (the §276 EvalPlanQual case).
        let mut holder = pool.begin().await.unwrap();
        sqlx::query(sqlx::AssertSqlSafe(format!(
            "SELECT 1 FROM {schema}.projections WHERE name = 'Beta' FOR NO KEY UPDATE"
        )))
        .execute(&mut *holder)
        .await
        .unwrap();
        sqlx::query(sqlx::AssertSqlSafe(format!(
            "INSERT INTO {schema}.projection_rebuilds \
             (projection_name, schema, schema_version, sync, caught_up_to, status) \
             VALUES ('Beta', $1, 2, true, NULL, 'pending')"
        )))
        .bind(&beta.schema)
        .execute(&mut *holder)
        .await
        .unwrap();

        let writer_pool = pool.clone();
        let writer_bc = bc.clone();
        let writer_et = et.clone();
        let writer_disp = disp.clone();
        let writer = tokio::spawn(async move {
            let seq1 = db::next_sequence(&writer_pool, &writer_bc.name)
                .await
                .unwrap();
            db::insert_event_and_update_sync_projections(
                &writer_pool,
                &event(&writer_bc, &writer_et, seq1, 25),
                None,
                writer_disp.as_ref(),
                &[],
                &skilj_core::event_store::EventBroadcaster::new(16),
                &skilj_core::event_cache::EventCache::new(1000),
            )
            .await
        });

        // Wait until the writer is genuinely blocked on Postgres's row lock.
        let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(5);
        loop {
            let waiting: bool = sqlx::query_scalar(
                "SELECT EXISTS ( \
                     SELECT 1 FROM pg_stat_activity \
                     WHERE datname = current_database() \
                       AND wait_event_type = 'Lock' \
                       AND query LIKE $1 \
                 )",
            )
            .bind(format!("%{schema}.projections%"))
            .fetch_one(&pool)
            .await
            .unwrap();
            if waiting {
                break;
            }
            assert!(
                tokio::time::Instant::now() < deadline,
                "writer never blocked on {schema}.projections row lock"
            );
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        }

        // Commit the staged rebuild and release Beta's lock.
        db::commit(holder).await.unwrap();

        let outcome = tokio::time::timeout(std::time::Duration::from_secs(5), writer)
            .await
            .expect("writer did not finish after lock release")
            .unwrap();
        let err = outcome.expect_err("writer must observe concurrently staged rebuild");
        assert_eq!(err.code(), "live_fold_paused");
        assert!(err.to_string().contains("Beta"));

        // Neither projection advanced past seq0.
        for name in ["Alpha", "Beta"] {
            assert_eq!(
                db::get_projection(&pool, &bc.name, name)
                    .await
                    .unwrap()
                    .unwrap()
                    .caught_up_to,
                Some(seq0)
            );
            assert_eq!(
                db::get_projection_state(&pool, &bc.name, name, "")
                    .await
                    .unwrap(),
                Some("10".to_string())
            );
        }
    });
}
