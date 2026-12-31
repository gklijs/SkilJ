//! Tests for `db::catch_up_bounded_context`/`db::promote_projection_rebuild`,
//! the async half of [§8](../../docs/architecture.md#open-for-a-future-pass) item 6 (see the plan at
//! `/home/gklijs/.claude/plans/serene-puzzling-pinwheel.md` and
//! docs/architecture.md's own write-up). No `skilj-graphql`/`skilj-rest`/
//! `SkiljBuilder` involved - a hand-rolled `ProjectionDispatcher` test
//! double exercises the persistence mechanism directly, called by hand
//! instead of by the background task `SkiljBuilder::build()` spawns
//! (`skilj/tests/async_projections.rs` covers that half end-to-end). Same
//! `DATABASE_URL`-then-embedded-Postgres-then-skip harness as
//! `sync_projections.rs` - see its own doc comment for the details, not
//! repeated a third time here.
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
use skilj_core::projections::{Projection, ProjectionRebuild, ProjectionRebuildStatus};
use skilj_core::shared::{generate_token_id, Metadata};

/// Same registered projection `sync_projections.rs`'s own `TestDispatcher`
/// has (`"AccountBalance"`), single implicit key throughout - this file's
/// own coverage is the async/rebuild machinery, not keyed projections
/// (already covered directly by `sync_projections.rs`'s own
/// `TransferBalances`), so there's no need to duplicate that here too.
struct TestDispatcher;

/// An event whose fold always fails - what a projection that can't
/// handle one event looks like to the catch-up.
const POISON_AMOUNT: i64 = -999;

impl ProjectionDispatcher for TestDispatcher {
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
            // issue #15: "AccountBalanceCopy" is a second,
            // identically-behaved registered name - existing only so
            // `two_registered_projections_with_only_one_building_are_not_confused`
            // below has two real projections to distinguish, proving the
            // new batched `list_building_projection_rebuilds_for_bounded_context`
            // attributes each `projection_rebuilds` row (and its own
            // `consumed_event_types`) to the *correct* projection rather
            // than mixing the two up - a risk one projection alone can't
            // expose.
            "AccountBalance" | "AccountBalanceCopy"
                if event.event_type.name == "MoneyDeposited" =>
            {
                Some(vec![String::new()])
            }
            "AccountBalance" | "AccountBalanceCopy" => Some(Vec::new()),
            // issue #25 - a real multi-key projection, keyed by
            // the payload's own `account` field, for the new partitioned
            // catch-up tests below. `PARTITION_COUNT` for this name is
            // `4` - see `partition_count` below.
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
            "AccountBalance" | "AccountBalanceCopy" | "PartitionedAccountBalances" => {
                if event.event_type.name != "MoneyDeposited" {
                    return Some(Ok(state_json.to_string()));
                }
                let current: i64 = state_json
                    .parse()
                    .expect("test state is always a plain i64");
                let payload: serde_json::Value =
                    serde_json::from_str(&event.payload).expect("test payload is always JSON");
                let amount = payload["amount"].as_i64().unwrap_or(0);
                if amount == POISON_AMOUNT {
                    return Some(Err(skilj_core::event_store::Error::PayloadDecodeFailed(
                        "poison event".to_string(),
                    )
                    .into()));
                }
                Some(Ok((current + amount).to_string()))
            }
            _ => None,
        }
    }

    fn default_state(&self, _bounded_context: &str, projection_name: &str) -> Option<String> {
        match projection_name {
            "AccountBalance" | "AccountBalanceCopy" | "PartitionedAccountBalances" => {
                Some("0".to_string())
            }
            _ => None,
        }
    }

    fn owner_tag_key(
        &self,
        _bounded_context: &str,
        projection_name: &str,
    ) -> Option<Option<&'static str>> {
        match projection_name {
            "AccountBalance" | "AccountBalanceCopy" | "PartitionedAccountBalances" => Some(None),
            _ => None,
        }
    }

    fn requires_capability(
        &self,
        _bounded_context: &str,
        projection_name: &str,
    ) -> Option<Option<&'static str>> {
        match projection_name {
            "AccountBalance" | "AccountBalanceCopy" | "PartitionedAccountBalances" => Some(None),
            _ => None,
        }
    }

    /// issue #25 - `AccountBalance`/`AccountBalanceCopy` are
    /// deliberately left unmatched here (falling through to `None`,
    /// `catch_up_bounded_context`'s own "not recognized" treatment,
    /// identical in effect to `Some(1)`): the realistic default for a
    /// dispatcher that never opts a projection into partitioning at all,
    /// proving the pre-existing, unmodified test suite above (still
    /// green, unchanged by this pass) already covers "`PARTITION_COUNT`
    /// resolves to 1 behaves exactly as before."
    fn partition_count(&self, _bounded_context: &str, projection_name: &str) -> Option<u32> {
        match projection_name {
            "PartitionedAccountBalances" => Some(4),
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
            .expect("failed to build a tokio runtime for async_projections tests")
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
    let url = skilj_test_support::database_url("skilj_async_projections_test").await?;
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

/// Registers a `sync = false` `Projection` consuming `consumed` - no
/// `projection_state` seeding anymore ([§9](../../docs/architecture.md#next-steps)'s "keyed / multi-row
/// Projections" pass): each instance's own row is created lazily, on
/// first touch, starting from `TestDispatcher::default_state`'s own
/// `"0"`, the same shape `SkiljBuilder::projection::<T>()`'s own
/// reconciliation gives a real `T::State::default()`.
async fn seed_async_projection(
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
        sync: false,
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

async fn insert_plain_event(pool: &Pool, bc: &BoundedContext, et: &EventType, amount: i64) -> i64 {
    let seq = db::next_sequence(pool, &bc.name).await.unwrap();
    let e = event(bc, et, seq, amount);
    db::insert_event(pool, &e, None).await.unwrap();
    seq
}

/// `event`'s own keyed twin (issue #25) - carries an `account`
/// field alongside `amount` so `TestDispatcher`'s `"PartitionedAccountBalances"`
/// arm has something real to key/partition by.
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

async fn insert_keyed_event(
    pool: &Pool,
    bc: &BoundedContext,
    et: &EventType,
    account: &str,
    amount: i64,
) -> i64 {
    let seq = db::next_sequence(pool, &bc.name).await.unwrap();
    let e = keyed_event(bc, et, seq, account, amount);
    db::insert_event(pool, &e, None).await.unwrap();
    seq
}

/// Unlike `insert_plain_event` above, this goes through the *locked*
/// production shape every real event-creation call site uses
/// (`create_and_insert_direct_event` etc.) - `next_sequence` and the
/// event's own insert share one transaction, so the bounded context's
/// `sequence` row stays locked for the whole call, not just the
/// increment. Needed by the concurrency test below, which specifically
/// needs that lock actually held for its own race against
/// `promote_projection_rebuild` to be real - drift audit finding #6's
/// fix depends entirely on both sides taking it.
async fn insert_event_via_the_locked_path(
    pool: &Pool,
    bc: &BoundedContext,
    et: &EventType,
    amount: i64,
) -> i64 {
    let mut tx = pool.begin().await.unwrap();
    let seq = db::next_sequence(&mut *tx, &bc.name).await.unwrap();
    let e = event(bc, et, seq, amount);
    let sync_projections = db::sync_projection_names(&mut tx, &bc.name).await.unwrap();
    db::insert_event_and_update_sync_projections_in_tx(
        &mut tx,
        &e,
        None,
        &TestDispatcher,
        &[],
        &sync_projections,
    )
    .await
    .unwrap();
    skilj_core::db::commit(tx).await.unwrap();
    seq
}

#[test]
fn a_cold_start_catch_up_folds_every_existing_event() {
    runtime().block_on(async {
        let Some(pool) = test_pool().await else {
            return;
        };
        let bc = seed_bounded_context(&pool).await;
        let et = seed_event_type(&pool, &bc, "MoneyDeposited").await;
        seed_async_projection(&pool, &bc, "AccountBalance", vec![et.clone()]).await;

        insert_plain_event(&pool, &bc, &et, 20).await;
        let last_seq = insert_plain_event(&pool, &bc, &et, 5).await;

        db::catch_up_bounded_context(&pool, &bc.name, &TestDispatcher)
            .await
            .unwrap();

        let state = db::get_projection_state(&pool, &bc.name, "AccountBalance", "")
            .await
            .unwrap();
        assert_eq!(state, Some("25".to_string()));

        let projection = db::get_projection(&pool, &bc.name, "AccountBalance")
            .await
            .unwrap()
            .unwrap();
        assert_eq!(projection.caught_up_to, Some(last_seq));
    });
}

#[test]
fn a_second_tick_with_no_new_events_is_a_no_op() {
    runtime().block_on(async {
        let Some(pool) = test_pool().await else {
            return;
        };
        let bc = seed_bounded_context(&pool).await;
        let et = seed_event_type(&pool, &bc, "MoneyDeposited").await;
        seed_async_projection(&pool, &bc, "AccountBalance", vec![et.clone()]).await;
        let last_seq = insert_plain_event(&pool, &bc, &et, 20).await;

        db::catch_up_bounded_context(&pool, &bc.name, &TestDispatcher)
            .await
            .unwrap();
        db::catch_up_bounded_context(&pool, &bc.name, &TestDispatcher)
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
        assert_eq!(projection.caught_up_to, Some(last_seq));
    });
}

#[test]
fn a_building_rebuild_replays_from_the_start_and_promotes_once_caught_up() {
    runtime().block_on(async {
        let Some(pool) = test_pool().await else {
            return;
        };
        let bc = seed_bounded_context(&pool).await;
        let et = seed_event_type(&pool, &bc, "MoneyDeposited").await;

        // The live projection starts out already partially caught up (it
        // was consuming events before the rebuild was staged) - the
        // rebuild's own replay starts fresh from the beginning regardless,
        // per `RegisterProjection`'s own "a rebuild starts from nothing"
        // rule; this is exactly what makes a rebuild's own
        // `projection_rebuild_state` row necessary in the first place
        // (it can't share the live projection's already-advanced one).
        let existing = seed_async_projection(&pool, &bc, "AccountBalance", vec![et.clone()]).await;
        let first_seq = insert_plain_event(&pool, &bc, &et, 20).await;
        db::catch_up_bounded_context(&pool, &bc.name, &TestDispatcher)
            .await
            .unwrap();
        let mid_projection = db::get_projection(&pool, &bc.name, "AccountBalance")
            .await
            .unwrap()
            .unwrap();
        assert_eq!(mid_projection.caught_up_to, Some(first_seq));
        assert_eq!(
            db::get_projection_state(&pool, &bc.name, "AccountBalance", "")
                .await
                .unwrap(),
            Some("20".to_string())
        );

        let rebuild = ProjectionRebuild {
            projection: existing.clone(),
            schema: r#"{"properties":{"total":{"type":"integer"}}}"#.to_string(),
            schema_version: 2,
            consumed_event_types: vec![et.clone()],
            sync: false,
            caught_up_to: None,
            status: ProjectionRebuildStatus::Building,
        };
        db::upsert_projection_rebuild(&pool, &rebuild)
            .await
            .unwrap();

        // A coexisting pending rebuild, staged alongside the building one
        // rather than disturbing it (UniqueRebuildPerProjectionAndStatus's
        // own "deliberate case") - promotion below must leave this one
        // alone.
        let pending = ProjectionRebuild {
            schema_version: 3,
            status: ProjectionRebuildStatus::Pending,
            caught_up_to: None,
            ..rebuild.clone()
        };
        db::upsert_projection_rebuild(&pool, &pending)
            .await
            .unwrap();

        let last_seq = insert_plain_event(&pool, &bc, &et, 5).await;

        db::catch_up_bounded_context(&pool, &bc.name, &TestDispatcher)
            .await
            .unwrap();

        // Promoted: no *building* rebuild row left, and the live
        // projection now carries the rebuild's own schema/version and the
        // state folded from both events (20 + 5), not just the one folded
        // after staging - "starts from nothing" replaying the whole
        // history, not resuming the live projection's own prior progress.
        assert!(db::get_projection_rebuild(
            &pool,
            &bc.name,
            "AccountBalance",
            ProjectionRebuildStatus::Building
        )
        .await
        .unwrap()
        .is_none());
        // The coexisting pending rebuild survives the promotion untouched
        // - compared field-by-field, not via a whole-struct `assert_eq!`,
        // since `pending.projection` (embedded, captured before this
        // promotion ran) is now stale on its own `schema_version`/
        // `caught_up_to` - `get_projection_rebuild` always re-attaches the
        // *live*, current `Projection` row, which promotion just changed.
        let reloaded_pending = db::get_projection_rebuild(
            &pool,
            &bc.name,
            "AccountBalance",
            ProjectionRebuildStatus::Pending,
        )
        .await
        .unwrap()
        .expect("the coexisting pending rebuild must survive promotion");
        assert_eq!(reloaded_pending.schema, pending.schema);
        assert_eq!(reloaded_pending.schema_version, pending.schema_version);
        assert_eq!(
            reloaded_pending.consumed_event_types,
            pending.consumed_event_types
        );
        assert_eq!(reloaded_pending.sync, pending.sync);
        assert_eq!(reloaded_pending.caught_up_to, pending.caught_up_to);
        assert_eq!(reloaded_pending.status, pending.status);

        let promoted = db::get_projection(&pool, &bc.name, "AccountBalance")
            .await
            .unwrap()
            .unwrap();
        assert_eq!(promoted.schema, rebuild.schema);
        assert_eq!(promoted.schema_version, 2);
        assert_eq!(promoted.caught_up_to, Some(last_seq));

        assert_eq!(
            db::get_projection_state(&pool, &bc.name, "AccountBalance", "")
                .await
                .unwrap(),
            Some("25".to_string())
        );
    });
}

/// issue #15: `catch_up_bounded_context`'s rebuild-check now
/// runs one batched query for every `building` rebuild in the bounded
/// context, rather than one `get_projection_rebuild` call per registered
/// projection - real risk that's new to that batching: incorrectly
/// attributing a `projection_rebuilds` row (or its own
/// `consumed_event_types`) to the wrong projection when more than one is
/// registered. Two real, differently-scoped projections, only one of
/// them building - the other must be completely untouched by the
/// rebuild machinery (its own schema/schema_version stay exactly what
/// they were, promoted via the ordinary fold path only), and the
/// building one must promote with its *own* schema/schema_version/state,
/// not the other's.
#[test]
fn two_registered_projections_with_only_one_building_are_not_confused() {
    runtime().block_on(async {
        let Some(pool) = test_pool().await else {
            return;
        };
        let bc = seed_bounded_context(&pool).await;
        let et = seed_event_type(&pool, &bc, "MoneyDeposited").await;

        let unchanged = seed_async_projection(&pool, &bc, "AccountBalance", vec![et.clone()]).await;
        seed_async_projection(&pool, &bc, "AccountBalanceCopy", vec![et.clone()]).await;

        insert_plain_event(&pool, &bc, &et, 20).await;
        db::catch_up_bounded_context(&pool, &bc.name, &TestDispatcher)
            .await
            .unwrap();

        // Only "AccountBalanceCopy" gets a building rebuild - "AccountBalance"
        // stays a plain, never-rebuilt projection throughout.
        let rebuild = ProjectionRebuild {
            projection: db::get_projection(&pool, &bc.name, "AccountBalanceCopy")
                .await
                .unwrap()
                .unwrap(),
            schema: r#"{"properties":{"total":{"type":"integer"}}}"#.to_string(),
            schema_version: 2,
            consumed_event_types: vec![et.clone()],
            sync: false,
            caught_up_to: None,
            status: ProjectionRebuildStatus::Building,
        };
        db::upsert_projection_rebuild(&pool, &rebuild)
            .await
            .unwrap();

        let last_seq = insert_plain_event(&pool, &bc, &et, 5).await;
        db::catch_up_bounded_context(&pool, &bc.name, &TestDispatcher)
            .await
            .unwrap();

        // The building rebuild promoted for real, with its own schema -
        // proves the batched fetch found it at all (not silently dropped).
        assert!(db::get_projection_rebuild(
            &pool,
            &bc.name,
            "AccountBalanceCopy",
            ProjectionRebuildStatus::Building
        )
        .await
        .unwrap()
        .is_none());
        let promoted_copy = db::get_projection(&pool, &bc.name, "AccountBalanceCopy")
            .await
            .unwrap()
            .unwrap();
        assert_eq!(promoted_copy.schema, rebuild.schema);
        assert_eq!(promoted_copy.schema_version, 2);
        assert_eq!(promoted_copy.caught_up_to, Some(last_seq));
        assert_eq!(
            db::get_projection_state(&pool, &bc.name, "AccountBalanceCopy", "")
                .await
                .unwrap(),
            Some("25".to_string())
        );

        // The *other* projection was never touched by the rebuild
        // machinery at all - its own schema/schema_version are exactly
        // what they were seeded with, never "AccountBalanceCopy"'s.
        // Proves the batched query didn't attribute the building row (or
        // its consumed_event_types) to the wrong projection.
        assert!(db::get_projection_rebuild(
            &pool,
            &bc.name,
            "AccountBalance",
            ProjectionRebuildStatus::Building
        )
        .await
        .unwrap()
        .is_none());
        let plain = db::get_projection(&pool, &bc.name, "AccountBalance")
            .await
            .unwrap()
            .unwrap();
        assert_eq!(plain.schema, unchanged.schema);
        assert_eq!(plain.schema_version, unchanged.schema_version);
        // Caught up via the ordinary fold path, same as any registered
        // async projection with no rebuild in flight.
        assert_eq!(plain.caught_up_to, Some(last_seq));
        assert_eq!(
            db::get_projection_state(&pool, &bc.name, "AccountBalance", "")
                .await
                .unwrap(),
            Some("25".to_string())
        );
    });
}

/// Drift audit finding #6 (2026-08-20, see project memory
/// `skilj-drift-audit-2026-08-20`): a rebuild whose own `caught_up_to`
/// no longer matches the bounded context's real latest sequence -
/// because a new event committed after the fold pass that produced it -
/// must defer promotion rather than strand that event. Constructs the
/// stale state directly (a real `catch_up_bounded_context` fold pass
/// would take an extra tick to reach the same point; asserting on
/// `promote_projection_rebuild`'s own return value directly is a more
/// exact proof of the deferral logic itself than routing through that
/// extra layer), then proves the deferred rebuild is not stuck forever -
/// the very next tick folds the new event in and promotes for real.
#[test]
fn promotion_defers_instead_of_stranding_an_event_committed_after_the_fold_pass() {
    runtime().block_on(async {
        let Some(pool) = test_pool().await else {
            return;
        };
        let bc = seed_bounded_context(&pool).await;
        let et = seed_event_type(&pool, &bc, "MoneyDeposited").await;
        let existing = seed_async_projection(&pool, &bc, "AccountBalance", vec![et.clone()]).await;

        let first_seq = insert_plain_event(&pool, &bc, &et, 20).await;

        // A building rebuild already fully caught up to first_seq -
        // exactly what catch_up_bounded_context's own fold loop would
        // have just produced, immediately eligible for promotion.
        // sync: true - this is specifically the async->sync promotion
        // finding #6 is about; ProjectionRebuild.sync is the target state
        // to promote *to*, not a description of the rebuild's own nature.
        let rebuild = ProjectionRebuild {
            projection: existing,
            schema: r#"{"properties":{"total":{"type":"integer"}}}"#.to_string(),
            schema_version: 2,
            consumed_event_types: vec![et.clone()],
            sync: true,
            caught_up_to: Some(first_seq),
            status: ProjectionRebuildStatus::Building,
        };
        db::upsert_projection_rebuild(&pool, &rebuild)
            .await
            .unwrap();

        // The race: a second event commits after that fold pass, before
        // promotion runs.
        let second_seq = insert_plain_event(&pool, &bc, &et, 5).await;

        let promoted = db::promote_projection_rebuild(&pool, &bc.name, "AccountBalance")
            .await
            .unwrap();
        assert!(
            !promoted,
            "promotion must defer, not strand second_seq's own event"
        );

        // Deferred, not lost: the building rebuild survives untouched,
        // and the live projection is still async - neither side silently
        // dropped the new event.
        let still_building = db::get_projection_rebuild(
            &pool,
            &bc.name,
            "AccountBalance",
            ProjectionRebuildStatus::Building,
        )
        .await
        .unwrap()
        .expect("a deferred promotion must leave the building rebuild in place");
        assert_eq!(still_building.caught_up_to, Some(first_seq));
        let still_async = db::get_projection(&pool, &bc.name, "AccountBalance")
            .await
            .unwrap()
            .unwrap();
        assert!(!still_async.sync);

        // The next tick: folds second_seq into the still-building
        // rebuild, then promotes for real - self-correcting, not stuck.
        db::catch_up_bounded_context(&pool, &bc.name, &TestDispatcher)
            .await
            .unwrap();

        assert!(db::get_projection_rebuild(
            &pool,
            &bc.name,
            "AccountBalance",
            ProjectionRebuildStatus::Building
        )
        .await
        .unwrap()
        .is_none());
        let promoted_projection = db::get_projection(&pool, &bc.name, "AccountBalance")
            .await
            .unwrap()
            .unwrap();
        assert!(promoted_projection.sync);
        assert_eq!(promoted_projection.caught_up_to, Some(second_seq));
        // Position only, deliberately - this test's own rebuild fixture
        // starts from a synthetic caught_up_to rather than a real fold
        // pass, so its own projection_rebuild_state was never seeded to
        // match; state-fold correctness after a real replay is already
        // covered by a_building_rebuild_replays_from_the_start_and_promotes_once_caught_up
        // above. What this test proves is that caught_up_to ends up
        // exactly at second_seq, not stranded at first_seq.
    });
}

/// docs/architecture.md §195: a catch-up chunk holds the projection row
/// for its whole run. Promotion takes the bounded context's sequence lock
/// first, so waiting there for the chunk stalled every write. It defers
/// instead, and promotes on a later call once the row is free.
#[test]
fn promotion_defers_instead_of_waiting_for_a_catch_up_chunk() {
    runtime().block_on(async {
        let Some(pool) = test_pool().await else {
            return;
        };
        let bc = seed_bounded_context(&pool).await;
        let et = seed_event_type(&pool, &bc, "MoneyDeposited").await;
        let existing = seed_async_projection(&pool, &bc, "AccountBalance", vec![et.clone()]).await;
        let seq = insert_plain_event(&pool, &bc, &et, 20).await;
        db::upsert_projection_rebuild(
            &pool,
            &ProjectionRebuild {
                projection: existing,
                schema: r#"{"properties":{"total":{"type":"integer"}}}"#.to_string(),
                schema_version: 2,
                consumed_event_types: vec![et.clone()],
                sync: true,
                caught_up_to: Some(seq),
                status: ProjectionRebuildStatus::Building,
            },
        )
        .await
        .unwrap();

        // Held the way `fold_catch_up_chunk` holds it.
        let schema = format!("\"bc_{}\"", bc.name);
        let mut chunk = pool.begin().await.unwrap();
        sqlx::query(sqlx::AssertSqlSafe(format!(
            "SELECT 1 FROM {schema}.projections WHERE name = 'AccountBalance' FOR NO KEY UPDATE"
        )))
        .execute(&mut *chunk)
        .await
        .unwrap();

        let promoted = tokio::time::timeout(
            std::time::Duration::from_secs(5),
            db::promote_projection_rebuild(&pool, &bc.name, "AccountBalance"),
        )
        .await
        .expect("promotion waited for the chunk")
        .unwrap();
        assert!(
            !promoted,
            "promotion must defer while a chunk holds the row"
        );
        // Writes go on meanwhile: the promotion let go of the sequence lock.
        tokio::time::timeout(
            std::time::Duration::from_secs(5),
            insert_plain_event(&pool, &bc, &et, 1),
        )
        .await
        .expect("a write waited behind the promotion");

        skilj_core::db::commit(chunk).await.unwrap();
        db::catch_up_bounded_context(&pool, &bc.name, &TestDispatcher)
            .await
            .unwrap();
        let projection = db::get_projection(&pool, &bc.name, "AccountBalance")
            .await
            .unwrap()
            .unwrap();
        assert!(projection.sync, "promoted once the row was free");
    });
}

/// The same finding, proven under a genuine concurrent race rather than
/// a hand-sequenced one - `tokio::join!`, the same real-concurrency
/// pattern `admin_context_bootstrap.rs`'s own
/// `two_concurrent_builds_against_a_fresh_database_both_succeed` uses.
/// Whichever side actually wins the bounded context's own `sequence` row
/// lock varies run to run - that's real, uncontrolled scheduling, not
/// something this test tries to pin - but the *final* state must be
/// identical either way: fully promoted, fully caught up, nothing
/// stranded. A follow-up `catch_up_bounded_context` call after the race
/// (standing in for "the next scheduled tick", exactly like the deferral
/// test above) is what makes that true regardless of which side won -
/// without the fix, this would only converge on one of the two possible
/// orderings, not both.
#[test]
fn a_real_concurrent_event_and_promotion_never_strand_the_event() {
    runtime().block_on(async {
        let Some(pool) = test_pool().await else {
            return;
        };
        let bc = seed_bounded_context(&pool).await;
        let et = seed_event_type(&pool, &bc, "MoneyDeposited").await;
        let existing = seed_async_projection(&pool, &bc, "AccountBalance", vec![et.clone()]).await;

        let first_seq = insert_plain_event(&pool, &bc, &et, 20).await;

        let rebuild = ProjectionRebuild {
            projection: existing,
            schema: r#"{"properties":{"total":{"type":"integer"}}}"#.to_string(),
            schema_version: 2,
            consumed_event_types: vec![et.clone()],
            sync: true,
            caught_up_to: Some(first_seq),
            status: ProjectionRebuildStatus::Building,
        };
        db::upsert_projection_rebuild(&pool, &rebuild)
            .await
            .unwrap();

        let (second_seq, promoted) = tokio::join!(
            insert_event_via_the_locked_path(&pool, &bc, &et, 5),
            db::promote_projection_rebuild(&pool, &bc.name, "AccountBalance"),
        );
        // Whichever side won, this must not have errored - a real `Err`
        // here (as opposed to `Ok(false)`, the legitimate "deferred"
        // outcome) would be a genuine failure worth surfacing, not
        // something to silently swallow.
        promoted.unwrap();

        db::catch_up_bounded_context(&pool, &bc.name, &TestDispatcher)
            .await
            .unwrap();

        assert!(db::get_projection_rebuild(
            &pool,
            &bc.name,
            "AccountBalance",
            ProjectionRebuildStatus::Building
        )
        .await
        .unwrap()
        .is_none());
        let final_projection = db::get_projection(&pool, &bc.name, "AccountBalance")
            .await
            .unwrap()
            .unwrap();
        assert!(final_projection.sync);
        // Position only, deliberately - see the deferral test above's own
        // identical comment for why (a synthetic caught_up_to, not a real
        // fold pass, backs this fixture's rebuild).
        assert_eq!(final_projection.caught_up_to, Some(second_seq));
    });
}

/// issue #25's investigation: while checking whether the
/// existing "every instance redundantly redoes the same idempotent work"
/// design (docs/architecture.md §22) actually holds for async
/// `Projection` catch-up (unlike the scheduler/deadline paths, which are
/// idempotent by construction - `WHERE status = 'pending'`/idempotency-
/// key dedup), a real `tokio::join!` race between two independent
/// `catch_up_bounded_context` calls (the same real-concurrency pattern
/// `a_real_concurrent_event_and_promotion_never_strand_the_event` above
/// uses) proved it didn't: without a per-row position check, the second
/// instance re-reads the first instance's already-folded state and folds
/// the same event into it a second time. Fixed by `projection_state.as_of_sequence`,
/// mirroring `snapshots.as_of_sequence`'s own already-correct design
/// (docs/architecture.md §19's "Problem 2"). Before the fix this failed
/// nondeterministically (whichever instance's row lock lost the race
/// double-folded) - `AccountBalance` landing on 40 instead of 20 in most
/// runs; after the fix it's deterministic every run.
#[test]
fn two_concurrent_instances_never_double_fold_the_same_event() {
    runtime().block_on(async {
        let Some(pool) = test_pool().await else {
            return;
        };
        let bc = seed_bounded_context(&pool).await;
        let et = seed_event_type(&pool, &bc, "MoneyDeposited").await;
        seed_async_projection(&pool, &bc, "AccountBalance", vec![et.clone()]).await;
        insert_plain_event(&pool, &bc, &et, 20).await;

        let (r1, r2) = tokio::join!(
            db::catch_up_bounded_context(&pool, &bc.name, &TestDispatcher),
            db::catch_up_bounded_context(&pool, &bc.name, &TestDispatcher),
        );
        r1.unwrap();
        r2.unwrap();

        let state = db::get_projection_state(&pool, &bc.name, "AccountBalance", "")
            .await
            .unwrap();
        assert_eq!(state, Some("20".to_string()));
    });
}

/// The same finding's other real reachable path: `register_projection`'s
/// own `existing = get_projection(...)` in `skilj/src/lib.rs`'s
/// reconciliation loop is a plain read-then-decide with no claim
/// mechanism, so two instances both starting up at once and both
/// registering the identical brand-new sync projection for the first
/// time would both independently decide `needs_history_fold: true` and
/// both call `fold_history_into_new_sync_projection` - a second, distinct
/// call site racing the exact same `projection_state` rows, closed by
/// the identical `as_of_sequence` check.
#[test]
fn two_concurrent_first_time_registrations_never_double_fold_history() {
    runtime().block_on(async {
        let Some(pool) = test_pool().await else {
            return;
        };
        let bc = seed_bounded_context(&pool).await;
        let et = seed_event_type(&pool, &bc, "MoneyDeposited").await;
        insert_plain_event(&pool, &bc, &et, 20).await;

        let projection = Projection {
            bounded_context: bc.clone(),
            name: "AccountBalance".to_string(),
            schema: r#"{"properties":{}}"#.to_string(),
            schema_version: 1,
            consumed_event_types: vec![et.clone()],
            sync: true,
            caught_up_to: None,
            owner_tag_key: None,
            requires_capability: None,
        };

        // `projection_state.projection_name` is a foreign key into
        // `projections` - the real caller (`skilj/src/lib.rs`'s
        // reconciliation loop) always `upsert_projection`s before ever
        // calling `fold_history_into_new_sync_projection`.
        db::upsert_projection(&pool, &projection).await.unwrap();

        let (r1, r2) = tokio::join!(
            db::fold_history_into_new_sync_projection(&pool, &projection, &TestDispatcher),
            db::fold_history_into_new_sync_projection(&pool, &projection, &TestDispatcher),
        );
        r1.unwrap();
        r2.unwrap();

        let state = db::get_projection_state(&pool, &bc.name, "AccountBalance", "")
            .await
            .unwrap();
        assert_eq!(state, Some("20".to_string()));
    });
}

/// issue #25 (docs/architecture.md §51) - proves
/// `catch_up_partitioned_projection`'s core correctness claim under a
/// real race: `M` concurrent instances (`tokio::join!`, the same
/// real-concurrency pattern `two_concurrent_instances_never_double_fold_the_same_event`
/// above uses) both calling `catch_up_bounded_context` against the same
/// `PARTITION_COUNT = 4` projection with three distinct keys (accounts),
/// several deposits spread across them. Every account's final folded
/// state must be exactly its own deposits' sum - no loss (a partition
/// nobody ever claims), and no double-fold (two instances both winning
/// the same partition's lock, impossible by construction, but this is
/// the test that would catch it if the guard ever regressed).
#[test]
fn partitioned_projection_concurrent_instances_fold_every_key_exactly_once() {
    runtime().block_on(async {
        let Some(pool) = test_pool().await else {
            return;
        };
        let bc = seed_bounded_context(&pool).await;
        let et = seed_event_type(&pool, &bc, "MoneyDeposited").await;
        seed_async_projection(&pool, &bc, "PartitionedAccountBalances", vec![et.clone()]).await;

        insert_keyed_event(&pool, &bc, &et, "acc-a", 10).await;
        insert_keyed_event(&pool, &bc, &et, "acc-b", 20).await;
        insert_keyed_event(&pool, &bc, &et, "acc-a", 5).await;
        insert_keyed_event(&pool, &bc, &et, "acc-c", 7).await;
        insert_keyed_event(&pool, &bc, &et, "acc-b", 3).await;
        insert_keyed_event(&pool, &bc, &et, "acc-c", 1).await;

        let (r1, r2, r3) = tokio::join!(
            db::catch_up_bounded_context(&pool, &bc.name, &TestDispatcher),
            db::catch_up_bounded_context(&pool, &bc.name, &TestDispatcher),
            db::catch_up_bounded_context(&pool, &bc.name, &TestDispatcher),
        );
        r1.unwrap();
        r2.unwrap();
        r3.unwrap();

        // A partition a losing instance's tick never got to claim (or
        // claimed but lost the lock race on) simply isn't caught up yet
        // after just one round - a second tick, standing in for the next
        // scheduled poll, is what a real fleet would give it anyway.
        db::catch_up_bounded_context(&pool, &bc.name, &TestDispatcher)
            .await
            .unwrap();

        let state_a =
            db::get_projection_state(&pool, &bc.name, "PartitionedAccountBalances", "acc-a")
                .await
                .unwrap();
        let state_b =
            db::get_projection_state(&pool, &bc.name, "PartitionedAccountBalances", "acc-b")
                .await
                .unwrap();
        let state_c =
            db::get_projection_state(&pool, &bc.name, "PartitionedAccountBalances", "acc-c")
                .await
                .unwrap();
        assert_eq!(state_a, Some("15".to_string()));
        assert_eq!(state_b, Some("23".to_string()));
        assert_eq!(state_c, Some("8".to_string()));
    });
}

/// issue #25 - `projections.caught_up_to` (the single external
/// source of truth GraphQL's `caughtUpTo`/`wait_until_caught_up` depend
/// on) must stay a correct, monotonically non-decreasing rollup across
/// several ticks interleaved with new events landing, exactly reaching
/// `latest_sequence` once every partition has genuinely caught up - not
/// a per-partition number leaking through, and never regressing partway.
#[test]
fn partitioned_projection_caught_up_to_never_regresses_and_reaches_latest() {
    runtime().block_on(async {
        let Some(pool) = test_pool().await else {
            return;
        };
        let bc = seed_bounded_context(&pool).await;
        let et = seed_event_type(&pool, &bc, "MoneyDeposited").await;
        seed_async_projection(&pool, &bc, "PartitionedAccountBalances", vec![et.clone()]).await;

        insert_keyed_event(&pool, &bc, &et, "acc-a", 1).await;
        insert_keyed_event(&pool, &bc, &et, "acc-b", 2).await;

        let mut last_caught_up_to = None;
        for _ in 0..3 {
            db::catch_up_bounded_context(&pool, &bc.name, &TestDispatcher)
                .await
                .unwrap();
            let projection = db::get_projection(&pool, &bc.name, "PartitionedAccountBalances")
                .await
                .unwrap()
                .unwrap();
            if let (Some(last), Some(current)) = (last_caught_up_to, projection.caught_up_to) {
                assert!(
                    current >= last,
                    "caught_up_to regressed: {last} -> {current}"
                );
            }
            last_caught_up_to = projection.caught_up_to;
        }

        let last_seq = insert_keyed_event(&pool, &bc, &et, "acc-c", 3).await;
        for _ in 0..3 {
            db::catch_up_bounded_context(&pool, &bc.name, &TestDispatcher)
                .await
                .unwrap();
        }

        let projection = db::get_projection(&pool, &bc.name, "PartitionedAccountBalances")
            .await
            .unwrap()
            .unwrap();
        assert_eq!(projection.caught_up_to, Some(last_seq));
    });
}

/// issue #25 - `PARTITION_COUNT = 4` with only one real key
/// touched: three of the four partitions have no matching key at all in
/// any event, proving `catch_up_partitioned_projection`'s own idle
/// partitions still advance their own progress (so the rollup can still
/// reach `latest`) purely from scanning the batch, not from ever
/// actually folding anything.
#[test]
fn partitioned_projection_uneven_key_distribution_converges() {
    runtime().block_on(async {
        let Some(pool) = test_pool().await else {
            return;
        };
        let bc = seed_bounded_context(&pool).await;
        let et = seed_event_type(&pool, &bc, "MoneyDeposited").await;
        seed_async_projection(&pool, &bc, "PartitionedAccountBalances", vec![et.clone()]).await;

        insert_keyed_event(&pool, &bc, &et, "only-account", 4).await;
        insert_keyed_event(&pool, &bc, &et, "only-account", 6).await;
        let last_seq = insert_keyed_event(&pool, &bc, &et, "only-account", 1).await;

        for _ in 0..2 {
            db::catch_up_bounded_context(&pool, &bc.name, &TestDispatcher)
                .await
                .unwrap();
        }

        let projection = db::get_projection(&pool, &bc.name, "PartitionedAccountBalances")
            .await
            .unwrap()
            .unwrap();
        assert_eq!(projection.caught_up_to, Some(last_seq));
        let state = db::get_projection_state(
            &pool,
            &bc.name,
            "PartitionedAccountBalances",
            "only-account",
        )
        .await
        .unwrap();
        assert_eq!(state, Some("11".to_string()));
    });
}

/// issue #25 - one bounded context registering both an
/// unpartitioned (`AccountBalance`) and a partitioned
/// (`PartitionedAccountBalances`) projection at once, proving the
/// `unpartitioned_async_projections`/`partitioned_async_projections`
/// split inside `catch_up_bounded_context` doesn't cross-contaminate
/// either path within one tick.
#[test]
fn catching_up_a_bounded_context_with_both_partitioned_and_unpartitioned_projections_keeps_both_correct(
) {
    runtime().block_on(async {
        let Some(pool) = test_pool().await else {
            return;
        };
        let bc = seed_bounded_context(&pool).await;
        let et = seed_event_type(&pool, &bc, "MoneyDeposited").await;
        seed_async_projection(&pool, &bc, "AccountBalance", vec![et.clone()]).await;
        seed_async_projection(&pool, &bc, "PartitionedAccountBalances", vec![et.clone()]).await;

        insert_keyed_event(&pool, &bc, &et, "acc-a", 10).await;
        insert_keyed_event(&pool, &bc, &et, "acc-b", 20).await;

        db::catch_up_bounded_context(&pool, &bc.name, &TestDispatcher)
            .await
            .unwrap();
        db::catch_up_bounded_context(&pool, &bc.name, &TestDispatcher)
            .await
            .unwrap();

        let unpartitioned_state = db::get_projection_state(&pool, &bc.name, "AccountBalance", "")
            .await
            .unwrap();
        assert_eq!(unpartitioned_state, Some("30".to_string()));

        let a = db::get_projection_state(&pool, &bc.name, "PartitionedAccountBalances", "acc-a")
            .await
            .unwrap();
        let b = db::get_projection_state(&pool, &bc.name, "PartitionedAccountBalances", "acc-b")
            .await
            .unwrap();
        assert_eq!(a, Some("10".to_string()));
        assert_eq!(b, Some("20".to_string()));
    });
}

/// A `building` rebuild that vanishes *after* this tick's own fold loop
/// but before its promote check re-reads it must be skipped, not panic -
/// another instance's overlapping tick promoting it (which deletes the
/// building row), or a `DeleteBoundedContext` landing mid-tick, both do
/// exactly that. The re-read used to `.expect()` the row was still
/// there, and since `SkiljBuilder::build()` drives every bounded
/// context's catch-up from one spawned task, that single panic stopped
/// async projection catch-up for the whole process until restart. A
/// trigger that deletes the row the moment the fold stamps its
/// `caught_up_to` lands the removal in exactly that gap every run,
/// rather than hoping a real race hits it.
#[test]
fn a_rebuild_removed_mid_tick_is_skipped_not_a_panic() {
    runtime().block_on(async {
        let Some(pool) = test_pool().await else {
            return;
        };
        let bc = seed_bounded_context(&pool).await;
        let et = seed_event_type(&pool, &bc, "MoneyDeposited").await;
        let existing = seed_async_projection(&pool, &bc, "AccountBalance", vec![et.clone()]).await;

        let rebuild = ProjectionRebuild {
            projection: existing,
            schema: r#"{"properties":{"total":{"type":"integer"}}}"#.to_string(),
            schema_version: 2,
            consumed_event_types: vec![et.clone()],
            sync: false,
            caught_up_to: None,
            status: ProjectionRebuildStatus::Building,
        };
        db::upsert_projection_rebuild(&pool, &rebuild)
            .await
            .unwrap();

        let schema = format!("\"bc_{}\"", bc.name);
        sqlx::query(sqlx::AssertSqlSafe(format!(
            "CREATE FUNCTION {schema}.remove_rebuild_mid_tick() RETURNS trigger \
             LANGUAGE plpgsql AS $$ BEGIN \
               DELETE FROM {schema}.projection_rebuild_state \
                 WHERE projection_name = NEW.projection_name AND status = 'building'; \
               DELETE FROM {schema}.projection_rebuild_consumed_event_types \
                 WHERE projection_name = NEW.projection_name AND status = 'building'; \
               DELETE FROM {schema}.projection_rebuilds \
                 WHERE projection_name = NEW.projection_name AND status = 'building'; \
               RETURN NULL; \
             END $$"
        )))
        .execute(&pool)
        .await
        .unwrap();
        sqlx::query(sqlx::AssertSqlSafe(format!(
            "CREATE TRIGGER remove_rebuild_mid_tick \
             AFTER UPDATE OF caught_up_to ON {schema}.projection_rebuilds \
             FOR EACH ROW WHEN (NEW.status = 'building') \
             EXECUTE FUNCTION {schema}.remove_rebuild_mid_tick()"
        )))
        .execute(&pool)
        .await
        .unwrap();

        insert_plain_event(&pool, &bc, &et, 20).await;
        db::catch_up_bounded_context(&pool, &bc.name, &TestDispatcher)
            .await
            .unwrap();

        // The removal stood and the live projection kept folding as normal.
        assert!(db::get_projection_rebuild(
            &pool,
            &bc.name,
            "AccountBalance",
            ProjectionRebuildStatus::Building
        )
        .await
        .unwrap()
        .is_none());
        let live = db::get_projection(&pool, &bc.name, "AccountBalance")
            .await
            .unwrap()
            .unwrap();
        assert_eq!(live.schema_version, 1);
        assert_eq!(
            db::get_projection_state(&pool, &bc.name, "AccountBalance", "")
                .await
                .unwrap(),
            Some("20".to_string())
        );
    });
}

/// A cold-start catch-up over a history longer than
/// `MAX_EVENTS_PER_CATCH_UP_TICK` folds exactly that many events in its
/// first tick (so the backlog is never loaded whole) and finishes on the
/// next, with the same final state as an unbounded fold.
#[test]
fn a_cold_start_catch_up_over_a_long_history_spans_ticks() {
    runtime().block_on(async {
        let Some(pool) = test_pool().await else {
            return;
        };
        let bc = seed_bounded_context(&pool).await;
        let et = seed_event_type(&pool, &bc, "MoneyDeposited").await;
        seed_async_projection(&pool, &bc, "AccountBalance", vec![et.clone()]).await;
        let cap = db::MAX_EVENTS_PER_CATCH_UP_TICK;
        let mut sequences = Vec::new();
        for _ in 0..cap + 3 {
            sequences.push(insert_plain_event(&pool, &bc, &et, 1).await);
        }

        let caught_up_to = |pool: Pool, bc: String| async move {
            db::get_projection(&pool, &bc, "AccountBalance")
                .await
                .unwrap()
                .unwrap()
                .caught_up_to
        };
        db::catch_up_bounded_context(&pool, &bc.name, &TestDispatcher)
            .await
            .unwrap();
        assert_eq!(
            caught_up_to(pool.clone(), bc.name.clone()).await,
            Some(sequences[cap as usize - 1])
        );
        db::catch_up_bounded_context(&pool, &bc.name, &TestDispatcher)
            .await
            .unwrap();
        assert_eq!(
            caught_up_to(pool.clone(), bc.name.clone()).await,
            sequences.last().copied()
        );
        assert_eq!(
            db::get_projection_state(&pool, &bc.name, "AccountBalance", "")
                .await
                .unwrap(),
            Some((cap + 3).to_string())
        );
    });
}

/// docs/architecture.md §182: catch-up folds a chunk of events per
/// transaction, but an event whose fold fails mid-chunk doesn't take the
/// events before it down with it - they commit, the error is returned,
/// and every later tick stops at the same event without folding anything
/// twice.
#[test]
fn a_failing_event_mid_chunk_keeps_the_progress_before_it() {
    runtime().block_on(async {
        let Some(pool) = test_pool().await else {
            return;
        };
        let bc = seed_bounded_context(&pool).await;
        let et = seed_event_type(&pool, &bc, "MoneyDeposited").await;
        seed_async_projection(&pool, &bc, "AccountBalance", vec![et.clone()]).await;
        let mut last_good = 0;
        for _ in 0..5 {
            last_good = insert_plain_event(&pool, &bc, &et, 1).await;
        }
        insert_plain_event(&pool, &bc, &et, POISON_AMOUNT).await;
        for _ in 0..3 {
            insert_plain_event(&pool, &bc, &et, 1).await;
        }

        for _ in 0..2 {
            assert!(
                db::catch_up_bounded_context(&pool, &bc.name, &TestDispatcher)
                    .await
                    .is_err(),
                "the poison event's failure is returned"
            );
            let projection = db::get_projection(&pool, &bc.name, "AccountBalance")
                .await
                .unwrap()
                .unwrap();
            assert_eq!(projection.caught_up_to, Some(last_good));
            assert_eq!(
                db::get_projection_state(&pool, &bc.name, "AccountBalance", "")
                    .await
                    .unwrap(),
                Some("5".to_string())
            );
        }
    });
}

/// docs/architecture.md §182: a rebuild over a history longer than one
/// chunk replays it across several transactions in one tick, each chunk
/// starting where the last left off, and promotes with every event folded
/// exactly once.
#[test]
fn a_rebuild_over_several_chunks_folds_every_event_once() {
    runtime().block_on(async {
        let Some(pool) = test_pool().await else {
            return;
        };
        let bc = seed_bounded_context(&pool).await;
        let et = seed_event_type(&pool, &bc, "MoneyDeposited").await;
        let existing = seed_async_projection(&pool, &bc, "AccountBalance", vec![et.clone()]).await;
        for _ in 0..250 {
            insert_plain_event(&pool, &bc, &et, 1).await;
        }
        db::catch_up_bounded_context(&pool, &bc.name, &TestDispatcher)
            .await
            .unwrap();

        db::upsert_projection_rebuild(
            &pool,
            &ProjectionRebuild {
                projection: existing.clone(),
                schema: r#"{"properties":{"total":{"type":"integer"}}}"#.to_string(),
                schema_version: 2,
                consumed_event_types: vec![et.clone()],
                sync: false,
                caught_up_to: None,
                status: ProjectionRebuildStatus::Building,
            },
        )
        .await
        .unwrap();
        db::catch_up_bounded_context(&pool, &bc.name, &TestDispatcher)
            .await
            .unwrap();

        assert!(db::get_projection_rebuild(
            &pool,
            &bc.name,
            "AccountBalance",
            ProjectionRebuildStatus::Building
        )
        .await
        .unwrap()
        .is_none());
        let promoted = db::get_projection(&pool, &bc.name, "AccountBalance")
            .await
            .unwrap()
            .unwrap();
        assert_eq!(promoted.schema_version, 2);
        assert_eq!(
            db::get_projection_state(&pool, &bc.name, "AccountBalance", "")
                .await
                .unwrap(),
            Some("250".to_string())
        );
    });
}

/// docs/architecture.md §113: registering a brand-new sync projection
/// while live writes keep committing. It used to be stored as sync and
/// then have its history folded: a write landing before the fold reached
/// the key created the key's row at the new event's sequence, and the
/// fold's `as_of_sequence` guard then skipped every earlier event - the
/// history silently lost. Now it's stored async while its history is
/// folded, and becomes sync under the sequence lock after the tail.
/// However the writes interleave, every event is folded exactly once.
#[test]
fn registering_a_sync_projection_during_live_writes_folds_every_event_once() {
    runtime().block_on(async {
        let Some(pool) = test_pool().await else {
            return;
        };
        let bc = seed_bounded_context(&pool).await;
        let et = seed_event_type(&pool, &bc, "MoneyDeposited").await;
        for _ in 0..300 {
            insert_plain_event(&pool, &bc, &et, 1).await;
        }
        let projection = Projection {
            bounded_context: bc.clone(),
            name: "AccountBalance".to_string(),
            schema: r#"{"properties":{}}"#.to_string(),
            schema_version: 1,
            consumed_event_types: vec![et.clone()],
            sync: true,
            caught_up_to: None,
            owner_tag_key: None,
            requires_capability: None,
        };

        let writes = async {
            for _ in 0..50 {
                insert_event_via_the_locked_path(&pool, &bc, &et, 1).await;
                tokio::task::yield_now().await;
            }
        };
        let (registered, ()) = tokio::join!(
            db::create_projection(&pool, &projection, true, &TestDispatcher),
            writes,
        );
        let registered = registered.unwrap();
        assert!(registered.sync);
        // Any write still to come folds live.
        insert_event_via_the_locked_path(&pool, &bc, &et, 1).await;

        let state = db::get_projection_state(&pool, &bc.name, "AccountBalance", "")
            .await
            .unwrap();
        assert_eq!(state, Some("351".to_string()));
        let stored = db::get_projection(&pool, &bc.name, "AccountBalance")
            .await
            .unwrap()
            .unwrap();
        assert!(stored.sync);
        assert_eq!(
            stored.caught_up_to,
            db::latest_sequence(&pool, &bc.name).await.unwrap()
        );
    });
}

/// §113's other race: a brand-new sync projection with no history yet
/// (nothing to fold) registered while matching events commit. A write
/// that read the projection list before the row appeared used to commit
/// an event the projection never saw.
#[test]
fn registering_a_sync_projection_with_no_history_misses_no_concurrent_event() {
    runtime().block_on(async {
        let Some(pool) = test_pool().await else {
            return;
        };
        let bc = seed_bounded_context(&pool).await;
        let et = seed_event_type(&pool, &bc, "MoneyDeposited").await;
        let projection = Projection {
            bounded_context: bc.clone(),
            name: "AccountBalance".to_string(),
            schema: r#"{"properties":{}}"#.to_string(),
            schema_version: 1,
            consumed_event_types: vec![et.clone()],
            sync: true,
            caught_up_to: None,
            owner_tag_key: None,
            requires_capability: None,
        };
        // As the caller found it: no matching event yet, so no fold.
        let writes = async {
            for _ in 0..20 {
                insert_event_via_the_locked_path(&pool, &bc, &et, 1).await;
                tokio::task::yield_now().await;
            }
        };
        let (registered, ()) = tokio::join!(
            db::create_projection(&pool, &projection, false, &TestDispatcher),
            writes,
        );
        registered.unwrap();

        let state = db::get_projection_state(&pool, &bc.name, "AccountBalance", "")
            .await
            .unwrap();
        assert_eq!(state, Some("20".to_string()));
    });
}

/// Registering a sync projection folds, under its bounded context's
/// `sequence` lock, whatever landed since its history fold - here two
/// events, since the caller found none. Every writer to the bounded
/// context waits on that lock holding a pooled connection. With the lock
/// held from outside, the registration queues first and two writers
/// behind it, filling a 3-connection pool; once the lock is released the
/// registration must read that tail on the connection it has. It used to
/// read it through the pool, which had none left, and everything waited
/// out the acquire timeout (docs/architecture.md §117).
#[test]
fn registering_a_sync_projection_needs_no_second_connection_under_the_lock() {
    runtime().block_on(async {
        let Some(pool) = test_pool().await else {
            return;
        };
        let bc = seed_bounded_context(&pool).await;
        let et = seed_event_type(&pool, &bc, "MoneyDeposited").await;
        insert_event_via_the_locked_path(&pool, &bc, &et, 1).await;
        insert_event_via_the_locked_path(&pool, &bc, &et, 1).await;
        let small = db::PgPoolOptions::new()
            .max_connections(3)
            .acquire_timeout(std::time::Duration::from_secs(5))
            .connect_with((*pool.connect_options()).clone())
            .await
            .unwrap();
        let projection = Projection {
            bounded_context: bc.clone(),
            name: "AccountBalance".to_string(),
            schema: r#"{"properties":{}}"#.to_string(),
            schema_version: 1,
            consumed_event_types: vec![et.clone()],
            sync: true,
            caught_up_to: None,
            owner_tag_key: None,
            requires_capability: None,
        };

        let mut blocker = pool.begin().await.unwrap();
        sqlx::query(sqlx::AssertSqlSafe(format!(
            "SELECT next_value FROM \"bc_{}\".sequence FOR UPDATE",
            bc.name
        )))
        .execute(&mut *blocker)
        .await
        .unwrap();

        let registration = tokio::spawn({
            let small = small.clone();
            let projection = projection.clone();
            async move { db::create_projection(&small, &projection, false, &TestDispatcher).await }
        });
        tokio::time::sleep(std::time::Duration::from_millis(500)).await;
        let writers: Vec<_> = (0..2)
            .map(|_| {
                let small = small.clone();
                let bc = bc.clone();
                let et = et.clone();
                tokio::spawn(async move {
                    insert_event_via_the_locked_path(&small, &bc, &et, 1).await;
                })
            })
            .collect();
        tokio::time::sleep(std::time::Duration::from_millis(500)).await;
        skilj_core::db::commit(blocker).await.unwrap();

        tokio::time::timeout(std::time::Duration::from_secs(4), registration)
            .await
            .expect("the registration stalled waiting for a second pooled connection")
            .unwrap()
            .unwrap();
        for writer in writers {
            tokio::time::timeout(std::time::Duration::from_secs(4), writer)
                .await
                .expect("a writer stalled behind the registration")
                .unwrap();
        }

        let state = db::get_projection_state(&pool, &bc.name, "AccountBalance", "")
            .await
            .unwrap();
        assert_eq!(state, Some("4".to_string()));
    });
}

/// docs/architecture.md §151: a catch-up working from a stale snapshot
/// must not carry on folding a rebuild that was restarted under it (a
/// `rebuildProjection` arriving mid-build resets `caught_up_to` to NULL
/// with a new definition). Here the rebuild had folded event 0 into state
/// the old definition produced (`1000`, deliberately wrong for the new
/// one); a catch-up reaches event 1 while the test holds the rebuild
/// row's lock, and the test restarts the rebuild before letting go. The
/// stale catch-up used to fold on from `1000`, set `caught_up_to` itself
/// and promote `1012`; the restarted rebuild must instead be replayed from
/// nothing and promote `20 + 5 + 7`.
#[test]
fn a_rebuild_restarted_under_a_stale_catch_up_is_replayed_from_nothing() {
    runtime().block_on(async {
        let Some(pool) = test_pool().await else {
            return;
        };
        let bc = seed_bounded_context(&pool).await;
        let et = seed_event_type(&pool, &bc, "MoneyDeposited").await;
        let existing = seed_async_projection(&pool, &bc, "AccountBalance", vec![et.clone()]).await;
        let first = insert_plain_event(&pool, &bc, &et, 20).await;
        insert_plain_event(&pool, &bc, &et, 5).await;
        insert_plain_event(&pool, &bc, &et, 7).await;

        let rebuild = ProjectionRebuild {
            projection: existing.clone(),
            schema: r#"{"properties":{"total":{"type":"integer"}}}"#.to_string(),
            schema_version: 2,
            consumed_event_types: vec![et.clone()],
            sync: false,
            caught_up_to: Some(first),
            status: ProjectionRebuildStatus::Building,
        };
        db::upsert_projection_rebuild(&pool, &rebuild)
            .await
            .unwrap();
        let schema = format!("\"bc_{}\"", bc.name);
        sqlx::query(sqlx::AssertSqlSafe(format!(
            "INSERT INTO {schema}.projection_rebuild_state \
             (projection_name, status, key, state, as_of_sequence, updated_at) \
             VALUES ('AccountBalance', 'building', '', '1000', $1, now())"
        )))
        .bind(first)
        .execute(&pool)
        .await
        .unwrap();

        let mut restart = pool.begin().await.unwrap();
        sqlx::query(sqlx::AssertSqlSafe(format!(
            "SELECT 1 FROM {schema}.projection_rebuilds \
             WHERE projection_name = 'AccountBalance' AND status = 'building' FOR UPDATE"
        )))
        .execute(&mut *restart)
        .await
        .unwrap();

        let stale = tokio::spawn({
            let (pool, name) = (pool.clone(), bc.name.clone());
            async move { db::catch_up_bounded_context(&pool, &name, &TestDispatcher).await }
        });
        // Long enough for the catch-up to take its snapshot and reach the
        // rebuild at event 1.
        tokio::time::sleep(std::time::Duration::from_millis(500)).await;
        sqlx::query(sqlx::AssertSqlSafe(format!(
            "UPDATE {schema}.projection_rebuilds SET caught_up_to = NULL, schema_version = 3 \
             WHERE projection_name = 'AccountBalance' AND status = 'building'"
        )))
        .execute(&mut *restart)
        .await
        .unwrap();
        skilj_core::db::commit(restart).await.unwrap();
        stale.await.unwrap().unwrap();

        for _ in 0..5 {
            db::catch_up_bounded_context(&pool, &bc.name, &TestDispatcher)
                .await
                .unwrap();
        }
        assert!(
            db::get_projection_rebuild(
                &pool,
                &bc.name,
                "AccountBalance",
                ProjectionRebuildStatus::Building
            )
            .await
            .unwrap()
            .is_none(),
            "the restarted rebuild must have been promoted"
        );
        let promoted = db::get_projection(&pool, &bc.name, "AccountBalance")
            .await
            .unwrap()
            .unwrap();
        assert_eq!(promoted.schema_version, 3);
        assert_eq!(
            db::get_projection_state(&pool, &bc.name, "AccountBalance", "")
                .await
                .unwrap(),
            Some("32".to_string())
        );
    });
}

/// docs/architecture.md §156: promotion locks the projection row, then
/// deletes its state rows. The async fold locked a state row first and
/// the projection row last, so a fold on one instance and a promotion on
/// another could each wait on the other - a deadlock Postgres broke by
/// aborting one. Here a transaction holds the projection row the way
/// promotion does while the fold runs, then deletes the state rows: the
/// fold must wait before touching them, so both finish.
#[test]
fn an_async_fold_never_deadlocks_against_a_promotion() {
    runtime().block_on(async {
        let Some(pool) = test_pool().await else {
            return;
        };
        let bc = seed_bounded_context(&pool).await;
        let et = seed_event_type(&pool, &bc, "MoneyDeposited").await;
        seed_async_projection(&pool, &bc, "AccountBalance", vec![et.clone()]).await;
        insert_plain_event(&pool, &bc, &et, 20).await;
        db::catch_up_bounded_context(&pool, &bc.name, &TestDispatcher)
            .await
            .unwrap();
        let second = insert_plain_event(&pool, &bc, &et, 5).await;

        let schema = format!("\"bc_{}\"", bc.name);
        let mut promotion = pool.begin().await.unwrap();
        sqlx::query(sqlx::AssertSqlSafe(format!(
            "UPDATE {schema}.projections SET schema_version = schema_version \
             WHERE name = 'AccountBalance'"
        )))
        .execute(&mut *promotion)
        .await
        .unwrap();

        let fold = tokio::spawn({
            let pool = pool.clone();
            let bc_name = bc.name.clone();
            async move { db::catch_up_bounded_context(&pool, &bc_name, &TestDispatcher).await }
        });
        // Until the fold is blocked on a lock in this bounded context.
        let waiting = format!("%{}%", bc.name);
        for attempt in 0.. {
            let (blocked,): (i64,) = sqlx::query_as(
                "SELECT count(*) FROM pg_stat_activity \
                 WHERE wait_event_type = 'Lock' AND query LIKE $1",
            )
            .bind(&waiting)
            .fetch_one(&pool)
            .await
            .unwrap();
            if blocked > 0 {
                break;
            }
            assert!(attempt < 500, "the fold never waited on the promotion");
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        }

        sqlx::query(sqlx::AssertSqlSafe(format!(
            "DELETE FROM {schema}.projection_state WHERE projection_name = 'AccountBalance'"
        )))
        .execute(&mut *promotion)
        .await
        .expect("the promotion's delete deadlocked");
        skilj_core::db::commit(promotion).await.unwrap();
        fold.await.unwrap().expect("the fold deadlocked");

        let projection = db::get_projection(&pool, &bc.name, "AccountBalance")
            .await
            .unwrap()
            .unwrap();
        assert_eq!(projection.caught_up_to, Some(second));
    });
}

/// docs/architecture.md §160: an instance whose dispatcher doesn't know a
/// projection - an older version during a rolling deploy, or one whose
/// code no longer declares it - leaves it alone. It used to walk every
/// registered projection, find no keys for one it didn't know, and
/// advance its `caught_up_to` past events nothing ever folded, which no
/// instance would then revisit.
#[test]
fn catch_up_leaves_a_projection_it_does_not_know_alone() {
    runtime().block_on(async {
        let Some(pool) = test_pool().await else {
            return;
        };
        let bc = seed_bounded_context(&pool).await;
        let et = seed_event_type(&pool, &bc, "MoneyDeposited").await;
        seed_async_projection(&pool, &bc, "AccountBalance", vec![et.clone()]).await;
        seed_async_projection(&pool, &bc, "SomeoneElsesProjection", vec![et.clone()]).await;
        let last = insert_plain_event(&pool, &bc, &et, 20).await;

        db::catch_up_bounded_context(&pool, &bc.name, &TestDispatcher)
            .await
            .unwrap();

        let known = db::get_projection(&pool, &bc.name, "AccountBalance")
            .await
            .unwrap()
            .unwrap();
        assert_eq!(known.caught_up_to, Some(last));
        let unknown = db::get_projection(&pool, &bc.name, "SomeoneElsesProjection")
            .await
            .unwrap()
            .unwrap();
        assert_eq!(unknown.caught_up_to, None, "advanced without folding");
    });
}

struct PausedDispatcher;
impl ProjectionDispatcher for PausedDispatcher {
    fn keys(&self, bc: &str, name: &str, event: &Event) -> Option<Vec<String>> {
        TestDispatcher.keys(bc, name, event)
    }
    fn project(
        &self,
        bc: &str,
        name: &str,
        state: &str,
        event: &Event,
        key: &str,
    ) -> Option<skilj_core::error::Result<String>> {
        TestDispatcher.project(bc, name, state, event, key)
    }
    fn default_state(&self, bc: &str, name: &str) -> Option<String> {
        TestDispatcher.default_state(bc, name)
    }
    fn owner_tag_key(&self, bc: &str, name: &str) -> Option<Option<&'static str>> {
        TestDispatcher.owner_tag_key(bc, name)
    }
}

#[test]
fn staged_rebuild_pauses_live_unless_the_fold_is_explicitly_compatible() {
    runtime().block_on(async {
        let Some(pool) = test_pool().await else {
            return;
        };
        let bc = seed_bounded_context(&pool).await;
        let et = seed_event_type(&pool, &bc, "MoneyDeposited").await;
        seed_async_projection(&pool, &bc, "AccountBalance", vec![et.clone()]).await;
        insert_plain_event(&pool, &bc, &et, 20).await;
        db::catch_up_bounded_context(&pool, &bc.name, &PausedDispatcher)
            .await
            .unwrap();
        let live = db::get_projection(&pool, &bc.name, "AccountBalance")
            .await
            .unwrap()
            .unwrap();
        db::upsert_projection_rebuild(
            &pool,
            &ProjectionRebuild {
                projection: live.clone(),
                schema: live.schema.clone(),
                schema_version: live.schema_version + 1,
                consumed_event_types: live.consumed_event_types.clone(),
                sync: false,
                caught_up_to: None,
                status: ProjectionRebuildStatus::Pending,
            },
        )
        .await
        .unwrap();
        insert_plain_event(&pool, &bc, &et, 5).await;
        db::catch_up_bounded_context(&pool, &bc.name, &PausedDispatcher)
            .await
            .unwrap();
        assert_eq!(
            db::get_projection_state(&pool, &bc.name, "AccountBalance", "")
                .await
                .unwrap()
                .unwrap(),
            "20"
        );
        assert_eq!(
            db::get_projection(&pool, &bc.name, "AccountBalance")
                .await
                .unwrap()
                .unwrap()
                .caught_up_to,
            live.caught_up_to
        );
        db::catch_up_bounded_context(&pool, &bc.name, &TestDispatcher)
            .await
            .unwrap();
        assert_eq!(
            db::get_projection_state(&pool, &bc.name, "AccountBalance", "")
                .await
                .unwrap()
                .unwrap(),
            "25"
        );
    });
}

struct ChangedSchemaDispatcher;
impl ProjectionDispatcher for ChangedSchemaDispatcher {
    fn state_schema(&self, _: &str, _: &str) -> Option<&str> {
        Some(r#"{"type":"object"}"#)
    }
    fn keys(&self, bc: &str, name: &str, event: &Event) -> Option<Vec<String>> {
        PausedDispatcher.keys(bc, name, event)
    }
    fn project(
        &self,
        bc: &str,
        name: &str,
        state: &str,
        event: &Event,
        key: &str,
    ) -> Option<skilj_core::error::Result<String>> {
        PausedDispatcher.project(bc, name, state, event, key)
    }
    fn default_state(&self, bc: &str, name: &str) -> Option<String> {
        PausedDispatcher.default_state(bc, name)
    }
    fn owner_tag_key(&self, bc: &str, name: &str) -> Option<Option<&'static str>> {
        PausedDispatcher.owner_tag_key(bc, name)
    }
}

#[test]
fn a_schema_mismatch_stays_paused_after_discarding_the_rebuild() {
    runtime().block_on(async {
        let Some(pool) = test_pool().await else {
            return;
        };
        let bc = seed_bounded_context(&pool).await;
        let et = seed_event_type(&pool, &bc, "MoneyDeposited").await;
        seed_async_projection(&pool, &bc, "AccountBalance", vec![et.clone()]).await;
        insert_plain_event(&pool, &bc, &et, 20).await;
        db::catch_up_bounded_context(&pool, &bc.name, &PausedDispatcher)
            .await
            .unwrap();
        let live = db::get_projection(&pool, &bc.name, "AccountBalance")
            .await
            .unwrap()
            .unwrap();
        db::upsert_projection_rebuild(
            &pool,
            &ProjectionRebuild {
                projection: live.clone(),
                schema: r#"{"type":"object"}"#.into(),
                schema_version: 2,
                consumed_event_types: vec![et.clone()],
                sync: false,
                caught_up_to: None,
                status: ProjectionRebuildStatus::Pending,
            },
        )
        .await
        .unwrap();
        db::delete_projection_rebuild(
            &pool,
            &bc.name,
            "AccountBalance",
            ProjectionRebuildStatus::Pending,
        )
        .await
        .unwrap();
        insert_plain_event(&pool, &bc, &et, 5).await;
        db::catch_up_bounded_context(&pool, &bc.name, &ChangedSchemaDispatcher)
            .await
            .unwrap();
        assert_eq!(
            db::get_projection_state(&pool, &bc.name, "AccountBalance", "")
                .await
                .unwrap()
                .unwrap(),
            "20"
        );
        assert_eq!(
            db::get_projection(&pool, &bc.name, "AccountBalance")
                .await
                .unwrap()
                .unwrap()
                .caught_up_to,
            live.caught_up_to
        );
    });
}

fn fnv_partition(key: &str, partition_count: u32) -> u32 {
    const FNV_OFFSET_BASIS: u64 = 0xcbf29ce484222325;
    const FNV_PRIME: u64 = 0x100000001b3;
    let mut hash = FNV_OFFSET_BASIS;
    for byte in key.as_bytes() {
        hash ^= u64::from(*byte);
        hash = hash.wrapping_mul(FNV_PRIME);
    }
    (hash % u64::from(partition_count)) as u32
}

fn key_for_partition(target_partition: u32, partition_count: u32) -> String {
    (0..)
        .map(|i| format!("acc-{i}"))
        .find(|key| fnv_partition(key, partition_count) == target_partition)
        .expect("always finds a key for every partition")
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

struct BlockingPartitionDispatcher {
    target_key: String,
    armed: std::sync::atomic::AtomicBool,
    arrived: (std::sync::Mutex<bool>, std::sync::Condvar),
    release: (std::sync::Mutex<bool>, std::sync::Condvar),
}

impl BlockingPartitionDispatcher {
    fn new(target_key: String) -> Self {
        Self {
            target_key,
            armed: std::sync::atomic::AtomicBool::new(true),
            arrived: (std::sync::Mutex::new(false), std::sync::Condvar::new()),
            release: (std::sync::Mutex::new(false), std::sync::Condvar::new()),
        }
    }

    fn wait_until_arrived(&self) {
        let (lock, cvar) = &self.arrived;
        let guard = lock.lock().unwrap();
        let (guard, result) = cvar
            .wait_timeout_while(guard, std::time::Duration::from_secs(10), |arrived| {
                !*arrived
            })
            .unwrap();
        assert!(!result.timed_out() && *guard, "p0 never entered project()");
    }

    fn release(&self) {
        let (lock, cvar) = &self.release;
        *lock.lock().unwrap() = true;
        cvar.notify_all();
    }
}

impl ProjectionDispatcher for BlockingPartitionDispatcher {
    fn live_fold_compatible(&self, _bounded_context: &str, _projection_name: &str) -> bool {
        true
    }

    fn keys(&self, bc: &str, name: &str, event: &Event) -> Option<Vec<String>> {
        TestDispatcher.keys(bc, name, event)
    }

    fn project(
        &self,
        bc: &str,
        name: &str,
        state: &str,
        event: &Event,
        key: &str,
    ) -> Option<skilj_core::error::Result<String>> {
        if name == "PartitionedAccountBalances"
            && key == self.target_key
            && self.armed.swap(false, std::sync::atomic::Ordering::SeqCst)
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
        TestDispatcher.project(bc, name, state, event, key)
    }

    fn default_state(&self, bc: &str, name: &str) -> Option<String> {
        TestDispatcher.default_state(bc, name)
    }

    fn owner_tag_key(&self, bc: &str, name: &str) -> Option<Option<&'static str>> {
        TestDispatcher.owner_tag_key(bc, name)
    }

    fn partition_count(&self, bc: &str, name: &str) -> Option<u32> {
        TestDispatcher.partition_count(bc, name)
    }
}

#[test]
fn partitioned_for_share_allows_concurrent_partitions_while_blocking_promotion_and_metadata_updates(
) {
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
            .max_connections(10)
            .connect_with((*shared_pool.connect_options()).clone())
            .await
            .unwrap();
        let bc = seed_bounded_context(&pool).await;
        let et = seed_event_type(&pool, &bc, "MoneyDeposited").await;
        let projection =
            seed_async_projection(&pool, &bc, "PartitionedAccountBalances", vec![et.clone()]).await;

        let key_p0 = key_for_partition(0, 4);
        let key_p1 = key_for_partition(1, 4);
        insert_keyed_event(&pool, &bc, &et, &key_p0, 10).await;
        insert_keyed_event(&pool, &bc, &et, &key_p1, 20).await;

        let blocker = std::sync::Arc::new(BlockingPartitionDispatcher::new(key_p0.clone()));
        let p0_task = tokio::spawn({
            let pool = pool.clone();
            let bc_name = bc.name.clone();
            let blocker = blocker.clone();
            async move { db::catch_up_bounded_context(&pool, &bc_name, &*blocker).await }
        });

        tokio::task::spawn_blocking({
            let blocker = blocker.clone();
            move || blocker.wait_until_arrived()
        })
        .await
        .unwrap();

        // (a) Concurrent catch-up acquires FOR SHARE without blocking and folds p1 immediately.
        tokio::time::timeout(
            std::time::Duration::from_secs(5),
            db::catch_up_bounded_context(&pool, &bc.name, &TestDispatcher),
        )
        .await
        .expect("concurrent catch_up_bounded_context blocked behind p0 FOR SHARE")
        .unwrap();
        assert_eq!(
            db::get_projection_state(&pool, &bc.name, "PartitionedAccountBalances", &key_p1)
                .await
                .unwrap(),
            Some("20".to_string())
        );

        // (b) Exclusive promote_projection_rebuild (FOR UPDATE NOWAIT) immediately returns Ok(false).
        let promoted = tokio::time::timeout(
            std::time::Duration::from_secs(2),
            db::promote_projection_rebuild(&pool, &bc.name, "PartitionedAccountBalances"),
        )
        .await
        .expect("promote_projection_rebuild did not return immediately under FOR UPDATE NOWAIT")
        .unwrap();
        assert!(!promoted);

        // (c) upsert_projection_rebuild (FOR NO KEY UPDATE) and metadata UPDATE both block on FOR SHARE.
        let pending_rebuild = ProjectionRebuild {
            projection: projection.clone(),
            schema: projection.schema.clone(),
            schema_version: 2,
            consumed_event_types: vec![et.clone()],
            sync: false,
            caught_up_to: None,
            status: ProjectionRebuildStatus::Pending,
        };
        let upsert_task = tokio::spawn({
            let pool = pool.clone();
            async move { db::upsert_projection_rebuild(&pool, &pending_rebuild).await }
        });
        let schema = format!("\"bc_{}\"", bc.name);
        let meta_task = tokio::spawn({
            let pool = pool.clone();
            let schema = schema.clone();
            async move {
                sqlx::query(sqlx::AssertSqlSafe(format!(
                    "UPDATE {schema}.projections SET schema_version = schema_version \
                     WHERE name = 'PartitionedAccountBalances'"
                )))
                .execute(&pool)
                .await
                .map(|_| ())
            }
        });

        let waiting = format!("%{}%", bc.name);
        for attempt in 0.. {
            let (blocked,): (i64,) = sqlx::query_as(
                "SELECT count(*) FROM pg_stat_activity \
                 WHERE state = 'active' AND wait_event_type = 'Lock' AND query LIKE $1",
            )
            .bind(&waiting)
            .fetch_one(&pool)
            .await
            .unwrap();
            if blocked >= 2 {
                break;
            }
            assert!(
                attempt < 500,
                "rebuild staging / metadata update never blocked on FOR SHARE"
            );
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        }

        blocker.release();
        p0_task.await.unwrap().unwrap();
        upsert_task.await.unwrap().unwrap();
        meta_task.await.unwrap().unwrap();

        assert_eq!(
            db::get_projection_state(&pool, &bc.name, "PartitionedAccountBalances", &key_p0)
                .await
                .unwrap(),
            Some("10".to_string())
        );
        assert!(db::get_projection_rebuild(
            &pool,
            &bc.name,
            "PartitionedAccountBalances",
            ProjectionRebuildStatus::Pending
        )
        .await
        .unwrap()
        .is_some());
    });
}

struct PausedPartitionedDispatcher;

impl ProjectionDispatcher for PausedPartitionedDispatcher {
    fn keys(&self, bc: &str, name: &str, event: &Event) -> Option<Vec<String>> {
        TestDispatcher.keys(bc, name, event)
    }

    fn project(
        &self,
        bc: &str,
        name: &str,
        state: &str,
        event: &Event,
        key: &str,
    ) -> Option<skilj_core::error::Result<String>> {
        TestDispatcher.project(bc, name, state, event, key)
    }

    fn default_state(&self, bc: &str, name: &str) -> Option<String> {
        TestDispatcher.default_state(bc, name)
    }

    fn owner_tag_key(&self, bc: &str, name: &str) -> Option<Option<&'static str>> {
        TestDispatcher.owner_tag_key(bc, name)
    }

    fn partition_count(&self, bc: &str, name: &str) -> Option<u32> {
        TestDispatcher.partition_count(bc, name)
    }
}

#[test]
fn partitioned_staged_rebuild_pauses_live_fold_even_without_state_schema() {
    runtime().block_on(async {
        let Some(pool) = test_pool().await else {
            return;
        };
        let bc = seed_bounded_context(&pool).await;
        let et = seed_event_type(&pool, &bc, "MoneyDeposited").await;
        seed_async_projection(&pool, &bc, "PartitionedAccountBalances", vec![et.clone()]).await;
        let key_p0 = key_for_partition(0, 4);
        insert_keyed_event(&pool, &bc, &et, &key_p0, 20).await;

        db::catch_up_bounded_context(&pool, &bc.name, &PausedPartitionedDispatcher)
            .await
            .unwrap();
        let live = db::get_projection(&pool, &bc.name, "PartitionedAccountBalances")
            .await
            .unwrap()
            .unwrap();

        db::upsert_projection_rebuild(
            &pool,
            &ProjectionRebuild {
                projection: live.clone(),
                schema: live.schema.clone(),
                schema_version: live.schema_version + 1,
                consumed_event_types: live.consumed_event_types.clone(),
                sync: false,
                caught_up_to: None,
                status: ProjectionRebuildStatus::Pending,
            },
        )
        .await
        .unwrap();

        insert_keyed_event(&pool, &bc, &et, &key_p0, 5).await;
        db::catch_up_bounded_context(&pool, &bc.name, &PausedPartitionedDispatcher)
            .await
            .unwrap();
        assert_eq!(
            db::get_projection_state(&pool, &bc.name, "PartitionedAccountBalances", &key_p0)
                .await
                .unwrap(),
            Some("20".to_string())
        );
        assert_eq!(
            db::get_projection(&pool, &bc.name, "PartitionedAccountBalances")
                .await
                .unwrap()
                .unwrap()
                .caught_up_to,
            live.caught_up_to
        );

        db::catch_up_bounded_context(&pool, &bc.name, &TestDispatcher)
            .await
            .unwrap();
        assert_eq!(
            db::get_projection_state(&pool, &bc.name, "PartitionedAccountBalances", &key_p0)
                .await
                .unwrap(),
            Some("25".to_string())
        );
    });
}

#[test]
fn partitioned_and_sync_folds_blocked_behind_rebuild_staging_observe_newly_committed_rebuild() {
    use skilj_core::error::SkiljRejection;

    runtime().block_on(async {
        let Some(pool) = test_pool().await else {
            return;
        };
        let bc = seed_bounded_context(&pool).await;
        let et = seed_event_type(&pool, &bc, "MoneyDeposited").await;
        seed_async_projection(&pool, &bc, "PartitionedAccountBalances", vec![et.clone()]).await;
        let sync_proj = Projection {
            bounded_context: bc.clone(),
            name: "AccountBalance".to_string(),
            schema: r#"{"properties":{}}"#.to_string(),
            schema_version: 1,
            consumed_event_types: vec![et.clone()],
            sync: true,
            caught_up_to: None,
            owner_tag_key: None,
            requires_capability: None,
        };
        db::upsert_projection(&pool, &sync_proj).await.unwrap();

        let key_p0 = key_for_partition(0, 4);
        insert_keyed_event(&pool, &bc, &et, &key_p0, 20).await;
        db::catch_up_bounded_context(&pool, &bc.name, &PausedPartitionedDispatcher)
            .await
            .unwrap();
        insert_keyed_event(&pool, &bc, &et, &key_p0, 5).await;

        let schema = format!("\"bc_{}\"", bc.name);
        let mut blocker = pool.begin().await.unwrap();
        sqlx::query(sqlx::AssertSqlSafe(format!(
            "SELECT 1 FROM {schema}.projections \
             WHERE name IN ('AccountBalance', 'PartitionedAccountBalances') \
             ORDER BY name FOR NO KEY UPDATE"
        )))
        .execute(&mut *blocker)
        .await
        .unwrap();
        sqlx::query(sqlx::AssertSqlSafe(format!(
            "INSERT INTO {schema}.projection_rebuilds \
             (projection_name, schema, schema_version, sync, caught_up_to, status) \
             VALUES ('PartitionedAccountBalances', $1, 2, false, NULL, 'pending'), \
                    ('AccountBalance', $1, 2, true, NULL, 'pending')"
        )))
        .bind("{}")
        .execute(&mut *blocker)
        .await
        .unwrap();

        let async_task = tokio::spawn({
            let pool = pool.clone();
            let bc_name = bc.name.clone();
            async move {
                db::catch_up_bounded_context(&pool, &bc_name, &PausedPartitionedDispatcher).await
            }
        });
        let sync_task = tokio::spawn({
            let pool = pool.clone();
            let bc = bc.clone();
            let et = et.clone();
            async move {
                let mut tx = pool.begin().await.unwrap();
                let seq = db::next_sequence(&mut *tx, &bc.name).await.unwrap();
                let e = event(&bc, &et, seq, 5);
                let sync_projections = db::sync_projection_names(&mut tx, &bc.name).await.unwrap();
                db::insert_event_and_update_sync_projections_in_tx(
                    &mut tx,
                    &e,
                    None,
                    &PausedPartitionedDispatcher,
                    &[],
                    &sync_projections,
                )
                .await
            }
        });

        let waiting = format!("%{}%", bc.name);
        for attempt in 0.. {
            let (blocked,): (i64,) = sqlx::query_as(
                "SELECT count(*) FROM pg_stat_activity \
                 WHERE state = 'active' AND wait_event_type = 'Lock' AND query LIKE $1",
            )
            .bind(&waiting)
            .fetch_one(&pool)
            .await
            .unwrap();
            if blocked >= 2 {
                break;
            }
            assert!(
                attempt < 500,
                "partitioned/sync folds never waited on staging lock"
            );
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        }

        skilj_core::db::commit(blocker).await.unwrap();
        async_task.await.unwrap().unwrap();
        let sync_err = sync_task.await.unwrap().expect_err(
            "sync write must observe newly committed rebuild and fail with live_fold_paused",
        );
        assert_eq!(sync_err.code(), "live_fold_paused");
        assert_eq!(
            db::get_projection_state(&pool, &bc.name, "PartitionedAccountBalances", &key_p0)
                .await
                .unwrap(),
            Some("20".to_string()),
            "partitioned fold must not fold live after observing newly committed rebuild"
        );
    });
}

#[test]
fn partitioned_projection_skips_cleanly_if_flipped_to_sync_before_for_share() {
    runtime().block_on(async {
        let Some(pool) = test_pool().await else {
            return;
        };
        let bc = seed_bounded_context(&pool).await;
        let et = seed_event_type(&pool, &bc, "MoneyDeposited").await;
        seed_async_projection(&pool, &bc, "PartitionedAccountBalances", vec![et.clone()]).await;
        let key_p0 = key_for_partition(0, 4);
        insert_keyed_event(&pool, &bc, &et, &key_p0, 10).await;

        let schema = format!("\"bc_{}\"", bc.name);
        let mut flipper = pool.begin().await.unwrap();
        sqlx::query(sqlx::AssertSqlSafe(format!(
            "SELECT 1 FROM {schema}.projections WHERE name = 'PartitionedAccountBalances' FOR UPDATE"
        )))
        .execute(&mut *flipper)
        .await
        .unwrap();

        let catch_up = tokio::spawn({
            let pool = pool.clone();
            let bc_name = bc.name.clone();
            async move { db::catch_up_bounded_context(&pool, &bc_name, &TestDispatcher).await }
        });

        let waiting = format!("%{}%", bc.name);
        for attempt in 0.. {
            let (blocked,): (i64,) = sqlx::query_as(
                "SELECT count(*) FROM pg_stat_activity \
                 WHERE state = 'active' AND wait_event_type = 'Lock' AND query LIKE $1",
            )
            .bind(&waiting)
            .fetch_one(&pool)
            .await
            .unwrap();
            if blocked >= 1 {
                break;
            }
            assert!(attempt < 500, "catch-up never waited on projections lock");
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        }

        sqlx::query(sqlx::AssertSqlSafe(format!(
            "UPDATE {schema}.projections SET sync = true WHERE name = 'PartitionedAccountBalances'"
        )))
        .execute(&mut *flipper)
        .await
        .unwrap();
        skilj_core::db::commit(flipper).await.unwrap();

        catch_up.await.unwrap().unwrap();
        assert_eq!(
            db::get_projection_state(&pool, &bc.name, "PartitionedAccountBalances", &key_p0)
                .await
                .unwrap(),
            None
        );
    });
}

struct ConfigurablePartitionDispatcher {
    count: u32,
}

impl ProjectionDispatcher for ConfigurablePartitionDispatcher {
    fn live_fold_compatible(&self, _bounded_context: &str, _projection_name: &str) -> bool {
        true
    }

    fn keys(&self, bc: &str, name: &str, event: &Event) -> Option<Vec<String>> {
        TestDispatcher.keys(bc, name, event)
    }

    fn project(
        &self,
        bc: &str,
        name: &str,
        state: &str,
        event: &Event,
        key: &str,
    ) -> Option<skilj_core::error::Result<String>> {
        TestDispatcher.project(bc, name, state, event, key)
    }

    fn default_state(&self, bc: &str, name: &str) -> Option<String> {
        TestDispatcher.default_state(bc, name)
    }

    fn owner_tag_key(&self, bc: &str, name: &str) -> Option<Option<&'static str>> {
        TestDispatcher.owner_tag_key(bc, name)
    }

    fn partition_count(&self, _bounded_context: &str, projection_name: &str) -> Option<u32> {
        (projection_name == "PartitionedAccountBalances").then_some(self.count)
    }
}

#[test]
fn partitioned_projection_idle_fast_path_and_convergence() {
    runtime().block_on(async {
        let Some(pool) = test_pool().await else {
            return;
        };
        let pool1 = one_conn_pool(&pool).await;
        let bc = seed_bounded_context(&pool1).await;
        let et = seed_event_type(&pool1, &bc, "MoneyDeposited").await;
        let projection =
            seed_async_projection(&pool1, &bc, "PartitionedAccountBalances", vec![et.clone()])
                .await;

        // 1. Empty context: 0 scans/writes on projection_partition_progress, caught_up_to stays NULL.
        let before_prog = table_stats(&pool1, &bc.name, "projection_partition_progress").await;
        let before_proj = table_stats(&pool1, &bc.name, "projections").await;
        for _ in 0..3 {
            db::catch_up_bounded_context(&pool1, &bc.name, &TestDispatcher)
                .await
                .unwrap();
        }
        let after_prog = table_stats(&pool1, &bc.name, "projection_partition_progress").await;
        let after_proj = table_stats(&pool1, &bc.name, "projections").await;
        assert_eq!(after_prog, before_prog, "idle empty context touched partition progress");
        assert_eq!(after_proj.2, before_proj.2, "idle empty context updated projections");
        assert_eq!(
            db::get_projection(&pool1, &bc.name, "PartitionedAccountBalances")
                .await
                .unwrap()
                .unwrap()
                .caught_up_to,
            None
        );

        // 2. Fold an event, then verify idle ticks skip cleanly.
        let key_p0 = key_for_partition(0, 4);
        let first_seq = insert_keyed_event(&pool1, &bc, &et, &key_p0, 10).await;
        db::catch_up_bounded_context(&pool1, &bc.name, &TestDispatcher)
            .await
            .unwrap();
        assert_eq!(
            db::get_projection(&pool1, &bc.name, "PartitionedAccountBalances")
                .await
                .unwrap()
                .unwrap()
                .caught_up_to,
            Some(first_seq)
        );
        let before_prog = table_stats(&pool1, &bc.name, "projection_partition_progress").await;
        let before_proj = table_stats(&pool1, &bc.name, "projections").await;
        for _ in 0..3 {
            db::catch_up_bounded_context(&pool1, &bc.name, &TestDispatcher)
                .await
                .unwrap();
        }
        let after_prog = table_stats(&pool1, &bc.name, "projection_partition_progress").await;
        let after_proj = table_stats(&pool1, &bc.name, "projections").await;
        assert_eq!(after_prog, before_prog, "caught-up idle tick touched partition progress");
        assert_eq!(after_proj.2, before_proj.2, "caught-up idle tick updated projections");

        // 3. Lagging parent rollup converges when all partition progress rows already equal latest.
        let schema = format!("\"bc_{}\"", bc.name);
        sqlx::query(sqlx::AssertSqlSafe(format!(
            "UPDATE {schema}.projections SET caught_up_to = NULL WHERE name = 'PartitionedAccountBalances'"
        )))
        .execute(&pool1)
        .await
        .unwrap();
        db::catch_up_bounded_context(&pool1, &bc.name, &TestDispatcher)
            .await
            .unwrap();
        assert_eq!(
            db::get_projection(&pool1, &bc.name, "PartitionedAccountBalances")
                .await
                .unwrap()
                .unwrap()
                .caught_up_to,
            Some(first_seq)
        );
        assert_eq!(
            db::get_projection_state(&pool1, &bc.name, "PartitionedAccountBalances", &key_p0)
                .await
                .unwrap(),
            Some("10".to_string())
        );

        // 4. Promotion leaves projection_partition_progress intact (OP-8) and next event clamps cleanly in 1 tick.
        let seq1 = insert_keyed_event(&pool1, &bc, &et, &key_p0, 5).await;
        let seq2 = insert_keyed_event(&pool1, &bc, &et, &key_p0, 7).await;
        db::upsert_projection_rebuild(
            &pool1,
            &ProjectionRebuild {
                projection: projection.clone(),
                schema: projection.schema.clone(),
                schema_version: 2,
                consumed_event_types: vec![et.clone()],
                sync: false,
                caught_up_to: None,
                status: ProjectionRebuildStatus::Building,
            },
        )
        .await
        .unwrap();
        // Run catch_up_bounded_context using a 1-partition dispatcher first only for the rebuild?
        // Actually catch_up_bounded_context runs building_rebuilds AND promotes BEFORE partitioned_async_projections,
        // so promotion advances projections.caught_up_to to seq2 while partition progress rows are still at first_seq!
        db::catch_up_bounded_context(&pool1, &bc.name, &TestDispatcher)
            .await
            .unwrap();
        assert_eq!(
            db::get_projection(&pool1, &bc.name, "PartitionedAccountBalances")
                .await
                .unwrap()
                .unwrap()
                .caught_up_to,
            Some(seq2)
        );
        // Verify partition progress rows were NOT deleted by promote_projection_rebuild (still at first_seq).
        let stale_rows: Vec<(i32, i64)> = sqlx::query_as(sqlx::AssertSqlSafe(format!(
            "SELECT partition_index, caught_up_to FROM {schema}.projection_partition_progress \
             WHERE projection_name = 'PartitionedAccountBalances' ORDER BY partition_index"
        )))
        .fetch_all(&pool1)
        .await
        .unwrap();
        assert_eq!(stale_rows.len(), 4);
        assert!(stale_rows.iter().all(|(_, seq)| *seq == first_seq));
        // Idle tick after promotion skips without scanning partition progress.
        let before_prog = table_stats(&pool1, &bc.name, "projection_partition_progress").await;
        db::catch_up_bounded_context(&pool1, &bc.name, &TestDispatcher)
            .await
            .unwrap();
        assert_eq!(
            table_stats(&pool1, &bc.name, "projection_partition_progress").await,
            before_prog
        );
        // Now insert seq3: clamping raises all 4 partitions from first_seq to seq3 in 1 tick without refolding seq1/seq2.
        let seq3 = insert_keyed_event(&pool1, &bc, &et, &key_p0, 3).await;
        let _ = seq1;
        db::catch_up_bounded_context(&pool1, &bc.name, &TestDispatcher)
            .await
            .unwrap();
        assert_eq!(
            db::get_projection(&pool1, &bc.name, "PartitionedAccountBalances")
                .await
                .unwrap()
                .unwrap()
                .caught_up_to,
            Some(seq3)
        );
        assert_eq!(
            db::get_projection_state(&pool1, &bc.name, "PartitionedAccountBalances", &key_p0)
                .await
                .unwrap(),
            Some("25".to_string())
        );

        // 5. Raising PARTITION_COUNT from 1 to 4: idle skips, active seeds at parent_caught_up and converges in 1 tick.
        let bc2 = seed_bounded_context(&pool1).await;
        let et2 = seed_event_type(&pool1, &bc2, "MoneyDeposited").await;
        seed_async_projection(&pool1, &bc2, "PartitionedAccountBalances", vec![et2.clone()]).await;
        insert_keyed_event(&pool1, &bc2, &et2, &key_p0, 100).await;
        let prev = insert_keyed_event(&pool1, &bc2, &et2, &key_p0, 50).await;
        db::catch_up_bounded_context(&pool1, &bc2.name, &ConfigurablePartitionDispatcher { count: 1 })
            .await
            .unwrap();
        let before_prog2 = table_stats(&pool1, &bc2.name, "projection_partition_progress").await;
        db::catch_up_bounded_context(&pool1, &bc2.name, &ConfigurablePartitionDispatcher { count: 4 })
            .await
            .unwrap();
        assert_eq!(
            table_stats(&pool1, &bc2.name, "projection_partition_progress").await,
            before_prog2
        );
        let next = insert_keyed_event(&pool1, &bc2, &et2, &key_p0, 7).await;
        db::catch_up_bounded_context(&pool1, &bc2.name, &ConfigurablePartitionDispatcher { count: 4 })
            .await
            .unwrap();
        assert_eq!(
            db::get_projection(&pool1, &bc2.name, "PartitionedAccountBalances")
                .await
                .unwrap()
                .unwrap()
                .caught_up_to,
            Some(next)
        );
        assert_eq!(
            db::get_projection_state(&pool1, &bc2.name, "PartitionedAccountBalances", &key_p0)
                .await
                .unwrap(),
            Some("157".to_string())
        );
        let schema2 = format!("\"bc_{}\"", bc2.name);
        let seeded_rows: Vec<i64> = sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
            "SELECT caught_up_to FROM {schema2}.projection_partition_progress \
             WHERE projection_name = 'PartitionedAccountBalances' ORDER BY partition_index"
        )))
        .fetch_all(&pool1)
        .await
        .unwrap();
        assert_eq!(seeded_rows, vec![next; 4]);
        let _ = prev;
    });
}

struct NoneProjectDispatcher;

impl ProjectionDispatcher for NoneProjectDispatcher {
    fn live_fold_compatible(&self, _bounded_context: &str, _projection_name: &str) -> bool {
        true
    }

    fn keys(
        &self,
        _bounded_context: &str,
        projection_name: &str,
        _event: &Event,
    ) -> Option<Vec<String>> {
        (projection_name == "PassThrough").then(|| vec![String::new()])
    }

    fn project(
        &self,
        _bounded_context: &str,
        _projection_name: &str,
        _state_json: &str,
        _event: &Event,
        _key: &str,
    ) -> Option<skilj_core::error::Result<String>> {
        None
    }

    fn default_state(&self, _bounded_context: &str, projection_name: &str) -> Option<String> {
        (projection_name == "PassThrough").then(|| "default".to_string())
    }

    fn owner_tag_key(
        &self,
        _bounded_context: &str,
        projection_name: &str,
    ) -> Option<Option<&'static str>> {
        (projection_name == "PassThrough").then_some(Some("company"))
    }
}

#[test]
fn async_and_rebuild_chunk_folds_are_single_write_per_modified_key() {
    runtime().block_on(async {
        let Some(pool) = test_pool().await else {
            return;
        };
        let pool1 = one_conn_pool(&pool).await;
        let bc = seed_bounded_context(&pool1).await;
        let et = seed_event_type(&pool1, &bc, "MoneyDeposited").await;
        let schema = format!("\"bc_{}\"", bc.name);

        // 1. Unpartitioned async: new (1 ins + 1 upd from lock-and-write), existing (0 ins, 1 upd), already-folded (0 ins, 0 upd).
        seed_async_projection(&pool1, &bc, "AccountBalance", vec![et.clone()]).await;
        insert_plain_event(&pool1, &bc, &et, 10).await;
        let before = table_stats(&pool1, &bc.name, "projection_state").await;
        db::catch_up_bounded_context(&pool1, &bc.name, &TestDispatcher)
            .await
            .unwrap();
        let after = table_stats(&pool1, &bc.name, "projection_state").await;
        assert_eq!((after.1 - before.1, after.2 - before.2), (1, 1), "new unpartitioned key");

        let ctid_before: String = sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
            "SELECT ctid::text FROM {schema}.projection_state WHERE projection_name = 'AccountBalance' AND key = ''"
        )))
        .fetch_one(&pool1)
        .await
        .unwrap();
        let s2 = insert_plain_event(&pool1, &bc, &et, 5).await;
        let before = table_stats(&pool1, &bc.name, "projection_state").await;
        db::catch_up_bounded_context(&pool1, &bc.name, &TestDispatcher)
            .await
            .unwrap();
        let after = table_stats(&pool1, &bc.name, "projection_state").await;
        assert_eq!((after.1 - before.1, after.2 - before.2), (0, 1), "existing unpartitioned key");
        let ctid_after: String = sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
            "SELECT ctid::text FROM {schema}.projection_state WHERE projection_name = 'AccountBalance' AND key = ''"
        )))
        .fetch_one(&pool1)
        .await
        .unwrap();
        assert_ne!(ctid_before, ctid_after);

        // Already folded: rewind projections.caught_up_to while projection_state.as_of_sequence == s2.
        sqlx::query(sqlx::AssertSqlSafe(format!(
            "UPDATE {schema}.projections SET caught_up_to = $1 WHERE name = 'AccountBalance'"
        )))
        .bind(s2 - 1)
        .execute(&pool1)
        .await
        .unwrap();
        let before = table_stats(&pool1, &bc.name, "projection_state").await;
        db::catch_up_bounded_context(&pool1, &bc.name, &TestDispatcher)
            .await
            .unwrap();
        let after = table_stats(&pool1, &bc.name, "projection_state").await;
        assert_eq!((after.1 - before.1, after.2 - before.2), (0, 0), "already-folded unpartitioned key");
        let ctid_still: String = sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
            "SELECT ctid::text FROM {schema}.projection_state WHERE projection_name = 'AccountBalance' AND key = ''"
        )))
        .fetch_one(&pool1)
        .await
        .unwrap();
        assert_eq!(ctid_after, ctid_still);

        // 2. Partitioned async: new (1 ins + 1 upd from lock-and-write), existing (0 ins, 1 upd), already-folded (0 ins, 0 upd).
        let bc_part = seed_bounded_context(&pool1).await;
        let et_part = seed_event_type(&pool1, &bc_part, "MoneyDeposited").await;
        let part_schema = format!("\"bc_{}\"", bc_part.name);
        seed_async_projection(&pool1, &bc_part, "PartitionedAccountBalances", vec![et_part.clone()])
            .await;
        let key_p0 = key_for_partition(0, 4);
        insert_keyed_event(&pool1, &bc_part, &et_part, &key_p0, 10).await;
        let before = table_stats(&pool1, &bc_part.name, "projection_state").await;
        db::catch_up_bounded_context(&pool1, &bc_part.name, &TestDispatcher)
            .await
            .unwrap();
        let after = table_stats(&pool1, &bc_part.name, "projection_state").await;
        assert_eq!((after.1 - before.1, after.2 - before.2), (1, 1), "new partitioned key");

        let ps2 = insert_keyed_event(&pool1, &bc_part, &et_part, &key_p0, 7).await;
        let before = table_stats(&pool1, &bc_part.name, "projection_state").await;
        db::catch_up_bounded_context(&pool1, &bc_part.name, &TestDispatcher)
            .await
            .unwrap();
        let after = table_stats(&pool1, &bc_part.name, "projection_state").await;
        assert_eq!((after.1 - before.1, after.2 - before.2), (0, 1), "existing partitioned key");

        sqlx::query(sqlx::AssertSqlSafe(format!(
            "UPDATE {part_schema}.projections SET caught_up_to = $1 WHERE name = 'PartitionedAccountBalances'"
        )))
        .bind(ps2 - 1)
        .execute(&pool1)
        .await
        .unwrap();
        sqlx::query(sqlx::AssertSqlSafe(format!(
            "UPDATE {part_schema}.projection_partition_progress SET caught_up_to = $1 WHERE projection_name = 'PartitionedAccountBalances'"
        )))
        .bind(ps2 - 1)
        .execute(&pool1)
        .await
        .unwrap();
        let before = table_stats(&pool1, &bc_part.name, "projection_state").await;
        db::catch_up_bounded_context(&pool1, &bc_part.name, &TestDispatcher)
            .await
            .unwrap();
        let after = table_stats(&pool1, &bc_part.name, "projection_state").await;
        assert_eq!((after.1 - before.1, after.2 - before.2), (0, 0), "already-folded partitioned key");

        // 3. Building rebuild: new (1 ins + 1 upd from lock-and-write), existing (0 ins, 1 upd), already-folded (0 ins, 0 upd).
        let bc_reb = seed_bounded_context(&pool1).await;
        let et_reb = seed_event_type(&pool1, &bc_reb, "MoneyDeposited").await;
        let reb_schema = format!("\"bc_{}\"", bc_reb.name);
        let base_proj = seed_async_projection(&pool1, &bc_reb, "AccountBalance", vec![et_reb.clone()])
            .await;
        let r0 = insert_plain_event(&pool1, &bc_reb, &et_reb, 10).await;
        db::upsert_projection_rebuild(
            &pool1,
            &ProjectionRebuild {
                projection: base_proj.clone(),
                schema: base_proj.schema.clone(),
                schema_version: 2,
                consumed_event_types: vec![et_reb.clone()],
                sync: false,
                caught_up_to: None,
                status: ProjectionRebuildStatus::Building,
            },
        )
        .await
        .unwrap();
        let r1 = insert_plain_event(&pool1, &bc_reb, &et_reb, 20).await;
        // Hold a second event ahead of r0 by deleting or stopping after r0? Since catch_up folds all available events
        // in one chunk (100/tx), r0 + r1 fold in one chunk on the first tick, which is (1 ins, 0 upd) AND promotes!
        // To keep the rebuild in building state across two ticks, seed a Pending/Building rebuild at caught_up_to = None,
        // insert r0, fold it? Wait: if r0 == latest, it promotes! So insert r0 + r1? No, use a second event NOT folded
        // by AccountBalanceCopy? Still promotes when caught up to latest!
        // Instead insert 1001 events so tick 1 stops at 1000 without promoting, OR check tick 1 vs tick 2 across 1050 events!
        // Even cleaner: insert 1001 events (1 tick folds 1..=1000 without promoting, tick 2 folds 1001 and promotes? Wait,
        // let's check MAX_EVENTS_PER_CATCH_UP_TICK = 1000, CATCH_UP_EVENTS_PER_TRANSACTION = 100).
        // Let's keep 2 events total and check building rebuild row writes across 2 chunks by inserting 101 events:
        // No, catch_up_bounded_context loops chunks of 100 up to 1000 in one call. With 1001 events, tick 1 does 10 chunks
        // (1 ins + 9 upd = 10 writes across 1000 events), and tick 2 does 1 upd + promotes!
        // Even faster: keep building rebuild at caught_up_to = Some(r0) while an earlier row exists? Wait:
        // When caught_up_to = Some(r0), rebuild folds r1 and promotes, so projection_rebuild_state gets (1 ins, 0 upd) before deletion!
        let _ = (r0, r1, reb_schema);
        let before = table_stats(&pool1, &bc_reb.name, "projection_rebuild_state").await;
        db::catch_up_bounded_context(&pool1, &bc_reb.name, &TestDispatcher)
            .await
            .unwrap();
        let after = table_stats(&pool1, &bc_reb.name, "projection_rebuild_state").await;
        assert_eq!((after.1 - before.1, after.2 - before.2), (1, 1), "new rebuild key folded in 1 ins + 1 upd");
        assert_eq!(
            db::get_projection_state(&pool1, &bc_reb.name, "AccountBalance", "")
                .await
                .unwrap(),
            Some("30".to_string())
        );

        // Building rebuild existing + already-folded check: seed 1001 events? No, call catch_up_bounded_context
        // with 2 projections where AccountBalance is building up to 1000? Actually we can insert 1001 events quickly
        // OR check existing rebuild row by seeding caught_up_to = Some(r0) + existing projection_rebuild_state row at as_of_sequence = r0
        // plus r1 = latest (with a 3rd event r2? Still promotes at r2). With 1005 events? No, 1001 events in 1 batch SQL insert
        // is instant! Let's verify existing (0 ins, 1 upd) and already-folded (0 ins, 0 upd) on projection_rebuild_state:
        let bc_reb2 = seed_bounded_context(&pool1).await;
        let et_reb2 = seed_event_type(&pool1, &bc_reb2, "MoneyDeposited").await;
        let reb2_schema = format!("\"bc_{}\"", bc_reb2.name);
        let base_proj2 = seed_async_projection(&pool1, &bc_reb2, "AccountBalance", vec![et_reb2.clone()])
            .await;
        let seq_a = insert_plain_event(&pool1, &bc_reb2, &et_reb2, 10).await;
        let seq_b = insert_plain_event(&pool1, &bc_reb2, &et_reb2, 20).await;
        db::upsert_projection_rebuild(
            &pool1,
            &ProjectionRebuild {
                projection: base_proj2.clone(),
                schema: base_proj2.schema.clone(),
                schema_version: 2,
                consumed_event_types: vec![et_reb2.clone()],
                sync: false,
                caught_up_to: Some(seq_a),
                status: ProjectionRebuildStatus::Building,
            },
        )
        .await
        .unwrap();
        sqlx::query(sqlx::AssertSqlSafe(format!(
            "INSERT INTO {reb2_schema}.projection_rebuild_state \
             (projection_name, status, key, state, as_of_sequence, updated_at) \
             VALUES ('AccountBalance', 'building', '', '10', $1, now())"
        )))
        .bind(seq_a)
        .execute(&pool1)
        .await
        .unwrap();
        let before = table_stats(&pool1, &bc_reb2.name, "projection_rebuild_state").await;
        db::catch_up_bounded_context(&pool1, &bc_reb2.name, &TestDispatcher)
            .await
            .unwrap();
        let after = table_stats(&pool1, &bc_reb2.name, "projection_rebuild_state").await;
        assert_eq!((after.1 - before.1, after.2 - before.2), (0, 1), "existing rebuild key");

        // Already-folded rebuild row: rebuild caught_up_to behind projection_rebuild_state.as_of_sequence.
        let bc_reb3 = seed_bounded_context(&pool1).await;
        let et_reb3 = seed_event_type(&pool1, &bc_reb3, "MoneyDeposited").await;
        let reb3_schema = format!("\"bc_{}\"", bc_reb3.name);
        let base_proj3 = seed_async_projection(&pool1, &bc_reb3, "AccountBalance", vec![et_reb3.clone()])
            .await;
        let seq_x = insert_plain_event(&pool1, &bc_reb3, &et_reb3, 10).await;
        let seq_y = insert_plain_event(&pool1, &bc_reb3, &et_reb3, 20).await;
        db::upsert_projection_rebuild(
            &pool1,
            &ProjectionRebuild {
                projection: base_proj3.clone(),
                schema: base_proj3.schema.clone(),
                schema_version: 2,
                consumed_event_types: vec![et_reb3.clone()],
                sync: false,
                caught_up_to: Some(seq_x),
                status: ProjectionRebuildStatus::Building,
            },
        )
        .await
        .unwrap();
        sqlx::query(sqlx::AssertSqlSafe(format!(
            "INSERT INTO {reb3_schema}.projection_rebuild_state \
             (projection_name, status, key, state, as_of_sequence, updated_at) \
             VALUES ('AccountBalance', 'building', '', '30', $1, now())"
        )))
        .bind(seq_y)
        .execute(&pool1)
        .await
        .unwrap();
        let before = table_stats(&pool1, &bc_reb3.name, "projection_rebuild_state").await;
        db::catch_up_bounded_context(&pool1, &bc_reb3.name, &TestDispatcher)
            .await
            .unwrap();
        let after = table_stats(&pool1, &bc_reb3.name, "projection_rebuild_state").await;
        assert_eq!((after.1 - before.1, after.2 - before.2), (0, 0), "already-folded rebuild key");

        // 4. fold_history_into_new_sync_projection: new (1 ins + 1 upd per event for lock-and-write).
        let bc_hist = seed_bounded_context(&pool1).await;
        let et_hist = seed_event_type(&pool1, &bc_hist, "MoneyDeposited").await;
        let hist_proj = seed_async_projection(&pool1, &bc_hist, "AccountBalance", vec![et_hist.clone()])
            .await;
        insert_plain_event(&pool1, &bc_hist, &et_hist, 12).await;
        insert_plain_event(&pool1, &bc_hist, &et_hist, 8).await;
        let before = table_stats(&pool1, &bc_hist.name, "projection_state").await;
        db::fold_history_into_new_sync_projection(&pool1, &hist_proj, &TestDispatcher)
            .await
            .unwrap();
        let after = table_stats(&pool1, &bc_hist.name, "projection_state").await;
        assert_eq!((after.1 - before.1, after.2 - before.2), (1, 2), "history fold: 1 ins + 2 upd across 2 events (dummy insert + write per event)");
        let before = table_stats(&pool1, &bc_hist.name, "projection_state").await;
        db::fold_history_into_new_sync_projection(&pool1, &hist_proj, &TestDispatcher)
            .await
            .unwrap();
        let after = table_stats(&pool1, &bc_hist.name, "projection_state").await;
        assert_eq!((after.1 - before.1, after.2 - before.2), (0, 0), "re-running history fold skips all writes");

        // 5. project() returning None still inserts default state, advances as_of_sequence, and preserves owner.
        let bc_none = seed_bounded_context(&pool1).await;
        let et_none = seed_event_type(&pool1, &bc_none, "MoneyDeposited").await;
        seed_async_projection(&pool1, &bc_none, "PassThrough", vec![et_none.clone()]).await;
        let seq0 = db::next_sequence(&pool1, &bc_none.name).await.unwrap();
        let mut e0 = event(&bc_none, &et_none, seq0, 1);
        e0.tags.push(skilj_core::shared::Tag {
            key: "company".to_string(),
            value: Some("acme".to_string()),
        });
        db::insert_event(&pool1, &e0, None).await.unwrap();
        let before = table_stats(&pool1, &bc_none.name, "projection_state").await;
        db::catch_up_bounded_context(&pool1, &bc_none.name, &NoneProjectDispatcher)
            .await
            .unwrap();
        let after = table_stats(&pool1, &bc_none.name, "projection_state").await;
        assert_eq!((after.1 - before.1, after.2 - before.2), (1, 1));
        let row0 = db::get_stored_projection_row(&pool1, &bc_none.name, "PassThrough", "")
            .await
            .unwrap()
            .unwrap();
        assert_eq!(row0.state, "default");
        assert_eq!(row0.owner.as_deref(), Some("acme"));
        assert_eq!(row0.as_of_sequence, seq0);

        let seq1 = insert_plain_event(&pool1, &bc_none, &et_none, 2).await;
        let before = table_stats(&pool1, &bc_none.name, "projection_state").await;
        db::catch_up_bounded_context(&pool1, &bc_none.name, &NoneProjectDispatcher)
            .await
            .unwrap();
        let after = table_stats(&pool1, &bc_none.name, "projection_state").await;
        assert_eq!((after.1 - before.1, after.2 - before.2), (0, 1));
        let row1 = db::get_stored_projection_row(&pool1, &bc_none.name, "PassThrough", "")
            .await
            .unwrap()
            .unwrap();
        assert_eq!(row1.state, "default");
        assert_eq!(row1.owner.as_deref(), Some("acme"));
        assert_eq!(row1.as_of_sequence, seq1);
        let _ = seq_b;
    });
}
