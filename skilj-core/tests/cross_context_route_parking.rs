//! issue #21 - proves `db::catch_up_cross_context_route`'s own
//! retry-then-park mechanism for real: a target command submission that
//! fails repeatedly no longer blocks the route's cursor forever (the gap
//! the issue names). Same "test the layer in isolation" shape
//! `skilj-core/tests/submit_command.rs` already uses for
//! `db::decide_and_submit_command` - a hand-rolled `CommandDispatcher`/
//! `CrossContextRouteDispatcher` pair, not the full `skilj` builder
//! facade `skilj/tests/cross_context_route.rs` exercises, since the
//! legitimate typed API gives no way to make a *real* `CrossContextRoute`
//! registration fail deterministically (`route()`'s own return type is
//! tied to `Target::Payload` at compile time, so it can never itself
//! produce a schema mismatch - see this file's own dispatcher for the
//! actual failure injection point instead). Same `DATABASE_URL`-then-
//! embedded-Postgres-then-skip harness as `submit_command.rs` - see its
//! own doc comment for the details, not repeated a third time here.
#![expect(
    clippy::unwrap_used,
    reason = "integration test helpers; allow-unwrap-in-tests skips only #[test] fns and #[cfg(test)] modules"
)]

use jiff::Timestamp;
use skilj_core::bootstrap::ContextCreator;
use skilj_core::db::{self, ParkedDeliveryKind, Pool};
use skilj_core::event_cache::EventCache;
use skilj_core::event_store::{
    BoundedContext, BoundedContextStatus, CommandType, Event, EventBroadcaster, EventOrigin,
    EventType,
};
use skilj_core::plugin::{
    CommandDispatcher, CrossContextRouteDispatcher, CrossContextRouteInfo,
    CrossContextRouteStartFrom, ProjectionDispatcher, SnapshotDispatcher,
};
use skilj_core::shared::{
    generate_token_id, CommandDecision, EventSpec, Metadata, Tag, TagMapping,
};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

const ROUTE_NAME: &str = "ShipToReserve";

/// Fails `dispatch()` for the first `fail_until` calls (a deterministic
/// stand-in for "the target keeps rejecting/erroring"), then accepts
/// every call after - proof both halves of the mechanism: exhausting
/// `RetryPolicy` parks the occurrence, and a later successful call (the
/// same shape `retryParkedDelivery`'s own redrive makes) still works.
struct FlakyCommandDispatcher {
    calls: AtomicUsize,
    fail_until: usize,
}

impl FlakyCommandDispatcher {
    fn new(fail_until: usize) -> Self {
        Self {
            calls: AtomicUsize::new(0),
            fail_until,
        }
    }

    fn call_count(&self) -> usize {
        self.calls.load(Ordering::SeqCst)
    }
}

impl CommandDispatcher for FlakyCommandDispatcher {
    fn dispatch(
        &self,
        _bounded_context: &str,
        _command_type: &str,
        payload: &str,
        _matching_events: &[Event],
    ) -> Option<skilj_core::error::Result<CommandDecision>> {
        let call = self.calls.fetch_add(1, Ordering::SeqCst) + 1;
        if call <= self.fail_until {
            return Some(Err(
                skilj_core::event_store::Error::PayloadDoesNotMatchSchema.into(),
            ));
        }
        Some(Ok(CommandDecision::Accepted {
            events: vec![EventSpec {
                event_type: "StockReserved".to_string(),
                payload: serde_json::from_str(payload).expect("test payload is always JSON"),
            }],
        }))
    }

    fn required_role(
        &self,
        _bounded_context: &str,
        _command_type: &str,
    ) -> Option<Option<&'static str>> {
        Some(None)
    }

    fn snapshot_name(
        &self,
        _bounded_context: &str,
        _command_type: &str,
    ) -> Option<Option<&'static str>> {
        Some(None)
    }

    fn dispatch_from_snapshot(
        &self,
        _bounded_context: &str,
        _command_type: &str,
        _payload: &str,
        _snapshot_state_json: &str,
        _events_since_snapshot: &[Event],
        _context: &skilj_core::plugin::DecisionContext,
    ) -> Option<skilj_core::error::Result<CommandDecision>> {
        unreachable!("this file's own fixture never opts into snapshot()")
    }
}

/// Translates `OrderShipped`'s payload straight through unchanged -
/// always `Some(Ok(Some(...)))`, since `route()` itself is never this
/// test's own failure injection point (see this file's own doc comment).
struct PassthroughRouteDispatcher {
    info: CrossContextRouteInfo,
}

impl CrossContextRouteDispatcher for PassthroughRouteDispatcher {
    fn routes(&self) -> Vec<CrossContextRouteInfo> {
        vec![self.info]
    }

    fn route(
        &self,
        route_name: &str,
        source_payload_json: &str,
    ) -> Option<Result<Option<String>, serde_json::Error>> {
        if route_name != self.info.name {
            return None;
        }
        Some(Ok(Some(source_payload_json.to_string())))
    }
}

struct NoopProjectionDispatcher;

impl ProjectionDispatcher for NoopProjectionDispatcher {
    fn keys(
        &self,
        _bounded_context: &str,
        _projection_name: &str,
        _event: &Event,
    ) -> Option<Vec<String>> {
        None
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
    fn default_state(&self, _bounded_context: &str, _projection_name: &str) -> Option<String> {
        None
    }
    fn owner_tag_key(
        &self,
        _bounded_context: &str,
        _projection_name: &str,
    ) -> Option<Option<&'static str>> {
        None
    }
    fn requires_capability(
        &self,
        _bounded_context: &str,
        _projection_name: &str,
    ) -> Option<Option<&'static str>> {
        None
    }
}

struct NoopSnapshotDispatcher;

impl SnapshotDispatcher for NoopSnapshotDispatcher {
    fn snapshot_names(&self, _bounded_context: &str) -> Vec<&'static str> {
        Vec::new()
    }
    fn tag_key(&self, _bounded_context: &str, _snapshot_name: &str) -> Option<&'static str> {
        None
    }
    fn owner_tag_key(
        &self,
        _bounded_context: &str,
        _snapshot_name: &str,
    ) -> Option<Option<&'static str>> {
        None
    }
    fn version(&self, _bounded_context: &str, _snapshot_name: &str) -> Option<u64> {
        None
    }
    fn fold(
        &self,
        _bounded_context: &str,
        _snapshot_name: &str,
        _state_json: &str,
        _event: &Event,
    ) -> Option<skilj_core::error::Result<String>> {
        None
    }
    fn default_state(&self, _bounded_context: &str, _snapshot_name: &str) -> Option<String> {
        None
    }
}

// --- provisioning: DATABASE_URL, else embedded Postgres, else skip ---

struct TestDb {
    url: String,
    pool: Pool,
}

static TEST_DB: tokio::sync::OnceCell<Option<TestDb>> = tokio::sync::OnceCell::const_new();

fn runtime() -> &'static tokio::runtime::Runtime {
    static RUNTIME: std::sync::OnceLock<tokio::runtime::Runtime> = std::sync::OnceLock::new();
    RUNTIME.get_or_init(|| {
        tokio::runtime::Runtime::new()
            .expect("failed to build a tokio runtime for cross_context_route_parking tests")
    })
}

async fn test_db() -> Option<(Pool, String)> {
    TEST_DB
        .get_or_init(provision)
        .await
        .as_ref()
        .map(|db| (db.pool.clone(), db.url.clone()))
}

async fn test_pool() -> Option<Pool> {
    test_db().await.map(|(pool, _)| pool)
}

async fn provision() -> Option<TestDb> {
    let url = skilj_test_support::database_url("skilj_cross_context_route_parking_test").await?;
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
    Some(TestDb { url, pool })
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

async fn seed_order_shipped_event_type(pool: &Pool, bc: &BoundedContext) -> EventType {
    let et = EventType {
        bounded_context: bc.clone(),
        name: "OrderShipped".to_string(),
        schema: r#"{"properties":{"order_id":{"type":"string"}}}"#.to_string(),
        schema_version: 1,
        tag_mappings: vec![TagMapping {
            key: "order".to_string(),
            field: "order_id".to_string(),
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

async fn seed_stock_reserved_event_type(pool: &Pool, bc: &BoundedContext) -> EventType {
    let et = EventType {
        bounded_context: bc.clone(),
        name: "StockReserved".to_string(),
        schema: r#"{"properties":{"order_id":{"type":"string"}}}"#.to_string(),
        schema_version: 1,
        tag_mappings: Vec::new(),
        owner_tag_key: None,
        sensitive_fields: Vec::new(),
        private_fields: Vec::new(),
        blob_fields: Vec::new(),
        external_creation_allowed: false,
        direct_creation_allowed: false,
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

async fn seed_command_type(pool: &Pool, bc: &BoundedContext, name: &str) -> CommandType {
    let ct = CommandType {
        bounded_context: bc.clone(),
        name: name.to_string(),
        schema: r#"{"properties":{"order_id":{"type":"string"}}}"#.to_string(),
        schema_version: 1,
        tag_mappings: vec![TagMapping {
            key: "order".to_string(),
            field: "order_id".to_string(),
            blind: false,
        }],
        owner_tag_key: None,
        sensitive_fields: Vec::new(),
        private_fields: Vec::new(),
        blob_fields: Vec::new(),
        rest_trigger_allowed: true,
    };
    db::upsert_command_type(pool, &ct).await.unwrap();
    ct
}

async fn insert_order_shipped(
    pool: &Pool,
    bc: &BoundedContext,
    et: &EventType,
    order_id: &str,
) -> i64 {
    let seq = db::next_sequence(pool, &bc.name).await.unwrap();
    let e = Event {
        bounded_context: bc.clone(),
        event_type: et.clone(),
        payload: format!(r#"{{"order_id":"{order_id}"}}"#),
        metadata: Metadata {
            r#type: et.name.clone(),
            version: et.schema_version,
            client_id: "test-writer".to_string(),
            created_at: test_now(),
            correlation_id: None,
            causation_id: None,
        },
        sequence: seq,
        tags: vec![Tag {
            key: "order".to_string(),
            value: Some(order_id.to_string()),
        }],
        encryption_keys: Vec::new(),
        origin: EventOrigin::DirectlyCreated,
    };
    db::insert_event(pool, &e, None).await.unwrap();
    seq
}

/// As if the route's backoff had passed: its blocked occurrence is due
/// for a retry on the next tick.
async fn make_route_retry_due(pool: &Pool, source_bc: &BoundedContext) {
    sqlx::query(sqlx::AssertSqlSafe(format!(
        "UPDATE \"bc_{}\".cross_context_route_cursors \
         SET retry_next_attempt_at = now() - interval '1 second'",
        source_bc.name
    )))
    .execute(pool)
    .await
    .unwrap();
}

/// A persistently-failing target submission parks after `RetryPolicy`
/// exhausts (rather than blocking the route's cursor forever), the
/// blocked occurrence is genuinely throttled by backoff in between (not
/// re-attempted on every tick), a later manual redrive using the parked
/// row's own stored payload succeeds and the row is deleted (the shape
/// `retryParkedDelivery`'s own resolver uses), and a second occurrence
/// that's discarded without ever being redriven leaves no event behind.
#[test]
fn a_persistently_failing_target_parks_instead_of_blocking_forever() {
    runtime().block_on(async {
        let Some(pool) = test_pool().await else {
            return;
        };

        let shipping_bc = seed_bounded_context(&pool).await;
        let inventory_bc = seed_bounded_context(&pool).await;
        let source_et = seed_order_shipped_event_type(&pool, &shipping_bc).await;
        let target_ct = seed_command_type(&pool, &inventory_bc, "ReserveStock").await;
        seed_stock_reserved_event_type(&pool, &inventory_bc).await;

        let route_info = CrossContextRouteInfo {
            name: ROUTE_NAME,
            source_bounded_context: Box::leak(shipping_bc.name.clone().into_boxed_str()),
            source_event_type: "OrderShipped",
            target_bounded_context: Box::leak(inventory_bc.name.clone().into_boxed_str()),
            target_command_type: "ReserveStock",
            start_from: CrossContextRouteStartFrom::Beginning,
        };
        let route_dispatcher = PassthroughRouteDispatcher { info: route_info };
        // Fails the first 2 calls, accepts from the 3rd - paired with a
        // `max_attempts: 2` policy below, so the occurrence parks right
        // after its 2nd failure without ever reaching a 3rd attempt.
        let command_dispatcher = FlakyCommandDispatcher::new(2);
        let projection_dispatcher = NoopProjectionDispatcher;
        let snapshot_dispatcher = NoopSnapshotDispatcher;
        let broadcaster = EventBroadcaster::new(16);
        let event_cache = EventCache::new(1000);
        // A backoff no tick can outlast, however slow the machine: the
        // test moves `retry_next_attempt_at` into the past itself
        // (`make_route_retry_due`) when it wants the retry to be due. A
        // 30ms backoff and a 40ms sleep flaked under load, when the
        // "immediate" second tick ran after the backoff had passed.
        let retry_policy = skilj_retry::RetryPolicy::bounded(
            Duration::from_secs(3600),
            1.0,
            Duration::from_secs(3600),
            2,
        );

        insert_order_shipped(&pool, &shipping_bc, &source_et, "order-1").await;

        // Tick 1: dispatch() fails once (call 1/2) - not yet exhausted,
        // so this occurrence is blocked with backoff, not parked.
        db::catch_up_cross_context_route(
            &pool,
            &route_info,
            &route_dispatcher,
            &command_dispatcher,
            &projection_dispatcher,
            &snapshot_dispatcher,
            &broadcaster,
            &event_cache,
            None,
            &retry_policy,
        )
        .await
        .unwrap();
        assert_eq!(command_dispatcher.call_count(), 1);
        assert!(db::get_event_by_sequence(&pool, &shipping_bc.name, 0)
            .await
            .unwrap()
            .is_some());
        assert!(db::list_parked_deliveries(&pool, &inventory_bc.name)
            .await
            .unwrap()
            .is_empty());

        // Tick 2, called immediately (well within the 30ms backoff): the
        // "not yet time to retry" gate must skip this tick entirely -
        // dispatch() must not be called a 2nd time yet.
        db::catch_up_cross_context_route(
            &pool,
            &route_info,
            &route_dispatcher,
            &command_dispatcher,
            &projection_dispatcher,
            &snapshot_dispatcher,
            &broadcaster,
            &event_cache,
            None,
            &retry_policy,
        )
        .await
        .unwrap();
        assert_eq!(
            command_dispatcher.call_count(),
            1,
            "backoff must throttle retries, not re-attempt on every tick"
        );

        make_route_retry_due(&pool, &shipping_bc).await;

        // Tick 3: backoff has elapsed - dispatch() fails again (call
        // 2/2), which exhausts the policy (max_attempts: 2). The
        // occurrence is parked and the cursor finally advances past it.
        db::catch_up_cross_context_route(
            &pool,
            &route_info,
            &route_dispatcher,
            &command_dispatcher,
            &projection_dispatcher,
            &snapshot_dispatcher,
            &broadcaster,
            &event_cache,
            None,
            &retry_policy,
        )
        .await
        .unwrap();
        assert_eq!(command_dispatcher.call_count(), 2);
        // Proof the cursor actually advanced past the parked occurrence
        // (rather than merely not erroring) comes later: the "second
        // occurrence" section below posts a *new* event and shows the
        // route reacts to it on its own next tick - if the cursor were
        // still stuck on order-1, that would never happen.

        let parked = db::list_parked_deliveries(&pool, &inventory_bc.name)
            .await
            .unwrap();
        assert_eq!(parked.len(), 1);
        let parked_delivery = &parked[0];
        assert_eq!(parked_delivery.kind, ParkedDeliveryKind::CrossContextRoute);
        assert_eq!(
            parked_delivery.source,
            format!("cross-context-route:{ROUTE_NAME}")
        );
        assert_eq!(parked_delivery.identifier, "0");
        assert_eq!(
            parked_delivery.target_bounded_context.as_deref(),
            Some(inventory_bc.name.as_str())
        );
        assert_eq!(
            parked_delivery.target_command_type.as_deref(),
            Some("ReserveStock")
        );
        assert_eq!(parked_delivery.attempt_count, 2);
        assert_eq!(
            parked_delivery.request_json,
            serde_json::json!({"order_id": "order-1"})
        );
        assert!(!parked_delivery.error.is_empty());

        // A failed manual retry (the shape `retryParkedDelivery` takes
        // when redrive itself errors again) bumps attempt_count/error/
        // last_failed_at rather than deleting the row.
        db::record_parked_delivery_retry_failure(
            &pool,
            &inventory_bc.name,
            &parked_delivery.id,
            "still down",
            Timestamp::now(),
        )
        .await
        .unwrap();
        let after_failed_retry =
            db::get_parked_delivery(&pool, &inventory_bc.name, &parked_delivery.id)
                .await
                .unwrap()
                .unwrap();
        assert_eq!(after_failed_retry.attempt_count, 3);
        assert_eq!(after_failed_retry.error, "still down");

        // A successful manual retry - the exact redrive
        // `retryParkedDelivery`'s own resolver makes: resubmit the
        // parked row's own stored payload through `decide_and_submit_command`
        // under `parked_delivery_redrive_identity` (the dispatcher now
        // accepts, call 3 is past `fail_until`). On success the row is
        // deleted.
        let payload = serde_json::to_string(&after_failed_retry.request_json).unwrap();
        let (client_id, idempotency_key) = db::parked_delivery_redrive_identity(
            &after_failed_retry,
            db::CROSS_CONTEXT_ROUTE_CLIENT_ID,
            None,
        )
        .unwrap();
        assert_eq!(client_id, db::CROSS_CONTEXT_ROUTE_CLIENT_ID);
        let redrive = || {
            db::decide_and_submit_command(
                &pool,
                &command_dispatcher,
                &projection_dispatcher,
                &snapshot_dispatcher,
                &broadcaster,
                &event_cache,
                &target_ct,
                &payload,
                &client_id,
                None,
                None,
                None,
                Timestamp::now(),
                Some(&idempotency_key),
                None,
            )
        };
        assert!(matches!(
            redrive().await.unwrap(),
            db::SubmitCommandOutcome::Accepted { .. }
        ));
        // Redriving again - a retry whose submission committed but whose
        // row delete then failed - lands nothing new: it runs under the
        // same key the route itself used.
        assert!(matches!(
            redrive().await.unwrap(),
            db::SubmitCommandOutcome::Deduplicated { .. }
        ));
        let deleted = db::delete_parked_delivery(&pool, &inventory_bc.name, &parked_delivery.id)
            .await
            .unwrap();
        assert!(deleted.is_some());
        assert!(db::list_parked_deliveries(&pool, &inventory_bc.name)
            .await
            .unwrap()
            .is_empty());
        let routed_command = db::list_commands_for_bounded_context(&pool, &inventory_bc.name)
            .await
            .unwrap();
        assert_eq!(routed_command.len(), 1);
        assert_eq!(routed_command[0].command_type.name, "ReserveStock");

        // A second occurrence, discarded without ever being redriven -
        // proof discard alone (no retry) also just removes the row,
        // leaving no command/event behind.
        insert_order_shipped(&pool, &shipping_bc, &source_et, "order-2").await;
        let flaky_again = FlakyCommandDispatcher::new(usize::MAX);
        db::catch_up_cross_context_route(
            &pool,
            &route_info,
            &route_dispatcher,
            &flaky_again,
            &projection_dispatcher,
            &snapshot_dispatcher,
            &broadcaster,
            &event_cache,
            None,
            &retry_policy,
        )
        .await
        .unwrap();
        make_route_retry_due(&pool, &shipping_bc).await;
        db::catch_up_cross_context_route(
            &pool,
            &route_info,
            &route_dispatcher,
            &flaky_again,
            &projection_dispatcher,
            &snapshot_dispatcher,
            &broadcaster,
            &event_cache,
            None,
            &retry_policy,
        )
        .await
        .unwrap();
        let parked_again = db::list_parked_deliveries(&pool, &inventory_bc.name)
            .await
            .unwrap();
        assert_eq!(parked_again.len(), 1);
        assert_eq!(parked_again[0].identifier, "1");

        let discarded = db::delete_parked_delivery(&pool, &inventory_bc.name, &parked_again[0].id)
            .await
            .unwrap();
        assert!(discarded.is_some());
        assert!(db::list_parked_deliveries(&pool, &inventory_bc.name)
            .await
            .unwrap()
            .is_empty());
        // Still exactly the one command from the successful retry above -
        // the discarded occurrence never submitted anything.
        let commands = db::list_commands_for_bounded_context(&pool, &inventory_bc.name)
            .await
            .unwrap();
        assert_eq!(commands.len(), 1);
    });
}

/// issue #25 review (docs/architecture.md §56): two concurrent
/// catch-up ticks for the identical route/occurrence must never both
/// park it - `catch_up_cross_context_route`'s own advisory lock should
/// serialize them so only the first ever gets far enough to see the
/// retry policy as exhausted; the second, once it acquires the lock,
/// finds the cursor already advanced past the occurrence and has
/// nothing left to do. Genuinely concurrent via `tokio::join!`, not
/// sequenced with a sleep - the same "prove the race is closed, don't
/// assume a lucky interleaving" shape
/// `a_persistently_failing_target_parks_instead_of_blocking_forever`'s
/// own file already uses for the sequential half of this mechanism.
#[test]
fn concurrent_catch_up_ticks_never_park_the_same_occurrence_twice() {
    runtime().block_on(async {
        let Some(pool) = test_pool().await else {
            return;
        };

        let shipping_bc = seed_bounded_context(&pool).await;
        let inventory_bc = seed_bounded_context(&pool).await;
        let source_et = seed_order_shipped_event_type(&pool, &shipping_bc).await;
        seed_command_type(&pool, &inventory_bc, "ReserveStock").await;
        seed_stock_reserved_event_type(&pool, &inventory_bc).await;

        let route_info = CrossContextRouteInfo {
            name: ROUTE_NAME,
            source_bounded_context: Box::leak(shipping_bc.name.clone().into_boxed_str()),
            source_event_type: "OrderShipped",
            target_bounded_context: Box::leak(inventory_bc.name.clone().into_boxed_str()),
            target_command_type: "ReserveStock",
            start_from: CrossContextRouteStartFrom::Beginning,
        };
        let route_dispatcher = PassthroughRouteDispatcher { info: route_info };
        // Always fails - paired with `max_attempts: 1` below, a single
        // failed attempt already exhausts the policy and parks, the
        // narrowest possible window for the race this test targets.
        let command_dispatcher = FlakyCommandDispatcher::new(usize::MAX);
        let projection_dispatcher = NoopProjectionDispatcher;
        let snapshot_dispatcher = NoopSnapshotDispatcher;
        let broadcaster = EventBroadcaster::new(16);
        let event_cache = EventCache::new(1000);
        let retry_policy = skilj_retry::RetryPolicy::bounded(
            Duration::from_millis(30),
            1.0,
            Duration::from_millis(30),
            1,
        );

        insert_order_shipped(&pool, &shipping_bc, &source_et, "order-race").await;

        // Two ticks for the identical route/occurrence, run concurrently
        // rather than sequenced - without `catch_up_cross_context_route`'s
        // own advisory lock, both would independently read the same
        // not-yet-exhausted retry state, both fail once, both compute
        // the policy as exhausted, and both call `insert_parked_delivery`
        // for the identical occurrence.
        let tick = || {
            db::catch_up_cross_context_route(
                &pool,
                &route_info,
                &route_dispatcher,
                &command_dispatcher,
                &projection_dispatcher,
                &snapshot_dispatcher,
                &broadcaster,
                &event_cache,
                None,
                &retry_policy,
            )
        };
        let (result_a, result_b) = tokio::join!(tick(), tick());
        result_a.unwrap();
        result_b.unwrap();

        let parked = db::list_parked_deliveries(&pool, &inventory_bc.name)
            .await
            .unwrap();
        assert_eq!(
            parked.len(),
            1,
            "two concurrent catch-up ticks raced to park the identical occurrence twice - \
             the advisory lock serializing catch_up_cross_context_route is not closing the race"
        );
    });
}

/// `migrate_parked_deliveries_dedup_and_unique_index` converging a schema
/// migrated under the earlier `(source, kind, identifier)` index onto the
/// token-scoped one: the legacy index is dropped, the new one is in place
/// (so a second token's report of the same occurrence gets its own row,
/// while `CrossContextRoute`'s own `NULL`-token rows still upsert onto
/// each other), and re-running it is a no-op.
#[test]
fn legacy_parked_delivery_index_migrates_to_the_token_scoped_one() {
    runtime().block_on(async {
        let Some(pool) = test_pool().await else {
            return;
        };
        let bc = seed_bounded_context(&pool).await;
        let schema = format!("\"bc_{}\"", bc.name);
        // Recreate the pre-migration state: only the legacy index.
        for ddl in [
            format!("DROP INDEX {schema}.parked_deliveries_occurrence_key"),
            format!(
                "CREATE UNIQUE INDEX parked_deliveries_source_kind_identifier_key \
                 ON {schema}.parked_deliveries (source, kind, identifier)"
            ),
        ] {
            sqlx::query(sqlx::AssertSqlSafe(ddl))
                .execute(&pool)
                .await
                .unwrap();
        }

        for _ in 0..2 {
            db::migrate_parked_deliveries_dedup_and_unique_index(&pool, &bc.name)
                .await
                .unwrap();
        }
        let indexes: Vec<String> = sqlx::query_scalar(
            "SELECT indexname::text FROM pg_indexes \
             WHERE schemaname = $1 AND tablename = 'parked_deliveries' ORDER BY 1",
        )
        .bind(format!("bc_{}", bc.name))
        .fetch_all(&pool)
        .await
        .unwrap();
        assert_eq!(
            indexes,
            vec![
                "parked_deliveries_by_target_order",
                "parked_deliveries_by_token_order",
                "parked_deliveries_occurrence_key",
                // docs/architecture.md §86 and §275 - from provisioning,
                // untouched by this migration.
                "parked_deliveries_page_order",
                "parked_deliveries_pkey"
            ]
        );

        let park = |kind, token: Option<&'static str>| {
            let pool = pool.clone();
            let bc_name = bc.name.clone();
            async move {
                db::insert_parked_delivery(
                    &pool,
                    &bc_name,
                    "kafka-inbound",
                    kind,
                    "orders:0:1",
                    token,
                    None,
                    None,
                    &serde_json::json!({}),
                    "boom",
                    1,
                    test_now(),
                    test_now(),
                )
                .await
                .unwrap()
            }
        };
        let a = park(ParkedDeliveryKind::ExternalEvent, Some("token-a")).await;
        let a_again = park(ParkedDeliveryKind::ExternalEvent, Some("token-a")).await;
        let b = park(ParkedDeliveryKind::ExternalEvent, Some("token-b")).await;
        let route = park(ParkedDeliveryKind::CrossContextRoute, None).await;
        let route_again = park(ParkedDeliveryKind::CrossContextRoute, None).await;
        assert_eq!(a.id, a_again.id);
        assert_ne!(a.id, b.id);
        assert_eq!(route.id, route_again.id);
        assert_eq!(
            db::list_parked_deliveries(&pool, &bc.name)
                .await
                .unwrap()
                .len(),
            3
        );
    });
}

/// One catch-up tick loads at most `MAX_EVENTS_PER_CATCH_UP_TICK` source
/// events, so a new route over a long backlog never loads it whole; the
/// next tick continues from the persisted cursor. 1003 events against a
/// 1000-event cache window: the first tick misses the cache (the
/// `LIMIT`ed Postgres path), the second hits it.
#[test]
fn a_catch_up_tick_is_bounded_and_the_next_one_continues() {
    runtime().block_on(async {
        let Some(pool) = test_pool().await else {
            return;
        };
        let shipping_bc = seed_bounded_context(&pool).await;
        let inventory_bc = seed_bounded_context(&pool).await;
        let source_et = seed_order_shipped_event_type(&pool, &shipping_bc).await;
        seed_command_type(&pool, &inventory_bc, "ReserveStock").await;
        seed_stock_reserved_event_type(&pool, &inventory_bc).await;
        let route_info = CrossContextRouteInfo {
            name: ROUTE_NAME,
            source_bounded_context: Box::leak(shipping_bc.name.clone().into_boxed_str()),
            source_event_type: "OrderShipped",
            target_bounded_context: Box::leak(inventory_bc.name.clone().into_boxed_str()),
            target_command_type: "ReserveStock",
            start_from: CrossContextRouteStartFrom::Beginning,
        };
        let route_dispatcher = PassthroughRouteDispatcher { info: route_info };
        let command_dispatcher = FlakyCommandDispatcher::new(0);
        let event_cache = EventCache::new(1000);
        let cap = db::MAX_EVENTS_PER_CATCH_UP_TICK as usize;
        for i in 0..cap + 3 {
            insert_order_shipped(&pool, &shipping_bc, &source_et, &format!("order-{i}")).await;
        }

        let (projection_dispatcher, snapshot_dispatcher) =
            (NoopProjectionDispatcher, NoopSnapshotDispatcher);
        let broadcaster = EventBroadcaster::new(16);
        let retry_policy = skilj_retry::RetryPolicy::default();
        let tick = || {
            db::catch_up_cross_context_route(
                &pool,
                &route_info,
                &route_dispatcher,
                &command_dispatcher,
                &projection_dispatcher,
                &snapshot_dispatcher,
                &broadcaster,
                &event_cache,
                None,
                &retry_policy,
            )
        };
        tick().await.unwrap();
        assert_eq!(command_dispatcher.call_count(), cap);
        tick().await.unwrap();
        assert_eq!(command_dispatcher.call_count(), cap + 3);
        tick().await.unwrap();
        assert_eq!(
            command_dispatcher.call_count(),
            cap + 3,
            "nothing left to route"
        );
    });
}

/// docs/architecture.md §96: archiving stops new commands and events. The
/// public surfaces check that in their authorisation rules, but routes,
/// deadlines and parked redrives submit through `decide_and_submit_command`
/// directly - which must refuse an archived bounded context too.
#[test]
fn a_command_into_an_archived_bounded_context_is_refused() {
    runtime().block_on(async {
        let Some(pool) = test_pool().await else {
            return;
        };
        let inventory_bc = seed_bounded_context(&pool).await;
        seed_stock_reserved_event_type(&pool, &inventory_bc).await;
        seed_command_type(&pool, &inventory_bc, "ReserveStock").await;
        db::update_bounded_context_status(
            &pool,
            &inventory_bc.name,
            skilj_core::event_store::BoundedContextStatus::Archived,
        )
        .await
        .unwrap();
        let target_ct = db::get_command_type(&pool, &inventory_bc.name, "ReserveStock")
            .await
            .unwrap()
            .unwrap();

        let err = db::decide_and_submit_command(
            &pool,
            &FlakyCommandDispatcher::new(0),
            &NoopProjectionDispatcher,
            &NoopSnapshotDispatcher,
            &EventBroadcaster::new(16),
            &EventCache::new(1000),
            &target_ct,
            r#"{"order_id":"order-1"}"#,
            db::CROSS_CONTEXT_ROUTE_CLIENT_ID,
            None,
            None,
            None,
            Timestamp::now(),
            None,
            None,
        )
        .await
        .unwrap_err();
        assert_eq!(
            skilj_core::error::SkiljRejection::code(&err),
            "bounded_context_archived"
        );
        assert!(
            db::list_events_for_bounded_context(&pool, &inventory_bc.name)
                .await
                .unwrap()
                .is_empty()
        );
    });
}

/// docs/architecture.md §153: `ParkedPayloadRulesCache` looks a target's
/// rules up once per scan, not once per row - here two rows parked for
/// the same route target. With the target's command type removed after
/// the first lookup, the second row still gets the cached rules, where an
/// uncached lookup finds nothing.
#[test]
fn parked_payload_rules_are_looked_up_once_per_target() {
    runtime().block_on(async {
        let Some(pool) = test_pool().await else {
            return;
        };
        let bc = seed_bounded_context(&pool).await;
        let target = seed_bounded_context(&pool).await;
        seed_command_type(&pool, &target, "ReserveStock").await;
        let park = |identifier: &'static str| {
            let (pool, bc_name, target_name) = (pool.clone(), bc.name.clone(), target.name.clone());
            async move {
                db::insert_parked_delivery(
                    &pool,
                    &bc_name,
                    "cross-context-route:reserve",
                    ParkedDeliveryKind::CrossContextRoute,
                    identifier,
                    None,
                    Some(&target_name),
                    Some("ReserveStock"),
                    &serde_json::json!({ "order_id": "o-1" }),
                    "boom",
                    1,
                    test_now(),
                    test_now(),
                )
                .await
                .unwrap()
            }
        };
        let first = park("1").await;
        let second = park("2").await;

        let mut cache = db::ParkedPayloadRulesCache::default();
        assert!(cache.get(&pool, &first).await.unwrap().is_some());
        sqlx::query(sqlx::AssertSqlSafe(format!(
            "DELETE FROM \"bc_{}\".command_types WHERE name = 'ReserveStock'",
            target.name
        )))
        .execute(&pool)
        .await
        .unwrap();
        assert!(
            db::parked_delivery_payload_rules(&pool, &second)
                .await
                .unwrap()
                .is_none(),
            "uncached, the removed type is gone"
        );
        assert!(
            cache.get(&pool, &second).await.unwrap().is_some(),
            "the same target's rules come from the cache"
        );
    });
}

/// An instance declaring no command types - an older version, mid
/// rolling deploy.
struct OlderInstance;

impl CommandDispatcher for OlderInstance {
    fn dispatch(
        &self,
        _bounded_context: &str,
        _command_type: &str,
        _payload: &str,
        _matching_events: &[Event],
    ) -> Option<skilj_core::error::Result<CommandDecision>> {
        None
    }
    fn required_role(&self, _: &str, _: &str) -> Option<Option<&'static str>> {
        None
    }
    fn snapshot_name(&self, _: &str, _: &str) -> Option<Option<&'static str>> {
        None
    }
    fn dispatch_from_snapshot(
        &self,
        _bounded_context: &str,
        _command_type: &str,
        _payload: &str,
        _snapshot_state_json: &str,
        _events_since_snapshot: &[Event],
        _context: &skilj_core::plugin::DecisionContext,
    ) -> Option<skilj_core::error::Result<CommandDecision>> {
        None
    }
}

/// docs/architecture.md §161: a route whose target command this instance
/// doesn't declare waits for one that does - no attempt spent, never
/// parked, however many times it's this instance that ticks. It used to
/// be an ordinary failure, parked once the policy ran out.
#[test]
fn a_route_an_instance_cannot_deliver_waits_for_one_that_can() {
    runtime().block_on(async {
        let Some(pool) = test_pool().await else {
            return;
        };
        let shipping_bc = seed_bounded_context(&pool).await;
        let inventory_bc = seed_bounded_context(&pool).await;
        let source_et = seed_order_shipped_event_type(&pool, &shipping_bc).await;
        seed_command_type(&pool, &inventory_bc, "ReserveStock").await;
        seed_stock_reserved_event_type(&pool, &inventory_bc).await;
        let route_info = CrossContextRouteInfo {
            name: ROUTE_NAME,
            source_bounded_context: Box::leak(shipping_bc.name.clone().into_boxed_str()),
            source_event_type: "OrderShipped",
            target_bounded_context: Box::leak(inventory_bc.name.clone().into_boxed_str()),
            target_command_type: "ReserveStock",
            start_from: CrossContextRouteStartFrom::Beginning,
        };
        // An ordinary failure parks at once under this policy.
        let retry_policy = skilj_retry::RetryPolicy::bounded(
            Duration::from_millis(30),
            1.0,
            Duration::from_millis(30),
            1,
        );
        let tick = |dispatcher: &'static dyn CommandDispatcher| {
            let pool = pool.clone();
            let route_dispatcher = PassthroughRouteDispatcher { info: route_info };
            async move {
                db::catch_up_cross_context_route(
                    &pool,
                    &route_info,
                    &route_dispatcher,
                    dispatcher,
                    &NoopProjectionDispatcher,
                    &NoopSnapshotDispatcher,
                    &EventBroadcaster::new(16),
                    &EventCache::new(1000),
                    None,
                    &retry_policy,
                )
                .await
                .unwrap();
            }
        };
        let retry_state = || {
            let (pool, schema) = (pool.clone(), format!("\"bc_{}\"", shipping_bc.name));
            async move {
                let row: (i32, bool) = sqlx::query_as(sqlx::AssertSqlSafe(format!(
                    "SELECT retry_attempt_count, retry_next_attempt_at > now() \
                     FROM {schema}.cross_context_route_cursors WHERE route_name = $1"
                )))
                .bind(ROUTE_NAME)
                .fetch_one(&pool)
                .await
                .unwrap();
                row
            }
        };

        insert_order_shipped(&pool, &shipping_bc, &source_et, "order-1").await;

        for _ in 0..3 {
            tick(&OlderInstance).await;
            assert_eq!(retry_state().await, (0, true));
            assert!(db::list_parked_deliveries(&pool, &inventory_bc.name)
                .await
                .unwrap()
                .is_empty());
            // As if `ANOTHER_INSTANCE_RETRY_DELAY` had passed.
            make_route_retry_due(&pool, &shipping_bc).await;
        }
        assert_eq!(
            db::latest_sequence(&pool, &inventory_bc.name)
                .await
                .unwrap(),
            None,
            "delivered by an instance that can't"
        );

        let declaring: &'static FlakyCommandDispatcher =
            Box::leak(Box::new(FlakyCommandDispatcher::new(0)));
        tick(declaring).await;
        assert_eq!(declaring.call_count(), 1);
        assert_eq!(
            db::latest_sequence(&pool, &inventory_bc.name)
                .await
                .unwrap(),
            Some(0)
        );
    });
}

// --- issue #276 part 4: route batching, unlocked pre-check, session advisory lock ---

/// Captures `sqlx::query` statements emitted on the current task (same
/// `QueryLog` pattern as `skilj/tests/blob_lifecycle.rs`, attached per-future
/// with `tracing::instrument::WithSubscriber` so parallel tests do not mix).
#[derive(Clone, Default)]
struct QueryLog(std::sync::Arc<std::sync::Mutex<Vec<String>>>);

impl QueryLog {
    fn reset(&self) {
        self.0.lock().unwrap().clear();
        tracing::callsite::rebuild_interest_cache();
    }

    fn snapshot(&self) -> Vec<String> {
        self.0.lock().unwrap().clone()
    }
}

#[derive(Default)]
struct SqlFields {
    summary: String,
    statement: String,
}

impl tracing::field::Visit for SqlFields {
    fn record_str(&mut self, field: &tracing::field::Field, value: &str) {
        match field.name() {
            "summary" => self.summary = value.to_string(),
            "db.statement" => self.statement = value.trim().to_string(),
            _ => {}
        }
    }

    fn record_debug(&mut self, field: &tracing::field::Field, value: &dyn std::fmt::Debug) {
        self.record_str(field, &format!("{value:?}"));
    }
}

impl<S: tracing::Subscriber> tracing_subscriber::Layer<S> for QueryLog {
    fn on_event(
        &self,
        event: &tracing::Event<'_>,
        _ctx: tracing_subscriber::layer::Context<'_, S>,
    ) {
        if event.metadata().target() != "sqlx::query" {
            return;
        }
        let mut fields = SqlFields::default();
        event.record(&mut fields);
        let sql = if fields.statement.is_empty() {
            fields.summary
        } else {
            fields.statement
        };
        self.0.lock().unwrap().push(sql.replace('\n', " "));
    }
}

type WarnEntries = Vec<(Option<i64>, String)>;

/// Captures `WARN`-level `skilj_core` tracing events emitted on the current task.
#[derive(Clone, Default)]
struct WarnLog(std::sync::Arc<std::sync::Mutex<WarnEntries>>);

impl WarnLog {
    fn reset(&self) {
        self.0.lock().unwrap().clear();
        tracing::callsite::rebuild_interest_cache();
    }

    fn snapshot(&self) -> WarnEntries {
        self.0.lock().unwrap().clone()
    }
}

#[derive(Default)]
struct WarnFields {
    sequence: Option<i64>,
    message: String,
}

impl tracing::field::Visit for WarnFields {
    fn record_i64(&mut self, field: &tracing::field::Field, value: i64) {
        if field.name() == "sequence" {
            self.sequence = Some(value);
        }
    }

    fn record_u64(&mut self, field: &tracing::field::Field, value: u64) {
        if field.name() == "sequence" {
            self.sequence = i64::try_from(value).ok();
        }
    }

    fn record_str(&mut self, field: &tracing::field::Field, value: &str) {
        if field.name() == "message" {
            self.message = value.to_string();
        }
    }

    fn record_debug(&mut self, field: &tracing::field::Field, value: &dyn std::fmt::Debug) {
        if field.name() == "message" {
            self.message = format!("{value:?}");
        }
    }
}

impl<S: tracing::Subscriber> tracing_subscriber::Layer<S> for WarnLog {
    fn on_event(
        &self,
        event: &tracing::Event<'_>,
        _ctx: tracing_subscriber::layer::Context<'_, S>,
    ) {
        if *event.metadata().level() > tracing::Level::WARN
            || !event.metadata().target().starts_with("skilj_core")
        {
            return;
        }
        let mut fields = WarnFields::default();
        event.record(&mut fields);
        self.0
            .lock()
            .unwrap()
            .push((fields.sequence, fields.message));
    }
}

fn trace_dispatch(query_log: &QueryLog, warn_log: &WarnLog) -> tracing::Dispatch {
    use tracing_subscriber::layer::SubscriberExt;
    use tracing_subscriber::Layer as _;

    tracing::callsite::rebuild_interest_cache();
    let subscriber = tracing_subscriber::registry()
        .with(
            query_log
                .clone()
                .with_filter(tracing_subscriber::filter::LevelFilter::DEBUG),
        )
        .with(
            warn_log
                .clone()
                .with_filter(tracing_subscriber::filter::LevelFilter::WARN),
        );
    tracing::Dispatch::new(subscriber)
}

fn normalized_sql(stmt: &str) -> String {
    stmt.trim()
        .trim_matches('"')
        .replace("\\\"", "\"")
        .to_ascii_lowercase()
}

fn is_advisory_lock_query(stmt: &str) -> bool {
    let lower = normalized_sql(stmt);
    lower.contains("pg_advisory") || lower.contains("pg_try_advisory")
}

fn is_cursor_select_query(stmt: &str, source_bc: &str) -> bool {
    let lower = normalized_sql(stmt);
    let table = format!(
        "\"bc_{}\".cross_context_route_cursors",
        source_bc.to_ascii_lowercase()
    );
    lower.starts_with("select") && lower.contains(&table)
}

fn is_events_table_query(stmt: &str, source_bc: &str) -> bool {
    let lower = normalized_sql(stmt);
    let table = format!("\"bc_{}\".events", source_bc.to_ascii_lowercase());
    lower.starts_with("select") && lower.contains(&table)
}

fn is_any_command_types_query(stmt: &str, target_bc: &str) -> bool {
    let lower = normalized_sql(stmt);
    let table = format!("\"bc_{}\".command_types", target_bc.to_ascii_lowercase());
    lower.contains(&table)
}

fn is_get_command_type_query(stmt: &str, target_bc: &str) -> bool {
    let lower = normalized_sql(stmt);
    let table = format!("\"bc_{}\".command_types ct", target_bc.to_ascii_lowercase());
    lower.contains(&table) && lower.contains("join bounded_contexts bc")
}

fn is_any_approval_policy_query(stmt: &str, target_bc: &str) -> bool {
    let lower = normalized_sql(stmt);
    let table = format!(
        "\"bc_{}\".command_approval_policies",
        target_bc.to_ascii_lowercase()
    );
    lower.contains(&table)
}

fn is_approval_routing_query(stmt: &str, target_bc: &str) -> bool {
    let lower = normalized_sql(stmt);
    let table = format!(
        "\"bc_{}\".command_approval_policies",
        target_bc.to_ascii_lowercase()
    );
    lower.contains("left join") && lower.contains(&table)
}

async fn install_cursor_write_counter(pool: &Pool, source_bc: &BoundedContext) {
    let schema = format!("\"bc_{}\"", source_bc.name);
    for ddl in [
        format!("CREATE TABLE {schema}._route_cursor_write_log (id bigserial PRIMARY KEY)"),
        format!(
            "CREATE FUNCTION {schema}._count_route_cursor_write() RETURNS trigger \
             LANGUAGE plpgsql AS $$ BEGIN \
             INSERT INTO {schema}._route_cursor_write_log DEFAULT VALUES; \
             RETURN NEW; \
             END; $$"
        ),
        format!(
            "CREATE TRIGGER _count_route_cursor_write_trg \
             AFTER INSERT OR UPDATE ON {schema}.cross_context_route_cursors \
             FOR EACH ROW EXECUTE FUNCTION {schema}._count_route_cursor_write()"
        ),
    ] {
        sqlx::query(sqlx::AssertSqlSafe(ddl))
            .execute(pool)
            .await
            .unwrap();
    }
}

async fn cursor_write_count(pool: &Pool, source_bc: &BoundedContext) -> i64 {
    let schema = format!("\"bc_{}\"", source_bc.name);
    sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
        "SELECT COUNT(*) FROM {schema}._route_cursor_write_log"
    )))
    .fetch_one(pool)
    .await
    .unwrap()
}

async fn reset_cursor_write_count(pool: &Pool, source_bc: &BoundedContext) {
    let schema = format!("\"bc_{}\"", source_bc.name);
    sqlx::query(sqlx::AssertSqlSafe(format!(
        "TRUNCATE {schema}._route_cursor_write_log"
    )))
    .execute(pool)
    .await
    .unwrap();
}

async fn cursor_row(
    pool: &Pool,
    source_bc: &BoundedContext,
) -> (i64, i32, Option<Timestamp>, Option<Timestamp>) {
    let schema = format!("\"bc_{}\"", source_bc.name);
    let (seq, attempts, first_failed_at, next_attempt_at): (
        i64,
        i32,
        Option<jiff_sqlx::Timestamp>,
        Option<jiff_sqlx::Timestamp>,
    ) = sqlx::query_as(sqlx::AssertSqlSafe(format!(
        "SELECT last_dispatched_sequence, retry_attempt_count, retry_first_failed_at, \
                retry_next_attempt_at \
         FROM {schema}.cross_context_route_cursors WHERE route_name = $1"
    )))
    .bind(ROUTE_NAME)
    .fetch_one(pool)
    .await
    .unwrap();
    (
        seq,
        attempts,
        first_failed_at.map(jiff_sqlx::Timestamp::to_jiff),
        next_attempt_at.map(jiff_sqlx::Timestamp::to_jiff),
    )
}

async fn distinct_command_xmins(pool: &Pool, target_bc: &BoundedContext) -> i64 {
    let schema = format!("\"bc_{}\"", target_bc.name);
    sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
        "SELECT COUNT(DISTINCT xmin::text) FROM {schema}.commands"
    )))
    .fetch_one(pool)
    .await
    .unwrap()
}

fn route_lock_key(source_bc: &BoundedContext, route_name: &str) -> String {
    format!("cross_context_route:{}:{route_name}", source_bc.name)
}

async fn advisory_lock_holders(pool: &Pool, lock_key: &str) -> Vec<(i32, String, i16)> {
    sqlx::query_as(
        "SELECT l.pid, COALESCE(a.state, ''), l.objsubid \
         FROM pg_locks l \
         JOIN pg_stat_activity a ON a.pid = l.pid \
         WHERE l.locktype = 'advisory' \
           AND l.granted \
           AND l.objsubid = 1 \
           AND ((l.classid::bigint << 32) | (l.objid::bigint & 4294967295)) = hashtext($1)::bigint",
    )
    .bind(lock_key)
    .fetch_all(pool)
    .await
    .unwrap()
}

async fn waiting_for_sequence_lock(pool: &Pool, target_bc: &BoundedContext) -> bool {
    let pattern = format!("%\"bc_{}\".sequence%", target_bc.name);
    let count: i64 = sqlx::query_scalar(
        "SELECT COUNT(*) \
         FROM pg_locks l \
         JOIN pg_stat_activity a ON a.pid = l.pid \
         WHERE NOT l.granted \
           AND a.query LIKE $1",
    )
    .bind(pattern)
    .fetch_one(pool)
    .await
    .unwrap();
    count > 0
}

async fn seed_route_pair(
    pool: &Pool,
    seed_target_command: bool,
) -> (
    BoundedContext,
    BoundedContext,
    EventType,
    CrossContextRouteInfo,
) {
    let shipping_bc = seed_bounded_context(pool).await;
    let inventory_bc = seed_bounded_context(pool).await;
    let source_et = seed_order_shipped_event_type(pool, &shipping_bc).await;
    if seed_target_command {
        seed_command_type(pool, &inventory_bc, "ReserveStock").await;
    }
    seed_stock_reserved_event_type(pool, &inventory_bc).await;
    let route_info = CrossContextRouteInfo {
        name: ROUTE_NAME,
        source_bounded_context: Box::leak(shipping_bc.name.clone().into_boxed_str()),
        source_event_type: "OrderShipped",
        target_bounded_context: Box::leak(inventory_bc.name.clone().into_boxed_str()),
        target_command_type: "ReserveStock",
        start_from: CrossContextRouteStartFrom::Beginning,
    };
    (shipping_bc, inventory_bc, source_et, route_info)
}

async fn seed_stock_reserved_tagged_event_type(pool: &Pool, bc: &BoundedContext) -> EventType {
    let et = EventType {
        bounded_context: bc.clone(),
        name: "StockReserved".to_string(),
        schema: r#"{"properties":{"order_id":{"type":"string"}}}"#.to_string(),
        schema_version: 1,
        tag_mappings: vec![TagMapping {
            key: "order".to_string(),
            field: "order_id".to_string(),
            blind: false,
        }],
        owner_tag_key: None,
        sensitive_fields: Vec::new(),
        private_fields: Vec::new(),
        blob_fields: Vec::new(),
        external_creation_allowed: false,
        direct_creation_allowed: false,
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

async fn insert_order_shipped_with_correlation(
    pool: &Pool,
    bc: &BoundedContext,
    et: &EventType,
    order_id: &str,
    correlation_id: Option<&str>,
) -> i64 {
    let seq = db::next_sequence(pool, &bc.name).await.unwrap();
    let e = Event {
        bounded_context: bc.clone(),
        event_type: et.clone(),
        payload: format!(r#"{{"order_id":"{order_id}"}}"#),
        metadata: Metadata {
            r#type: et.name.clone(),
            version: et.schema_version,
            client_id: "test-writer".to_string(),
            created_at: test_now(),
            correlation_id: correlation_id.map(str::to_string),
            causation_id: None,
        },
        sequence: seq,
        tags: vec![Tag {
            key: "order".to_string(),
            value: Some(order_id.to_string()),
        }],
        encryption_keys: Vec::new(),
        origin: EventOrigin::DirectlyCreated,
    };
    db::insert_event(pool, &e, None).await.unwrap();
    seq
}

async fn connect_limited_pool(url: &str, max_connections: u32, acquire_timeout: Duration) -> Pool {
    let options = db::PgPoolOptions::new()
        .max_connections(max_connections)
        .acquire_timeout(acquire_timeout);
    db::connect_with(url, options)
        .await
        .expect("connecting limited pool to provisioned test database succeeds")
}

struct SelectiveFailCommandDispatcher {
    fail_order_id: &'static str,
    fail_until: usize,
    counts: std::sync::Mutex<std::collections::HashMap<String, usize>>,
}

impl SelectiveFailCommandDispatcher {
    fn new(fail_order_id: &'static str, fail_until: usize) -> Self {
        Self {
            fail_order_id,
            fail_until,
            counts: std::sync::Mutex::new(std::collections::HashMap::new()),
        }
    }

    fn calls_for(&self, order_id: &str) -> usize {
        *self.counts.lock().unwrap().get(order_id).unwrap_or(&0)
    }
}

impl CommandDispatcher for SelectiveFailCommandDispatcher {
    fn dispatch(
        &self,
        _bounded_context: &str,
        _command_type: &str,
        payload: &str,
        _matching_events: &[Event],
    ) -> Option<skilj_core::error::Result<CommandDecision>> {
        let value: serde_json::Value = serde_json::from_str(payload).unwrap();
        let order_id = value["order_id"].as_str().unwrap().to_string();
        let call = {
            let mut counts = self.counts.lock().unwrap();
            let entry = counts.entry(order_id.clone()).or_insert(0);
            *entry += 1;
            *entry
        };
        if order_id == self.fail_order_id && call <= self.fail_until {
            return Some(Err(
                skilj_core::event_store::Error::PayloadDoesNotMatchSchema.into(),
            ));
        }
        Some(Ok(CommandDecision::Accepted {
            events: vec![EventSpec {
                event_type: "StockReserved".to_string(),
                payload: value,
            }],
        }))
    }

    fn required_role(&self, _: &str, _: &str) -> Option<Option<&'static str>> {
        Some(None)
    }

    fn snapshot_name(&self, _: &str, _: &str) -> Option<Option<&'static str>> {
        Some(None)
    }

    fn dispatch_from_snapshot(
        &self,
        _bounded_context: &str,
        _command_type: &str,
        _payload: &str,
        _snapshot_state_json: &str,
        _events_since_snapshot: &[Event],
        _context: &skilj_core::plugin::DecisionContext,
    ) -> Option<skilj_core::error::Result<CommandDecision>> {
        unreachable!("this fixture never opts into snapshot()")
    }
}

struct SleepingFlakyCommandDispatcher {
    sleep_first: Duration,
    slept: std::sync::atomic::AtomicBool,
    calls: AtomicUsize,
}

impl SleepingFlakyCommandDispatcher {
    fn new(sleep_first: Duration) -> Self {
        Self {
            sleep_first,
            slept: std::sync::atomic::AtomicBool::new(false),
            calls: AtomicUsize::new(0),
        }
    }
}

impl CommandDispatcher for SleepingFlakyCommandDispatcher {
    fn dispatch(
        &self,
        _bounded_context: &str,
        _command_type: &str,
        _payload: &str,
        _matching_events: &[Event],
    ) -> Option<skilj_core::error::Result<CommandDecision>> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        if !self.slept.swap(true, Ordering::SeqCst) {
            std::thread::sleep(self.sleep_first);
        }
        Some(Err(
            skilj_core::event_store::Error::PayloadDoesNotMatchSchema.into(),
        ))
    }

    fn required_role(&self, _: &str, _: &str) -> Option<Option<&'static str>> {
        Some(None)
    }

    fn snapshot_name(&self, _: &str, _: &str) -> Option<Option<&'static str>> {
        Some(None)
    }

    fn dispatch_from_snapshot(
        &self,
        _bounded_context: &str,
        _command_type: &str,
        _payload: &str,
        _snapshot_state_json: &str,
        _events_since_snapshot: &[Event],
        _context: &skilj_core::plugin::DecisionContext,
    ) -> Option<skilj_core::error::Result<CommandDecision>> {
        unreachable!("this fixture never opts into snapshot()")
    }
}

struct FailingSyncProjectionDispatcher {
    fail_order_1: std::sync::Arc<std::sync::atomic::AtomicBool>,
}

impl ProjectionDispatcher for FailingSyncProjectionDispatcher {
    fn keys(
        &self,
        _bounded_context: &str,
        projection_name: &str,
        event: &Event,
    ) -> Option<Vec<String>> {
        if projection_name != "ReservedSync" || event.event_type.name != "StockReserved" {
            return None;
        }
        let value: serde_json::Value = serde_json::from_str(&event.payload).unwrap();
        Some(vec![value["order_id"].as_str().unwrap().to_string()])
    }

    fn project(
        &self,
        _bounded_context: &str,
        projection_name: &str,
        _state_json: &str,
        _event: &Event,
        key: &str,
    ) -> Option<skilj_core::error::Result<String>> {
        if projection_name != "ReservedSync" {
            return None;
        }
        if key == "order-1" && self.fail_order_1.load(Ordering::SeqCst) {
            return Some(Err(
                skilj_core::event_store::Error::PayloadDoesNotMatchSchema.into(),
            ));
        }
        Some(Ok(r#"{"ok":true}"#.to_string()))
    }

    fn default_state(&self, _bounded_context: &str, projection_name: &str) -> Option<String> {
        (projection_name == "ReservedSync").then(|| "{}".to_string())
    }

    fn owner_tag_key(
        &self,
        _bounded_context: &str,
        projection_name: &str,
    ) -> Option<Option<&'static str>> {
        (projection_name == "ReservedSync").then_some(None)
    }

    fn requires_capability(
        &self,
        _bounded_context: &str,
        projection_name: &str,
    ) -> Option<Option<&'static str>> {
        (projection_name == "ReservedSync").then_some(None)
    }
}

struct RetractedOnceCommandDispatcher {
    target_bc: String,
    retracted_once: std::sync::atomic::AtomicBool,
}

impl CommandDispatcher for RetractedOnceCommandDispatcher {
    fn dispatch(
        &self,
        _bounded_context: &str,
        _command_type: &str,
        payload: &str,
        matching_events: &[Event],
    ) -> Option<skilj_core::error::Result<CommandDecision>> {
        if !matching_events.is_empty() && !self.retracted_once.swap(true, Ordering::SeqCst) {
            return Some(Err(
                skilj_core::event_store::Error::SnapshotRetractedMeanwhile {
                    bounded_context: self.target_bc.clone(),
                }
                .into(),
            ));
        }
        Some(Ok(CommandDecision::Accepted {
            events: vec![EventSpec {
                event_type: "StockReserved".to_string(),
                payload: serde_json::from_str(payload).unwrap(),
            }],
        }))
    }

    fn consistency_query(
        &self,
        _bounded_context: &str,
        _command_type: &str,
    ) -> Option<Vec<skilj_core::shared::QueryItemMapping>> {
        Some(vec![skilj_core::shared::QueryItemMapping {
            event_types: vec!["StockReserved".to_string()],
            tag_mappings: vec![TagMapping {
                key: "order".to_string(),
                field: "order_id".to_string(),
                blind: false,
            }],
            latest: None,
            snapshot: None,
        }])
    }

    fn required_role(&self, _: &str, _: &str) -> Option<Option<&'static str>> {
        Some(None)
    }

    fn snapshot_name(&self, _: &str, _: &str) -> Option<Option<&'static str>> {
        Some(None)
    }

    fn dispatch_from_snapshot(
        &self,
        _bounded_context: &str,
        _command_type: &str,
        _payload: &str,
        _snapshot_state_json: &str,
        _events_since_snapshot: &[Event],
        _context: &skilj_core::plugin::DecisionContext,
    ) -> Option<skilj_core::error::Result<CommandDecision>> {
        unreachable!("this fixture never opts into snapshot()")
    }
}

struct SkippingOrderRouteDispatcher {
    info: CrossContextRouteInfo,
    skip_order_id: &'static str,
}

impl CrossContextRouteDispatcher for SkippingOrderRouteDispatcher {
    fn routes(&self) -> Vec<CrossContextRouteInfo> {
        vec![self.info]
    }

    fn route(
        &self,
        route_name: &str,
        source_payload_json: &str,
    ) -> Option<Result<Option<String>, serde_json::Error>> {
        if route_name != self.info.name {
            return None;
        }
        let value: serde_json::Value = match serde_json::from_str(source_payload_json) {
            Ok(v) => v,
            Err(e) => return Some(Err(e)),
        };
        if value["order_id"].as_str() == Some(self.skip_order_id) {
            return Some(Ok(None));
        }
        Some(Ok(Some(source_payload_json.to_string())))
    }
}

#[test]
fn route_batch_idle_and_backed_off_ticks_take_unlocked_precheck_without_lock_or_target_queries() {
    use tracing::instrument::WithSubscriber;

    runtime().block_on(async {
        let Some(pool) = test_pool().await else {
            return;
        };
        let (shipping_bc, inventory_bc, source_et, route_info) = seed_route_pair(&pool, true).await;
        install_cursor_write_counter(&pool, &shipping_bc).await;
        let route_dispatcher = PassthroughRouteDispatcher { info: route_info };
        let command_dispatcher = FlakyCommandDispatcher::new(0);
        let retry_policy = skilj_retry::RetryPolicy::bounded(
            Duration::from_secs(3600),
            1.0,
            Duration::from_secs(3600),
            3,
        );
        let query_log = QueryLog::default();
        let warn_log = WarnLog::default();

        // Seed cursor row at sequence 0 with an idle route.
        insert_order_shipped(&pool, &shipping_bc, &source_et, "order-0").await;
        db::catch_up_cross_context_route(
            &pool,
            &route_info,
            &route_dispatcher,
            &command_dispatcher,
            &NoopProjectionDispatcher,
            &NoopSnapshotDispatcher,
            &EventBroadcaster::new(16),
            &EventCache::new(1000),
            None,
            &retry_policy,
        )
        .await
        .unwrap();

        // Idle tick: unlocked pre-check reads the cursor once, takes zero
        // advisory locks, issues zero target queries, and writes no cursor row.
        query_log.reset();
        warn_log.reset();
        reset_cursor_write_count(&pool, &shipping_bc).await;
        db::catch_up_cross_context_route(
            &pool,
            &route_info,
            &route_dispatcher,
            &command_dispatcher,
            &NoopProjectionDispatcher,
            &NoopSnapshotDispatcher,
            &EventBroadcaster::new(16),
            &EventCache::new(1000),
            None,
            &retry_policy,
        )
        .with_subscriber(trace_dispatch(&query_log, &warn_log))
        .await
        .unwrap();
        let idle_stmts = query_log.snapshot();
        assert_eq!(
            idle_stmts
                .iter()
                .filter(|s| is_advisory_lock_query(s))
                .count(),
            0,
            "idle tick must not acquire advisory lock: {idle_stmts:?}"
        );
        assert_eq!(
            idle_stmts
                .iter()
                .filter(|s| is_cursor_select_query(s, &shipping_bc.name))
                .count(),
            1,
            "idle tick must read cursor state once: {idle_stmts:?}"
        );
        assert_eq!(
            idle_stmts
                .iter()
                .filter(|s| is_any_command_types_query(s, &inventory_bc.name))
                .count(),
            0
        );
        assert_eq!(
            idle_stmts
                .iter()
                .filter(|s| is_any_approval_policy_query(s, &inventory_bc.name))
                .count(),
            0
        );
        assert_eq!(cursor_write_count(&pool, &shipping_bc).await, 0);

        // Backed-off tick: returns before reading events or acquiring any lock.
        insert_order_shipped(&pool, &shipping_bc, &source_et, "order-1").await;
        let failing = FlakyCommandDispatcher::new(1);
        db::catch_up_cross_context_route(
            &pool,
            &route_info,
            &route_dispatcher,
            &failing,
            &NoopProjectionDispatcher,
            &NoopSnapshotDispatcher,
            &EventBroadcaster::new(16),
            &EventCache::new(1000),
            None,
            &retry_policy,
        )
        .await
        .unwrap();
        assert_eq!(failing.call_count(), 1);

        query_log.reset();
        warn_log.reset();
        reset_cursor_write_count(&pool, &shipping_bc).await;
        db::catch_up_cross_context_route(
            &pool,
            &route_info,
            &route_dispatcher,
            &failing,
            &NoopProjectionDispatcher,
            &NoopSnapshotDispatcher,
            &EventBroadcaster::new(16),
            &EventCache::new(1000),
            None,
            &retry_policy,
        )
        .with_subscriber(trace_dispatch(&query_log, &warn_log))
        .await
        .unwrap();
        let backoff_stmts = query_log.snapshot();
        assert_eq!(failing.call_count(), 1);
        assert_eq!(
            backoff_stmts
                .iter()
                .filter(|s| is_advisory_lock_query(s))
                .count(),
            0,
            "backed-off tick must not acquire advisory lock: {backoff_stmts:?}"
        );
        assert_eq!(
            backoff_stmts
                .iter()
                .filter(|s| is_cursor_select_query(s, &shipping_bc.name))
                .count(),
            1,
            "backed-off tick must read cursor state once: {backoff_stmts:?}"
        );
        assert_eq!(
            backoff_stmts
                .iter()
                .filter(|s| is_events_table_query(s, &shipping_bc.name))
                .count(),
            0,
            "backed-off tick must not read source events: {backoff_stmts:?}"
        );
        assert_eq!(
            backoff_stmts
                .iter()
                .filter(|s| is_any_command_types_query(s, &inventory_bc.name))
                .count(),
            0
        );
        assert_eq!(
            backoff_stmts
                .iter()
                .filter(|s| is_any_approval_policy_query(s, &inventory_bc.name))
                .count(),
            0
        );
        assert_eq!(cursor_write_count(&pool, &shipping_bc).await, 0);

        // Deferred tick (`retry_attempt_count = 0`, `retry_next_attempt_at > now()`):
        // also exits on the unlocked pre-check without touching events or locks.
        make_route_retry_due(&pool, &shipping_bc).await;
        sqlx::query(sqlx::AssertSqlSafe(format!(
            "UPDATE \"bc_{}\".cross_context_route_cursors \
             SET retry_attempt_count = 0, retry_first_failed_at = NULL, \
                 retry_next_attempt_at = NULL",
            shipping_bc.name
        )))
        .execute(&pool)
        .await
        .unwrap();
        db::catch_up_cross_context_route(
            &pool,
            &route_info,
            &route_dispatcher,
            &OlderInstance,
            &NoopProjectionDispatcher,
            &NoopSnapshotDispatcher,
            &EventBroadcaster::new(16),
            &EventCache::new(1000),
            None,
            &retry_policy,
        )
        .await
        .unwrap();
        assert_eq!(cursor_row(&pool, &shipping_bc).await.1, 0);

        query_log.reset();
        warn_log.reset();
        db::catch_up_cross_context_route(
            &pool,
            &route_info,
            &route_dispatcher,
            &command_dispatcher,
            &NoopProjectionDispatcher,
            &NoopSnapshotDispatcher,
            &EventBroadcaster::new(16),
            &EventCache::new(1000),
            None,
            &retry_policy,
        )
        .with_subscriber(trace_dispatch(&query_log, &warn_log))
        .await
        .unwrap();
        let deferred_stmts = query_log.snapshot();
        assert_eq!(
            deferred_stmts
                .iter()
                .filter(|s| is_advisory_lock_query(s))
                .count(),
            0
        );
        assert_eq!(
            deferred_stmts
                .iter()
                .filter(|s| is_events_table_query(s, &shipping_bc.name))
                .count(),
            0
        );
    });
}

#[test]
fn route_batch_active_tick_holds_non_blocking_session_lock_outside_transaction_and_concurrent_call_returns_immediately(
) {
    use tracing::instrument::WithSubscriber;

    let Some((_, url)) = runtime().block_on(test_db()) else {
        return;
    };
    let rt = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(4)
        .enable_all()
        .build()
        .expect("multi-thread runtime builds");
    rt.block_on(async {
        let route_pool = connect_limited_pool(&url, 4, Duration::from_secs(5)).await;
        let obs_pool = connect_limited_pool(&url, 4, Duration::from_secs(5)).await;
        let (shipping_bc, inventory_bc, source_et, route_info) =
            seed_route_pair(&obs_pool, true).await;
        insert_order_shipped(&obs_pool, &shipping_bc, &source_et, "order-lock").await;
        let lock_key = route_lock_key(&shipping_bc, route_info.name);

        // Hold target's `sequence` row lock so tick A pauses deterministically
        // at an `.await` while holding the route advisory lock.
        let mut blocker_tx = obs_pool.begin().await.unwrap();
        sqlx::query(sqlx::AssertSqlSafe(format!(
            "SELECT next_value FROM \"bc_{}\".sequence FOR UPDATE",
            inventory_bc.name
        )))
        .fetch_one(&mut *blocker_tx)
        .await
        .unwrap();

        let route_pool_a = route_pool.clone();
        let tick_a = tokio::spawn(async move {
            let route_dispatcher = PassthroughRouteDispatcher { info: route_info };
            let command_dispatcher = FlakyCommandDispatcher::new(0);
            db::catch_up_cross_context_route(
                &route_pool_a,
                &route_info,
                &route_dispatcher,
                &command_dispatcher,
                &NoopProjectionDispatcher,
                &NoopSnapshotDispatcher,
                &EventBroadcaster::new(16),
                &EventCache::new(1000),
                None,
                &skilj_retry::RetryPolicy::default(),
            )
            .await
        });

        let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
        let holders = loop {
            let holders = advisory_lock_holders(&obs_pool, &lock_key).await;
            let waiting = waiting_for_sequence_lock(&obs_pool, &inventory_bc).await;
            if !holders.is_empty() && waiting {
                break holders;
            }
            assert!(
                tokio::time::Instant::now() < deadline,
                "tick A never reached target sequence lock while holding advisory lock; holders={holders:?}"
            );
            tokio::time::sleep(Duration::from_millis(10)).await;
        };
        assert_eq!(holders.len(), 1);
        assert_eq!(holders[0].2, 1, "expected session-key bigint advisory lock (objsubid=1)");
        assert_ne!(
            holders[0].1, "idle in transaction",
            "route advisory lock must live outside any transaction, not idle in transaction: {holders:?}"
        );

        // Concurrent caller sees the held lock and returns Ok(()) immediately.
        let query_log = QueryLog::default();
        let warn_log = WarnLog::default();
        let route_dispatcher_b = PassthroughRouteDispatcher { info: route_info };
        let command_dispatcher_b = FlakyCommandDispatcher::new(0);
        let tick_b = tokio::time::timeout(
            Duration::from_secs(2),
            db::catch_up_cross_context_route(
                &route_pool,
                &route_info,
                &route_dispatcher_b,
                &command_dispatcher_b,
                &NoopProjectionDispatcher,
                &NoopSnapshotDispatcher,
                &EventBroadcaster::new(16),
                &EventCache::new(1000),
                None,
                &skilj_retry::RetryPolicy::default(),
            )
            .with_subscriber(trace_dispatch(&query_log, &warn_log)),
        )
        .await
        .expect("concurrent tick must return immediately when session advisory lock is held");
        tick_b.unwrap();
        let b_stmts = query_log.snapshot();
        assert_eq!(
            b_stmts
                .iter()
                .filter(|s| is_any_command_types_query(s, &inventory_bc.name))
                .count(),
            0
        );
        assert_eq!(
            b_stmts
                .iter()
                .filter(|s| is_any_approval_policy_query(s, &inventory_bc.name))
                .count(),
            0
        );
        assert_eq!(command_dispatcher_b.call_count(), 0);

        blocker_tx.rollback().await.unwrap();
        tick_a.await.unwrap().unwrap();
        assert!(
            advisory_lock_holders(&obs_pool, &lock_key).await.is_empty(),
            "session advisory lock must be released once tick A completes"
        );
        let commands = db::list_commands_for_bounded_context(&obs_pool, &inventory_bc.name)
            .await
            .unwrap();
        assert_eq!(commands.len(), 1);
    });
}

#[test]
fn route_batch_concurrent_catch_up_ticks_on_max_connections_2_complete_without_pool_timeout() {
    let Some((_, url)) = runtime().block_on(test_db()) else {
        return;
    };
    let rt = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(4)
        .enable_all()
        .build()
        .expect("multi-thread runtime builds");
    rt.block_on(async {
        let setup_pool = connect_limited_pool(&url, 4, Duration::from_secs(5)).await;
        let small_pool = connect_limited_pool(&url, 2, Duration::from_secs(2)).await;
        let (shipping_bc, inventory_bc, source_et, route_info) =
            seed_route_pair(&setup_pool, true).await;
        insert_order_shipped(&setup_pool, &shipping_bc, &source_et, "order-pool-2").await;

        let route_dispatcher = PassthroughRouteDispatcher { info: route_info };
        let command_dispatcher = SleepingFlakyCommandDispatcher::new(Duration::from_millis(80));
        let broadcaster = EventBroadcaster::new(16);
        let event_cache = EventCache::new(1000);
        let retry_policy = skilj_retry::RetryPolicy::bounded(
            Duration::from_millis(30),
            1.0,
            Duration::from_millis(30),
            1,
        );
        let tick = || {
            db::catch_up_cross_context_route(
                &small_pool,
                &route_info,
                &route_dispatcher,
                &command_dispatcher,
                &NoopProjectionDispatcher,
                &NoopSnapshotDispatcher,
                &broadcaster,
                &event_cache,
                None,
                &retry_policy,
            )
        };
        let (result_a, result_b) = tokio::join!(tick(), tick());
        assert!(
            result_a.is_ok(),
            "tick A failed on max_connections=2: {result_a:?}"
        );
        assert!(
            result_b.is_ok(),
            "tick B failed on max_connections=2: {result_b:?}"
        );

        let parked = db::list_parked_deliveries(&setup_pool, &inventory_bc.name)
            .await
            .unwrap();
        assert_eq!(parked.len(), 1);
    });
}

#[test]
fn route_batch_dropped_in_flight_tick_detaches_locked_connection_without_leaking_advisory_lock() {
    let Some((_, url)) = runtime().block_on(test_db()) else {
        return;
    };
    let rt = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(4)
        .enable_all()
        .build()
        .expect("multi-thread runtime builds");
    rt.block_on(async {
        let route_pool = connect_limited_pool(&url, 2, Duration::from_secs(2)).await;
        let obs_pool = connect_limited_pool(&url, 4, Duration::from_secs(5)).await;
        let (shipping_bc, inventory_bc, source_et, route_info) =
            seed_route_pair(&obs_pool, true).await;
        insert_order_shipped(&obs_pool, &shipping_bc, &source_et, "order-drop").await;
        let lock_key = route_lock_key(&shipping_bc, route_info.name);

        let mut blocker_tx = obs_pool.begin().await.unwrap();
        sqlx::query(sqlx::AssertSqlSafe(format!(
            "SELECT next_value FROM \"bc_{}\".sequence FOR UPDATE",
            inventory_bc.name
        )))
        .fetch_one(&mut *blocker_tx)
        .await
        .unwrap();

        let route_pool_a = route_pool.clone();
        let handle = tokio::spawn(async move {
            let route_dispatcher = PassthroughRouteDispatcher { info: route_info };
            let command_dispatcher = FlakyCommandDispatcher::new(0);
            db::catch_up_cross_context_route(
                &route_pool_a,
                &route_info,
                &route_dispatcher,
                &command_dispatcher,
                &NoopProjectionDispatcher,
                &NoopSnapshotDispatcher,
                &EventBroadcaster::new(16),
                &EventCache::new(1000),
                None,
                &skilj_retry::RetryPolicy::default(),
            )
            .await
        });

        let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
        let holders = loop {
            let holders = advisory_lock_holders(&obs_pool, &lock_key).await;
            let waiting = waiting_for_sequence_lock(&obs_pool, &inventory_bc).await;
            if !holders.is_empty() && waiting {
                break holders;
            }
            assert!(
                tokio::time::Instant::now() < deadline,
                "in-flight tick never paused on sequence lock while holding advisory lock; holders={holders:?}"
            );
            tokio::time::sleep(Duration::from_millis(10)).await;
        };
        assert_ne!(
            holders[0].1, "idle in transaction",
            "held route advisory lock must be outside a transaction: {holders:?}"
        );

        handle.abort();
        let _ = handle.await;
        blocker_tx.rollback().await.unwrap();

        let clear_deadline = tokio::time::Instant::now() + Duration::from_secs(5);
        while !advisory_lock_holders(&obs_pool, &lock_key).await.is_empty() {
            assert!(
                tokio::time::Instant::now() < clear_deadline,
                "dropped in-flight tick leaked session advisory lock in pool"
            );
            tokio::time::sleep(Duration::from_millis(10)).await;
        }

        // Probe with pg_try_advisory_lock on an independent connection and unlock immediately.
        let mut probe_conn = obs_pool.acquire().await.unwrap();
        let acquired: bool =
            sqlx::query_scalar("SELECT pg_try_advisory_lock(hashtext($1)::bigint)")
                .bind(&lock_key)
                .fetch_one(&mut *probe_conn)
                .await
                .unwrap();
        assert!(acquired, "advisory lock must be free after dropped tick");
        let unlocked: bool = sqlx::query_scalar("SELECT pg_advisory_unlock(hashtext($1)::bigint)")
            .bind(&lock_key)
            .fetch_one(&mut *probe_conn)
            .await
            .unwrap();
        assert!(unlocked);
        drop(probe_conn);

        // Route pool remains healthy and processes the event on the next tick.
        let route_dispatcher = PassthroughRouteDispatcher { info: route_info };
        let command_dispatcher = FlakyCommandDispatcher::new(0);
        db::catch_up_cross_context_route(
            &route_pool,
            &route_info,
            &route_dispatcher,
            &command_dispatcher,
            &NoopProjectionDispatcher,
            &NoopSnapshotDispatcher,
            &EventBroadcaster::new(16),
            &EventCache::new(1000),
            None,
            &skilj_retry::RetryPolicy::default(),
        )
        .await
        .unwrap();
        assert_eq!(
            db::list_commands_for_bounded_context(&obs_pool, &inventory_bc.name)
                .await
                .unwrap()
                .len(),
            1
        );
    });
}

#[test]
fn route_batch_two_hundred_event_backlog_batches_commits_hoists_lookups_and_coalesces_cursor_writes(
) {
    use tracing::instrument::WithSubscriber;

    runtime().block_on(async {
        let Some(pool) = test_pool().await else {
            return;
        };
        let (shipping_bc, inventory_bc, source_et, route_info) = seed_route_pair(&pool, true).await;
        install_cursor_write_counter(&pool, &shipping_bc).await;
        for i in 0..200 {
            insert_order_shipped_with_correlation(
                &pool,
                &shipping_bc,
                &source_et,
                &format!("order-{i}"),
                Some(&format!("corr-{i}")),
            )
            .await;
        }

        let query_log = QueryLog::default();
        let warn_log = WarnLog::default();
        let route_dispatcher = PassthroughRouteDispatcher { info: route_info };
        let command_dispatcher = FlakyCommandDispatcher::new(0);
        db::catch_up_cross_context_route(
            &pool,
            &route_info,
            &route_dispatcher,
            &command_dispatcher,
            &NoopProjectionDispatcher,
            &NoopSnapshotDispatcher,
            &EventBroadcaster::new(16),
            &EventCache::new(1000),
            None,
            &skilj_retry::RetryPolicy::default(),
        )
        .with_subscriber(trace_dispatch(&query_log, &warn_log))
        .await
        .unwrap();

        let stmts = query_log.snapshot();
        let commands = db::list_commands_for_bounded_context(&pool, &inventory_bc.name)
            .await
            .unwrap();
        assert_eq!(commands.len(), 200);
        let first_cmd = commands
            .iter()
            .find(|cmd| cmd.payload.contains("\"order-0\""))
            .expect("command for order-0 exists");
        assert_eq!(first_cmd.metadata.correlation_id.as_deref(), Some("corr-0"));
        assert_eq!(
            first_cmd.metadata.causation_id.as_deref(),
            Some(format!("{}:0", shipping_bc.name).as_str())
        );
        assert_eq!(
            db::list_events_for_bounded_context(&pool, &inventory_bc.name)
                .await
                .unwrap()
                .len(),
            200
        );
        let xmins = distinct_command_xmins(&pool, &inventory_bc).await;
        assert!(
            xmins <= 2,
            "expected at most 2 distinct xmin transactions for 200 commands, got {xmins}"
        );
        let writes = cursor_write_count(&pool, &shipping_bc).await;
        assert!(
            writes <= 2,
            "expected at most 2 cursor row writes for 200 events, got {writes}"
        );
        let ct_queries = stmts
            .iter()
            .filter(|s| is_get_command_type_query(s, &inventory_bc.name))
            .count();
        assert!(
            ct_queries <= 1,
            "expected get_command_type at most once per tick, got {ct_queries}"
        );
        let routing_queries = stmts
            .iter()
            .filter(|s| is_approval_routing_query(s, &inventory_bc.name))
            .count();
        assert!(
            routing_queries <= 2,
            "expected approval_routing at most once per chunk (<=2), got {routing_queries}"
        );
        let policy_queries = stmts
            .iter()
            .filter(|s| is_any_approval_policy_query(s, &inventory_bc.name))
            .count();
        assert!(
            policy_queries <= 4,
            "expected at most 2 approval_routing + 2 under-lock EXISTS rechecks (<=4), got {policy_queries}"
        );
        assert_eq!(cursor_row(&pool, &shipping_bc).await.0, 199);
    });
}

#[test]
fn route_batch_mid_chunk_preparation_failure_commits_prefix_and_backs_off_or_parks_at_failure() {
    runtime().block_on(async {
        let Some(pool) = test_pool().await else {
            return;
        };
        let (shipping_bc, inventory_bc, source_et, route_info) = seed_route_pair(&pool, true).await;
        for i in 0..6 {
            insert_order_shipped(&pool, &shipping_bc, &source_et, &format!("order-{i}")).await;
        }
        let route_dispatcher = PassthroughRouteDispatcher { info: route_info };
        let command_dispatcher = SelectiveFailCommandDispatcher::new("order-3", 3);
        let retry_policy = skilj_retry::RetryPolicy::bounded(
            Duration::from_secs(3600),
            1.0,
            Duration::from_secs(3600),
            3,
        );

        // Tick 1: prefix 0..3 commits in one transaction; order-3 fails in preparation
        // and records attempt 1/3 at cursor 2; order-4 and order-5 are not committed.
        db::catch_up_cross_context_route(
            &pool,
            &route_info,
            &route_dispatcher,
            &command_dispatcher,
            &NoopProjectionDispatcher,
            &NoopSnapshotDispatcher,
            &EventBroadcaster::new(16),
            &EventCache::new(1000),
            None,
            &retry_policy,
        )
        .await
        .unwrap();

        let after_tick_1 = db::list_commands_for_bounded_context(&pool, &inventory_bc.name)
            .await
            .unwrap();
        assert_eq!(after_tick_1.len(), 3);
        assert_eq!(distinct_command_xmins(&pool, &inventory_bc).await, 1);
        let (seq_1, attempts_1, first_failed_1, next_1) = cursor_row(&pool, &shipping_bc).await;
        assert_eq!(seq_1, 2);
        assert_eq!(attempts_1, 1);
        assert!(first_failed_1.is_some());
        assert!(next_1.is_some());
        assert!(db::list_parked_deliveries(&pool, &inventory_bc.name)
            .await
            .unwrap()
            .is_empty());

        // Backoff skips immediately.
        db::catch_up_cross_context_route(
            &pool,
            &route_info,
            &route_dispatcher,
            &command_dispatcher,
            &NoopProjectionDispatcher,
            &NoopSnapshotDispatcher,
            &EventBroadcaster::new(16),
            &EventCache::new(1000),
            None,
            &retry_policy,
        )
        .await
        .unwrap();
        assert_eq!(command_dispatcher.calls_for("order-3"), 1);

        // Tick 2: retry_attempt > 0 forces chunk size 1, so order-4 and order-5 are
        // not re-prepared while order-3 stays blocked at attempt 2/3.
        make_route_retry_due(&pool, &shipping_bc).await;
        let order_4_before = command_dispatcher.calls_for("order-4");
        let order_5_before = command_dispatcher.calls_for("order-5");
        db::catch_up_cross_context_route(
            &pool,
            &route_info,
            &route_dispatcher,
            &command_dispatcher,
            &NoopProjectionDispatcher,
            &NoopSnapshotDispatcher,
            &EventBroadcaster::new(16),
            &EventCache::new(1000),
            None,
            &retry_policy,
        )
        .await
        .unwrap();
        assert_eq!(command_dispatcher.calls_for("order-3"), 2);
        assert_eq!(
            command_dispatcher.calls_for("order-4"),
            order_4_before,
            "failing head must use chunk size 1 without preparing order-4"
        );
        assert_eq!(
            command_dispatcher.calls_for("order-5"),
            order_5_before,
            "failing head must use chunk size 1 without preparing order-5"
        );
        let (seq_2, attempts_2, first_failed_2, _) = cursor_row(&pool, &shipping_bc).await;
        assert_eq!(seq_2, 2);
        assert_eq!(attempts_2, 2);
        assert_eq!(first_failed_2, first_failed_1);

        // Tick 3: attempt 3/3 exhausts policy, parks order-3, and finishes order-4 and order-5.
        make_route_retry_due(&pool, &shipping_bc).await;
        db::catch_up_cross_context_route(
            &pool,
            &route_info,
            &route_dispatcher,
            &command_dispatcher,
            &NoopProjectionDispatcher,
            &NoopSnapshotDispatcher,
            &EventBroadcaster::new(16),
            &EventCache::new(1000),
            None,
            &retry_policy,
        )
        .await
        .unwrap();

        let parked = db::list_parked_deliveries(&pool, &inventory_bc.name)
            .await
            .unwrap();
        assert_eq!(parked.len(), 1);
        assert_eq!(parked[0].identifier, "3");
        assert_eq!(parked[0].attempt_count, 3);
        assert_eq!(
            parked[0].request_json,
            serde_json::json!({"order_id": "order-3"})
        );

        let final_commands = db::list_commands_for_bounded_context(&pool, &inventory_bc.name)
            .await
            .unwrap();
        assert_eq!(final_commands.len(), 5);
        let (seq_3, attempts_3, _, next_3) = cursor_row(&pool, &shipping_bc).await;
        assert_eq!(seq_3, 5);
        assert_eq!(attempts_3, 0);
        assert!(next_3.is_none());
    });
}

#[test]
fn route_batch_mid_chunk_under_lock_failure_retries_back_to_read_and_deduplicates_committed_tail() {
    use tracing::instrument::WithSubscriber;

    runtime().block_on(async {
        let Some(pool) = test_pool().await else {
            return;
        };

        // Part A: failing sync projection isolates order-1 in its savepoint, commits
        // order-0, order-2, and order-3, flushes cursor only to 0, and deduplicates
        // order-2 and order-3 on the next tick with warnings.
        let (shipping_bc, inventory_bc, source_et, route_info) =
            seed_route_pair(&pool, true).await;
        let target_et = db::get_event_type(&pool, &inventory_bc.name, "StockReserved")
            .await
            .unwrap()
            .unwrap();
        db::upsert_projection(
            &pool,
            &skilj_core::projections::Projection {
                bounded_context: inventory_bc.clone(),
                name: "ReservedSync".to_string(),
                schema: r#"{"properties":{"ok":{"type":"boolean"}}}"#.to_string(),
                schema_version: 1,
                consumed_event_types: vec![target_et],
                sync: true,
                caught_up_to: None,
                owner_tag_key: None,
                requires_capability: None,
            },
        )
        .await
        .unwrap();
        for i in 0..4 {
            insert_order_shipped(&pool, &shipping_bc, &source_et, &format!("order-{i}")).await;
        }
        let fail_order_1 = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(true));
        let projection_dispatcher = FailingSyncProjectionDispatcher {
            fail_order_1: fail_order_1.clone(),
        };
        let route_dispatcher = PassthroughRouteDispatcher { info: route_info };
        let command_dispatcher = FlakyCommandDispatcher::new(0);
        let retry_policy = skilj_retry::RetryPolicy::bounded(
            Duration::from_secs(3600),
            1.0,
            Duration::from_secs(3600),
            2,
        );

        db::catch_up_cross_context_route(
            &pool,
            &route_info,
            &route_dispatcher,
            &command_dispatcher,
            &projection_dispatcher,
            &NoopSnapshotDispatcher,
            &EventBroadcaster::new(16),
            &EventCache::new(1000),
            None,
            &retry_policy,
        )
        .await
        .unwrap();

        let after_tick_1 = db::list_commands_for_bounded_context(&pool, &inventory_bc.name)
            .await
            .unwrap();
        assert_eq!(
            after_tick_1.len(),
            3,
            "expected order-0, order-2, and order-3 committed while order-1 rolled back in savepoint"
        );
        let (seq_1, attempts_1, _, _) = cursor_row(&pool, &shipping_bc).await;
        assert_eq!(seq_1, 0);
        assert_eq!(attempts_1, 1);

        fail_order_1.store(false, Ordering::SeqCst);
        make_route_retry_due(&pool, &shipping_bc).await;
        let query_log = QueryLog::default();
        let warn_log = WarnLog::default();
        db::catch_up_cross_context_route(
            &pool,
            &route_info,
            &route_dispatcher,
            &command_dispatcher,
            &projection_dispatcher,
            &NoopSnapshotDispatcher,
            &EventBroadcaster::new(16),
            &EventCache::new(1000),
            None,
            &retry_policy,
        )
        .with_subscriber(trace_dispatch(&query_log, &warn_log))
        .await
        .unwrap();

        assert_eq!(
            db::list_commands_for_bounded_context(&pool, &inventory_bc.name)
                .await
                .unwrap()
                .len(),
            4
        );
        assert_eq!(
            db::list_events_for_bounded_context(&pool, &inventory_bc.name)
                .await
                .unwrap()
                .len(),
            4
        );
        let (seq_2, attempts_2, _, _) = cursor_row(&pool, &shipping_bc).await;
        assert_eq!(seq_2, 3);
        assert_eq!(attempts_2, 0);
        let mut dedup_seqs: Vec<i64> = warn_log
            .snapshot()
            .into_iter()
            .filter(|(_, msg)| msg.contains("idempotency key was already present"))
            .filter_map(|(seq, _)| seq)
            .collect();
        dedup_seqs.sort_unstable();
        assert_eq!(dedup_seqs, vec![2, 3]);

        // Part B: under-lock `SnapshotRetractedMeanwhile` (`back_to_the_read`) retries
        // once via `decide_and_submit_command_once` and completes the whole chunk.
        let shipping_b = seed_bounded_context(&pool).await;
        let inventory_b = seed_bounded_context(&pool).await;
        let source_et_b = seed_order_shipped_event_type(&pool, &shipping_b).await;
        seed_command_type(&pool, &inventory_b, "ReserveStock").await;
        seed_stock_reserved_tagged_event_type(&pool, &inventory_b).await;
        let route_info_b = CrossContextRouteInfo {
            name: ROUTE_NAME,
            source_bounded_context: Box::leak(shipping_b.name.clone().into_boxed_str()),
            source_event_type: "OrderShipped",
            target_bounded_context: Box::leak(inventory_b.name.clone().into_boxed_str()),
            target_command_type: "ReserveStock",
            start_from: CrossContextRouteStartFrom::Beginning,
        };
        insert_order_shipped(&pool, &shipping_b, &source_et_b, "shared-order").await;
        insert_order_shipped(&pool, &shipping_b, &source_et_b, "shared-order").await;
        insert_order_shipped(&pool, &shipping_b, &source_et_b, "other-order").await;

        let route_dispatcher_b = PassthroughRouteDispatcher { info: route_info_b };
        let retracted_dispatcher = RetractedOnceCommandDispatcher {
            target_bc: inventory_b.name.clone(),
            retracted_once: std::sync::atomic::AtomicBool::new(false),
        };
        db::catch_up_cross_context_route(
            &pool,
            &route_info_b,
            &route_dispatcher_b,
            &retracted_dispatcher,
            &NoopProjectionDispatcher,
            &NoopSnapshotDispatcher,
            &EventBroadcaster::new(16),
            &EventCache::new(1000),
            None,
            &retry_policy,
        )
        .await
        .unwrap();

        assert!(
            retracted_dispatcher.retracted_once.load(Ordering::SeqCst),
            "expected SnapshotRetractedMeanwhile redispatch to fire under the lock"
        );
        assert_eq!(
            db::list_commands_for_bounded_context(&pool, &inventory_b.name)
                .await
                .unwrap()
                .len(),
            3
        );
        assert_eq!(
            db::list_events_for_bounded_context(&pool, &inventory_b.name)
                .await
                .unwrap()
                .len(),
            3
        );
        assert!(db::list_parked_deliveries(&pool, &inventory_b.name)
            .await
            .unwrap()
            .is_empty());
        assert_eq!(cursor_row(&pool, &shipping_b).await.0, 2);
    });
}

#[test]
fn route_batch_approval_required_route_batches_approval_routing_once_per_chunk_and_creates_proposals(
) {
    use tracing::instrument::WithSubscriber;

    runtime().block_on(async {
        let Some(pool) = test_pool().await else {
            return;
        };
        let (shipping_bc, inventory_bc, source_et, route_info) = seed_route_pair(&pool, true).await;
        db::set_command_approval_policy(
            &pool,
            &inventory_bc.name,
            "ReserveStock",
            Some(&skilj_core::approvals::CommandApprovalPolicy::new(
                None,
                Some(3600),
            )),
        )
        .await
        .unwrap();
        install_cursor_write_counter(&pool, &shipping_bc).await;
        for i in 0..200 {
            insert_order_shipped(&pool, &shipping_bc, &source_et, &format!("order-{i}")).await;
        }

        let query_log = QueryLog::default();
        let warn_log = WarnLog::default();
        let route_dispatcher = PassthroughRouteDispatcher { info: route_info };
        let command_dispatcher = FlakyCommandDispatcher::new(0);
        db::catch_up_cross_context_route(
            &pool,
            &route_info,
            &route_dispatcher,
            &command_dispatcher,
            &NoopProjectionDispatcher,
            &NoopSnapshotDispatcher,
            &EventBroadcaster::new(16),
            &EventCache::new(1000),
            None,
            &skilj_retry::RetryPolicy::default(),
        )
        .with_subscriber(trace_dispatch(&query_log, &warn_log))
        .await
        .unwrap();

        let stmts = query_log.snapshot();
        // Match `get_command_type` and `approval_routing` specifically because
        // `write_proposal` still performs its own per-row `FOR SHARE` policy and
        // `tag_mappings` lock rechecks under each proposal write transaction.
        let ct_queries = stmts
            .iter()
            .filter(|s| is_get_command_type_query(s, &inventory_bc.name))
            .count();
        assert!(
            ct_queries <= 1,
            "expected get_command_type at most once per tick, got {ct_queries}"
        );
        let routing_queries = stmts
            .iter()
            .filter(|s| is_approval_routing_query(s, &inventory_bc.name))
            .count();
        assert!(
            routing_queries <= 2,
            "expected approval_routing at most once per chunk (<=2), got {routing_queries}"
        );
        let writes = cursor_write_count(&pool, &shipping_bc).await;
        assert!(
            writes <= 2,
            "expected at most 2 cursor row writes for 200 proposals, got {writes}"
        );
        let proposals = db::list_command_proposals(
            &pool,
            &inventory_bc.name,
            None,
            None,
            None,
            Timestamp::now(),
        )
        .await
        .unwrap();
        assert_eq!(proposals.len(), 200);
        assert!(
            db::list_commands_for_bounded_context(&pool, &inventory_bc.name)
                .await
                .unwrap()
                .is_empty()
        );
        assert_eq!(cursor_row(&pool, &shipping_bc).await.0, 199);
    });
}

#[test]
fn route_batch_missing_target_command_type_warns_per_occurrence_and_advances_cursor_once() {
    use tracing::instrument::WithSubscriber;

    runtime().block_on(async {
        let Some(pool) = test_pool().await else {
            return;
        };
        let (shipping_bc, inventory_bc, source_et, route_info) =
            seed_route_pair(&pool, false).await;
        install_cursor_write_counter(&pool, &shipping_bc).await;
        insert_order_shipped(&pool, &shipping_bc, &source_et, "order-0").await;
        insert_order_shipped(&pool, &shipping_bc, &source_et, "skip-me").await;
        insert_order_shipped(&pool, &shipping_bc, &source_et, "order-2").await;
        insert_order_shipped(&pool, &shipping_bc, &source_et, "order-3").await;

        let query_log = QueryLog::default();
        let warn_log = WarnLog::default();
        let route_dispatcher = SkippingOrderRouteDispatcher {
            info: route_info,
            skip_order_id: "skip-me",
        };
        let command_dispatcher = FlakyCommandDispatcher::new(0);
        db::catch_up_cross_context_route(
            &pool,
            &route_info,
            &route_dispatcher,
            &command_dispatcher,
            &NoopProjectionDispatcher,
            &NoopSnapshotDispatcher,
            &EventBroadcaster::new(16),
            &EventCache::new(1000),
            None,
            &skilj_retry::RetryPolicy::default(),
        )
        .with_subscriber(trace_dispatch(&query_log, &warn_log))
        .await
        .unwrap();

        let stmts = query_log.snapshot();
        assert_eq!(cursor_row(&pool, &shipping_bc).await.0, 3);
        let writes = cursor_write_count(&pool, &shipping_bc).await;
        assert!(
            writes <= 1,
            "expected at most 1 cursor write when target CommandType is missing, got {writes}"
        );
        let ct_queries = stmts
            .iter()
            .filter(|s| is_any_command_types_query(s, &inventory_bc.name))
            .count();
        assert!(
            ct_queries <= 1,
            "expected get_command_type at most once when target CommandType is missing, got {ct_queries}"
        );
        let mut warned_seqs: Vec<i64> = warn_log
            .snapshot()
            .into_iter()
            .filter(|(_, msg)| msg.contains("isn't registered"))
            .filter_map(|(seq, _)| seq)
            .collect();
        warned_seqs.sort_unstable();
        assert_eq!(warned_seqs, vec![0, 2, 3]);
        assert!(db::list_parked_deliveries(&pool, &inventory_bc.name)
            .await
            .unwrap()
            .is_empty());
    });
}

struct PausingOnceCommandDispatcher {
    entered: std::sync::Arc<tokio::sync::Notify>,
    release: std::sync::Mutex<Option<std::sync::mpsc::Receiver<()>>>,
    paused_once: std::sync::atomic::AtomicBool,
}

impl CommandDispatcher for PausingOnceCommandDispatcher {
    fn dispatch(
        &self,
        _bounded_context: &str,
        _command_type: &str,
        payload: &str,
        _matching_events: &[Event],
    ) -> Option<skilj_core::error::Result<CommandDecision>> {
        if !self.paused_once.swap(true, Ordering::SeqCst) {
            self.entered.notify_one();
            if let Some(rx) = self.release.lock().unwrap().take() {
                tokio::task::block_in_place(|| {
                    rx.recv_timeout(Duration::from_secs(5))
                        .expect("test releases paused decide_with before timeout");
                });
            }
        }
        Some(Ok(CommandDecision::Accepted {
            events: vec![EventSpec {
                event_type: "StockReserved".to_string(),
                payload: serde_json::from_str(payload).unwrap(),
            }],
        }))
    }

    fn required_role(&self, _: &str, _: &str) -> Option<Option<&'static str>> {
        Some(None)
    }

    fn snapshot_name(&self, _: &str, _: &str) -> Option<Option<&'static str>> {
        Some(None)
    }

    fn dispatch_from_snapshot(
        &self,
        _bounded_context: &str,
        _command_type: &str,
        _payload: &str,
        _snapshot_state_json: &str,
        _events_since_snapshot: &[Event],
        _context: &skilj_core::plugin::DecisionContext,
    ) -> Option<skilj_core::error::Result<CommandDecision>> {
        unreachable!("this fixture never opts into snapshot()")
    }
}

struct SkippingAllRouteDispatcher {
    info: CrossContextRouteInfo,
}

impl CrossContextRouteDispatcher for SkippingAllRouteDispatcher {
    fn routes(&self) -> Vec<CrossContextRouteInfo> {
        vec![self.info]
    }

    fn route(
        &self,
        route_name: &str,
        _source_payload_json: &str,
    ) -> Option<Result<Option<String>, serde_json::Error>> {
        (route_name == self.info.name).then_some(Ok(None))
    }
}

async fn waiting_for_events_table_lock(pool: &Pool, source_bc: &BoundedContext) -> bool {
    let pattern = format!("%\"bc_{}\".events%", source_bc.name);
    let count: i64 = sqlx::query_scalar(
        "SELECT COUNT(*) \
         FROM pg_locks l \
         JOIN pg_stat_activity a ON a.pid = l.pid \
         WHERE NOT l.granted \
           AND a.query LIKE $1",
    )
    .bind(pattern)
    .fetch_one(pool)
    .await
    .unwrap();
    count > 0
}

#[test]
fn route_batch_concurrent_approval_policy_addition_diverts_in_flight_chunk_to_proposals() {
    let Some((_, url)) = runtime().block_on(test_db()) else {
        return;
    };
    let rt = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(4)
        .enable_all()
        .build()
        .expect("multi-thread runtime builds");
    rt.block_on(async {
        let route_pool = connect_limited_pool(&url, 4, Duration::from_secs(5)).await;
        let obs_pool = connect_limited_pool(&url, 4, Duration::from_secs(5)).await;
        let (shipping_bc, inventory_bc, source_et, route_info) =
            seed_route_pair(&obs_pool, true).await;
        for i in 0..3 {
            insert_order_shipped(&obs_pool, &shipping_bc, &source_et, &format!("order-{i}")).await;
        }

        let entered = std::sync::Arc::new(tokio::sync::Notify::new());
        let (release_tx, release_rx) = std::sync::mpsc::channel();
        let command_dispatcher = PausingOnceCommandDispatcher {
            entered: entered.clone(),
            release: std::sync::Mutex::new(Some(release_rx)),
            paused_once: std::sync::atomic::AtomicBool::new(false),
        };
        let route_pool_task = route_pool.clone();
        let tick = tokio::spawn(async move {
            let route_dispatcher = PassthroughRouteDispatcher { info: route_info };
            db::catch_up_cross_context_route(
                &route_pool_task,
                &route_info,
                &route_dispatcher,
                &command_dispatcher,
                &NoopProjectionDispatcher,
                &NoopSnapshotDispatcher,
                &EventBroadcaster::new(16),
                &EventCache::new(1000),
                None,
                &skilj_retry::RetryPolicy::default(),
            )
            .await
        });

        // Wait until `approval_routing` saw no policy and `prepare_route_command`
        // paused inside `decide_with`, before `begin_command_batch_leader_tx`.
        tokio::time::timeout(Duration::from_secs(5), entered.notified())
            .await
            .expect("in-flight chunk reached decide_with");

        let policy = skilj_core::approvals::CommandApprovalPolicy::new(None, Some(3600));
        db::set_command_approval_policy(
            &obs_pool,
            &inventory_bc.name,
            "ReserveStock",
            Some(&policy),
        )
        .await
        .unwrap();
        release_tx.send(()).unwrap();
        tick.await.unwrap().unwrap();

        assert!(
            db::list_commands_for_bounded_context(&obs_pool, &inventory_bc.name)
                .await
                .unwrap()
                .is_empty(),
            "in-flight ordinary chunk must not commit commands after approval policy is added"
        );
        assert!(
            db::list_events_for_bounded_context(&obs_pool, &inventory_bc.name)
                .await
                .unwrap()
                .is_empty()
        );
        let proposals = db::list_command_proposals(
            &obs_pool,
            &inventory_bc.name,
            None,
            None,
            None,
            Timestamp::now(),
        )
        .await
        .unwrap();
        assert_eq!(proposals.len(), 3);
        assert!(proposals
            .iter()
            .all(|p| p.status == skilj_core::approvals::CommandProposalStatus::Pending));
        let mut original_ids: Vec<String> = proposals.iter().map(|p| p.id.clone()).collect();
        original_ids.sort();
        assert_eq!(cursor_row(&obs_pool, &shipping_bc).await.0, 2);

        // Simulate crash before cursor update followed by admin removing the policy:
        // open proposals must be preserved without submitting direct commands.
        db::set_command_approval_policy(&obs_pool, &inventory_bc.name, "ReserveStock", None)
            .await
            .unwrap();
        sqlx::query(sqlx::AssertSqlSafe(format!(
            "UPDATE \"bc_{}\".cross_context_route_cursors \
             SET last_dispatched_sequence = -1, retry_attempt_count = 0, \
                 retry_first_failed_at = NULL, retry_next_attempt_at = NULL",
            shipping_bc.name
        )))
        .execute(&obs_pool)
        .await
        .unwrap();
        let route_dispatcher = PassthroughRouteDispatcher { info: route_info };
        let command_dispatcher = FlakyCommandDispatcher::new(0);
        db::catch_up_cross_context_route(
            &route_pool,
            &route_info,
            &route_dispatcher,
            &command_dispatcher,
            &NoopProjectionDispatcher,
            &NoopSnapshotDispatcher,
            &EventBroadcaster::new(16),
            &EventCache::new(1000),
            None,
            &skilj_retry::RetryPolicy::default(),
        )
        .await
        .unwrap();

        assert!(
            db::list_commands_for_bounded_context(&obs_pool, &inventory_bc.name)
                .await
                .unwrap()
                .is_empty(),
            "open proposals must stay preserved after policy removal"
        );
        assert!(
            db::list_events_for_bounded_context(&obs_pool, &inventory_bc.name)
                .await
                .unwrap()
                .is_empty()
        );
        let after = db::list_command_proposals(
            &obs_pool,
            &inventory_bc.name,
            None,
            None,
            None,
            Timestamp::now(),
        )
        .await
        .unwrap();
        let mut after_ids: Vec<String> = after.iter().map(|p| p.id.clone()).collect();
        after_ids.sort();
        assert_eq!(after_ids, original_ids);
        assert_eq!(cursor_row(&obs_pool, &shipping_bc).await.0, 2);
    });
}

#[test]
fn route_batch_stale_prefetch_discards_cached_page_and_never_regresses_cursor() {
    use tracing::instrument::WithSubscriber;

    let Some((_, url)) = runtime().block_on(test_db()) else {
        return;
    };
    let rt = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(4)
        .enable_all()
        .build()
        .expect("multi-thread runtime builds");
    rt.block_on(async {
        let route_pool = connect_limited_pool(&url, 4, Duration::from_secs(5)).await;
        let obs_pool = connect_limited_pool(&url, 4, Duration::from_secs(5)).await;

        // Part A: dispatch path discards stale prefetched (0, [1..=4]) when cursor moved to 2.
        let (shipping_a, inventory_a, source_et_a, route_info_a) =
            seed_route_pair(&obs_pool, true).await;
        for i in 0..=4 {
            insert_order_shipped(&obs_pool, &shipping_a, &source_et_a, &format!("order-{i}")).await;
        }
        sqlx::query(sqlx::AssertSqlSafe(format!(
            "INSERT INTO \"bc_{}\".cross_context_route_cursors \
             (route_name, last_dispatched_sequence, updated_at) VALUES ($1, 0, $2)",
            shipping_a.name
        )))
        .bind(ROUTE_NAME)
        .bind(jiff_sqlx::Timestamp::from(test_now()))
        .execute(&obs_pool)
        .await
        .unwrap();

        let mut pause_tx = obs_pool.begin().await.unwrap();
        sqlx::query(sqlx::AssertSqlSafe(format!(
            "LOCK TABLE \"bc_{}\".events IN ACCESS EXCLUSIVE MODE",
            shipping_a.name
        )))
        .execute(&mut *pause_tx)
        .await
        .unwrap();

        let query_log = QueryLog::default();
        let warn_log = WarnLog::default();
        let route_pool_a = route_pool.clone();
        let dispatch_a = trace_dispatch(&query_log, &warn_log);
        let tick_a = tokio::spawn(async move {
            let route_dispatcher = PassthroughRouteDispatcher { info: route_info_a };
            let command_dispatcher = FlakyCommandDispatcher::new(0);
            db::catch_up_cross_context_route(
                &route_pool_a,
                &route_info_a,
                &route_dispatcher,
                &command_dispatcher,
                &NoopProjectionDispatcher,
                &NoopSnapshotDispatcher,
                &EventBroadcaster::new(16),
                &EventCache::new(1000),
                None,
                &skilj_retry::RetryPolicy::default(),
            )
            .with_subscriber(dispatch_a)
            .await
        });

        let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
        while !waiting_for_events_table_lock(&obs_pool, &shipping_a).await {
            assert!(
                tokio::time::Instant::now() < deadline,
                "tick A never waited on source events table after reading pre_state=0"
            );
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        sqlx::query(sqlx::AssertSqlSafe(format!(
            "UPDATE \"bc_{}\".cross_context_route_cursors SET last_dispatched_sequence = 2",
            shipping_a.name
        )))
        .execute(&obs_pool)
        .await
        .unwrap();
        pause_tx.rollback().await.unwrap();
        tick_a.await.unwrap().unwrap();

        let commands = db::list_commands_for_bounded_context(&obs_pool, &inventory_a.name)
            .await
            .unwrap();
        let mut dispatched_orders: Vec<String> = commands
            .iter()
            .map(|c| {
                let value: serde_json::Value = serde_json::from_str(&c.payload).unwrap();
                value["order_id"].as_str().unwrap().to_string()
            })
            .collect();
        dispatched_orders.sort();
        assert_eq!(dispatched_orders, vec!["order-3", "order-4"]);
        assert!(warn_log
            .snapshot()
            .iter()
            .all(|(_, msg)| !msg.contains("idempotency key was already present")));
        assert_eq!(cursor_row(&obs_pool, &shipping_a).await.0, 4);

        // Part B: skip-only path discards stale prefetch and never regresses cursor.
        let (shipping_b, _inventory_b, source_et_b, route_info_b) =
            seed_route_pair(&obs_pool, true).await;
        install_cursor_write_counter(&obs_pool, &shipping_b).await;
        for i in 0..=4 {
            insert_order_shipped(&obs_pool, &shipping_b, &source_et_b, &format!("skip-{i}")).await;
        }
        sqlx::query(sqlx::AssertSqlSafe(format!(
            "INSERT INTO \"bc_{}\".cross_context_route_cursors \
             (route_name, last_dispatched_sequence, updated_at) VALUES ($1, 0, $2)",
            shipping_b.name
        )))
        .bind(ROUTE_NAME)
        .bind(jiff_sqlx::Timestamp::from(test_now()))
        .execute(&obs_pool)
        .await
        .unwrap();

        let mut pause_tx_b = obs_pool.begin().await.unwrap();
        sqlx::query(sqlx::AssertSqlSafe(format!(
            "LOCK TABLE \"bc_{}\".events IN ACCESS EXCLUSIVE MODE",
            shipping_b.name
        )))
        .execute(&mut *pause_tx_b)
        .await
        .unwrap();

        let route_pool_b = route_pool.clone();
        let tick_b = tokio::spawn(async move {
            let route_dispatcher = SkippingAllRouteDispatcher { info: route_info_b };
            let command_dispatcher = FlakyCommandDispatcher::new(0);
            db::catch_up_cross_context_route(
                &route_pool_b,
                &route_info_b,
                &route_dispatcher,
                &command_dispatcher,
                &NoopProjectionDispatcher,
                &NoopSnapshotDispatcher,
                &EventBroadcaster::new(16),
                &EventCache::new(1000),
                None,
                &skilj_retry::RetryPolicy::default(),
            )
            .await
        });

        let deadline_b = tokio::time::Instant::now() + Duration::from_secs(5);
        while !waiting_for_events_table_lock(&obs_pool, &shipping_b).await {
            assert!(
                tokio::time::Instant::now() < deadline_b,
                "tick B never waited on source events table after reading pre_state=0"
            );
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        sqlx::query(sqlx::AssertSqlSafe(format!(
            "UPDATE \"bc_{}\".cross_context_route_cursors SET last_dispatched_sequence = 10",
            shipping_b.name
        )))
        .execute(&obs_pool)
        .await
        .unwrap();
        reset_cursor_write_count(&obs_pool, &shipping_b).await;
        pause_tx_b.rollback().await.unwrap();
        tick_b.await.unwrap().unwrap();

        assert_eq!(cursor_write_count(&obs_pool, &shipping_b).await, 0);
        assert_eq!(cursor_row(&obs_pool, &shipping_b).await.0, 10);
    });
}

#[test]
fn route_batch_set_approval_policy_isolated_from_sequence_lock_and_other_command_types() {
    let Some((_, url)) = runtime().block_on(test_db()) else {
        return;
    };
    let rt = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(4)
        .enable_all()
        .build()
        .expect("multi-thread runtime builds");
    rt.block_on(async {
        let route_pool = connect_limited_pool(&url, 4, Duration::from_secs(5)).await;
        let obs_pool = connect_limited_pool(&url, 4, Duration::from_secs(5)).await;
        let (shipping_bc, inventory_bc, source_et, route_info) =
            seed_route_pair(&obs_pool, true).await;

        // 1. Holding `{schema}.sequence FOR UPDATE` (simulating hot non-route
        //    `begin_command_batch_leader_tx` / `CommandBatcher` load) must not
        //    block `set_command_approval_policy` for either `Some` or `None`.
        let mut seq_tx = obs_pool.begin().await.unwrap();
        let _: i64 = sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
            "SELECT next_value FROM \"bc_{}\".sequence FOR UPDATE",
            inventory_bc.name
        )))
        .fetch_one(&mut *seq_tx)
        .await
        .unwrap();

        let policy = skilj_core::approvals::CommandApprovalPolicy::new(None, Some(3600));
        tokio::time::timeout(
            Duration::from_secs(2),
            db::set_command_approval_policy(
                &obs_pool,
                &inventory_bc.name,
                "ReserveStock",
                Some(&policy),
            ),
        )
        .await
        .expect("set_command_approval_policy(Some) must not block on sequence FOR UPDATE")
        .unwrap();
        assert!(
            db::get_command_approval_policy(&obs_pool, &inventory_bc.name, "ReserveStock")
                .await
                .unwrap()
                .is_some()
        );

        tokio::time::timeout(
            Duration::from_secs(2),
            db::set_command_approval_policy(&obs_pool, &inventory_bc.name, "ReserveStock", None),
        )
        .await
        .expect("set_command_approval_policy(None) must not block on sequence FOR UPDATE")
        .unwrap();
        assert!(
            db::get_command_approval_policy(&obs_pool, &inventory_bc.name, "ReserveStock")
                .await
                .unwrap()
                .is_none()
        );
        seq_tx.rollback().await.unwrap();

        // 2. Holding an exclusive approval-policy advisory lock on another
        //    command type (`AuditStock`) must not block a route batch
        //    dispatching `ReserveStock`.
        seed_command_type(&obs_pool, &inventory_bc, "AuditStock").await;
        insert_order_shipped(&obs_pool, &shipping_bc, &source_et, "order-isolated").await;

        let mut advisory_tx = obs_pool.begin().await.unwrap();
        sqlx::query(
            "SELECT pg_advisory_xact_lock(\
                 hashtext('skilj_command_approval_policy:' || $1), \
                 hashtext('AuditStock')\
             )",
        )
        .bind(&inventory_bc.name)
        .execute(&mut *advisory_tx)
        .await
        .unwrap();

        let route_dispatcher = PassthroughRouteDispatcher { info: route_info };
        let command_dispatcher = FlakyCommandDispatcher::new(0);
        tokio::time::timeout(
            Duration::from_secs(2),
            db::catch_up_cross_context_route(
                &route_pool,
                &route_info,
                &route_dispatcher,
                &command_dispatcher,
                &NoopProjectionDispatcher,
                &NoopSnapshotDispatcher,
                &EventBroadcaster::new(16),
                &EventCache::new(1000),
                None,
                &skilj_retry::RetryPolicy::default(),
            ),
        )
        .await
        .expect("route batch for ReserveStock must not block on AuditStock advisory lock")
        .unwrap();
        advisory_tx.rollback().await.unwrap();

        let commands = db::list_commands_for_bounded_context(&obs_pool, &inventory_bc.name)
            .await
            .unwrap();
        assert_eq!(commands.len(), 1);
        assert_eq!(cursor_row(&obs_pool, &shipping_bc).await.0, 0);
    });
}

#[test]
fn route_batch_successful_ticks_return_lock_connection_to_pool_without_churn() {
    let Some((_, url)) = runtime().block_on(test_db()) else {
        return;
    };
    let rt = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(4)
        .enable_all()
        .build()
        .expect("multi-thread runtime builds");
    rt.block_on(async {
        let route_pool = connect_limited_pool(&url, 2, Duration::from_secs(5)).await;
        let obs_pool = connect_limited_pool(&url, 4, Duration::from_secs(5)).await;
        let (shipping_bc, inventory_bc, source_et, route_info) =
            seed_route_pair(&obs_pool, true).await;

        let mut c1 = route_pool.acquire().await.unwrap();
        let mut c2 = route_pool.acquire().await.unwrap();
        let pid1: i32 = sqlx::query_scalar("SELECT pg_backend_pid()")
            .fetch_one(&mut *c1)
            .await
            .unwrap();
        let pid2: i32 = sqlx::query_scalar("SELECT pg_backend_pid()")
            .fetch_one(&mut *c2)
            .await
            .unwrap();
        let initial_pids: std::collections::BTreeSet<i32> = [pid1, pid2].into_iter().collect();
        assert_eq!(initial_pids.len(), 2);
        drop(c1);
        drop(c2);

        let route_dispatcher = PassthroughRouteDispatcher { info: route_info };
        let command_dispatcher = FlakyCommandDispatcher::new(0);
        let broadcaster = EventBroadcaster::new(16);
        let event_cache = EventCache::new(1000);
        let retry_policy = skilj_retry::RetryPolicy::default();
        for i in 0..5 {
            insert_order_shipped(
                &obs_pool,
                &shipping_bc,
                &source_et,
                &format!("order-reuse-{i}"),
            )
            .await;
            db::catch_up_cross_context_route(
                &route_pool,
                &route_info,
                &route_dispatcher,
                &command_dispatcher,
                &NoopProjectionDispatcher,
                &NoopSnapshotDispatcher,
                &broadcaster,
                &event_cache,
                None,
                &retry_policy,
            )
            .await
            .unwrap();
        }

        let mut a1 = route_pool.acquire().await.unwrap();
        let mut a2 = route_pool.acquire().await.unwrap();
        let after_pid1: i32 = sqlx::query_scalar("SELECT pg_backend_pid()")
            .fetch_one(&mut *a1)
            .await
            .unwrap();
        let after_pid2: i32 = sqlx::query_scalar("SELECT pg_backend_pid()")
            .fetch_one(&mut *a2)
            .await
            .unwrap();
        let after_pids: std::collections::BTreeSet<i32> =
            [after_pid1, after_pid2].into_iter().collect();
        assert_eq!(
            route_pool.size(),
            2,
            "RouteAdvisoryLock::release must return connection to pool without detaching"
        );
        assert_eq!(
            after_pids, initial_pids,
            "repeated successful ticks must reuse pooled Postgres backend PIDs without connection churn"
        );
        drop(a1);
        drop(a2);

        assert!(
            advisory_lock_holders(&obs_pool, &route_lock_key(&shipping_bc, route_info.name))
                .await
                .is_empty()
        );
        let commands = db::list_commands_for_bounded_context(&obs_pool, &inventory_bc.name)
            .await
            .unwrap();
        assert_eq!(commands.len(), 5);
        assert_eq!(cursor_row(&obs_pool, &shipping_bc).await.0, 4);
    });
}
