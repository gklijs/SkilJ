//! issue #97 - a deadline's optional `expires_at`, and the firing
//! time `fire_due_deadlines` hands a command's `decide_with` through
//! `DecisionContext`.
//!
//! `skilj-test-fixture` proves the pure plumbing (`Decision::now` /
//! `Decision::deadline`, no database). Here the real fire path is driven
//! against Postgres and the `DecisionContext` a registered
//! `CommandDispatcher` actually receives is captured and asserted. The
//! `DATABASE_URL`-then-embedded-Postgres-then-skip harness
//! `deadline_cancel_ordering.rs` uses is reused, not re-explained.
#![expect(
    clippy::unwrap_used,
    reason = "integration test helpers; allow-unwrap-in-tests skips only #[test] fns and #[cfg(test)] modules"
)]

use std::sync::{Arc, Mutex};

use jiff::Timestamp;
use skilj_core::bootstrap::ContextCreator;
use skilj_core::db::{self, Pool};
use skilj_core::event_store::{
    BoundedContext, BoundedContextStatus, Event, EventOrigin, EventType,
};
use skilj_core::plugin::{
    CommandDispatcher, DeadlineContext, DeadlinePollStartFrom, DecisionContext, ErasedDeadlineSpec,
    ScheduleDeadlineDispatcher, ScheduleDeadlineInfo, SnapshotState,
};
use skilj_core::shared::{generate_token_id, CommandDecision, Metadata, Tag};

struct TestDb {
    pool: Pool,
}

static TEST_DB: tokio::sync::OnceCell<Option<TestDb>> = tokio::sync::OnceCell::const_new();

fn runtime() -> &'static tokio::runtime::Runtime {
    static RUNTIME: std::sync::OnceLock<tokio::runtime::Runtime> = std::sync::OnceLock::new();
    RUNTIME.get_or_init(|| tokio::runtime::Runtime::new().unwrap())
}

async fn test_pool() -> Option<Pool> {
    TEST_DB
        .get_or_init(|| async {
            let url = skilj_test_support::database_url("skilj_deadline_expiry_test").await?;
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
        })
        .await
        .as_ref()
        .map(|db| db.pool.clone())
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
        name: format!("bc_{}", generate_token_id()),
        status: BoundedContextStatus::Active,
        created_at: test_now(),
        created_by: ContextCreator::SystemCreator,
        template: None,
    };
    db::insert_bounded_context(pool, &bc).await.unwrap();
    bc
}

async fn seed_event_type(pool: &Pool, bc: &BoundedContext) -> EventType {
    let et = EventType {
        bounded_context: bc.clone(),
        name: "OrderPlaced".to_string(),
        schema: r#"{"properties":{"order_id":{"type":"string"}}}"#.to_string(),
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

async fn seed_command_type(pool: &Pool, bc: &BoundedContext, name: &str) {
    let ct = skilj_core::event_store::CommandType {
        bounded_context: bc.clone(),
        name: name.to_string(),
        schema: r#"{"properties":{}}"#.to_string(),
        schema_version: 1,
        tag_mappings: Vec::new(),
        owner_tag_key: None,
        sensitive_fields: Vec::new(),
        private_fields: Vec::new(),
        blob_fields: Vec::new(),
        rest_trigger_allowed: true,
    };
    db::upsert_command_type(pool, &ct).await.unwrap();
}

async fn append(pool: &Pool, et: &EventType) {
    let sequence = db::next_sequence(pool, &et.bounded_context.name)
        .await
        .unwrap();
    let event = Event {
        bounded_context: et.bounded_context.clone(),
        event_type: et.clone(),
        payload: r#"{"order_id":"o-1"}"#.to_string(),
        metadata: Metadata {
            r#type: et.name.clone(),
            version: 1,
            client_id: "someone".to_string(),
            created_at: test_now(),
            correlation_id: None,
            causation_id: None,
        },
        sequence,
        tags: Vec::new(),
        encryption_keys: Vec::new(),
        origin: EventOrigin::DirectlyCreated,
    };
    db::insert_event(pool, &event, None).await.unwrap();
}

fn schedule_info(bc_name: &'static str) -> ScheduleDeadlineInfo {
    ScheduleDeadlineInfo {
        name: "ScheduleReminder",
        source_bounded_context: bc_name,
        source_event_type: "OrderPlaced",
        target_bounded_context: bc_name,
        target_command_type: "SendReminder",
        start_from: DeadlinePollStartFrom::Beginning,
    }
}

/// Schedules one deadline at a fixed `fire_at`, with an optional
/// `expires_at` (issue #97).
struct SchedulesAt {
    info: ScheduleDeadlineInfo,
    fire_at: jiff::Timestamp,
    expires_at: Option<jiff::Timestamp>,
}

impl ScheduleDeadlineDispatcher for SchedulesAt {
    fn schedules(&self) -> Vec<ScheduleDeadlineInfo> {
        vec![self.info]
    }
    fn schedule(
        &self,
        _schedule_name: &str,
        _source_payload_json: &str,
    ) -> Option<Result<Option<ErasedDeadlineSpec>, serde_json::Error>> {
        Some(Ok(Some(ErasedDeadlineSpec {
            fire_at: self.fire_at,
            expires_at: self.expires_at,
            tags: vec![Tag {
                key: "order".to_string(),
                value: Some("o-1".to_string()),
            }],
            payload_json: "{}".to_string(),
            recurrence: None,
        })))
    }
}

/// One recorded decision: the `now` it was made against, and, for a
/// deadline firing, the deadline's context.
type Recording = (jiff::Timestamp, Option<DeadlineContext>);

/// Records the `DecisionContext` every decision is dispatched with, then
/// rejects (an outcome the fire path treats as a settled, non-error one, so
/// no event type is needed).
#[derive(Clone, Default)]
struct RecordingContext {
    seen: Arc<Mutex<Vec<Recording>>>,
}

impl RecordingContext {
    fn new() -> Self {
        Self::default()
    }

    fn calls(&self) -> Vec<Recording> {
        self.seen.lock().unwrap().clone()
    }

    fn record(&self, context: &DecisionContext) -> CommandDecision {
        self.seen
            .lock()
            .unwrap()
            .push((context.now, context.deadline));
        CommandDecision::Rejected {
            reason: "recorded".to_string(),
            kind: "recorded".to_string(),
        }
    }
}

impl CommandDispatcher for RecordingContext {
    fn dispatch(
        &self,
        _bounded_context: &str,
        _command_type: &str,
        _payload: &str,
        _matching_events: &[Event],
    ) -> Option<skilj_core::error::Result<CommandDecision>> {
        None
    }
    fn dispatch_with(
        &self,
        _bounded_context: &str,
        _command_type: &str,
        _payload: &str,
        _matching_events: &[Event],
        _snapshots: &[SnapshotState],
        context: &DecisionContext,
    ) -> Option<skilj_core::error::Result<CommandDecision>> {
        Some(Ok(self.record(context)))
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
        context: &DecisionContext,
    ) -> Option<skilj_core::error::Result<CommandDecision>> {
        Some(Ok(self.record(context)))
    }
}

struct NoProjections;

impl skilj_core::plugin::ProjectionDispatcher for NoProjections {
    fn keys(&self, _: &str, _: &str, _: &Event) -> Option<Vec<String>> {
        None
    }
    fn project(
        &self,
        _: &str,
        _: &str,
        _: &str,
        _: &Event,
        _: &str,
    ) -> Option<skilj_core::error::Result<String>> {
        None
    }
    fn default_state(&self, _: &str, _: &str) -> Option<String> {
        None
    }
    fn owner_tag_key(&self, _: &str, _: &str) -> Option<Option<&'static str>> {
        None
    }
    fn requires_capability(&self, _: &str, _: &str) -> Option<Option<&'static str>> {
        None
    }
}

struct NoSnapshots;

impl skilj_core::plugin::SnapshotDispatcher for NoSnapshots {
    fn snapshot_names(&self, _: &str) -> Vec<&'static str> {
        Vec::new()
    }
    fn tag_key(&self, _: &str, _: &str) -> Option<&'static str> {
        None
    }
    fn owner_tag_key(&self, _: &str, _: &str) -> Option<Option<&'static str>> {
        None
    }
    fn version(&self, _: &str, _: &str) -> Option<u64> {
        None
    }
    fn fold(
        &self,
        _: &str,
        _: &str,
        _: &str,
        _: &Event,
    ) -> Option<skilj_core::error::Result<String>> {
        None
    }
    fn default_state(&self, _: &str, _: &str) -> Option<String> {
        None
    }
}

async fn deadline_statuses(pool: &Pool, bc: &BoundedContext) -> Vec<String> {
    sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
        "SELECT status FROM \"bc_{}\".deadlines ORDER BY id",
        bc.name
    )))
    .fetch_all(pool)
    .await
    .unwrap()
}

/// Schedules a `SendReminder` deadline at `fire_at` (a moment already past)
/// with `expires_at`, then fires it at `tick`. Returns what the dispatcher
/// recorded and the row's status afterwards.
async fn fire_one(
    pool: &Pool,
    fire_at: jiff::Timestamp,
    expires_at: Option<jiff::Timestamp>,
    tick: jiff::Timestamp,
) -> (Vec<Recording>, String) {
    let bc = seed_bounded_context(pool).await;
    let placed = seed_event_type(pool, &bc).await;
    append(pool, &placed).await;
    seed_command_type(pool, &bc, "SendReminder").await;
    let name: &'static str = Box::leak(bc.name.clone().into_boxed_str());
    let schedules = SchedulesAt {
        info: schedule_info(name),
        fire_at,
        expires_at,
    };
    let cache = skilj_core::event_cache::EventCache::new(0);
    db::catch_up_schedule_deadline(pool, &schedules.info, &schedules, &cache)
        .await
        .unwrap();

    let dispatcher = RecordingContext::new();
    db::fire_due_deadlines(
        pool,
        &dispatcher,
        &NoProjections,
        &NoSnapshots,
        &skilj_core::event_store::EventBroadcaster::new(16),
        &cache,
        &bc.name,
        tick,
        None,
        &skilj_retry::RetryPolicy::default(),
        &[],
    )
    .await
    .unwrap();
    let status = deadline_statuses(pool, &bc).await.remove(0);
    (dispatcher.calls(), status)
}

/// The optional expiry lands on the row (issue #97).
#[test]
fn a_deadline_row_stores_its_expiry() {
    runtime().block_on(async {
        let Some(pool) = test_pool().await else {
            return;
        };
        let bc = seed_bounded_context(&pool).await;
        let placed = seed_event_type(&pool, &bc).await;
        append(&pool, &placed).await;
        let name: &'static str = Box::leak(bc.name.clone().into_boxed_str());
        let fire_at = test_now() + jiff::SignedDuration::from_hours(1);
        let expires_at = fire_at + jiff::SignedDuration::from_mins(5);
        let schedules = SchedulesAt {
            info: schedule_info(name),
            fire_at,
            expires_at: Some(expires_at),
        };
        let cache = skilj_core::event_cache::EventCache::new(0);
        db::catch_up_schedule_deadline(&pool, &schedules.info, &schedules, &cache)
            .await
            .unwrap();
        let stored: Option<jiff::Timestamp> =
            sqlx::query_scalar::<_, Option<jiff_sqlx::Timestamp>>(sqlx::AssertSqlSafe(format!(
                "SELECT expires_at FROM \"bc_{}\".deadlines LIMIT 1",
                bc.name
            )))
            .fetch_optional(&pool)
            .await
            .unwrap()
            .flatten()
            .map(jiff_sqlx::Timestamp::to_jiff);
        assert_eq!(stored, Some(expires_at));
    });
}

/// Fired one second past its expiry: `decide_with` is handed the deadline
/// it descends from, marked `expired`, plus the tick's own `now`
/// (issue #97).
#[test]
fn a_late_fire_hands_decide_an_expired_deadline() {
    runtime().block_on(async {
        let Some(pool) = test_pool().await else {
            return;
        };
        let base = test_now();
        let fire_at = base - jiff::SignedDuration::from_secs(2);
        let expires_at = base - jiff::SignedDuration::from_secs(1);
        let (calls, status) = fire_one(&pool, fire_at, Some(expires_at), base).await;
        assert_eq!(status, "fired", "a rejection is still a settled fire");
        assert!(!calls.is_empty(), "the fire must reach the dispatcher");
        for (now, deadline) in calls {
            assert_eq!(now, base, "decide() sees the tick's own now");
            let deadline = deadline.expect("a deadline-fired command sees its deadline");
            assert_eq!(deadline.scheduled_at, fire_at);
            assert_eq!(deadline.deadline_at, Some(expires_at));
            assert!(deadline.expired, "fired one second past its expiry");
        }
    });
}

/// Fired before its expiry: the deadline context is present but not expired.
#[test]
fn an_on_time_fire_is_not_expired() {
    runtime().block_on(async {
        let Some(pool) = test_pool().await else {
            return;
        };
        let base = test_now();
        let fire_at = base - jiff::SignedDuration::from_secs(1);
        let expires_at = base + jiff::SignedDuration::from_secs(60);
        let (calls, status) = fire_one(&pool, fire_at, Some(expires_at), base).await;
        assert_eq!(status, "fired");
        assert!(!calls.is_empty());
        for (_, deadline) in calls {
            let deadline = deadline.expect("a deadline-fired command sees its deadline");
            assert_eq!(deadline.deadline_at, Some(expires_at));
            assert!(!deadline.expired);
        }
    });
}

/// A deadline with no `expires_at` is never expired - the feature's
/// backward-compatible default.
#[test]
fn a_deadline_without_an_expiry_is_never_expired() {
    runtime().block_on(async {
        let Some(pool) = test_pool().await else {
            return;
        };
        let base = test_now();
        let fire_at = base - jiff::SignedDuration::from_secs(1);
        let (calls, _) = fire_one(&pool, fire_at, None, base).await;
        assert!(!calls.is_empty());
        for (_, deadline) in calls {
            let deadline = deadline.expect("a deadline-fired command sees its deadline");
            assert_eq!(deadline.deadline_at, None);
            assert!(!deadline.expired);
        }
    });
}

/// An ordinary submission (no deadline) still gets its own `now`, and no
/// deadline context at all.
#[test]
fn an_ordinary_submission_has_a_now_and_no_deadline() {
    runtime().block_on(async {
        let Some(pool) = test_pool().await else {
            return;
        };
        let bc = seed_bounded_context(&pool).await;
        seed_command_type(&pool, &bc, "SendReminder").await;
        let ct = db::get_command_type(&pool, &bc.name, "SendReminder")
            .await
            .unwrap()
            .unwrap();
        let dispatcher = RecordingContext::new();
        let cache = skilj_core::event_cache::EventCache::new(0);
        let now = test_now();
        db::resolve_command_submission(
            &pool,
            &dispatcher,
            &NoSnapshots,
            &cache,
            &ct,
            "{}",
            &DecisionContext::at(now),
        )
        .await
        .unwrap();
        assert_eq!(dispatcher.calls(), vec![(now, None)]);
    });
}

/// Schedules one deadline whose target payload carries a sensitive field
/// of customer `c-1` (audit 2026-11-30).
struct SchedulesSensitive {
    info: ScheduleDeadlineInfo,
    fire_at: jiff::Timestamp,
}

impl ScheduleDeadlineDispatcher for SchedulesSensitive {
    fn schedules(&self) -> Vec<ScheduleDeadlineInfo> {
        vec![self.info]
    }
    fn schedule(
        &self,
        _schedule_name: &str,
        _source_payload_json: &str,
    ) -> Option<Result<Option<ErasedDeadlineSpec>, serde_json::Error>> {
        Some(Ok(Some(ErasedDeadlineSpec {
            fire_at: self.fire_at,
            expires_at: None,
            tags: Vec::new(),
            payload_json: r#"{"customer_id":"c-1","email":"c1@example.com"}"#.to_string(),
            recurrence: None,
        })))
    }
}

/// Schedules one deadline whose target payload carries only a subject-encrypted
/// blob field for customer `c-1` (CODE-3).
struct SchedulesBlobSubject {
    info: ScheduleDeadlineInfo,
    fire_at: jiff::Timestamp,
}

impl ScheduleDeadlineDispatcher for SchedulesBlobSubject {
    fn schedules(&self) -> Vec<ScheduleDeadlineInfo> {
        vec![self.info]
    }
    fn schedule(
        &self,
        _schedule_name: &str,
        _source_payload_json: &str,
    ) -> Option<Result<Option<ErasedDeadlineSpec>, serde_json::Error>> {
        Some(Ok(Some(ErasedDeadlineSpec {
            fire_at: self.fire_at,
            expires_at: None,
            tags: Vec::new(),
            payload_json: r#"{"customer_id":"c-1","doc":{"$blob":"b1","sha256":"aa","size":1,"media_type":"text/plain"}}"#.to_string(),
            recurrence: None,
        })))
    }
}

/// Shared implementation for [`fire_sensitive`] and [`fire_blob_subject`].
async fn fire_protected(
    pool: &Pool,
    forget_after_storing: bool,
    schema: &str,
    sensitive_fields: Vec<skilj_core::shared::SensitiveField>,
    blob_fields: Vec<skilj_core::blob::BlobField>,
    schedule: impl FnOnce(ScheduleDeadlineInfo, jiff::Timestamp) -> Box<dyn ScheduleDeadlineDispatcher>,
) -> (usize, String, String) {
    let bc = seed_bounded_context(pool).await;
    let placed = seed_event_type(pool, &bc).await;
    append(pool, &placed).await;
    db::upsert_command_type(
        pool,
        &skilj_core::event_store::CommandType {
            bounded_context: bc.clone(),
            name: "SendReminder".to_string(),
            schema: schema.to_string(),
            schema_version: 1,
            tag_mappings: Vec::new(),
            owner_tag_key: None,
            sensitive_fields,
            private_fields: Vec::new(),
            blob_fields,
            rest_trigger_allowed: true,
        },
    )
    .await
    .unwrap();
    let name: &'static str = Box::leak(bc.name.clone().into_boxed_str());
    let fire_at = test_now() - jiff::SignedDuration::from_mins(1);
    let info = schedule_info(name);
    let schedules = schedule(info, fire_at);
    let cache = skilj_core::event_cache::EventCache::new(0);
    db::catch_up_schedule_deadline(pool, &info, schedules.as_ref(), &cache)
        .await
        .unwrap();
    if forget_after_storing {
        // What `forgetSubject` leaves behind once it destroyed the key: the
        // tombstone row, destroyed after the deadline was stored.
        sqlx::query(sqlx::AssertSqlSafe(format!(
            "INSERT INTO \"bc_{}\".encryption_keys \
             (subject_key, subject_value, status, created_at, destroyed_at) \
             VALUES ('customer', 'c-1', 'destroyed', now(), now() + interval '1 second')",
            bc.name
        )))
        .execute(pool)
        .await
        .unwrap();
    }

    let dispatcher = RecordingContext::new();
    db::fire_due_deadlines(
        pool,
        &dispatcher,
        &NoProjections,
        &NoSnapshots,
        &skilj_core::event_store::EventBroadcaster::new(16),
        &cache,
        &bc.name,
        test_now(),
        None,
        &skilj_retry::RetryPolicy::default(),
        &[],
    )
    .await
    .unwrap();
    let (status, payload): (String, String) = sqlx::query_as(sqlx::AssertSqlSafe(format!(
        "SELECT status, payload FROM \"bc_{}\".deadlines LIMIT 1",
        bc.name
    )))
    .fetch_one(pool)
    .await
    .unwrap();
    (dispatcher.calls().len(), status, payload)
}

/// Stores a sensitive `SendReminder` deadline, optionally destroys customer
/// `c-1`'s key after it was stored, and fires it. Returns how many times
/// `decide` ran, the row's status and its payload afterwards.
async fn fire_sensitive(pool: &Pool, forget_after_storing: bool) -> (usize, String, String) {
    fire_protected(
        pool,
        forget_after_storing,
        r#"{"properties":{"customer_id":{"type":"string"},"email":{"type":"string"}}}"#,
        vec![skilj_core::shared::SensitiveField::new(
            "email",
            "customer",
            "customer_id",
        )],
        Vec::new(),
        |info, fire_at| Box::new(SchedulesSensitive { info, fire_at }),
    )
    .await
}

/// Stores a subject-encrypted-blob-only `SendReminder` deadline, optionally
/// destroys customer `c-1`'s key after it was stored, and fires it.
async fn fire_blob_subject(pool: &Pool, forget_after_storing: bool) -> (usize, String, String) {
    fire_protected(
        pool,
        forget_after_storing,
        r#"{"properties":{"customer_id":{"type":"string"},"doc":{"type":"object"}}}"#,
        Vec::new(),
        vec![skilj_core::blob::BlobField::with_subject(
            "doc",
            "customer",
            "customer_id",
        )],
        |info, fire_at| Box::new(SchedulesBlobSubject { info, fire_at }),
    )
    .await
}

/// Audit 2026-11-30: a deadline stored before its subject was forgotten is
/// resolved `forgotten` with its payload cleared when it comes up to fire,
/// instead of submitting the forgotten values under a fresh key.
#[test]
fn a_deadline_whose_subject_was_forgotten_since_it_was_stored_is_not_fired() {
    runtime().block_on(async {
        let Some(pool) = test_pool().await else {
            return;
        };
        let (decisions, status, payload) = fire_sensitive(&pool, true).await;
        assert_eq!(decisions, 0);
        assert_eq!(status, "forgotten");
        assert_eq!(payload, "{}");
    });
}

/// The same deadline with its subject untouched is decided as usual.
#[test]
fn a_deadline_whose_subject_was_not_forgotten_still_fires() {
    runtime().block_on(async {
        let Some(pool) = test_pool().await else {
            return;
        };
        let (decisions, status, _) = fire_sensitive(&pool, false).await;
        assert_eq!(decisions, 1);
        assert_eq!(status, "fired");
    });
}

/// CODE-3: a deadline targeting a `CommandType` declaring only
/// `BlobField::with_subject(...)` is resolved `forgotten` with its payload
/// cleared when its subject was forgotten since it was stored.
#[test]
fn a_blob_subject_deadline_whose_subject_was_forgotten_since_it_was_stored_is_not_fired() {
    runtime().block_on(async {
        let Some(pool) = test_pool().await else {
            return;
        };
        let (decisions, status, payload) = fire_blob_subject(&pool, true).await;
        assert_eq!(decisions, 0);
        assert_eq!(status, "forgotten");
        assert_eq!(payload, "{}");
    });
}

/// CODE-3: the same blob-subject deadline with its subject untouched still fires.
#[test]
fn a_blob_subject_deadline_whose_subject_was_not_forgotten_still_fires() {
    runtime().block_on(async {
        let Some(pool) = test_pool().await else {
            return;
        };
        let (decisions, status, _) = fire_blob_subject(&pool, false).await;
        assert_eq!(decisions, 1);
        assert_eq!(status, "fired");
    });
}

struct FailingDispatcher;

impl CommandDispatcher for FailingDispatcher {
    fn dispatch(
        &self,
        _bounded_context: &str,
        _command_type: &str,
        _payload: &str,
        _matching_events: &[Event],
    ) -> Option<skilj_core::error::Result<CommandDecision>> {
        None
    }
    fn dispatch_with(
        &self,
        _bounded_context: &str,
        _command_type: &str,
        _payload: &str,
        _matching_events: &[Event],
        _snapshots: &[SnapshotState],
        _context: &DecisionContext,
    ) -> Option<skilj_core::error::Result<CommandDecision>> {
        Some(Err(skilj_core::error::Error::BlobStore(
            "simulated deadline failure".to_string(),
        )))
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
        _context: &DecisionContext,
    ) -> Option<skilj_core::error::Result<CommandDecision>> {
        Some(Err(skilj_core::error::Error::BlobStore(
            "simulated deadline failure".to_string(),
        )))
    }
}

async fn seed_due_deadline_at_max_attempts(
    pool: &Pool,
) -> (BoundedContext, skilj_core::event_cache::EventCache) {
    let bc = seed_bounded_context(pool).await;
    let placed = seed_event_type(pool, &bc).await;
    append(pool, &placed).await;
    seed_command_type(pool, &bc, "SendReminder").await;
    let name: &'static str = Box::leak(bc.name.clone().into_boxed_str());
    let schedules = SchedulesAt {
        info: schedule_info(name),
        fire_at: test_now() - jiff::SignedDuration::from_mins(1),
        expires_at: None,
    };
    let cache = skilj_core::event_cache::EventCache::new(0);
    db::catch_up_schedule_deadline(pool, &schedules.info, &schedules, &cache)
        .await
        .expect("scheduling deadline must succeed");
    sqlx::query(sqlx::AssertSqlSafe(format!(
        "UPDATE \"bc_{}\".deadlines SET attempt_count = $1, payload = $2",
        bc.name
    )))
    .bind(i32::MAX)
    .bind(r#"{"order_id":"o-1"}"#)
    .execute(pool)
    .await
    .expect("seeding attempt_count = i32::MAX must succeed");
    (bc, cache)
}

/// Failing a due deadline whose persisted `attempt_count` is already `i32::MAX`
/// must saturate at `i32::MAX` instead of overflowing: a bounded policy parks
/// the row (clearing its payload) and records a matching parked delivery, while
/// an unbounded policy leaves it pending with no parked delivery.
#[test]
fn deadline_at_i32_max_attempts_parks_under_bounded_policy_and_retries_under_unbounded_policy() {
    runtime().block_on(async {
        let Some(pool) = test_pool().await else {
            return;
        };
        let now = test_now();
        let broadcaster = skilj_core::event_store::EventBroadcaster::new(16);

        let (bounded_bc, bounded_cache) = seed_due_deadline_at_max_attempts(&pool).await;
        db::fire_due_deadlines(
            &pool,
            &FailingDispatcher,
            &NoProjections,
            &NoSnapshots,
            &broadcaster,
            &bounded_cache,
            &bounded_bc.name,
            now,
            None,
            &skilj_retry::RetryPolicy::default(),
            &[],
        )
        .await
        .expect("firing bounded deadline at i32::MAX attempts must not fail");
        let (bounded_status, bounded_attempts, bounded_payload): (String, i32, String) =
            sqlx::query_as(sqlx::AssertSqlSafe(format!(
                "SELECT status, attempt_count, payload FROM \"bc_{}\".deadlines LIMIT 1",
                bounded_bc.name
            )))
            .fetch_one(&pool)
            .await
            .expect("bounded deadline row must exist");
        assert_eq!(bounded_status, "parked");
        assert_eq!(bounded_attempts, i32::MAX);
        assert_eq!(bounded_payload, "{}");
        let bounded_parked = db::list_parked_deliveries(&pool, &bounded_bc.name)
            .await
            .expect("listing bounded parked deliveries must succeed");
        assert_eq!(bounded_parked.len(), 1);
        assert_eq!(bounded_parked[0].kind, db::ParkedDeliveryKind::Deadline);
        assert_eq!(bounded_parked[0].attempt_count, i32::MAX);
        assert_eq!(
            bounded_parked[0].request_json,
            serde_json::json!({"order_id": "o-1"})
        );

        let (unbounded_bc, unbounded_cache) = seed_due_deadline_at_max_attempts(&pool).await;
        let unbounded_policy = skilj_retry::RetryPolicy::unbounded(
            std::time::Duration::from_secs(1),
            2.0,
            std::time::Duration::from_secs(300),
        );
        db::fire_due_deadlines(
            &pool,
            &FailingDispatcher,
            &NoProjections,
            &NoSnapshots,
            &broadcaster,
            &unbounded_cache,
            &unbounded_bc.name,
            now,
            None,
            &unbounded_policy,
            &[],
        )
        .await
        .expect("firing unbounded deadline at i32::MAX attempts must not fail");
        let (unbounded_status, unbounded_attempts, unbounded_payload): (String, i32, String) =
            sqlx::query_as(sqlx::AssertSqlSafe(format!(
                "SELECT status, attempt_count, payload FROM \"bc_{}\".deadlines LIMIT 1",
                unbounded_bc.name
            )))
            .fetch_one(&pool)
            .await
            .expect("unbounded deadline row must exist");
        assert_eq!(unbounded_status, "pending");
        assert_eq!(unbounded_attempts, i32::MAX);
        assert_eq!(unbounded_payload, r#"{"order_id":"o-1"}"#);
        let unbounded_parked = db::list_parked_deliveries(&pool, &unbounded_bc.name)
            .await
            .expect("listing unbounded parked deliveries must succeed");
        assert!(unbounded_parked.is_empty());
    });
}
