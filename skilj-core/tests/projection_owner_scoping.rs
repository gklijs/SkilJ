//! End-to-end regression test for the cross-tenant projection read fix
//! (docs/architecture.md's own write-up of this pass): before
//! `RoleAccessMapping.scope`/`Projection::OWNER_TAG_KEY` existed,
//! `ProjectionQuery`'s only access check was "does the caller hold any
//! active `RoleAccessMapping` on this bounded context" -
//! `require_read_mapping` (`skilj-graphql`) - with no check that the
//! queried instance actually belonged to that caller. In a bounded
//! context shared by several tenants (skilj-helpdesk's own motivating
//! case: every company's tickets live in one `helpdesk` bounded context,
//! `company_id` a payload field rather than a tenancy boundary), any
//! caller with read access could query any instance by key.
//!
//! Two layers, exercised together against real Postgres: the DB layer
//! (`db::insert_event_and_update_sync_projections`/
//! `db::get_projection_state_and_owner`, via `apply_projection_fold_update`)
//! that derives and persists each instance's own `owner` from its
//! folding events' tags, and the pure enforcement
//! (`projections::query_projection`) that rejects a `scope`-restricted
//! grant querying an instance whose derived owner doesn't match. Same
//! "hand-rolled `ProjectionDispatcher` test double, no `skilj-graphql`/
//! `skilj-rest` involved" shape `sync_projections.rs` already uses - see
//! its own doc comment for the shared provisioning harness this file
//! duplicates rather than extracts (the same call every prior pass in
//! this project already made).
#![expect(
    clippy::unwrap_used,
    reason = "integration test helpers; allow-unwrap-in-tests skips only #[test] fns and #[cfg(test)] modules"
)]

use jiff::Timestamp;
use skilj_core::access_control::{self, AccessLevel, Role, RoleAccessMapping, RoleStatus};
use skilj_core::bootstrap::ContextCreator;
use skilj_core::db::{self, Pool};
use skilj_core::error::SkiljRejection;
use skilj_core::event_store::{
    BoundedContext, BoundedContextStatus, Event, EventOrigin, EventType,
};
use skilj_core::plugin::ProjectionDispatcher;
use skilj_core::projections::{self, Projection, ProjectionAccessScope};
use skilj_core::shared::{generate_token_id, Metadata, Tag, TagMapping};

/// Two owner-scoped projections, both keyed by the payload's own
/// `ticket_id` and folding `"TicketOpened"` (tagged `company`, the
/// declared owner dimension) and `"TicketCommented"` (untagged, proving
/// an owner already established survives a fold from an event that
/// carries none): `"TicketSummary"` declares no required team - the
/// pre-issue-#17 baseline every test above this line exercises unchanged
/// - and `"StaffTicketSummary"` additionally declares `REQUIRES_CAPABILITY =
/// Some("staff")`, for the composability tests below.
struct TestDispatcher;

impl ProjectionDispatcher for TestDispatcher {
    fn keys(
        &self,
        _bounded_context: &str,
        projection_name: &str,
        event: &Event,
    ) -> Option<Vec<String>> {
        match projection_name {
            "TicketSummary" | "StaffTicketSummary" => {
                let payload: serde_json::Value =
                    serde_json::from_str(&event.payload).expect("test payload is always JSON");
                Some(vec![payload["ticket_id"]
                    .as_str()
                    .unwrap_or_default()
                    .to_string()])
            }
            _ => None,
        }
    }

    fn project(
        &self,
        _bounded_context: &str,
        projection_name: &str,
        state_json: &str,
        _event: &Event,
        _key: &str,
    ) -> Option<skilj_core::error::Result<String>> {
        match projection_name {
            "TicketSummary" | "StaffTicketSummary" => {
                let current: i64 = state_json.parse().unwrap_or(0);
                Some(Ok((current + 1).to_string()))
            }
            _ => None,
        }
    }

    fn default_state(&self, _bounded_context: &str, projection_name: &str) -> Option<String> {
        match projection_name {
            "TicketSummary" | "StaffTicketSummary" => Some("0".to_string()),
            _ => None,
        }
    }

    fn owner_tag_key(
        &self,
        _bounded_context: &str,
        projection_name: &str,
    ) -> Option<Option<&'static str>> {
        match projection_name {
            "TicketSummary" | "StaffTicketSummary" => Some(Some("company")),
            _ => None,
        }
    }

    fn requires_capability(
        &self,
        _bounded_context: &str,
        projection_name: &str,
    ) -> Option<Option<&'static str>> {
        match projection_name {
            "TicketSummary" => Some(None),
            "StaffTicketSummary" => Some(Some("staff")),
            _ => None,
        }
    }
}

// --- provisioning: DATABASE_URL, else embedded Postgres, else skip ---
// Identical harness to `sync_projections.rs` - see its own doc comment.

struct TestDb {
    pool: Pool,
}

static TEST_DB: tokio::sync::OnceCell<Option<TestDb>> = tokio::sync::OnceCell::const_new();

fn runtime() -> &'static tokio::runtime::Runtime {
    static RUNTIME: std::sync::OnceLock<tokio::runtime::Runtime> = std::sync::OnceLock::new();
    RUNTIME.get_or_init(|| {
        tokio::runtime::Runtime::new()
            .expect("failed to build a tokio runtime for projection_owner_scoping tests")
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
    let url = skilj_test_support::database_url("skilj_projection_owner_scoping_test").await?;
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

/// `"TicketOpened"`, tagged `company` from its own `company_id` field -
/// the source of every `"TicketSummary"` instance's own derived owner.
async fn seed_ticket_opened(pool: &Pool, bc: &BoundedContext) -> EventType {
    let et = EventType {
        bounded_context: bc.clone(),
        name: "TicketOpened".to_string(),
        schema: r#"{"properties":{"ticket_id":{"type":"string"},"company_id":{"type":"string"}}}"#
            .to_string(),
        schema_version: 1,
        tag_mappings: vec![TagMapping {
            key: "company".to_string(),
            field: "company_id".to_string(),
            blind: false,
        }],
        owner_tag_key: Some("company".to_string()),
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

/// `"TicketCommented"` - deliberately untagged, so folding one proves an
/// already-established `owner` survives an event that carries none.
async fn seed_ticket_commented(pool: &Pool, bc: &BoundedContext) -> EventType {
    let et = EventType {
        bounded_context: bc.clone(),
        name: "TicketCommented".to_string(),
        schema: r#"{"properties":{"ticket_id":{"type":"string"}}}"#.to_string(),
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

/// Parametrized by `name` so the same helper seeds either
/// `"TicketSummary"` (no required team) or `"StaffTicketSummary"`
/// (`REQUIRES_CAPABILITY = Some("staff")`, resolved via `TestDispatcher::requires_capability`).
/// There's no field on `Projection` itself to set, exactly as
/// `owner_tag_key` already isn't.
async fn seed_projection(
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

async fn insert_ticket_opened(
    pool: &Pool,
    bc: &BoundedContext,
    et: &EventType,
    ticket_id: &str,
    company_id: &str,
) {
    let seq = db::next_sequence(pool, &bc.name).await.unwrap();
    let e = Event {
        bounded_context: bc.clone(),
        event_type: et.clone(),
        payload: serde_json::json!({ "ticket_id": ticket_id, "company_id": company_id })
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
        tags: vec![Tag {
            key: "company".to_string(),
            value: Some(company_id.to_string()),
        }],
        encryption_keys: Vec::new(),
        origin: EventOrigin::DirectlyCreated,
    };
    db::insert_event_and_update_sync_projections(
        pool,
        &e,
        None,
        &TestDispatcher,
        &[],
        &skilj_core::event_store::EventBroadcaster::new(16),
        &skilj_core::event_cache::EventCache::new(1000),
    )
    .await
    .unwrap();
}

async fn insert_ticket_commented(
    pool: &Pool,
    bc: &BoundedContext,
    et: &EventType,
    ticket_id: &str,
) {
    let seq = db::next_sequence(pool, &bc.name).await.unwrap();
    let e = Event {
        bounded_context: bc.clone(),
        event_type: et.clone(),
        payload: serde_json::json!({ "ticket_id": ticket_id }).to_string(),
        metadata: Metadata {
            r#type: et.name.clone(),
            version: et.schema_version,
            client_id: "test".to_string(),
            created_at: test_now(),
            correlation_id: None,
            causation_id: None,
        },
        sequence: seq,
        tags: Vec::new(), // untagged - TagMapping-derived, and this type declares none
        encryption_keys: Vec::new(),
        origin: EventOrigin::DirectlyCreated,
    };
    db::insert_event_and_update_sync_projections(
        pool,
        &e,
        None,
        &TestDispatcher,
        &[],
        &skilj_core::event_store::EventBroadcaster::new(16),
        &skilj_core::event_cache::EventCache::new(1000),
    )
    .await
    .unwrap();
}

fn scoped_mapping(bc: &BoundedContext, scope: Option<&str>) -> RoleAccessMapping {
    mapping_with(bc, &[], scope)
}

/// `scoped_mapping`'s own general form - a `Role.name` lever, for the
/// team-gate tests below (`scoped_mapping` keeps its own signature, still
/// always naming its Role `"Reader"`, since no test before this pass
/// cared what it was called).
fn mapping_with(
    bc: &BoundedContext,
    capabilities: &[&str],
    scope: Option<&str>,
) -> RoleAccessMapping {
    RoleAccessMapping {
        role: Role {
            identity_subject_key: None,
            id: unique_name("role"),
            external_subject: unique_name("subject"),
            name: "Reader".to_string(),
            superadmin: false,
            status: RoleStatus::Active,
            created_at: test_now(),
            revoked_at: None,
        },
        bounded_context: bc.clone(),
        level: AccessLevel::Read,
        can_read_sensitive: false,
        scope: scope.map(str::to_string),
        capabilities: capabilities.iter().map(|c| c.to_string()).collect(),
        delegable: Default::default(),
        status: RoleStatus::Active,
        created_at: test_now(),
        revoked_at: None,
    }
}

/// DB layer: a `TicketOpened` event tagged `company` gives its own
/// instance a real, persisted `owner` - `apply_projection_fold_update`/
/// `get_projection_state_and_owner`, exercised through the real fold
/// path (`db::insert_event_and_update_sync_projections`), not called
/// directly.
#[test]
fn folding_a_tagged_event_derives_and_persists_the_instance_owner() {
    runtime().block_on(async {
        let Some(pool) = test_pool().await else {
            return;
        };
        let bc = seed_bounded_context(&pool).await;
        let opened = seed_ticket_opened(&pool, &bc).await;
        seed_projection(&pool, &bc, "TicketSummary", vec![opened.clone()]).await;

        insert_ticket_opened(&pool, &bc, &opened, "t1", "company-a").await;
        insert_ticket_opened(&pool, &bc, &opened, "t2", "company-b").await;

        let (state, owner) =
            db::get_projection_state_and_owner(&pool, &bc.name, "TicketSummary", "t1")
                .await
                .unwrap()
                .unwrap();
        assert_eq!(state, "1");
        assert_eq!(owner.as_deref(), Some("company-a"));

        let (_, owner) = db::get_projection_state_and_owner(&pool, &bc.name, "TicketSummary", "t2")
            .await
            .unwrap()
            .unwrap();
        assert_eq!(owner.as_deref(), Some("company-b"));

        // A key nothing has touched: no row at all, not a proven owner.
        assert!(
            db::get_projection_state_and_owner(&pool, &bc.name, "TicketSummary", "t3")
                .await
                .unwrap()
                .is_none()
        );
    });
}

/// A later fold from an untagged event type leaves an already-established
/// owner untouched - `apply_projection_fold_update`'s own "an event
/// lacking the tag never clears an owner" contract.
#[test]
fn folding_an_untagged_event_leaves_an_established_owner_untouched() {
    runtime().block_on(async {
        let Some(pool) = test_pool().await else {
            return;
        };
        let bc = seed_bounded_context(&pool).await;
        let opened = seed_ticket_opened(&pool, &bc).await;
        let commented = seed_ticket_commented(&pool, &bc).await;
        seed_projection(
            &pool,
            &bc,
            "TicketSummary",
            vec![opened.clone(), commented.clone()],
        )
        .await;

        insert_ticket_opened(&pool, &bc, &opened, "t1", "company-a").await;
        insert_ticket_commented(&pool, &bc, &commented, "t1").await;

        let (state, owner) =
            db::get_projection_state_and_owner(&pool, &bc.name, "TicketSummary", "t1")
                .await
                .unwrap()
                .unwrap();
        assert_eq!(state, "2"); // both events folded
        assert_eq!(owner.as_deref(), Some("company-a")); // owner survived
    });
}

/// The vulnerability this whole pass fixes, end to end: real derived
/// owners from real Postgres rows, fed into `query_projection`'s real
/// enforcement. Before `scope`/`OWNER_TAG_KEY` existed, any active
/// `RoleAccessMapping` on this bounded context - `company-a`'s own
/// included - could read `company-b`'s ticket by key, and an unscoped
/// staff grant still can, deliberately.
#[test]
fn a_scoped_grant_can_only_read_its_own_companys_ticket() {
    runtime().block_on(async {
        let Some(pool) = test_pool().await else {
            return;
        };
        let bc = seed_bounded_context(&pool).await;
        let opened = seed_ticket_opened(&pool, &bc).await;
        let projection = seed_projection(&pool, &bc, "TicketSummary", vec![opened.clone()]).await;

        insert_ticket_opened(&pool, &bc, &opened, "t1", "company-a").await;
        insert_ticket_opened(&pool, &bc, &opened, "t2", "company-b").await;

        let (_, owner_t1) =
            db::get_projection_state_and_owner(&pool, &bc.name, "TicketSummary", "t1")
                .await
                .unwrap()
                .unwrap();
        let (_, owner_t2) =
            db::get_projection_state_and_owner(&pool, &bc.name, "TicketSummary", "t2")
                .await
                .unwrap()
                .unwrap();

        let company_a = scoped_mapping(&bc, Some("company-a"));

        // Its own ticket: allowed.
        projections::query_projection(
            &company_a,
            &projection,
            "t1",
            None,
            false,
            ProjectionAccessScope {
                declares_owner: true,
                instance_owner: owner_t1.as_deref(),
                requires_capability: None,
            },
            "ok".into(),
        )
        .unwrap();

        // Company B's ticket: rejected - the concrete cross-tenant read
        // this pass closes.
        let err = projections::query_projection(
            &company_a,
            &projection,
            "t2",
            None,
            false,
            ProjectionAccessScope {
                declares_owner: true,
                instance_owner: owner_t2.as_deref(),
                requires_capability: None,
            },
            "leaked".into(),
        )
        .unwrap_err();
        assert_eq!(err.code(), access_control::Error::GrantScopeMismatch.code());

        // A never-touched key: fail-closed, same rejection as a proven
        // mismatch - real DB-confirmed `None`, not a hand-constructed one.
        let (_, owner_t3): (String, Option<String>) =
            db::get_projection_state_and_owner(&pool, &bc.name, "TicketSummary", "t3")
                .await
                .unwrap()
                .unwrap_or_default();
        let err = projections::query_projection(
            &company_a,
            &projection,
            "t3",
            None,
            false,
            ProjectionAccessScope {
                declares_owner: true,
                instance_owner: owner_t3.as_deref(),
                requires_capability: None,
            },
            "leaked".into(),
        )
        .unwrap_err();
        assert_eq!(err.code(), access_control::Error::GrantScopeMismatch.code());

        // An unscoped (staff) grant is unrestricted, deliberately -
        // `RoleAccessMapping.scope`'s own doc comment.
        let staff = scoped_mapping(&bc, None);
        for (key, owner) in [("t1", owner_t1.as_deref()), ("t2", owner_t2.as_deref())] {
            projections::query_projection(
                &staff,
                &projection,
                key,
                None,
                false,
                ProjectionAccessScope {
                    declares_owner: true,
                    instance_owner: owner,
                    requires_capability: None,
                },
                "ok".into(),
            )
            .unwrap();
        }
    });
}

/// issue #17's own gap and fix, end to end: `private_fields`
/// (0.0.3) protects `queryEvents`/`fetchCommands` - surfaces no
/// `Write`-level Role can reach anyway - while leaving `ProjectionQuery`,
/// the one surface such a Role *can* reach, exactly as open as before
/// issue #16 was filed. `StaffTicketSummary` declares both a required
/// team (`"staff"`) and an owner dimension (`"company"`) - independent
/// checks, both of which must hold.
#[test]
fn a_capability_gated_projection_rejects_a_grant_without_the_capability() {
    runtime().block_on(async {
        let Some(pool) = test_pool().await else {
            return;
        };
        let bc = seed_bounded_context(&pool).await;
        let opened = seed_ticket_opened(&pool, &bc).await;
        let projection =
            seed_projection(&pool, &bc, "StaffTicketSummary", vec![opened.clone()]).await;

        insert_ticket_opened(&pool, &bc, &opened, "t1", "company-a").await;

        let (_, owner_t1) =
            db::get_projection_state_and_owner(&pool, &bc.name, "StaffTicketSummary", "t1")
                .await
                .unwrap()
                .unwrap();

        // A staff Role, unscoped: reads fine - on the team, and no owner
        // restriction narrows it further.
        let staff = mapping_with(&bc, &["staff"], None);
        projections::query_projection(
            &staff,
            &projection,
            "t1",
            None,
            false,
            ProjectionAccessScope {
                declares_owner: true,
                instance_owner: owner_t1.as_deref(),
                requires_capability: Some("staff"),
            },
            "ok".into(),
        )
        .unwrap();

        // A grant without the capability: rejected outright, regardless of
        // scope - the capability, not ownership, is what failed. Naming
        // the Role "staff" does not help: only the capability opens it.
        let mut named_staff = mapping_with(&bc, &[], Some("company-a"));
        named_staff.role.name = "staff".to_string();
        named_staff.level = AccessLevel::Admin;
        named_staff.role.superadmin = true;
        let err = projections::query_projection(
            &named_staff,
            &projection,
            "t1",
            None,
            false,
            ProjectionAccessScope {
                declares_owner: true,
                instance_owner: owner_t1.as_deref(),
                requires_capability: Some("staff"),
            },
            "leaked".into(),
        )
        .unwrap_err();
        assert_eq!(err.code(), access_control::Error::CapabilityNotHeld.code());

        let customer = mapping_with(&bc, &[], Some("company-a"));
        let err = projections::query_projection(
            &customer,
            &projection,
            "t1",
            None,
            false,
            ProjectionAccessScope {
                declares_owner: true,
                instance_owner: owner_t1.as_deref(),
                requires_capability: Some("staff"),
            },
            "leaked".into(),
        )
        .unwrap_err();
        assert_eq!(err.code(), access_control::Error::CapabilityNotHeld.code());
    });
}

/// Composability: `REQUIRES_CAPABILITY` and `OWNER_TAG_KEY` are independent checks
/// on the same projection, and both must hold - neither substitutes for
/// the other (`docs/architecture.md`'s own write-up of this pass, and
/// `Projection::REQUIRES_CAPABILITY`'s own doc comment).
#[test]
fn a_capability_gated_projection_also_enforces_its_own_owner_scope_independently() {
    runtime().block_on(async {
        let Some(pool) = test_pool().await else {
            return;
        };
        let bc = seed_bounded_context(&pool).await;
        let opened = seed_ticket_opened(&pool, &bc).await;
        let projection =
            seed_projection(&pool, &bc, "StaffTicketSummary", vec![opened.clone()]).await;

        insert_ticket_opened(&pool, &bc, &opened, "t1", "company-a").await;
        insert_ticket_opened(&pool, &bc, &opened, "t2", "company-b").await;

        let (_, owner_t1) =
            db::get_projection_state_and_owner(&pool, &bc.name, "StaffTicketSummary", "t1")
                .await
                .unwrap()
                .unwrap();
        let (_, owner_t2) =
            db::get_projection_state_and_owner(&pool, &bc.name, "StaffTicketSummary", "t2")
                .await
                .unwrap()
                .unwrap();

        // A staff Role scoped to company-a: on the team AND owns t1 -
        // both checks hold, reads fine.
        let staff_company_a = mapping_with(&bc, &["staff"], Some("company-a"));
        projections::query_projection(
            &staff_company_a,
            &projection,
            "t1",
            None,
            false,
            ProjectionAccessScope {
                declares_owner: true,
                instance_owner: owner_t1.as_deref(),
                requires_capability: Some("staff"),
            },
            "ok".into(),
        )
        .unwrap();

        // The same staff Role, company-b's ticket: on the team, but the
        // owner check alone rejects it - team membership was never in
        // question here.
        let err = projections::query_projection(
            &staff_company_a,
            &projection,
            "t2",
            None,
            false,
            ProjectionAccessScope {
                declares_owner: true,
                instance_owner: owner_t2.as_deref(),
                requires_capability: Some("staff"),
            },
            "leaked".into(),
        )
        .unwrap_err();
        assert_eq!(err.code(), access_control::Error::GrantScopeMismatch.code());

        // A non-staff Role scoped to company-a, querying its own
        // company's ticket: owns t1, but the team check alone rejects it
        // - ownership was never in question here either.
        let customer_company_a = mapping_with(&bc, &[], Some("company-a"));
        let err = projections::query_projection(
            &customer_company_a,
            &projection,
            "t1",
            None,
            false,
            ProjectionAccessScope {
                declares_owner: true,
                instance_owner: owner_t1.as_deref(),
                requires_capability: Some("staff"),
            },
            "leaked".into(),
        )
        .unwrap_err();
        assert_eq!(err.code(), access_control::Error::CapabilityNotHeld.code());
    });
}

// --- stored projections.owner_tag_key across all fold paths ---

struct ConfigurableDispatcher {
    overrides: std::collections::HashMap<String, (Option<&'static str>, u32)>,
    hook_pool: Option<Pool>,
    hook_bc: Option<String>,
    hook_event_type: Option<EventType>,
    hook_step: std::sync::Arc<std::sync::atomic::AtomicUsize>,
}

impl ConfigurableDispatcher {
    fn new(entries: &[(&str, Option<&'static str>, u32)]) -> Self {
        Self {
            overrides: entries
                .iter()
                .map(|(name, owner, partitions)| ((*name).to_string(), (*owner, *partitions)))
                .collect(),
            hook_pool: None,
            hook_bc: None,
            hook_event_type: None,
            hook_step: std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0)),
        }
    }

    fn with_concurrent_tighten_hook(mut self, pool: Pool, bc: String, et: EventType) -> Self {
        self.hook_pool = Some(pool);
        self.hook_bc = Some(bc);
        self.hook_event_type = Some(et);
        self
    }
}

impl ProjectionDispatcher for ConfigurableDispatcher {
    fn keys(
        &self,
        _bounded_context: &str,
        projection_name: &str,
        event: &Event,
    ) -> Option<Vec<String>> {
        if !self.overrides.contains_key(projection_name) {
            return None;
        }
        let payload: serde_json::Value =
            serde_json::from_str(&event.payload).expect("test payload is always JSON");
        Some(vec![payload["ticket_id"]
            .as_str()
            .unwrap_or_default()
            .to_string()])
    }

    fn project(
        &self,
        _bounded_context: &str,
        projection_name: &str,
        state_json: &str,
        _event: &Event,
        _key: &str,
    ) -> Option<skilj_core::error::Result<String>> {
        if !self.overrides.contains_key(projection_name) {
            return None;
        }
        let current: i64 = state_json.parse().unwrap_or(0);
        Some(Ok((current + 1).to_string()))
    }

    fn default_state(&self, _bounded_context: &str, projection_name: &str) -> Option<String> {
        if !self.overrides.contains_key(projection_name) {
            return None;
        }
        if projection_name == "ConcurrentTighten" {
            if let (Some(pool), Some(bc_name), Some(et)) =
                (&self.hook_pool, &self.hook_bc, &self.hook_event_type)
            {
                let step = self
                    .hook_step
                    .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                let pool = pool.clone();
                let bc_name = bc_name.clone();
                let et = et.clone();
                match step {
                    // Fires inside fold_history_into_new_sync_projection after
                    // upsert_projection(&hidden) committed and before any fold
                    // transaction locks the projection row.
                    0 => {
                        tokio::task::block_in_place(|| {
                            tokio::runtime::Handle::current().block_on(async {
                                db::set_projection_owner_tag_key(
                                    &pool,
                                    &bc_name,
                                    "ConcurrentTighten",
                                    Some("company"),
                                )
                                .await
                                .expect("set concurrent owner_tag_key");
                                db::set_projection_requires_capability(
                                    &pool,
                                    &bc_name,
                                    "ConcurrentTighten",
                                    Some("audit"),
                                )
                                .await
                                .expect("set concurrent requires_capability");
                            });
                        });
                    }
                    // Fires before register_new_sync_projection takes the
                    // sequence lock, adding a tail event while the projection
                    // is still sync = false.
                    1 => {
                        // Declare the three sync projections already registered in this
                        // bounded context (without the hook) so inserting the tail event
                        // satisfies §160.
                        let plain = ConfigurableDispatcher::new(&[
                            ("NewSyncStored", None, 1),
                            ("NewSyncOverride", Some("other"), 1),
                            ("NewSyncFallback", Some("company"), 1),
                        ]);
                        tokio::task::block_in_place(|| {
                            tokio::runtime::Handle::current().block_on(async {
                                let seq = db::next_sequence(&pool, &bc_name)
                                    .await
                                    .expect("next sequence for tail event");
                                let event = Event {
                                    bounded_context: et.bounded_context.clone(),
                                    event_type: et.clone(),
                                    payload: serde_json::json!({
                                        "ticket_id": "h_tail",
                                        "company_id": "company-b",
                                        "other_id": "wrong-tenant",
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
                                    tags: vec![
                                        Tag {
                                            key: "company".to_string(),
                                            value: Some("company-b".to_string()),
                                        },
                                        Tag {
                                            key: "other".to_string(),
                                            value: Some("wrong-tenant".to_string()),
                                        },
                                    ],
                                    encryption_keys: Vec::new(),
                                    origin: EventOrigin::DirectlyCreated,
                                };
                                db::insert_event_and_update_sync_projections(
                                    &pool,
                                    &event,
                                    None,
                                    &plain,
                                    &[],
                                    &skilj_core::event_store::EventBroadcaster::new(16),
                                    &skilj_core::event_cache::EventCache::new(1000),
                                )
                                .await
                                .expect("insert tail event");
                            });
                        });
                    }
                    _ => {}
                }
            }
        }
        Some("0".to_string())
    }

    fn owner_tag_key(
        &self,
        _bounded_context: &str,
        projection_name: &str,
    ) -> Option<Option<&'static str>> {
        self.overrides.get(projection_name).map(|(owner, _)| *owner)
    }

    fn partition_count(&self, _bounded_context: &str, projection_name: &str) -> Option<u32> {
        self.overrides
            .get(projection_name)
            .map(|(_, partitions)| *partitions)
    }
}

struct OpenTicketCommandDispatcher;

impl skilj_core::plugin::CommandDispatcher for OpenTicketCommandDispatcher {
    fn dispatch(
        &self,
        _bounded_context: &str,
        command_type: &str,
        payload: &str,
        _matching_events: &[Event],
    ) -> Option<skilj_core::error::Result<skilj_core::shared::CommandDecision>> {
        match command_type {
            "OpenTicket" => Some(Ok(skilj_core::shared::CommandDecision::Accepted {
                events: vec![skilj_core::shared::EventSpec {
                    event_type: "TicketOpened".to_string(),
                    payload: serde_json::from_str(payload).expect("valid JSON command payload"),
                }],
            })),
            _ => None,
        }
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
    ) -> Option<skilj_core::error::Result<skilj_core::shared::CommandDecision>> {
        unreachable!("no snapshot configured")
    }
}

async fn seed_dual_tagged_ticket_opened(pool: &Pool, bc: &BoundedContext) -> EventType {
    let et = EventType {
        bounded_context: bc.clone(),
        name: "TicketOpened".to_string(),
        schema: r#"{"properties":{"ticket_id":{"type":"string"},"company_id":{"type":"string"},"other_id":{"type":"string"}}}"#
            .to_string(),
        schema_version: 1,
        tag_mappings: vec![
            TagMapping {
                key: "company".to_string(),
                field: "company_id".to_string(),
                blind: false,
            },
            TagMapping {
                key: "other".to_string(),
                field: "other_id".to_string(),
                blind: false,
            },
        ],
        owner_tag_key: Some("company".to_string()),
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
    db::upsert_event_type(pool, &et)
        .await
        .expect("seed dual-tagged TicketOpened");
    et
}

async fn seed_projection_with_owner(
    pool: &Pool,
    bc: &BoundedContext,
    name: &str,
    consumed: Vec<EventType>,
    sync: bool,
    caught_up_to: Option<i64>,
    owner_tag_key: Option<&str>,
) -> Projection {
    let projection = Projection {
        bounded_context: bc.clone(),
        name: name.to_string(),
        schema: r#"{"properties":{}}"#.to_string(),
        schema_version: 1,
        consumed_event_types: consumed,
        sync,
        caught_up_to,
        owner_tag_key: owner_tag_key.map(str::to_string),
        requires_capability: None,
    };
    db::upsert_projection(pool, &projection)
        .await
        .expect("seed projection");
    projection
}

async fn insert_dual_tagged_event(
    pool: &Pool,
    bc: &BoundedContext,
    et: &EventType,
    dispatcher: &dyn ProjectionDispatcher,
    ticket_id: &str,
    company_id: &str,
    other_id: &str,
) -> i64 {
    let seq = db::next_sequence(pool, &bc.name)
        .await
        .expect("next sequence");
    let event = Event {
        bounded_context: bc.clone(),
        event_type: et.clone(),
        payload: serde_json::json!({
            "ticket_id": ticket_id,
            "company_id": company_id,
            "other_id": other_id,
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
        tags: vec![
            Tag {
                key: "company".to_string(),
                value: Some(company_id.to_string()),
            },
            Tag {
                key: "other".to_string(),
                value: Some(other_id.to_string()),
            },
        ],
        encryption_keys: Vec::new(),
        origin: EventOrigin::DirectlyCreated,
    };
    db::insert_event_and_update_sync_projections(
        pool,
        &event,
        None,
        dispatcher,
        &[],
        &skilj_core::event_store::EventBroadcaster::new(16),
        &skilj_core::event_cache::EventCache::new(1000),
    )
    .await
    .expect("insert dual-tagged event");
    seq
}

/// Regression test verifying single-event sync fold and `batch_set` sync fold
/// use stored `projections.owner_tag_key`, overriding dispatcher declarations
/// and falling back to the dispatcher when stored is `None`.
#[test]
fn sync_single_event_and_batch_set_fold_use_stored_owner_tag_key() {
    runtime().block_on(async {
        let Some(pool) = test_pool().await else {
            return;
        };
        let bc = seed_bounded_context(&pool).await;
        let opened = seed_dual_tagged_ticket_opened(&pool, &bc).await;
        let ct = skilj_core::event_store::CommandType {
            bounded_context: bc.clone(),
            name: "OpenTicket".to_string(),
            schema: r#"{"properties":{"ticket_id":{"type":"string"},"company_id":{"type":"string"},"other_id":{"type":"string"}}}"#.to_string(),
            schema_version: 1,
            tag_mappings: Vec::new(),
            owner_tag_key: None,
            sensitive_fields: Vec::new(),
            private_fields: Vec::new(),
            blob_fields: Vec::new(),
            rest_trigger_allowed: true,
        };
        db::upsert_command_type(&pool, &ct).await.unwrap();

        seed_projection_with_owner(
            &pool,
            &bc,
            "StoredOverridesNone",
            vec![opened.clone()],
            true,
            None,
            Some("company"),
        )
        .await;
        seed_projection_with_owner(
            &pool,
            &bc,
            "StoredOverridesDispatcher",
            vec![opened.clone()],
            true,
            None,
            Some("company"),
        )
        .await;
        seed_projection_with_owner(
            &pool,
            &bc,
            "DispatcherFallback",
            vec![opened.clone()],
            true,
            None,
            None,
        )
        .await;

        let dispatcher = ConfigurableDispatcher::new(&[
            ("StoredOverridesNone", None, 1),
            ("StoredOverridesDispatcher", Some("other"), 1),
            ("DispatcherFallback", Some("company"), 1),
        ]);

        // Path 1: single-event sync fold.
        insert_dual_tagged_event(
            &pool,
            &bc,
            &opened,
            &dispatcher,
            "s1",
            "company-a",
            "wrong-tenant",
        )
        .await;

        for name in [
            "StoredOverridesNone",
            "StoredOverridesDispatcher",
            "DispatcherFallback",
        ] {
            let (_, owner) = db::get_projection_state_and_owner(&pool, &bc.name, name, "s1")
                .await
                .unwrap()
                .unwrap();
            assert_eq!(
                owner.as_deref(),
                Some("company-a"),
                "single-event sync fold {name} stamped wrong owner"
            );
        }

        // Path 2: batch_set sync fold via submit_command_batch.
        let cmd_dispatcher = OpenTicketCommandDispatcher;
        let payload_b1 = serde_json::json!({
            "ticket_id": "b1",
            "company_id": "company-a",
            "other_id": "wrong-tenant",
        })
        .to_string();
        let payload_b2 = serde_json::json!({
            "ticket_id": "b2",
            "company_id": "company-b",
            "other_id": "wrong-tenant",
        })
        .to_string();
        let decision_1 = skilj_core::plugin::CommandDispatcher::dispatch(
            &cmd_dispatcher,
            &bc.name,
            "OpenTicket",
            &payload_b1,
            &[],
        )
        .unwrap()
        .unwrap();
        let decision_2 = skilj_core::plugin::CommandDispatcher::dispatch(
            &cmd_dispatcher,
            &bc.name,
            "OpenTicket",
            &payload_b2,
            &[],
        )
        .unwrap()
        .unwrap();

        let batch = vec![
            db::BatchedCommand {
                command_type: ct.clone(),
                payload: payload_b1,
                client_id: "client-1".to_string(),
                correlation_id: None,
                causation_id: None,
                bounded_context_events: Vec::new(),
                covered_through: None,
                consistency_tags: Vec::new(),
                matching_events: Vec::new(),
                initial_decision: decision_1,
                now: test_now(),
                snapshot: None,
                snapshot_states: Vec::new(),
                idempotency_key: None,
                event_types_by_name: std::collections::HashMap::new(),
                resolved: std::collections::HashMap::new(),
                generation: None,
            },
            db::BatchedCommand {
                command_type: ct,
                payload: payload_b2,
                client_id: "client-1".to_string(),
                correlation_id: None,
                causation_id: None,
                bounded_context_events: Vec::new(),
                covered_through: None,
                consistency_tags: Vec::new(),
                matching_events: Vec::new(),
                initial_decision: decision_2,
                now: test_now(),
                snapshot: None,
                snapshot_states: Vec::new(),
                idempotency_key: None,
                event_types_by_name: std::collections::HashMap::new(),
                resolved: std::collections::HashMap::new(),
                generation: None,
            },
        ];

        let results = db::submit_command_batch(
            &pool,
            &cmd_dispatcher,
            &dispatcher,
            None,
            &bc.name,
            batch,
        )
        .await
        .unwrap();
        assert_eq!(results.len(), 2);
        for res in results {
            assert!(matches!(
                res.unwrap(),
                db::SubmitCommandOutcome::Accepted { .. }
            ));
        }

        for name in [
            "StoredOverridesNone",
            "StoredOverridesDispatcher",
            "DispatcherFallback",
        ] {
            for (ticket, expected) in [("b1", "company-a"), ("b2", "company-b")] {
                let (_, owner) = db::get_projection_state_and_owner(&pool, &bc.name, name, ticket)
                    .await
                    .unwrap()
                    .unwrap();
                assert_eq!(
                    owner.as_deref(),
                    Some(expected),
                    "batch_set sync fold {name} ticket {ticket} stamped wrong owner"
                );
            }
        }
    });
}

/// Regression test verifying unpartitioned async catch-up, partitioned async
/// catch-up (`partition_count > 1`), and building rebuilds (both
/// `projection_rebuild_state.owner` before promotion and `projection_state.owner`
/// after promotion) use stored `projections.owner_tag_key` with dispatcher fallback.
#[test]
fn async_partitioned_and_rebuild_fold_use_stored_owner_tag_key() {
    runtime().block_on(async {
        let Some(pool) = test_pool().await else {
            return;
        };

        // Part 1: unpartitioned async and partitioned async catch-up.
        let bc = seed_bounded_context(&pool).await;
        let opened = seed_dual_tagged_ticket_opened(&pool, &bc).await;
        let async_names = [
            ("AsyncStored", None, Some("company"), 1),
            ("AsyncOverride", Some("other"), Some("company"), 1),
            ("AsyncFallback", Some("company"), None, 1),
            ("PartStored", None, Some("company"), 4),
            ("PartOverride", Some("other"), Some("company"), 4),
            ("PartFallback", Some("company"), None, 4),
        ];
        for (name, _, stored_owner, _) in async_names {
            seed_projection_with_owner(
                &pool,
                &bc,
                name,
                vec![opened.clone()],
                false,
                None,
                stored_owner,
            )
            .await;
        }
        let entries: Vec<(&str, Option<&'static str>, u32)> = async_names
            .iter()
            .map(|(n, disp, _, p)| (*n, *disp, *p))
            .collect();
        let dispatcher = ConfigurableDispatcher::new(&entries);

        insert_dual_tagged_event(
            &pool,
            &bc,
            &opened,
            &dispatcher,
            "t1",
            "company-a",
            "wrong-tenant",
        )
        .await;
        insert_dual_tagged_event(
            &pool,
            &bc,
            &opened,
            &dispatcher,
            "t2",
            "company-b",
            "wrong-tenant",
        )
        .await;

        db::catch_up_bounded_context(&pool, &bc.name, &dispatcher)
            .await
            .unwrap();

        for (name, _, _, _) in async_names {
            for (ticket, expected) in [("t1", "company-a"), ("t2", "company-b")] {
                let (_, owner) = db::get_projection_state_and_owner(&pool, &bc.name, name, ticket)
                    .await
                    .unwrap()
                    .unwrap();
                assert_eq!(
                    owner.as_deref(),
                    Some(expected),
                    "async/partitioned fold {name} ticket {ticket} stamped wrong owner"
                );
            }
        }

        // Part 2: building rebuild stamps projection_rebuild_state.owner before
        // promotion and carries it into projection_state.owner on promotion.
        let rbc = seed_bounded_context(&pool).await;
        let r_opened = seed_dual_tagged_ticket_opened(&pool, &rbc).await;
        let _r_commented = seed_ticket_commented(&pool, &rbc).await;
        let rebuild_specs = [
            ("RebuildStored", None, Some("company")),
            ("RebuildOverride", Some("other"), Some("company")),
            ("RebuildFallback", Some("company"), None),
        ];
        let r_entries: Vec<(&str, Option<&'static str>, u32)> = rebuild_specs
            .iter()
            .map(|(n, disp, _)| (*n, *disp, 1))
            .collect();
        let r_dispatcher = ConfigurableDispatcher::new(&r_entries);

        let seq0 = insert_dual_tagged_event(
            &pool,
            &rbc,
            &r_opened,
            &r_dispatcher,
            "t1",
            "company-a",
            "wrong-tenant",
        )
        .await;
        assert_eq!(seq0, 0);

        for (name, _, stored_owner) in rebuild_specs {
            let live = seed_projection_with_owner(
                &pool,
                &rbc,
                name,
                vec![r_opened.clone()],
                false,
                Some(0),
                stored_owner,
            )
            .await;
            let pending = projections::ProjectionRebuild {
                projection: live.clone(),
                schema: r#"{"properties":{"v":{"type":"integer"}}}"#.to_string(),
                schema_version: 2,
                consumed_event_types: vec![r_opened.clone()],
                sync: false,
                caught_up_to: None,
                status: projections::ProjectionRebuildStatus::Pending,
            };
            db::upsert_projection_rebuild(&pool, &pending)
                .await
                .unwrap();
            let building = projections::ProjectionRebuild {
                status: projections::ProjectionRebuildStatus::Building,
                ..pending
            };
            db::transition_projection_rebuild_to_building(&pool, &building)
                .await
                .unwrap();
        }

        // Insert 1001 filler events so the first catch-up tick (capped at 1000
        // events) leaves rebuilds in `building`, letting us inspect
        // `projection_rebuild_state.owner` before promotion.
        let schema = format!("\"bc_{}\"", rbc.name);
        sqlx::query(sqlx::AssertSqlSafe(format!(
            "INSERT INTO {schema}.events \
             (sequence, event_type_name, payload, metadata_type, metadata_version, \
              metadata_client_id, metadata_created_at, tags, origin_kind) \
             SELECT g, 'TicketCommented', '{{\"ticket_id\":\"filler\"}}', \
                    'TicketCommented', 1, 'test', now(), '[]'::jsonb, 'directly_created' \
             FROM generate_series(1, 1001) AS g"
        )))
        .execute(&pool)
        .await
        .unwrap();
        sqlx::query(sqlx::AssertSqlSafe(format!(
            "UPDATE {schema}.sequence SET next_value = 1001"
        )))
        .execute(&pool)
        .await
        .unwrap();
        // Keep the paused live projections past the filler range so tick 2
        // fetches sequences 1000..=1001: catch_up_bounded_context currently
        // includes paused unpartitioned projections in min_caught_up.
        sqlx::query(sqlx::AssertSqlSafe(format!(
            "UPDATE {schema}.projections SET caught_up_to = 1001"
        )))
        .execute(&pool)
        .await
        .unwrap();

        db::catch_up_bounded_context(&pool, &rbc.name, &r_dispatcher)
            .await
            .unwrap();

        for (name, _, _) in rebuild_specs {
            let rebuild_owner: Option<Option<String>> =
                sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
                    "SELECT owner FROM {schema}.projection_rebuild_state \
                     WHERE projection_name = $1 AND key = 't1' AND status = 'building'"
                )))
                .bind(name)
                .fetch_optional(&pool)
                .await
                .unwrap();
            assert_eq!(
                rebuild_owner.flatten().as_deref(),
                Some("company-a"),
                "building rebuild {name} stamped wrong projection_rebuild_state.owner"
            );
        }

        // Second tick folds remaining 2 events and promotes the rebuilds.
        db::catch_up_bounded_context(&pool, &rbc.name, &r_dispatcher)
            .await
            .unwrap();

        for (name, _, _) in rebuild_specs {
            let (_, owner) = db::get_projection_state_and_owner(&pool, &rbc.name, name, "t1")
                .await
                .unwrap()
                .unwrap();
            assert_eq!(
                owner.as_deref(),
                Some("company-a"),
                "promoted rebuild {name} lost owner on projection_state"
            );
        }
    });
}

/// Regression test verifying `db::create_projection` with
/// `needs_history_fold = true` stamps stored `owner_tag_key` (falling back to
/// dispatcher when `None`) during backfill and tail folding, and preserves
/// concurrent `set_projection_owner_tag_key` / `set_projection_requires_capability`
/// updates across promotion to `sync = true`.
#[test]
fn new_sync_projection_backfill_and_tail_use_stored_owner_tag_key() {
    runtime().block_on(async {
        let Some(pool) = test_pool().await else {
            return;
        };
        let bc = seed_bounded_context(&pool).await;
        let opened = seed_dual_tagged_ticket_opened(&pool, &bc).await;

        let plain_dispatcher = ConfigurableDispatcher::new(&[]);
        insert_dual_tagged_event(
            &pool,
            &bc,
            &opened,
            &plain_dispatcher,
            "h1",
            "company-a",
            "wrong-tenant",
        )
        .await;

        let dispatcher = ConfigurableDispatcher::new(&[
            ("NewSyncStored", None, 1),
            ("NewSyncOverride", Some("other"), 1),
            ("NewSyncFallback", Some("company"), 1),
            ("ConcurrentTighten", None, 1),
        ])
        .with_concurrent_tighten_hook(pool.clone(), bc.name.clone(), opened.clone());

        for (name, stored_owner) in [
            ("NewSyncStored", Some("company")),
            ("NewSyncOverride", Some("company")),
            ("NewSyncFallback", None),
        ] {
            let projection = Projection {
                bounded_context: bc.clone(),
                name: name.to_string(),
                schema: r#"{"properties":{}}"#.to_string(),
                schema_version: 1,
                consumed_event_types: vec![opened.clone()],
                sync: true,
                caught_up_to: None,
                owner_tag_key: stored_owner.map(str::to_string),
                requires_capability: None,
            };
            db::create_projection(&pool, &projection, true, &dispatcher)
                .await
                .unwrap();
        }

        let concurrent = Projection {
            bounded_context: bc.clone(),
            name: "ConcurrentTighten".to_string(),
            schema: r#"{"properties":{}}"#.to_string(),
            schema_version: 1,
            consumed_event_types: vec![opened.clone()],
            sync: true,
            caught_up_to: None,
            owner_tag_key: None,
            requires_capability: None,
        };
        let returned = db::create_projection(&pool, &concurrent, true, &dispatcher)
            .await
            .unwrap();

        assert_eq!(returned.owner_tag_key.as_deref(), Some("company"));
        assert_eq!(returned.requires_capability.as_deref(), Some("audit"));
        assert!(returned.sync);

        let persisted = db::get_projection(&pool, &bc.name, "ConcurrentTighten")
            .await
            .unwrap()
            .unwrap();
        assert_eq!(persisted.owner_tag_key.as_deref(), Some("company"));
        assert_eq!(persisted.requires_capability.as_deref(), Some("audit"));
        assert!(persisted.sync);

        for name in [
            "NewSyncStored",
            "NewSyncOverride",
            "NewSyncFallback",
            "ConcurrentTighten",
        ] {
            let (_, owner_h1) = db::get_projection_state_and_owner(&pool, &bc.name, name, "h1")
                .await
                .unwrap()
                .unwrap();
            assert_eq!(
                owner_h1.as_deref(),
                Some("company-a"),
                "backfill fold {name} stamped wrong owner on h1"
            );
        }

        let (_, owner_tail) =
            db::get_projection_state_and_owner(&pool, &bc.name, "ConcurrentTighten", "h_tail")
                .await
                .unwrap()
                .unwrap();
        assert_eq!(
            owner_tail.as_deref(),
            Some("company-b"),
            "tail fold ConcurrentTighten stamped wrong owner on h_tail"
        );
    });
}
