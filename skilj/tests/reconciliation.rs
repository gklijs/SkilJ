//! End-to-end tests for `SkiljBuilder`'s reconciliation loop (docs/
//! architecture.md §1.5/§1.7) - the biggest, least-obviously-correct
//! piece of code this crate owns (many chained async DB calls, three-way
//! branching in `register_projection`), so it gets the same real-Postgres
//! treatment `skilj-core/tests/persistence.rs` already established
//! rather than trusting compilation alone. See that file's own doc
//! comment for the full `DATABASE_URL`-then-embedded-Postgres-then-skip
//! fallback and why - this one is a near-identical copy of the same
//! harness, not yet worth extracting into a shared test-support crate
//! for two files.
#![expect(
    clippy::unwrap_used,
    reason = "integration test helpers; allow-unwrap-in-tests skips only #[test] fns and #[cfg(test)] modules"
)]

use axum::body::Body;
use axum::http::{Request, StatusCode};
use jiff::Timestamp;
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};
use skilj::{CommandType, EventType, Projection, Skilj};
use skilj_core::access_control::{self, AccessLevel, Role, RoleAccessMapping, RoleStatus};
use skilj_core::bootstrap::ContextCreator;
use skilj_core::db::{self, Pool};
use skilj_core::event_store::{BoundedContext, BoundedContextStatus, Event};
use skilj_core::plugin::BoundedContextEvent;
use skilj_core::shared::{generate_token_id, generate_token_secret, CommandDecision};
use std::collections::HashSet;
use tower::ServiceExt;

// --- test fixture types: one small bounded context's worth of plugin impls ---

#[derive(Debug, Serialize, Deserialize, JsonSchema)]
struct MoneyDepositedPayload {
    amount: i64,
}

struct MoneyDeposited;

impl EventType for MoneyDeposited {
    type Payload = MoneyDepositedPayload;
    const NAME: &'static str = "MoneyDeposited";
    fn direct_creation_allowed() -> bool {
        true
    }
    fn event_read_allowed() -> bool {
        true
    }
}

enum BankingEvent {
    MoneyDeposited(MoneyDepositedPayload),
}

impl BoundedContextEvent for BankingEvent {
    fn try_from_event(event: &Event) -> Option<Result<Self, serde_json::Error>> {
        match event.event_type.name.as_str() {
            "MoneyDeposited" => {
                Some(serde_json::from_str(&event.payload).map(BankingEvent::MoneyDeposited))
            }
            _ => None,
        }
    }
}

#[derive(Debug, Serialize, Deserialize, JsonSchema)]
struct WithdrawPayload {
    amount: i64,
}

struct WithdrawMoney;

impl CommandType for WithdrawMoney {
    type Payload = WithdrawPayload;
    type Event = BankingEvent;
    const NAME: &'static str = "WithdrawMoney";
    fn rest_trigger_allowed() -> bool {
        true
    }
    fn decide(_payload: &Self::Payload, _matching_events: &[Self::Event]) -> CommandDecision {
        CommandDecision::Accepted { events: Vec::new() }
    }
}

#[derive(Debug, Default, Serialize, Deserialize, JsonSchema)]
struct AccountBalanceState {
    balance: i64,
}

struct AccountBalance;

impl Projection for AccountBalance {
    type State = AccountBalanceState;
    type Event = BankingEvent;
    const NAME: &'static str = "AccountBalance";
    fn consumed_event_types() -> Vec<&'static str> {
        vec!["MoneyDeposited"]
    }
    fn project(state: &mut Self::State, event: &Self::Event, _key: &str) {
        match event {
            BankingEvent::MoneyDeposited(p) => state.balance += p.amount,
        }
    }
}

#[derive(Debug, Default, Serialize, Deserialize, JsonSchema)]
struct SyncAccountBalanceState {
    balance: i64,
}

/// `AccountBalance`'s sync twin - identical fold, `sync() = true` -
/// dedicated to `reconciliation_folds_pre_existing_history_into_a_first_time_sync_projection`
/// below, so that test doesn't depend on `AccountBalance`'s own async
/// default staying what it is.
struct SyncAccountBalance;

impl Projection for SyncAccountBalance {
    type State = SyncAccountBalanceState;
    type Event = BankingEvent;
    const NAME: &'static str = "SyncAccountBalance";
    fn consumed_event_types() -> Vec<&'static str> {
        vec!["MoneyDeposited"]
    }
    fn sync() -> bool {
        true
    }
    fn project(state: &mut Self::State, event: &Self::Event, _key: &str) {
        match event {
            BankingEvent::MoneyDeposited(p) => state.balance += p.amount,
        }
    }
}

// --- provisioning: DATABASE_URL, else embedded Postgres, else skip - see this file's own doc comment ---

// Every builder below caps its pool at two connections: these tests run
// concurrently and each live instance has background workers, so default
// ten-connection pools together can exhaust Postgres's connection limit.

/// Unlike `skilj-core/tests/persistence.rs`'s `TestDb`, this one keeps
/// the raw connection URL string too - `Skilj::builder(database_url)`
/// connects for itself, so tests need to hand it a URL, not a
/// ready-made `Pool`.
struct TestDb {
    database_url: String,
    pool: Pool,
}

static TEST_DB: tokio::sync::OnceCell<Option<TestDb>> = tokio::sync::OnceCell::const_new();

fn runtime() -> &'static tokio::runtime::Runtime {
    static RUNTIME: std::sync::OnceLock<tokio::runtime::Runtime> = std::sync::OnceLock::new();
    RUNTIME.get_or_init(|| {
        tokio::runtime::Runtime::new()
            .expect("failed to build a tokio runtime for reconciliation tests")
    })
}

/// `(database_url, pool)` - the URL for `Skilj::builder(...)` itself, the
/// pool for seeding fixtures directly via `skilj_core::db`. `None` (with
/// a stderr note) when no database could be reached at all.
async fn test_db() -> Option<(String, Pool)> {
    TEST_DB
        .get_or_init(provision)
        .await
        .as_ref()
        .map(|db| (db.database_url.clone(), db.pool.clone()))
}

async fn provision() -> Option<TestDb> {
    let database_url = skilj_test_support::database_url("skilj_reconciliation_test").await?;

    let pool = connect_and_migrate(&database_url, "the test database").await?;
    Some(TestDb { database_url, pool })
}

async fn connect_and_migrate(database_url: &str, label: &str) -> Option<Pool> {
    let pool = match db::connect(database_url).await {
        Ok(pool) => pool,
        Err(e) => {
            eprintln!("skipping: connecting to {label} failed: {e}");
            return None;
        }
    };
    db::migrate(&pool)
        .await
        .expect("a migration failing is the code under test failing, never a skip");
    Some(pool)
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

/// Seeds a system-created bounded context plus an active `Admin`
/// `RoleAccessMapping` for a fresh `Role` - the "reconciliation Role has
/// admin access" happy path every test below except the skip test needs.
/// Returns `(bounded_context_name, external_subject)` - what
/// `Skilj::builder(...)`'s own `.bounded_context(...)`/
/// `.reconciliation_role(...)` calls need.
async fn seed_admin_context(pool: &Pool) -> (String, String) {
    let external_subject = unique_name("subject");
    let role = Role {
        identity_subject_key: None,
        id: generate_token_id(),
        external_subject: external_subject.clone(),
        name: "Reconciliation Role".to_string(),
        superadmin: false,
        status: RoleStatus::Active,
        created_at: test_now(),
        revoked_at: None,
    };
    db::insert_role(pool, &role).await.unwrap();

    let bc_name = unique_name("banking");
    let bc = BoundedContext {
        name: bc_name.clone(),
        status: BoundedContextStatus::Active,
        created_at: test_now(),
        created_by: ContextCreator::SystemCreator,
        template: None,
    };
    db::insert_bounded_context(pool, &bc).await.unwrap();

    let mapping = RoleAccessMapping {
        role,
        bounded_context: bc,
        level: AccessLevel::Admin,
        can_read_sensitive: false,
        scope: None,
        capabilities: Default::default(),
        delegable: Default::default(),
        status: RoleStatus::Active,
        created_at: test_now(),
        revoked_at: None,
    };
    db::insert_role_access_mapping(pool, &mapping)
        .await
        .unwrap();

    (bc_name, external_subject)
}

#[test]
fn reconciliation_registers_every_type_with_admin_access() {
    runtime().block_on(async {
        let Some((database_url, pool)) = test_db().await else {
            return;
        };
        let (bc_name, external_subject) = seed_admin_context(&pool).await;

        let (_skilj, report) = Skilj::builder(database_url)
            .pool_options(skilj_core::db::PgPoolOptions::new().max_connections(2))
            .bounded_context(bc_name.clone())
            .event_type::<MoneyDeposited>()
            .command_type::<WithdrawMoney>()
            .projection::<AccountBalance>()
            .reconciliation_role(external_subject)
            .build()
            .await
            .unwrap();

        assert_eq!(report.skipped_no_access, Vec::<String>::new());
        assert_eq!(
            report.registered.into_iter().collect::<HashSet<_>>(),
            HashSet::from([
                format!("{bc_name}/MoneyDeposited"),
                format!("{bc_name}/WithdrawMoney"),
                format!("{bc_name}/AccountBalance"),
            ])
        );

        let event_type = db::get_event_type(&pool, &bc_name, "MoneyDeposited")
            .await
            .unwrap()
            .unwrap();
        assert!(event_type.direct_creation_allowed);
        assert!(event_type.event_read_allowed);
        assert!(event_type.schema.contains("amount"));

        let command_type = db::get_command_type(&pool, &bc_name, "WithdrawMoney")
            .await
            .unwrap()
            .unwrap();
        assert!(command_type.rest_trigger_allowed);

        let projection = db::get_projection(&pool, &bc_name, "AccountBalance")
            .await
            .unwrap()
            .unwrap();
        assert_eq!(
            projection
                .consumed_event_types
                .iter()
                .map(|et| et.name.clone())
                .collect::<Vec<_>>(),
            vec!["MoneyDeposited".to_string()]
        );
        assert!(!projection.sync);
    });
}

#[test]
fn reconciliation_skips_bounded_contexts_with_no_admin_access() {
    runtime().block_on(async {
        let Some((database_url, pool)) = test_db().await else {
            return;
        };
        // A Role that exists, but has no RoleAccessMapping for the
        // bounded context registered below at all.
        let external_subject = unique_name("subject");
        let role = Role {
            identity_subject_key: None,
            id: generate_token_id(),
            external_subject: external_subject.clone(),
            name: "No Access Role".to_string(),
            superadmin: false,
            status: RoleStatus::Active,
            created_at: test_now(),
            revoked_at: None,
        };
        db::insert_role(&pool, &role).await.unwrap();
        let bc_name = unique_name("banking");
        let bc = BoundedContext {
            name: bc_name.clone(),
            status: BoundedContextStatus::Active,
            created_at: test_now(),
            created_by: ContextCreator::SystemCreator,
            template: None,
        };
        db::insert_bounded_context(&pool, &bc).await.unwrap();

        let (_skilj, report) = Skilj::builder(database_url)
            .pool_options(skilj_core::db::PgPoolOptions::new().max_connections(2))
            .bounded_context(bc_name.clone())
            .event_type::<MoneyDeposited>()
            .reconciliation_role(external_subject)
            .build()
            .await
            .unwrap();

        assert_eq!(report.registered, Vec::<String>::new());
        assert_eq!(
            report.skipped_no_access,
            vec![format!("{bc_name}/MoneyDeposited")]
        );
        assert_eq!(
            db::get_event_type(&pool, &bc_name, "MoneyDeposited")
                .await
                .unwrap(),
            None
        );
    });
}

#[test]
fn omitting_reconciliation_role_skips_reconciliation_entirely() {
    runtime().block_on(async {
        let Some((database_url, pool)) = test_db().await else {
            return;
        };
        let (bc_name, _external_subject) = seed_admin_context(&pool).await;

        let (_skilj, report) = Skilj::builder(database_url)
            .pool_options(skilj_core::db::PgPoolOptions::new().max_connections(2))
            .bounded_context(bc_name.clone())
            .event_type::<MoneyDeposited>()
            .build()
            .await
            .unwrap();

        assert_eq!(report.registered, Vec::<String>::new());
        assert_eq!(report.skipped_no_access, Vec::<String>::new());
        assert_eq!(
            db::get_event_type(&pool, &bc_name, "MoneyDeposited")
                .await
                .unwrap(),
            None
        );
    });
}

#[test]
fn reconciliation_is_idempotent_across_repeated_builds() {
    runtime().block_on(async {
        let Some((database_url, pool)) = test_db().await else {
            return;
        };
        let (bc_name, external_subject) = seed_admin_context(&pool).await;

        for _ in 0..2 {
            let (_skilj, report) = Skilj::builder(database_url.clone())
                .pool_options(skilj_core::db::PgPoolOptions::new().max_connections(2))
                .bounded_context(bc_name.clone())
                .event_type::<MoneyDeposited>()
                .reconciliation_role(external_subject.clone())
                .build()
                .await
                .unwrap();
            assert_eq!(report.registered, vec![format!("{bc_name}/MoneyDeposited")]);
        }

        let event_type = db::get_event_type(&pool, &bc_name, "MoneyDeposited")
            .await
            .unwrap()
            .unwrap();
        // Re-registering an unchanged schema doesn't bump schema_version -
        // event_store::register_event_type's own "schema_changed" check.
        assert_eq!(event_type.schema_version, 1);
    });
}

/// Drift audit finding #3 (2026-08-20, see project memory
/// `skilj-drift-audit-2026-08-20`): a first-time *sync* projection
/// registered into a bounded context that already has matching committed
/// history must fold that history in immediately, right at registration -
/// unlike an async projection, a sync one has no periodic catch-up of its
/// own to eventually pick it up (`db::catch_up_bounded_context` filters
/// to `!p.sync`), so without this the history would be missed forever.
/// Two real `.build()` calls against the same database, one deploy apart -
/// first with only the event type, so a real event can be committed
/// before the projection exists at all; second adding the sync
/// projection, proving reconciliation itself folds the pre-existing
/// history in, with no further event needed to trigger it.
#[test]
fn reconciliation_folds_pre_existing_history_into_a_first_time_sync_projection() {
    runtime().block_on(async {
        let Some((database_url, pool)) = test_db().await else {
            return;
        };

        let external_subject = unique_name("subject");
        let role = Role {
            identity_subject_key: None,
            id: generate_token_id(),
            external_subject: external_subject.clone(),
            name: "Reconciliation Role".to_string(),
            superadmin: false,
            status: RoleStatus::Active,
            created_at: test_now(),
            revoked_at: None,
        };
        db::insert_role(&pool, &role).await.unwrap();

        let bc_name = unique_name("banking");
        let bc = BoundedContext {
            name: bc_name.clone(),
            status: BoundedContextStatus::Active,
            created_at: test_now(),
            created_by: ContextCreator::SystemCreator,
            template: None,
        };
        db::insert_bounded_context(&pool, &bc).await.unwrap();

        let mapping = RoleAccessMapping {
            role: role.clone(),
            bounded_context: bc.clone(),
            level: AccessLevel::Admin,
            can_read_sensitive: false,
            scope: None,
            capabilities: Default::default(),
            delegable: Default::default(),
            status: RoleStatus::Active,
            created_at: test_now(),
            revoked_at: None,
        };
        db::insert_role_access_mapping(&pool, &mapping)
            .await
            .unwrap();

        // First deploy: only the event type exists yet, no projection at
        // all - so nothing here folds anything, but a real event is
        // committed for it below regardless.
        let (skilj, report) = Skilj::builder(database_url.clone())
            .pool_options(skilj_core::db::PgPoolOptions::new().max_connections(2))
            .bounded_context(bc_name.clone())
            .event_type::<MoneyDeposited>()
            .reconciliation_role(external_subject.clone())
            .build()
            .await
            .unwrap();
        assert_eq!(report.skipped_no_access, Vec::<String>::new());

        let event_type = db::get_event_type(&pool, &bc_name, "MoneyDeposited")
            .await
            .unwrap()
            .unwrap();
        let token = access_control::create_direct_creation_token(
            &mapping,
            &event_type,
            generate_token_id(),
            generate_token_secret(),
            None,
            test_now(),
        )
        .unwrap();
        db::insert_direct_creation_token(&pool, &token)
            .await
            .unwrap();
        let credential = format!("{}.{}", token.id, token.secret);

        let rest_router = skilj.rest_router();
        for amount in [20, 5] {
            let request = Request::builder()
                .method("POST")
                .uri("/v1/events/direct")
                .header("authorization", format!("Bearer {credential}"))
                .header("content-type", "application/json")
                .body(Body::from(
                    serde_json::json!({ "payload": { "amount": amount } }).to_string(),
                ))
                .unwrap();
            let response = rest_router.clone().oneshot(request).await.unwrap();
            assert_eq!(response.status(), StatusCode::CREATED);
        }

        // Second deploy: the sync projection is added now, into a
        // bounded context that already has both events committed above.
        let (_skilj, report) = Skilj::builder(database_url)
            .pool_options(skilj_core::db::PgPoolOptions::new().max_connections(2))
            .bounded_context(bc_name.clone())
            .event_type::<MoneyDeposited>()
            .projection::<SyncAccountBalance>()
            .reconciliation_role(external_subject)
            .build()
            .await
            .unwrap();
        assert_eq!(
            report.registered.into_iter().collect::<HashSet<_>>(),
            HashSet::from([
                format!("{bc_name}/MoneyDeposited"),
                format!("{bc_name}/SyncAccountBalance"),
            ])
        );

        // Folded in immediately by reconciliation itself - no additional
        // event or command was needed to reach this state.
        let state = db::get_projection_state(&pool, &bc_name, "SyncAccountBalance", "")
            .await
            .unwrap()
            .unwrap();
        assert_eq!(state, r#"{"balance":25}"#);

        let projection = db::get_projection(&pool, &bc_name, "SyncAccountBalance")
            .await
            .unwrap()
            .unwrap();
        assert!(projection.sync);
        assert!(projection.caught_up_to.is_some());
    });
}

/// `MoneyDeposited` as a newer version of the application declares it -
/// one more, optional, field.
#[derive(Debug, Serialize, Deserialize, JsonSchema)]
struct MoneyDepositedV2Payload {
    amount: i64,
    note: Option<String>,
}

struct MoneyDepositedV2;

impl EventType for MoneyDepositedV2 {
    type Payload = MoneyDepositedV2Payload;
    const NAME: &'static str = "MoneyDeposited";
    fn direct_creation_allowed() -> bool {
        true
    }
    fn event_read_allowed() -> bool {
        true
    }
}

/// And a genuinely incompatible one - `amount` changes type.
#[derive(Debug, Serialize, Deserialize, JsonSchema)]
struct MoneyDepositedIncompatiblePayload {
    amount: String,
}

struct MoneyDepositedIncompatible;

impl EventType for MoneyDepositedIncompatible {
    type Payload = MoneyDepositedIncompatiblePayload;
    const NAME: &'static str = "MoneyDeposited";
}

/// docs/architecture.md §101: a process running an older version (a
/// restart mid-rollout, or a rollback) declares an older shape than the
/// one a newer version already registered. It starts, keeping the stored
/// registration, rather than failing with `schema_incompatible` - which
/// made rolling back across an added optional field impossible. A change
/// neither direction can evolve into still fails.
#[test]
fn an_older_version_starts_and_keeps_the_newer_registration() {
    runtime().block_on(async {
        let Some((database_url, pool)) = test_db().await else {
            return;
        };
        let (bc_name, external_subject) = seed_admin_context(&pool).await;
        let key = format!("{bc_name}/MoneyDeposited");

        let (_newer, report) = Skilj::builder(database_url.clone())
            .pool_options(skilj_core::db::PgPoolOptions::new().max_connections(2))
            .bounded_context(bc_name.clone())
            .event_type::<MoneyDepositedV2>()
            .reconciliation_role(external_subject.clone())
            .build()
            .await
            .unwrap();
        assert_eq!(report.registered, vec![key.clone()]);
        let stored = db::get_event_type(&pool, &bc_name, "MoneyDeposited")
            .await
            .unwrap()
            .unwrap();

        let (_older, report) = Skilj::builder(database_url.clone())
            .pool_options(skilj_core::db::PgPoolOptions::new().max_connections(2))
            .bounded_context(bc_name.clone())
            .event_type::<MoneyDeposited>()
            .reconciliation_role(external_subject.clone())
            .build()
            .await
            .expect("an older version must still start");
        assert_eq!(report.kept_newer, vec![key]);
        assert!(report.registered.is_empty());
        let after = db::get_event_type(&pool, &bc_name, "MoneyDeposited")
            .await
            .unwrap()
            .unwrap();
        assert_eq!(
            after.schema, stored.schema,
            "the newer registration was downgraded"
        );
        assert_eq!(after.schema_version, stored.schema_version);

        let err = Skilj::builder(database_url)
            .pool_options(skilj_core::db::PgPoolOptions::new().max_connections(2))
            .bounded_context(bc_name)
            .event_type::<MoneyDepositedIncompatible>()
            .reconciliation_role(external_subject)
            .build()
            .await
            .err()
            .expect("an incompatible schema must still fail startup");
        assert_eq!(
            skilj_core::error::SkiljRejection::code(&err),
            "schema_incompatible"
        );
    });
}

#[derive(Debug, Serialize, Deserialize, JsonSchema)]
struct AccountOpenedPayload {
    user_id: String,
    email: String,
    note: String,
    company: String,
}

fn account_tag_mappings() -> Vec<skilj_core::shared::TagMapping> {
    vec![skilj_core::shared::TagMapping {
        key: "company".to_string(),
        field: "company".to_string(),
        blind: false,
    }]
}

/// A newer version: `email` sensitive, `note` private to its author,
/// records owned by their `company` tag.
struct AccountOpenedProtected;

impl EventType for AccountOpenedProtected {
    type Payload = AccountOpenedPayload;
    const NAME: &'static str = "AccountOpened";
    fn tag_mappings() -> Vec<skilj_core::shared::TagMapping> {
        account_tag_mappings()
    }
    fn owner_tag_key() -> Option<&'static str> {
        Some("company")
    }
    fn sensitive_fields() -> Vec<skilj_core::shared::SensitiveField> {
        vec![skilj_core::shared::SensitiveField {
            field: "email".to_string(),
            subject_key: "user".to_string(),
            subject_field: "user_id".to_string(),
        }]
    }
    fn private_fields() -> Vec<skilj_core::shared::PrivateField> {
        vec![skilj_core::shared::PrivateField {
            field: "note".to_string(),
            kind: skilj_core::shared::PrivateFieldKind::Own,
            capability: None,
            addressee_field: None,
        }]
    }
}

/// The older version: same schema and tags, none of those protections.
struct AccountOpenedPlain;

impl EventType for AccountOpenedPlain {
    type Payload = AccountOpenedPayload;
    const NAME: &'static str = "AccountOpened";
    fn tag_mappings() -> Vec<skilj_core::shared::TagMapping> {
        account_tag_mappings()
    }
}

/// docs/architecture.md §102: an older version starting after a newer one
/// added protections must not remove them for everyone - the stored
/// sensitive field, private field and owner tag key all survive its
/// startup registration.
#[test]
fn an_older_version_never_removes_a_newer_versions_protections() {
    runtime().block_on(async {
        let Some((database_url, pool)) = test_db().await else {
            return;
        };
        let (bc_name, external_subject) = seed_admin_context(&pool).await;
        let key = format!("{bc_name}/AccountOpened");

        Skilj::builder(database_url.clone())
            .pool_options(skilj_core::db::PgPoolOptions::new().max_connections(2))
            .bounded_context(bc_name.clone())
            .event_type::<AccountOpenedProtected>()
            .reconciliation_role(external_subject.clone())
            .build()
            .await
            .unwrap();
        let (_older, report) = Skilj::builder(database_url)
            .pool_options(skilj_core::db::PgPoolOptions::new().max_connections(2))
            .bounded_context(bc_name.clone())
            .event_type::<AccountOpenedPlain>()
            .reconciliation_role(external_subject)
            .build()
            .await
            .unwrap();
        assert_eq!(report.kept_protections, vec![key.clone()]);
        assert_eq!(report.registered, vec![key]);

        let stored = db::get_event_type(&pool, &bc_name, "AccountOpened")
            .await
            .unwrap()
            .unwrap();
        assert_eq!(
            stored
                .sensitive_fields
                .iter()
                .map(|s| s.field.as_str())
                .collect::<Vec<_>>(),
            vec!["email"],
            "the sensitive field was removed - email would now be stored in plaintext"
        );
        assert_eq!(
            stored
                .private_fields
                .iter()
                .map(|p| p.field.as_str())
                .collect::<Vec<_>>(),
            vec!["note"]
        );
        assert_eq!(stored.owner_tag_key.as_deref(), Some("company"));
    });
}

/// `AccountBalance` as a newer version declares it - one more, optional,
/// state field.
#[derive(Debug, Default, Serialize, Deserialize, JsonSchema)]
struct AccountBalanceV2State {
    balance: i64,
    deposits: Option<i64>,
}

struct AccountBalanceV2;

impl Projection for AccountBalanceV2 {
    type State = AccountBalanceV2State;
    type Event = BankingEvent;
    const NAME: &'static str = "AccountBalance";
    fn consumed_event_types() -> Vec<&'static str> {
        vec!["MoneyDeposited"]
    }
    fn project(state: &mut Self::State, event: &Self::Event, _key: &str) {
        match event {
            BankingEvent::MoneyDeposited(p) => {
                state.balance += p.amount;
                state.deposits = Some(state.deposits.unwrap_or(0) + 1);
            }
        }
    }
}

/// docs/architecture.md §103: §101 for projections - an older version
/// starts after a newer one added a state field, keeping the stored
/// projection instead of failing with `schema_incompatible`.
#[test]
fn an_older_version_starts_and_keeps_the_newer_projection() {
    runtime().block_on(async {
        let Some((database_url, pool)) = test_db().await else {
            return;
        };
        let (bc_name, external_subject) = seed_admin_context(&pool).await;
        let key = format!("{bc_name}/AccountBalance");

        Skilj::builder(database_url.clone())
            .pool_options(skilj_core::db::PgPoolOptions::new().max_connections(2))
            .bounded_context(bc_name.clone())
            .event_type::<MoneyDeposited>()
            .projection::<AccountBalanceV2>()
            .reconciliation_role(external_subject.clone())
            .build()
            .await
            .unwrap();
        let stored = db::get_projection(&pool, &bc_name, "AccountBalance")
            .await
            .unwrap()
            .unwrap();

        let (_older, report) = Skilj::builder(database_url)
            .pool_options(skilj_core::db::PgPoolOptions::new().max_connections(2))
            .bounded_context(bc_name.clone())
            .event_type::<MoneyDeposited>()
            .projection::<AccountBalance>()
            .reconciliation_role(external_subject)
            .build()
            .await
            .expect("an older version must still start");
        assert_eq!(report.kept_newer, vec![key]);
        let after = db::get_projection(&pool, &bc_name, "AccountBalance")
            .await
            .unwrap()
            .unwrap();
        assert_eq!(
            after.schema, stored.schema,
            "the newer projection was downgraded"
        );
        assert_eq!(after.schema_version, stored.schema_version);
    });
}

/// `MoneyDeposited` with direct creation switched off - a flag the
/// compatibility rules don't govern.
struct MoneyDepositedNoDirect;

impl EventType for MoneyDepositedNoDirect {
    type Payload = MoneyDepositedPayload;
    const NAME: &'static str = "MoneyDeposited";
    fn event_read_allowed() -> bool {
        true
    }
}

#[derive(Debug, Serialize, Deserialize, JsonSchema)]
struct MoneyWithdrawnPayload {
    amount: i64,
}

struct MoneyWithdrawn;

impl EventType for MoneyWithdrawn {
    type Payload = MoneyWithdrawnPayload;
    const NAME: &'static str = "MoneyWithdrawn";
}

/// `AccountBalance` as a newer version declares it: folding withdrawals
/// too, with the same state.
struct AccountBalanceWithWithdrawals;

impl Projection for AccountBalanceWithWithdrawals {
    type State = AccountBalanceState;
    type Event = BankingEvent;
    const NAME: &'static str = "AccountBalance";
    fn consumed_event_types() -> Vec<&'static str> {
        vec!["MoneyDeposited", "MoneyWithdrawn"]
    }
    fn project(state: &mut Self::State, event: &Self::Event, key: &str) {
        AccountBalance::project(state, event, key)
    }
}

/// docs/architecture.md §104: with `application_version`, a process older
/// than a registration's stamp leaves it exactly as it is - here a flag
/// and a projection's consumed event types, neither of which §101-§103
/// could tell apart from a deliberate change - while a newer version
/// still changes them.
#[test]
fn an_older_application_version_never_overwrites_a_newer_ones_registrations() {
    runtime().block_on(async {
        let Some((database_url, pool)) = test_db().await else {
            return;
        };
        let (bc_name, external_subject) = seed_admin_context(&pool).await;
        let build = |version: u64| {
            Skilj::builder(database_url.clone())
                .pool_options(skilj_core::db::PgPoolOptions::new().max_connections(2))
                .bounded_context(bc_name.clone())
                .reconciliation_role(external_subject.clone())
                .application_version(version)
        };

        build(2)
            .event_type::<MoneyDeposited>()
            .event_type::<MoneyWithdrawn>()
            .projection::<AccountBalanceWithWithdrawals>()
            .build()
            .await
            .unwrap();

        let (_older, report) = build(1)
            .event_type::<MoneyDepositedNoDirect>()
            .event_type::<MoneyWithdrawn>()
            .projection::<AccountBalance>()
            .build()
            .await
            .unwrap();
        let mut kept = report.kept_newer.clone();
        kept.sort();
        let mut expected = vec![
            format!("{bc_name}/AccountBalance"),
            format!("{bc_name}/MoneyDeposited"),
            format!("{bc_name}/MoneyWithdrawn"),
        ];
        expected.sort();
        assert_eq!(kept, expected);
        let deposited = db::get_event_type(&pool, &bc_name, "MoneyDeposited")
            .await
            .unwrap()
            .unwrap();
        assert!(
            deposited.direct_creation_allowed,
            "an older version flipped the flag"
        );
        let projection = db::get_projection(&pool, &bc_name, "AccountBalance")
            .await
            .unwrap()
            .unwrap();
        assert_eq!(
            projection.consumed_event_types.len(),
            2,
            "an older version reverted the projection's consumed event types"
        );

        // A newer version still changes them.
        let (_newer, report) = build(3)
            .event_type::<MoneyDepositedNoDirect>()
            .event_type::<MoneyWithdrawn>()
            .build()
            .await
            .unwrap();
        assert!(report.kept_newer.is_empty());
        let deposited = db::get_event_type(&pool, &bc_name, "MoneyDeposited")
            .await
            .unwrap()
            .unwrap();
        assert!(!deposited.direct_creation_allowed);
    });
}

/// §104's upgrade path: a bounded context provisioned before
/// `registered_by_version` existed gets the column at the first versioned
/// startup, and is stamped.
#[test]
fn a_versioned_startup_adds_the_column_to_an_older_bounded_context() {
    runtime().block_on(async {
        let Some((database_url, pool)) = test_db().await else {
            return;
        };
        let (bc_name, external_subject) = seed_admin_context(&pool).await;
        for table in ["event_types", "command_types", "projections"] {
            sqlx::query(sqlx::AssertSqlSafe(format!(
                "ALTER TABLE \"bc_{bc_name}\".{table} DROP COLUMN registered_by_version"
            )))
            .execute(&pool)
            .await
            .unwrap();
        }

        let (_skilj, report) = Skilj::builder(database_url)
            .pool_options(skilj_core::db::PgPoolOptions::new().max_connections(2))
            .bounded_context(bc_name.clone())
            .event_type::<MoneyDeposited>()
            .reconciliation_role(external_subject)
            .application_version(5)
            .build()
            .await
            .unwrap();
        assert_eq!(report.registered, vec![format!("{bc_name}/MoneyDeposited")]);
        assert_eq!(
            db::registration_version(
                &pool,
                &bc_name,
                db::RegistrationTable::EventTypes,
                "MoneyDeposited"
            )
            .await
            .unwrap(),
            Some(5)
        );
    });
}

#[test]
fn reconciliation_skips_owner_scoped_admin_grants() {
    runtime().block_on(async {
        let Some((database_url, pool)) = test_db().await else {
            return;
        };
        let (bc, subject) = seed_admin_context(&pool).await;
        sqlx::query(
            "UPDATE role_access_mappings SET scope = 'tenant-a' WHERE bounded_context = $1",
        )
        .bind(&bc)
        .execute(&pool)
        .await
        .unwrap();
        let (_skilj, report) = Skilj::builder(database_url)
            .pool_options(skilj_core::db::PgPoolOptions::new().max_connections(2))
            .bounded_context(bc.clone())
            .event_type::<MoneyDeposited>()
            .command_type::<WithdrawMoney>()
            .projection::<AccountBalance>()
            .reconciliation_role(subject)
            .build()
            .await
            .unwrap();
        assert!(report.registered.is_empty());
        assert_eq!(
            report.skipped_no_access.into_iter().collect::<HashSet<_>>(),
            HashSet::from([
                format!("{bc}/MoneyDeposited"),
                format!("{bc}/WithdrawMoney"),
                format!("{bc}/AccountBalance"),
            ])
        );
        assert!(db::get_event_type(&pool, &bc, "MoneyDeposited")
            .await
            .unwrap()
            .is_none());
    });
}

// --- docs/architecture.md §258: build() logs what kept a type from registering ---

/// What `build()` logged on one test's thread, rendered the way the
/// template's server renders it: `tracing_subscriber::fmt()` with an `info`
/// filter (without color).
#[derive(Clone, Default)]
struct CapturedLog(std::sync::Arc<std::sync::Mutex<Vec<u8>>>);

impl CapturedLog {
    fn text(&self) -> String {
        String::from_utf8(self.0.lock().unwrap().clone()).unwrap()
    }

    fn lines_with(&self, needle: &str) -> Vec<String> {
        self.text()
            .lines()
            .filter(|line| line.contains(needle))
            .map(str::to_string)
            .collect()
    }
}

thread_local! {
    static CAPTURING: std::cell::RefCell<Option<CapturedLog>> = const { std::cell::RefCell::new(None) };
}

/// Writes to the log the current thread captures into, if any.
struct ThreadLog;

impl std::io::Write for ThreadLog {
    fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
        CAPTURING.with(|capturing| {
            if let Some(log) = &*capturing.borrow() {
                log.0.lock().unwrap().extend_from_slice(bytes);
            }
        });
        Ok(bytes.len())
    }
    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

/// Stops the capture when dropped.
struct Capturing;

impl Drop for Capturing {
    fn drop(&mut self) {
        CAPTURING.with(|capturing| *capturing.borrow_mut() = None);
    }
}

/// Captures what `build()` logs on this thread (it runs inside this thread's
/// `block_on`). One global subscriber, routing by thread: per-thread
/// subscribers next to each other let a callsite's cached interest miss
/// events while the tests run in parallel.
fn capture_log() -> (CapturedLog, Capturing) {
    static INSTALLED: std::sync::Once = std::sync::Once::new();
    INSTALLED.call_once(|| {
        let subscriber = tracing_subscriber::fmt()
            .with_env_filter(tracing_subscriber::EnvFilter::new("info"))
            .with_ansi(false)
            .with_writer(|| ThreadLog)
            .finish();
        tracing::subscriber::set_global_default(subscriber).unwrap();
    });
    let log = CapturedLog::default();
    CAPTURING.with(|capturing| *capturing.borrow_mut() = Some(log.clone()));
    (log, Capturing)
}

/// The line names `code` as it is, and quotes its hint and guide.
fn assert_guided(line: &str, code: &str) {
    let guidance = skilj_core::error::guidance(code).unwrap();
    assert!(line.contains(&format!(" code={code} ")), "{line}");
    assert!(
        line.contains(&format!(" hint={:?}", guidance.hint)),
        "{line}"
    );
    assert!(
        line.contains(&format!(" guide={:?}", guidance.guide)),
        "{line}"
    );
}

#[derive(Debug, Serialize, Deserialize, JsonSchema)]
struct WithdrawIncompatiblePayload {
    amount: String,
}

/// `WithdrawMoney` with `amount` retyped: a schema no version can evolve into.
struct WithdrawMoneyIncompatible;

impl CommandType for WithdrawMoneyIncompatible {
    type Payload = WithdrawIncompatiblePayload;
    type Event = BankingEvent;
    const NAME: &'static str = "WithdrawMoney";
    fn decide(_payload: &Self::Payload, _matching_events: &[Self::Event]) -> CommandDecision {
        CommandDecision::Accepted { events: Vec::new() }
    }
}

#[test]
fn a_refused_registration_is_logged_with_its_code_hint_and_guide() {
    runtime().block_on(async {
        let Some((database_url, pool)) = test_db().await else {
            return;
        };
        let (bc_name, external_subject) = seed_admin_context(&pool).await;
        Skilj::builder(database_url.clone())
            .pool_options(skilj_core::db::PgPoolOptions::new().max_connections(2))
            .bounded_context(bc_name.clone())
            .event_type::<MoneyDeposited>()
            .reconciliation_role(external_subject.clone())
            .build()
            .await
            .unwrap();

        let (log, _guard) = capture_log();
        let err = Skilj::builder(database_url)
            .pool_options(skilj_core::db::PgPoolOptions::new().max_connections(2))
            .bounded_context(bc_name)
            .event_type::<MoneyDepositedIncompatible>()
            .reconciliation_role(external_subject)
            .build()
            .await
            .err()
            .expect("an incompatible schema fails startup");
        assert_eq!(
            skilj_core::error::SkiljRejection::code(&err),
            "schema_incompatible"
        );
        let refused = log.lines_with("startup reconciliation failed");
        assert_eq!(refused.len(), 1, "{}", log.text());
        assert!(refused[0].contains("ERROR"), "{}", refused[0]);
        assert_guided(&refused[0], "schema_incompatible");
        assert!(log.lines_with("skipped_no_access").is_empty());
    });
}

/// The skips recorded before a refusal are logged too, each naming its
/// registration, rendered as the template's server renders them.
#[test]
fn skips_before_a_refusal_are_logged_and_so_is_the_refusal() {
    runtime().block_on(async {
        let Some((database_url, pool)) = test_db().await else {
            return;
        };
        let (bc_name, external_subject) = seed_admin_context(&pool).await;
        let no_access = unique_name("ledger");
        db::insert_bounded_context(
            &pool,
            &BoundedContext {
                name: no_access.clone(),
                status: BoundedContextStatus::Active,
                created_at: test_now(),
                created_by: ContextCreator::SystemCreator,
                template: None,
            },
        )
        .await
        .unwrap();
        Skilj::builder(database_url.clone())
            .pool_options(skilj_core::db::PgPoolOptions::new().max_connections(2))
            .bounded_context(bc_name.clone())
            .command_type::<WithdrawMoney>()
            .reconciliation_role(external_subject.clone())
            .build()
            .await
            .unwrap();

        let (log, _guard) = capture_log();
        let err = Skilj::builder(database_url)
            .pool_options(skilj_core::db::PgPoolOptions::new().max_connections(2))
            .bounded_context(no_access.clone())
            .event_type::<MoneyDeposited>()
            .bounded_context(bc_name)
            .command_type::<WithdrawMoneyIncompatible>()
            .reconciliation_role(external_subject)
            .build()
            .await
            .err()
            .expect("an incompatible command schema fails startup");
        assert_eq!(
            skilj_core::error::SkiljRejection::code(&err),
            "schema_incompatible"
        );
        let skipped = log.lines_with("reconciliation skipped a registration");
        assert_eq!(skipped.len(), 1, "{}", log.text());
        assert!(skipped[0].contains("WARN"), "{}", skipped[0]);
        assert!(
            skipped[0].contains(&format!("registration={no_access}/MoneyDeposited")),
            "{}",
            skipped[0]
        );
        assert_guided(&skipped[0], "skipped_no_access");
        let refused = log.lines_with("startup reconciliation failed");
        assert_eq!(refused.len(), 1, "{}", log.text());
        assert_guided(&refused[0], "schema_incompatible");
    });
}

/// An older registration startup tolerates (kept_newer) is no refusal.
#[test]
fn a_kept_newer_registration_logs_no_refusal() {
    runtime().block_on(async {
        let Some((database_url, pool)) = test_db().await else {
            return;
        };
        let (bc_name, external_subject) = seed_admin_context(&pool).await;
        Skilj::builder(database_url.clone())
            .pool_options(skilj_core::db::PgPoolOptions::new().max_connections(2))
            .bounded_context(bc_name.clone())
            .event_type::<MoneyDepositedV2>()
            .reconciliation_role(external_subject.clone())
            .build()
            .await
            .unwrap();

        let (log, _guard) = capture_log();
        let (_older, report) = Skilj::builder(database_url)
            .pool_options(skilj_core::db::PgPoolOptions::new().max_connections(2))
            .bounded_context(bc_name.clone())
            .event_type::<MoneyDeposited>()
            .reconciliation_role(external_subject)
            .build()
            .await
            .unwrap();
        assert_eq!(report.kept_newer, vec![format!("{bc_name}/MoneyDeposited")]);
        assert!(
            log.lines_with("startup reconciliation failed").is_empty(),
            "{}",
            log.text()
        );
        assert!(log.lines_with("ERROR").is_empty(), "{}", log.text());
        assert!(
            log.lines_with("skipped_no_access").is_empty(),
            "{}",
            log.text()
        );
    });
}

/// A projection whose consumed event type isn't registered is skipped, and
/// logged as a skip, though the role has access.
#[test]
fn a_projection_skipped_for_an_unregistered_event_type_is_logged() {
    runtime().block_on(async {
        let Some((database_url, pool)) = test_db().await else {
            return;
        };
        let (bc_name, external_subject) = seed_admin_context(&pool).await;
        let (log, _guard) = capture_log();
        let (_skilj, report) = Skilj::builder(database_url)
            .pool_options(skilj_core::db::PgPoolOptions::new().max_connections(2))
            .bounded_context(bc_name.clone())
            .projection::<AccountBalance>()
            .reconciliation_role(external_subject)
            .build()
            .await
            .unwrap();
        let key = format!("{bc_name}/AccountBalance");
        assert_eq!(report.skipped_no_access, vec![key.clone()]);
        let skipped = log.lines_with("reconciliation skipped a registration");
        assert_eq!(skipped.len(), 1, "{}", log.text());
        assert!(
            skipped[0].contains(&format!("registration={key}")),
            "{}",
            skipped[0]
        );
        assert_guided(&skipped[0], "skipped_no_access");
    });
}

// --- §102 projection protections retained across older startup reconciliation ---

#[derive(Debug, Serialize, Deserialize, JsonSchema)]
struct TaggedAccountEventPayload {
    company_id: String,
    amount: i64,
}

struct TaggedAccountOpened;

impl EventType for TaggedAccountOpened {
    type Payload = TaggedAccountEventPayload;
    const NAME: &'static str = "TaggedAccountOpened";
    fn tag_mappings() -> Vec<skilj_core::shared::TagMapping> {
        vec![skilj_core::shared::TagMapping {
            key: "company".to_string(),
            field: "company_id".to_string(),
            blind: false,
        }]
    }
    fn owner_tag_key() -> Option<&'static str> {
        Some("company")
    }
}

struct TaggedAccountWithdrawn;

impl EventType for TaggedAccountWithdrawn {
    type Payload = TaggedAccountEventPayload;
    const NAME: &'static str = "TaggedAccountWithdrawn";
    fn tag_mappings() -> Vec<skilj_core::shared::TagMapping> {
        vec![skilj_core::shared::TagMapping {
            key: "company".to_string(),
            field: "company_id".to_string(),
            blind: false,
        }]
    }
    fn owner_tag_key() -> Option<&'static str> {
        Some("company")
    }
}

enum ProtBankingEvent {
    Opened(TaggedAccountEventPayload),
    Withdrawn(TaggedAccountEventPayload),
}

impl BoundedContextEvent for ProtBankingEvent {
    fn try_from_event(event: &Event) -> Option<Result<Self, serde_json::Error>> {
        match event.event_type.name.as_str() {
            "TaggedAccountOpened" => {
                Some(serde_json::from_str(&event.payload).map(ProtBankingEvent::Opened))
            }
            "TaggedAccountWithdrawn" => {
                Some(serde_json::from_str(&event.payload).map(ProtBankingEvent::Withdrawn))
            }
            _ => None,
        }
    }
}

struct ProtectedProjectionNewer;

impl Projection for ProtectedProjectionNewer {
    type State = AccountBalanceState;
    type Event = ProtBankingEvent;
    const NAME: &'static str = "ProtectedProjection";
    const OWNER_TAG_KEY: Option<&'static str> = Some("company");
    const REQUIRES_CAPABILITY: Option<&'static str> = Some("staff");
    fn consumed_event_types() -> Vec<&'static str> {
        vec!["TaggedAccountOpened"]
    }
    fn project(state: &mut Self::State, event: &Self::Event, _key: &str) {
        if let ProtBankingEvent::Opened(p) = event {
            state.balance += p.amount;
        }
    }
}

struct ProtectedProjectionOlder;

impl Projection for ProtectedProjectionOlder {
    type State = AccountBalanceState;
    type Event = ProtBankingEvent;
    const NAME: &'static str = "ProtectedProjection";
    fn consumed_event_types() -> Vec<&'static str> {
        vec!["TaggedAccountOpened"]
    }
    fn project(state: &mut Self::State, event: &Self::Event, _key: &str) {
        if let ProtBankingEvent::Opened(p) = event {
            state.balance += p.amount;
        }
    }
}

struct ProtectedRebuildProjectionNewer;

impl Projection for ProtectedRebuildProjectionNewer {
    type State = AccountBalanceState;
    type Event = ProtBankingEvent;
    const NAME: &'static str = "ProtectedRebuildProjection";
    const OWNER_TAG_KEY: Option<&'static str> = Some("company");
    const REQUIRES_CAPABILITY: Option<&'static str> = Some("audit");
    fn consumed_event_types() -> Vec<&'static str> {
        vec!["TaggedAccountOpened"]
    }
    fn project(state: &mut Self::State, event: &Self::Event, _key: &str) {
        if let ProtBankingEvent::Opened(p) = event {
            state.balance += p.amount;
        }
    }
}

struct ProtectedRebuildProjectionOlder;

impl Projection for ProtectedRebuildProjectionOlder {
    type State = AccountBalanceState;
    type Event = ProtBankingEvent;
    const NAME: &'static str = "ProtectedRebuildProjection";
    fn consumed_event_types() -> Vec<&'static str> {
        vec!["TaggedAccountOpened", "TaggedAccountWithdrawn"]
    }
    fn project(state: &mut Self::State, event: &Self::Event, _key: &str) {
        match event {
            ProtBankingEvent::Opened(p) => state.balance += p.amount,
            ProtBankingEvent::Withdrawn(p) => state.balance -= p.amount,
        }
    }
}

/// docs/architecture.md §102: an older version omitting a projection's
/// `requires_capability` or `owner_tag_key` keeps the stored protections on
/// both trivial reconcile and staged rebuild, logs a warning, records
/// `ReconciliationReport::kept_protections`, and notes `kept_protections` in
/// preflight dry-run output.
#[test]
fn an_older_version_never_removes_a_newer_projection_protections() {
    runtime().block_on(async {
        let Some((database_url, pool)) = test_db().await else {
            return;
        };
        let (bc_name, external_subject) = seed_admin_context(&pool).await;
        let trivial_key = format!("{bc_name}/ProtectedProjection");
        let rebuild_key = format!("{bc_name}/ProtectedRebuildProjection");

        Skilj::builder(database_url.clone())
            .pool_options(skilj_core::db::PgPoolOptions::new().max_connections(2))
            .bounded_context(bc_name.clone())
            .event_type::<TaggedAccountOpened>()
            .event_type::<TaggedAccountWithdrawn>()
            .projection::<ProtectedProjectionNewer>()
            .projection::<ProtectedRebuildProjectionNewer>()
            .reconciliation_role(external_subject.clone())
            .build()
            .await
            .unwrap();

        // Seed one TaggedAccountWithdrawn event so ProtectedRebuildProjectionOlder
        // adding that consumed event type triggers consumed_change_has_history
        // and stages a pending rebuild.
        let schema = format!("\"bc_{bc_name}\"");
        sqlx::query(sqlx::AssertSqlSafe(format!(
            "INSERT INTO {schema}.events \
             (sequence, event_type_name, payload, metadata_type, metadata_version, \
              metadata_client_id, metadata_created_at, tags, origin_kind) \
             VALUES (0, 'TaggedAccountWithdrawn', '{{\"company_id\":\"company-a\",\"amount\":5}}', \
                     'TaggedAccountWithdrawn', 1, 'test', now(), \
                     '[{{\"key\":\"company\",\"value\":\"company-a\"}}]'::jsonb, \
                     'directly_created')"
        )))
        .execute(&pool)
        .await
        .unwrap();
        sqlx::query(sqlx::AssertSqlSafe(format!(
            "UPDATE {schema}.sequence SET next_value = 0"
        )))
        .execute(&pool)
        .await
        .unwrap();

        let preflight = Skilj::builder(database_url.clone())
            .pool_options(skilj_core::db::PgPoolOptions::new().max_connections(2))
            .bounded_context(bc_name.clone())
            .event_type::<TaggedAccountOpened>()
            .event_type::<TaggedAccountWithdrawn>()
            .projection::<ProtectedProjectionOlder>()
            .projection::<ProtectedRebuildProjectionOlder>()
            .reconciliation_role(external_subject.clone())
            .preflight()
            .await
            .unwrap();
        let mut dry_run_kept: Vec<String> = preflight
            .registrations
            .iter()
            .filter(|r| r.kind == "projection" && r.outcome == "kept_protections")
            .map(|r| format!("{}/{}", r.bounded_context, r.name))
            .collect();
        dry_run_kept.sort();
        let mut expected = vec![trivial_key.clone(), rebuild_key.clone()];
        expected.sort();
        assert_eq!(
            dry_run_kept, expected,
            "preflight registrations missing projection kept_protections: {:?}",
            preflight.registrations
        );

        let (log, _guard) = capture_log();
        let (_older, report) = Skilj::builder(database_url)
            .pool_options(skilj_core::db::PgPoolOptions::new().max_connections(2))
            .bounded_context(bc_name.clone())
            .event_type::<TaggedAccountOpened>()
            .event_type::<TaggedAccountWithdrawn>()
            .projection::<ProtectedProjectionOlder>()
            .projection::<ProtectedRebuildProjectionOlder>()
            .reconciliation_role(external_subject)
            .build()
            .await
            .unwrap();
        let mut kept = report.kept_protections.clone();
        kept.sort();
        assert_eq!(kept, expected);

        let log_text = log.text();
        assert!(
            log_text.contains(&trivial_key) && log_text.contains(&rebuild_key),
            "expected warning logs naming both projections: {log_text}"
        );

        let trivial_stored = db::get_projection(&pool, &bc_name, "ProtectedProjection")
            .await
            .unwrap()
            .unwrap();
        assert_eq!(trivial_stored.requires_capability.as_deref(), Some("staff"));
        assert_eq!(trivial_stored.owner_tag_key.as_deref(), Some("company"));

        let rebuild_stored = db::get_projection(&pool, &bc_name, "ProtectedRebuildProjection")
            .await
            .unwrap()
            .unwrap();
        assert_eq!(rebuild_stored.requires_capability.as_deref(), Some("audit"));
        assert_eq!(rebuild_stored.owner_tag_key.as_deref(), Some("company"));
        assert!(
            db::get_projection_rebuild(
                &pool,
                &bc_name,
                "ProtectedRebuildProjection",
                skilj_core::projections::ProjectionRebuildStatus::Pending,
            )
            .await
            .unwrap()
            .is_some(),
            "expected staged pending rebuild to still be created"
        );
    });
}
