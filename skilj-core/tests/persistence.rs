//! Round-trip tests for `skilj_core::db` - the Postgres persistence layer
//! added propagating `skilj-rest`'s five wired routes (docs/
//! architecture.md §7.2/§7.4). Unlike every other test file in this
//! crate (pure functions, no I/O), these need a real Postgres to run
//! against:
//!
//! - Set `DATABASE_URL` (e.g.
//!   `postgres://postgres:postgres@localhost/skilj_test`) to point at
//!   one you already have running - fastest, and what CI should do.
//! - Otherwise, `test_pool()` falls back to `postgresql_embedded`
//!   (a dev-dependency only - never a real one): it downloads and runs a
//!   real PostgreSQL binary as the current user, no Docker/root needed.
//!   One instance is started per test *binary*, by
//!   `skilj_test_support::database_url` (shared across test functions -
//!   `setup()`/`start()` cost real wall-clock time), whose watchdog stops
//!   it and deletes its data dir once the binary exits, however it exits.
//! - If neither works (no `DATABASE_URL` *and* the embedded download/
//!   start fails - e.g. a sandboxed environment with no egress to fetch
//!   the archive, or missing a system library like `libxml2` the
//!   downloaded binary links against), every test skips itself with a
//!   note on stderr rather than failing, so `cargo test --workspace`
//!   still stays green with no database reachable at all.
//!
//! Every test picks its own random bounded-context name
//! (`generate_token_id()` doubles as a convenient random-string source)
//! rather than truncating shared tables between tests, so tests stay
//! safe to run concurrently against the same database - the same reason
//! `skilj-core`'s own pure-function tests never share mutable state.
#![expect(
    clippy::unwrap_used,
    reason = "integration test helpers; allow-unwrap-in-tests skips only #[test] fns and #[cfg(test)] modules"
)]

use jiff::Timestamp;
use jiff_sqlx::ToSqlx;
use skilj_core::access_control::{
    AccessLevel, CommandToken, DirectCreationToken, EventReadStartPosition, EventReadToken,
    ExternalEventToken, Role, RoleAccessMapping, RoleStatus, TokenStatus,
};
use skilj_core::bootstrap::ContextCreator;
use skilj_core::db::{self, AccessTokenKind, Pool};
use skilj_core::encryption::{InMemoryKeyProvider, KeyService};
use skilj_core::error::SkiljRejection;
use skilj_core::event_store::{
    AckMode, BoundedContext, BoundedContextStatus, CommandType, CursorUpdate, EncryptionKeyStatus,
    Event, EventOrigin, EventType, ReadCursor,
};
use skilj_core::projections::{Projection, ProjectionRebuild, ProjectionRebuildStatus};
use skilj_core::shared::{generate_token_id, generate_token_secret, Metadata, Tag};

/// One `tokio::runtime::Runtime`, shared by every test in this binary via
/// `#[test] fn ... { runtime().block_on(async { ... }) }` rather than
/// `#[tokio::test]`'s own per-function runtime. Required, not a style
/// preference: `sqlx::Pool`'s internal connection-maintenance task is
/// spawned onto whichever runtime is active when the pool is created, and
/// a pool built once (in `provision`, on whichever test happens to run
/// first) and then reused by every other test - see `TEST_DB` below -
/// would otherwise be reused from a *different* runtime than the one it
/// was spawned on every time after the first, which manifests as
/// `sqlx::Error::PoolTimedOut` once enough per-test runtimes have come
/// and gone. Sharing one runtime for the whole binary is the standard fix.
fn runtime() -> &'static tokio::runtime::Runtime {
    static RUNTIME: std::sync::OnceLock<tokio::runtime::Runtime> = std::sync::OnceLock::new();
    RUNTIME.get_or_init(|| {
        tokio::runtime::Runtime::new()
            .expect("failed to build a tokio runtime for persistence tests")
    })
}

/// The shared connection pool. Never read directly outside
/// `provision`/`test_pool`.
struct TestDb {
    pool: Pool,
}

static TEST_DB: tokio::sync::OnceCell<Option<TestDb>> = tokio::sync::OnceCell::const_new();

/// `None` (with a stderr note explaining why) when no database could be
/// reached at all - every test below opens with
/// `let Some(pool) = test_pool().await else { return };`. See this
/// module's own doc comment for the `DATABASE_URL`-then-embedded
/// fallback and why provisioning happens once per test binary, not once
/// per test function.
async fn test_pool() -> Option<Pool> {
    TEST_DB
        .get_or_init(provision)
        .await
        .as_ref()
        .map(|db| db.pool.clone())
}

async fn provision() -> Option<TestDb> {
    let url = skilj_test_support::database_url("skilj_test").await?;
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
    // The admin context and its access trail, which the grant writers
    // that record history (`revoke_role_and_mappings` and friends) append to.
    // A failure here is the code under test failing, so it fails the run.
    let admin = skilj_core::bootstrap::stamp_admin_bounded_context(
        db::get_bounded_context(&pool, skilj_core::bootstrap::ADMIN_BOUNDED_CONTEXT_NAME)
            .await
            .expect("reading the admin bounded context")
            .as_ref(),
        Timestamp::now(),
    );
    if let Some(admin) = admin {
        db::insert_bounded_context(&pool, &admin)
            .await
            .expect("creating the admin bounded context");
    }
    db::ensure_access_trail(&pool)
        .await
        .expect("ensuring the access trail");
    Some(TestDb { pool })
}

fn unique_name(prefix: &str) -> String {
    format!("{prefix}_{}", generate_token_id())
}

/// `Timestamp::now()` truncated to microsecond precision - `TIMESTAMPTZ` is
/// microsecond-precision in Postgres, `jiff::Timestamp::now()` is nanosecond-
/// precision in Rust, so a value built with the latter and compared
/// against what a round-trip through the former hands back never
/// `assert_eq!`s equal otherwise. Not a persistence bug - `db::insert_*`/
/// `db::get_*` round-trip every value exactly as far as Postgres's own
/// column precision allows; this only matters for test fixtures that
/// construct a value in memory and then compare it byte-for-byte against
/// the same value freshly loaded back.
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

async fn seed_event_type(pool: &Pool, bc: &BoundedContext) -> EventType {
    let et = EventType {
        bounded_context: bc.clone(),
        name: unique_name("event_type"),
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

async fn seed_command_type(pool: &Pool, bc: &BoundedContext) -> CommandType {
    let ct = CommandType {
        bounded_context: bc.clone(),
        name: unique_name("command_type"),
        schema: r#"{"properties":{"amount":{"type":"number"}}}"#.to_string(),
        schema_version: 1,
        tag_mappings: Vec::new(),
        owner_tag_key: None,
        sensitive_fields: Vec::new(),
        private_fields: Vec::new(),
        blob_fields: Vec::new(),
        rest_trigger_allowed: true,
    };
    db::upsert_command_type(pool, &ct).await.unwrap();
    ct
}

async fn seed_role(pool: &Pool, superadmin: bool) -> Role {
    let role = Role {
        identity_subject_key: None,
        id: generate_token_id(),
        external_subject: unique_name("subject"),
        name: "Test Role".to_string(),
        superadmin,
        status: RoleStatus::Active,
        created_at: test_now(),
        revoked_at: None,
    };
    db::insert_role(pool, &role).await.unwrap();
    role
}

async fn seed_active_role_access_mapping(
    pool: &Pool,
    role: &Role,
    bc: &BoundedContext,
    level: AccessLevel,
) -> RoleAccessMapping {
    let mapping = RoleAccessMapping {
        role: role.clone(),
        bounded_context: bc.clone(),
        level,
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
    mapping
}

#[test]
fn round_trips_a_system_created_bounded_context() {
    runtime().block_on(async {
        let Some(pool) = test_pool().await else {
            return;
        };
        let bc = seed_bounded_context(&pool).await;

        let loaded = db::get_bounded_context(&pool, &bc.name).await.unwrap();
        assert_eq!(loaded, Some(bc));
    });
}

#[test]
fn round_trips_a_superadmin_created_bounded_context() {
    runtime().block_on(async {
        let Some(pool) = test_pool().await else {
            return;
        };
        let role = Role {
            identity_subject_key: None,
            id: generate_token_id(),
            external_subject: unique_name("subject"),
            name: "Superadmin".to_string(),
            superadmin: true,
            status: RoleStatus::Active,
            created_at: test_now(),
            revoked_at: None,
        };
        let bc = BoundedContext {
            name: unique_name("bc"),
            status: BoundedContextStatus::Active,
            created_at: test_now(),
            created_by: ContextCreator::SuperadminCreator { role: role.clone() },
            template: None,
        };
        db::insert_role(&pool, &role).await.unwrap();
        db::insert_bounded_context(&pool, &bc).await.unwrap();

        let loaded = db::get_bounded_context(&pool, &bc.name).await.unwrap();
        assert_eq!(loaded, Some(bc));
    });
}

#[test]
fn get_bounded_context_is_none_for_an_unknown_name() {
    runtime().block_on(async {
        let Some(pool) = test_pool().await else {
            return;
        };
        let loaded = db::get_bounded_context(&pool, &unique_name("missing"))
            .await
            .unwrap();
        assert_eq!(loaded, None);
    });
}

/// `list_bounded_contexts` - added propagating `skilj-graphql`'s Phase 1
/// admin console (`BoundedContextDirectory`'s `boundedContexts` query,
/// [docs/architecture.md §8](../../docs/architecture.md#open-for-a-future-pass) item 5's own plan). Every context this engine
/// knows of, unfiltered - so two freshly-seeded contexts are both in the
/// returned set, not just the one most recently inserted.
#[test]
fn list_bounded_contexts_includes_every_inserted_context() {
    runtime().block_on(async {
        let Some(pool) = test_pool().await else {
            return;
        };
        let bc_a = seed_bounded_context(&pool).await;
        let bc_b = seed_bounded_context(&pool).await;

        let listed = db::list_bounded_contexts(&pool).await.unwrap();

        assert!(listed.contains(&bc_a));
        assert!(listed.contains(&bc_b));
    });
}

/// The order `list_bounded_contexts` returns is part of its contract, and
/// it is a caller-visible one: `skilj-graphql`'s schema build walks these
/// contexts in order and resolves generated type-name collisions
/// first-wins, so an unordered return let *which* of two colliding
/// projections a caller is served depend on a `HashMap`'s per-process
/// hash seed - and change between two schema builds in one run. This
/// asserts the order rather than the reasoning, because the order is the
/// only part a caller can rely on.
#[test]
fn list_bounded_contexts_returns_them_in_name_order() {
    runtime().block_on(async {
        let Some(pool) = test_pool().await else {
            return;
        };
        // Inserted in an order no name ordering agrees with, and named so
        // that sorted order is neither insertion nor reverse order.
        for name in ["zz_first", "aa_last", "mm_middle"] {
            db::insert_bounded_context(
                &pool,
                &BoundedContext {
                    name: name.to_string(),
                    status: BoundedContextStatus::Active,
                    created_at: test_now(),
                    created_by: ContextCreator::SystemCreator,
                    template: None,
                },
            )
            .await
            .unwrap();
        }

        // Repeated, because the failure mode this pins down was a random
        // seed: one call in one process cannot tell sorted from lucky.
        for _ in 0..8 {
            let listed = db::list_bounded_contexts(&pool).await.unwrap();
            let names: Vec<&str> = listed.iter().map(|bc| bc.name.as_str()).collect();
            let mut sorted = names.clone();
            sorted.sort_unstable();
            assert_eq!(
                names, sorted,
                "list_bounded_contexts must return name order"
            );
        }
    });
}

#[test]
fn round_trips_an_event_type() {
    runtime().block_on(async {
        let Some(pool) = test_pool().await else {
            return;
        };
        let bc = seed_bounded_context(&pool).await;
        let et = seed_event_type(&pool, &bc).await;

        let loaded = db::get_event_type(&pool, &bc.name, &et.name).await.unwrap();
        assert_eq!(loaded, Some(et));
    });
}

#[test]
fn upsert_event_type_updates_in_place() {
    runtime().block_on(async {
        let Some(pool) = test_pool().await else {
            return;
        };
        let bc = seed_bounded_context(&pool).await;
        let mut et = seed_event_type(&pool, &bc).await;

        et.schema_version = 2;
        et.event_read_allowed = false;
        db::upsert_event_type(&pool, &et).await.unwrap();

        let loaded = db::get_event_type(&pool, &bc.name, &et.name).await.unwrap();
        assert_eq!(loaded, Some(et));
    });
}

#[test]
fn next_sequence_starts_at_zero_and_increments() {
    runtime().block_on(async {
        let Some(pool) = test_pool().await else {
            return;
        };
        let bc = seed_bounded_context(&pool).await;

        assert_eq!(db::next_sequence(&pool, &bc.name).await.unwrap(), 0);
        assert_eq!(db::next_sequence(&pool, &bc.name).await.unwrap(), 1);
        assert_eq!(db::next_sequence(&pool, &bc.name).await.unwrap(), 2);
    });
}

#[test]
fn next_sequence_is_independent_per_bounded_context() {
    runtime().block_on(async {
        let Some(pool) = test_pool().await else {
            return;
        };
        let a = seed_bounded_context(&pool).await;
        let b = seed_bounded_context(&pool).await;

        assert_eq!(db::next_sequence(&pool, &a.name).await.unwrap(), 0);
        assert_eq!(db::next_sequence(&pool, &b.name).await.unwrap(), 0);
        assert_eq!(db::next_sequence(&pool, &a.name).await.unwrap(), 1);
    });
}

fn sample_event(bc: &BoundedContext, et: &EventType, sequence: i64, client_id: &str) -> Event {
    Event {
        bounded_context: bc.clone(),
        event_type: et.clone(),
        payload: r#"{"amount":5}"#.to_string(),
        metadata: Metadata {
            r#type: et.name.clone(),
            version: et.schema_version,
            client_id: client_id.to_string(),
            created_at: test_now(),
            correlation_id: None,
            causation_id: None,
        },
        sequence,
        tags: vec![Tag {
            key: "region".to_string(),
            value: Some("eu".to_string()),
        }],
        encryption_keys: Vec::new(),
        origin: EventOrigin::ExternalTriggered {
            source_content: "raw source".to_string(),
            source_context: Some("adapter-1".to_string()),
        },
    }
}

#[test]
fn round_trips_an_externally_triggered_event() {
    runtime().block_on(async {
        let Some(pool) = test_pool().await else {
            return;
        };
        let bc = seed_bounded_context(&pool).await;
        let et = seed_event_type(&pool, &bc).await;
        let event = sample_event(&bc, &et, 0, "adapter-token-id");
        db::insert_event(&pool, &event, None).await.unwrap();

        let loaded = db::list_events(&pool, &bc.name, &et.name).await.unwrap();
        assert_eq!(loaded, vec![event]);
    });
}

#[test]
fn round_trips_a_directly_created_event() {
    runtime().block_on(async {
        let Some(pool) = test_pool().await else {
            return;
        };
        let bc = seed_bounded_context(&pool).await;
        let et = seed_event_type(&pool, &bc).await;
        let event = Event {
            origin: EventOrigin::DirectlyCreated,
            ..sample_event(&bc, &et, 0, "adapter-token-id")
        };
        db::insert_event(&pool, &event, None).await.unwrap();

        let loaded = db::list_events(&pool, &bc.name, &et.name).await.unwrap();
        assert_eq!(loaded, vec![event]);
    });
}

#[test]
fn list_events_is_ordered_by_sequence() {
    runtime().block_on(async {
        let Some(pool) = test_pool().await else {
            return;
        };
        let bc = seed_bounded_context(&pool).await;
        let et = seed_event_type(&pool, &bc).await;
        for seq in [2_i64, 0, 1] {
            db::insert_event(
                &pool,
                &sample_event(&bc, &et, seq, "adapter-token-id"),
                None,
            )
            .await
            .unwrap();
        }

        let loaded = db::list_events(&pool, &bc.name, &et.name).await.unwrap();
        assert_eq!(
            loaded.iter().map(|e| e.sequence).collect::<Vec<_>>(),
            vec![0, 1, 2]
        );
    });
}

#[test]
fn round_trips_an_external_event_token_and_its_kind() {
    runtime().block_on(async {
        let Some(pool) = test_pool().await else {
            return;
        };
        let bc = seed_bounded_context(&pool).await;
        let et = seed_event_type(&pool, &bc).await;
        let token = ExternalEventToken {
            id: generate_token_id(),
            secret: generate_token_secret(),
            status: TokenStatus::Active,
            created_at: test_now(),
            revoked_at: None,
            event_type: et,
            // A real value, not just None - cross-tenant write fix
            // (docs/architecture.md's own write-up of these passes):
            // proves the shared access_tokens.scope column actually
            // round-trips for this kind now too, not only `event_read`.
            scope: Some("acme".into()),
        };
        db::insert_external_event_token(&pool, &token)
            .await
            .unwrap();

        assert_eq!(
            db::access_token_kind(&pool, &token.id).await.unwrap(),
            Some(AccessTokenKind::ExternalEvent)
        );
        let loaded = db::get_external_event_token(&pool, &token.id)
            .await
            .unwrap()
            .unwrap();
        // `secret` is stored hashed (`hash_secret`), never round-tripped as
        // the plaintext it was inserted with - see AccessToken.secret.
        assert_eq!(
            loaded.secret,
            skilj_core::shared::hash_secret(&token.secret)
        );
        assert_eq!(
            loaded,
            ExternalEventToken {
                secret: loaded.secret.clone(),
                ..token
            }
        );
    });
}

#[test]
fn round_trips_a_direct_creation_token() {
    runtime().block_on(async {
        let Some(pool) = test_pool().await else {
            return;
        };
        let bc = seed_bounded_context(&pool).await;
        let et = seed_event_type(&pool, &bc).await;
        let token = DirectCreationToken {
            id: generate_token_id(),
            secret: generate_token_secret(),
            status: TokenStatus::Active,
            created_at: test_now(),
            revoked_at: None,
            event_type: et,
            scope: None,
        };
        db::insert_direct_creation_token(&pool, &token)
            .await
            .unwrap();

        assert_eq!(
            db::access_token_kind(&pool, &token.id).await.unwrap(),
            Some(AccessTokenKind::DirectCreation)
        );
        let loaded = db::get_direct_creation_token(&pool, &token.id)
            .await
            .unwrap()
            .unwrap();
        // See `round_trips_an_external_event_token_and_its_kind` - `secret`
        // is stored hashed, not round-tripped as the plaintext it was
        // inserted with.
        assert_eq!(
            loaded.secret,
            skilj_core::shared::hash_secret(&token.secret)
        );
        assert_eq!(
            loaded,
            DirectCreationToken {
                secret: loaded.secret.clone(),
                ..token
            }
        );
    });
}

/// No prior round-trip test existed for `CommandToken` at all - this is
/// new coverage, not just a scope addition, for `insert_command_token`/
/// `get_command_token` (the write-side pass changed both: `scope` joined
/// `insert_command_token`'s own hand-written `INSERT`, which previously
/// wrote no `scope` column at all, unlike the three `insert_access_token_row`-
/// backed kinds - see `insert_command_token`'s own doc comment for why
/// it stays hand-written).
#[test]
fn round_trips_a_command_token() {
    runtime().block_on(async {
        let Some(pool) = test_pool().await else {
            return;
        };
        let bc = seed_bounded_context(&pool).await;
        let ct = seed_command_type(&pool, &bc).await;
        let token = CommandToken {
            id: generate_token_id(),
            secret: generate_token_secret(),
            status: TokenStatus::Active,
            created_at: test_now(),
            revoked_at: None,
            command_type: ct,
            scope: Some("acme".into()),
        };
        db::insert_command_token(&pool, &token).await.unwrap();

        assert_eq!(
            db::access_token_kind(&pool, &token.id).await.unwrap(),
            Some(AccessTokenKind::Command)
        );
        let loaded = db::get_command_token(&pool, &token.id)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(
            loaded.secret,
            skilj_core::shared::hash_secret(&token.secret)
        );
        assert_eq!(
            loaded,
            CommandToken {
                secret: loaded.secret.clone(),
                ..token
            }
        );
    });
}

/// docs/architecture.md §199: which bounded context holds a token is
/// remembered after its first read, but only the location - a token
/// revoked after that reads as revoked, and once its bounded context is
/// hard-deleted, as gone.
#[test]
fn a_remembered_token_location_never_hides_a_revocation_or_a_deletion() {
    runtime().block_on(async {
        let Some(pool) = test_pool().await else {
            return;
        };
        let bc = seed_bounded_context(&pool).await;
        let ct = seed_command_type(&pool, &bc).await;
        let token = CommandToken {
            id: generate_token_id(),
            secret: generate_token_secret(),
            status: TokenStatus::Active,
            created_at: test_now(),
            revoked_at: None,
            command_type: ct,
            scope: None,
        };
        db::insert_command_token(&pool, &token).await.unwrap();
        let first = db::get_command_token(&pool, &token.id)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(first.status, TokenStatus::Active);

        db::revoke_access_token(&pool, &token.id, test_now())
            .await
            .unwrap();
        let revoked = db::get_command_token(&pool, &token.id)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(revoked.status, TokenStatus::Revoked);

        db::hard_delete_bounded_context(&pool, &bc.name)
            .await
            .unwrap();
        assert_eq!(db::get_command_token(&pool, &token.id).await.unwrap(), None);
    });
}

#[test]
fn round_trips_a_revoked_event_read_token() {
    runtime().block_on(async {
        let Some(pool) = test_pool().await else {
            return;
        };
        let bc = seed_bounded_context(&pool).await;
        let et = seed_event_type(&pool, &bc).await;
        let now = test_now();
        let token = EventReadToken {
            id: generate_token_id(),
            secret: generate_token_secret(),
            status: TokenStatus::Revoked,
            created_at: now,
            revoked_at: Some(now),
            event_type: et,
            scope: None,
            start_from: EventReadStartPosition::Beginning,
            start_at_sequence: None,
            start_at_time: None,
        };
        db::insert_event_read_token(&pool, &token).await.unwrap();

        assert_eq!(
            db::access_token_kind(&pool, &token.id).await.unwrap(),
            Some(AccessTokenKind::EventRead)
        );
        let loaded = db::get_event_read_token(&pool, &token.id)
            .await
            .unwrap()
            .unwrap();
        // See `round_trips_an_external_event_token_and_its_kind` - `secret`
        // is stored hashed, not round-tripped as the plaintext it was
        // inserted with.
        assert_eq!(
            loaded.secret,
            skilj_core::shared::hash_secret(&token.secret)
        );
        assert_eq!(
            loaded,
            EventReadToken {
                secret: loaded.secret.clone(),
                ..token
            }
        );
    });
}

/// The 401-vs-403 distinction `skilj-rest`'s auth layer relies on
/// (`AccessTokenKind`'s own doc comment): a lookup under the wrong
/// getter returns `None`, not the row - `get_direct_creation_token`
/// must not hand back a token that's actually kind `external_event`.
#[test]
fn getting_a_token_by_the_wrong_kind_returns_none() {
    runtime().block_on(async {
        let Some(pool) = test_pool().await else {
            return;
        };
        let bc = seed_bounded_context(&pool).await;
        let et = seed_event_type(&pool, &bc).await;
        let token = ExternalEventToken {
            id: generate_token_id(),
            secret: generate_token_secret(),
            status: TokenStatus::Active,
            created_at: test_now(),
            revoked_at: None,
            event_type: et,
            scope: None,
        };
        db::insert_external_event_token(&pool, &token)
            .await
            .unwrap();

        assert_eq!(
            db::get_direct_creation_token(&pool, &token.id)
                .await
                .unwrap(),
            None
        );
        assert_eq!(
            db::get_event_read_token(&pool, &token.id).await.unwrap(),
            None
        );
    });
}

#[test]
fn access_token_kind_is_none_for_an_unknown_id() {
    runtime().block_on(async {
        let Some(pool) = test_pool().await else {
            return;
        };
        assert_eq!(
            db::access_token_kind(&pool, &generate_token_id())
                .await
                .unwrap(),
            None
        );
    });
}

#[test]
fn read_cursor_is_none_before_the_first_consume() {
    runtime().block_on(async {
        let Some(pool) = test_pool().await else {
            return;
        };
        let bc = seed_bounded_context(&pool).await;
        let et = seed_event_type(&pool, &bc).await;
        let token = EventReadToken {
            id: generate_token_id(),
            secret: generate_token_secret(),
            status: TokenStatus::Active,
            created_at: test_now(),
            revoked_at: None,
            event_type: et,
            scope: None,
            start_from: EventReadStartPosition::Beginning,
            start_at_sequence: None,
            start_at_time: None,
        };
        db::insert_event_read_token(&pool, &token).await.unwrap();

        assert_eq!(db::get_read_cursor(&pool, &token).await.unwrap(), None);
    });
}

#[test]
fn apply_cursor_update_created_then_advanced_round_trips() {
    runtime().block_on(async {
        let Some(pool) = test_pool().await else {
            return;
        };
        let bc = seed_bounded_context(&pool).await;
        let et = seed_event_type(&pool, &bc).await;
        let token = EventReadToken {
            id: generate_token_id(),
            secret: generate_token_secret(),
            status: TokenStatus::Active,
            created_at: test_now(),
            revoked_at: None,
            event_type: et,
            scope: None,
            start_from: EventReadStartPosition::Beginning,
            start_at_sequence: None,
            start_at_time: None,
        };
        db::insert_event_read_token(&pool, &token).await.unwrap();

        let created_at = test_now();
        let created = CursorUpdate::Created(Box::new(ReadCursor {
            token: token.clone(),
            ack_mode: AckMode::AutoAdvance,
            sequence: 0,
            updated_at: created_at,
            checked_out_at: None,
        }));
        db::apply_cursor_update(&pool, &token, &created)
            .await
            .unwrap();
        let loaded = db::get_read_cursor(&pool, &token).await.unwrap().unwrap();
        assert_eq!(loaded.sequence, 0);
        assert_eq!(loaded.ack_mode, AckMode::AutoAdvance);
        assert_eq!(loaded.checked_out_at, None);

        let advanced_at = test_now();
        let advanced = CursorUpdate::Advanced {
            sequence: 5,
            updated_at: advanced_at,
        };
        db::apply_cursor_update(&pool, &token, &advanced)
            .await
            .unwrap();
        let loaded = db::get_read_cursor(&pool, &token).await.unwrap().unwrap();
        assert_eq!(loaded.sequence, 5);
        // ack_mode isn't part of an Advanced update - it stays whatever
        // Created it with, per ReadCursor's own 1:1-with-a-token shape.
        assert_eq!(loaded.ack_mode, AckMode::AutoAdvance);
    });
}

/// issue #25's investigation (docs/architecture.md §53) -
/// `CursorUpdate::Claimed` round-trips through `apply_cursor_update`
/// without touching `sequence`/`updated_at`, the same "a claim alone
/// never moves the cursor's own position" guarantee
/// `event_store::consume_events`' own doc comment describes.
#[test]
fn apply_cursor_update_claimed_round_trips_without_moving_sequence() {
    runtime().block_on(async {
        let Some(pool) = test_pool().await else {
            return;
        };
        let bc = seed_bounded_context(&pool).await;
        let et = seed_event_type(&pool, &bc).await;
        let token = EventReadToken {
            id: generate_token_id(),
            secret: generate_token_secret(),
            status: TokenStatus::Active,
            created_at: test_now(),
            revoked_at: None,
            event_type: et,
            scope: None,
            start_from: EventReadStartPosition::Beginning,
            start_at_sequence: None,
            start_at_time: None,
        };
        db::insert_event_read_token(&pool, &token).await.unwrap();
        db::apply_cursor_update(
            &pool,
            &token,
            &CursorUpdate::Created(Box::new(ReadCursor {
                token: token.clone(),
                ack_mode: AckMode::ManualAck,
                sequence: 3,
                updated_at: test_now(),
                checked_out_at: None,
            })),
        )
        .await
        .unwrap();

        let claimed_at = test_now();
        db::apply_cursor_update(
            &pool,
            &token,
            &CursorUpdate::Claimed {
                checked_out_at: claimed_at,
            },
        )
        .await
        .unwrap();

        let loaded = db::get_read_cursor(&pool, &token).await.unwrap().unwrap();
        assert_eq!(loaded.sequence, 3, "a claim alone must not move sequence");
        assert_eq!(loaded.checked_out_at, Some(claimed_at));
    });
}

#[test]
fn record_acknowledgement_moves_the_cursor() {
    runtime().block_on(async {
        let Some(pool) = test_pool().await else {
            return;
        };
        let bc = seed_bounded_context(&pool).await;
        let et = seed_event_type(&pool, &bc).await;
        let token = EventReadToken {
            id: generate_token_id(),
            secret: generate_token_secret(),
            status: TokenStatus::Active,
            created_at: test_now(),
            revoked_at: None,
            event_type: et,
            scope: None,
            start_from: EventReadStartPosition::Beginning,
            start_at_sequence: None,
            start_at_time: None,
        };
        db::insert_event_read_token(&pool, &token).await.unwrap();
        db::apply_cursor_update(
            &pool,
            &token,
            &CursorUpdate::Created(Box::new(ReadCursor {
                token: token.clone(),
                ack_mode: AckMode::ManualAck,
                sequence: -1,
                updated_at: test_now(),
                checked_out_at: None,
            })),
        )
        .await
        .unwrap();
        // issue #25's investigation (docs/architecture.md §53) -
        // a live claim, so the assertion below actually proves
        // `record_acknowledgement` clears it rather than it having never
        // been set in the first place.
        db::apply_cursor_update(
            &pool,
            &token,
            &CursorUpdate::Claimed {
                checked_out_at: test_now(),
            },
        )
        .await
        .unwrap();

        let ack_at = test_now();
        db::record_acknowledgement(&pool, &token, 3, ack_at)
            .await
            .unwrap();

        let loaded = db::get_read_cursor(&pool, &token).await.unwrap().unwrap();
        assert_eq!(loaded.sequence, 3);
        assert_eq!(loaded.ack_mode, AckMode::ManualAck);
        assert_eq!(
            loaded.checked_out_at, None,
            "AcknowledgeEvents must clear any live claim unconditionally"
        );
    });
}

#[test]
fn round_trips_a_role() {
    runtime().block_on(async {
        let Some(pool) = test_pool().await else {
            return;
        };
        let role = seed_role(&pool, false).await;

        let loaded = db::get_role(&pool, &role.id).await.unwrap();
        assert_eq!(loaded, Some(role));
    });
}

#[test]
fn get_role_is_none_for_an_unknown_id() {
    runtime().block_on(async {
        let Some(pool) = test_pool().await else {
            return;
        };
        let loaded = db::get_role(&pool, &generate_token_id()).await.unwrap();
        assert_eq!(loaded, None);
    });
}

#[test]
fn list_roles_includes_every_inserted_role() {
    runtime().block_on(async {
        let Some(pool) = test_pool().await else {
            return;
        };
        let role = seed_role(&pool, true).await;

        let loaded = db::list_roles(&pool).await.unwrap();
        // A `contains` check, not exact equality - other tests running
        // concurrently against the same database insert their own roles
        // too (see this file's own doc comment on why every test uses a
        // random name rather than assuming exclusive access).
        assert!(loaded.contains(&role));
    });
}

/// `db::active_roles_by_external_subject` (docs/architecture.md §110):
/// authentication's lookup returns the one active Role claiming a
/// subject - not a revoked Role that once claimed it, not anyone else.
#[test]
fn active_roles_by_external_subject_returns_only_the_active_claimant() {
    runtime().block_on(async {
        let Some(pool) = test_pool().await else {
            return;
        };
        let former = seed_role(&pool, false).await;
        db::update_role(
            &pool,
            &Role {
                status: RoleStatus::Revoked,
                revoked_at: Some(test_now()),
                ..former.clone()
            },
        )
        .await
        .unwrap();
        let current = Role {
            id: generate_token_id(),
            ..former.clone()
        };
        db::insert_role(&pool, &current).await.unwrap();
        seed_role(&pool, false).await;

        let found = db::active_roles_by_external_subject(&pool, &former.external_subject)
            .await
            .unwrap();
        assert_eq!(found, vec![current]);

        let none = db::active_roles_by_external_subject(&pool, &unique_name("subject"))
            .await
            .unwrap();
        assert!(none.is_empty());
    });
}

#[test]
fn update_role_persists_a_revocation() {
    runtime().block_on(async {
        let Some(pool) = test_pool().await else {
            return;
        };
        let role = seed_role(&pool, false).await;

        let revoked_at = test_now();
        let revoked = Role {
            status: RoleStatus::Revoked,
            revoked_at: Some(revoked_at),
            ..role
        };
        db::update_role(&pool, &revoked).await.unwrap();

        let loaded = db::get_role(&pool, &revoked.id).await.unwrap();
        assert_eq!(loaded, Some(revoked));
    });
}

/// `db::revoke_role_and_mappings` - the drift audit's P4 batch fix:
/// `RevokeRole`'s own role-update-plus-mapping-cascade used to run as
/// separate autocommit statements; this proves the real, single-call
/// replacement leaves every active mapping revoked alongside the role
/// itself, in the one call `access_management.rs::revoke_role_field` now
/// makes instead of its own hand-rolled loop.
#[test]
fn revoke_role_and_mappings_revokes_the_role_and_every_active_mapping_together() {
    runtime().block_on(async {
        let Some(pool) = test_pool().await else {
            return;
        };
        let role = seed_role(&pool, false).await;
        let bc_a = seed_bounded_context(&pool).await;
        let bc_b = seed_bounded_context(&pool).await;
        seed_active_role_access_mapping(&pool, &role, &bc_a, AccessLevel::Admin).await;
        seed_active_role_access_mapping(&pool, &role, &bc_b, AccessLevel::Write).await;

        let revoked_at = test_now();
        let revoked_role = Role {
            status: RoleStatus::Revoked,
            revoked_at: Some(revoked_at),
            ..role.clone()
        };

        let mut revoked_contexts = db::revoke_role_and_mappings(&pool, &revoked_role, &role.id)
            .await
            .unwrap();
        revoked_contexts.sort();
        let mut expected_contexts = vec![bc_a.name.clone(), bc_b.name.clone()];
        expected_contexts.sort();
        assert_eq!(revoked_contexts, expected_contexts);

        let loaded_role = db::get_role(&pool, &role.id).await.unwrap();
        assert_eq!(loaded_role, Some(revoked_role));
        for bc in [&bc_a, &bc_b] {
            let loaded_mapping = db::get_active_role_access_mapping(&pool, &role.id, &bc.name)
                .await
                .unwrap();
            assert_eq!(
                loaded_mapping, None,
                "mapping for {:?} must no longer be active",
                bc.name
            );
        }
    });
}

#[test]
fn round_trips_an_active_role_access_mapping() {
    runtime().block_on(async {
        let Some(pool) = test_pool().await else {
            return;
        };
        let role = seed_role(&pool, false).await;
        let bc = seed_bounded_context(&pool).await;
        let mapping = seed_active_role_access_mapping(&pool, &role, &bc, AccessLevel::Admin).await;

        let loaded = db::get_active_role_access_mapping(&pool, &role.id, &bc.name)
            .await
            .unwrap();
        assert_eq!(loaded, Some(mapping));
    });
}

#[test]
fn a_projections_required_capability_round_trips_and_can_be_set_alone() {
    runtime().block_on(async {
        let Some(pool) = test_pool().await else {
            return;
        };
        let bc = seed_bounded_context(&pool).await;
        let et = seed_event_type(&pool, &bc).await;
        let mut projection = Projection {
            bounded_context: bc.clone(),
            name: unique_name("projection"),
            schema: "{}".to_string(),
            schema_version: 1,
            consumed_event_types: vec![et],
            sync: false,
            caught_up_to: None,
            owner_tag_key: Some("company".into()),
            requires_capability: Some("staff".to_string()),
        };
        db::upsert_projection(&pool, &projection).await.unwrap();
        let read = db::get_projection(&pool, &bc.name, &projection.name)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(read.requires_capability.as_deref(), Some("staff"));
        assert_eq!(read.owner_tag_key.as_deref(), Some("company"));
        let listed = db::list_projections_for_bounded_context(&pool, &bc.name)
            .await
            .unwrap();
        assert_eq!(listed[0].requires_capability.as_deref(), Some("staff"));

        // Set on its own, as a re-registration that stages a rebuild does.
        db::set_projection_requires_capability(&pool, &bc.name, &projection.name, Some("audit"))
            .await
            .unwrap();
        let read = db::get_projection(&pool, &bc.name, &projection.name)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(read.requires_capability.as_deref(), Some("audit"));
        assert_eq!(read.schema_version, 1);

        db::set_projection_owner_tag_key(&pool, &bc.name, &projection.name, Some("tenant"))
            .await
            .unwrap();
        let updated = db::get_projection(&pool, &bc.name, &projection.name)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(updated.owner_tag_key.as_deref(), Some("tenant"));
        assert_eq!(updated.schema_version, 1);
        assert!(db::get_projection_rebuild(
            &pool,
            &bc.name,
            &projection.name,
            ProjectionRebuildStatus::Pending
        )
        .await
        .unwrap()
        .is_none());

        projection.requires_capability = None;
        db::upsert_projection(&pool, &projection).await.unwrap();
        let read = db::get_projection(&pool, &bc.name, &projection.name)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(read.requires_capability, None);
    });
}

#[test]
fn capabilities_and_delegable_round_trip_and_default_to_empty() {
    runtime().block_on(async {
        let Some(pool) = test_pool().await else {
            return;
        };
        let bc = seed_bounded_context(&pool).await;
        let role = seed_role(&pool, false).await;
        let plain = seed_active_role_access_mapping(&pool, &role, &bc, AccessLevel::Admin).await;
        let read = db::get_active_role_access_mapping(&pool, &role.id, &bc.name)
            .await
            .unwrap()
            .unwrap();
        assert!(read.capabilities.is_empty() && read.delegable.is_empty());
        assert_eq!(read, plain);

        let role2 = seed_role(&pool, false).await;
        let mut with = plain.clone();
        with.role = role2.clone();
        with.capabilities = ["staff".to_string(), "audit".to_string()].into();
        with.delegable = ["staff".to_string()].into();
        db::insert_role_access_mapping(&pool, &with).await.unwrap();
        let read = db::get_active_role_access_mapping(&pool, &role2.id, &bc.name)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(read.capabilities, with.capabilities);
        assert_eq!(read.delegable, with.delegable);
    });
}

#[test]
fn adding_and_removing_a_capability_is_atomic_and_bounded() {
    runtime().block_on(async {
        let Some(pool) = test_pool().await else {
            return;
        };
        let bc = seed_bounded_context(&pool).await;
        let role = seed_role(&pool, false).await;
        seed_active_role_access_mapping(&pool, &role, &bc, AccessLevel::Write).await;
        let held = |pool: Pool, role_id: String, bc_name: String| async move {
            db::get_active_role_access_mapping(&pool, &role_id, &bc_name)
                .await
                .unwrap()
                .unwrap()
                .capabilities
        };

        assert!(
            db::add_mapping_capability(&pool, &role.id, &bc.name, "staff")
                .await
                .unwrap()
        );
        // Already held: nothing changes.
        assert!(
            !db::add_mapping_capability(&pool, &role.id, &bc.name, "staff")
                .await
                .unwrap()
        );
        assert_eq!(
            held(pool.clone(), role.id.clone(), bc.name.clone()).await,
            ["staff".to_string()].into()
        );

        // Concurrent adds of the same name: exactly one wins.
        let results = futures_util::future::join_all((0..8).map(|_| {
            let pool = pool.clone();
            let (r, b) = (role.id.clone(), bc.name.clone());
            async move {
                db::add_mapping_capability(&pool, &r, &b, "audit")
                    .await
                    .unwrap()
            }
        }))
        .await;
        assert_eq!(results.iter().filter(|won| **won).count(), 1);

        // The limit holds under concurrency too: 2 held, 14 more fit.
        let results = futures_util::future::join_all((0..30).map(|i| {
            let pool = pool.clone();
            let (r, b) = (role.id.clone(), bc.name.clone());
            async move {
                db::add_mapping_capability(&pool, &r, &b, &format!("c{i}"))
                    .await
                    .unwrap()
            }
        }))
        .await;
        assert_eq!(results.iter().filter(|won| **won).count(), 14);
        assert_eq!(
            held(pool.clone(), role.id.clone(), bc.name.clone())
                .await
                .len(),
            db::MAX_CAPABILITIES_PER_MAPPING
        );

        assert!(
            db::remove_mapping_capability(&pool, &role.id, &bc.name, "staff")
                .await
                .unwrap()
        );
        assert!(
            !db::remove_mapping_capability(&pool, &role.id, &bc.name, "staff")
                .await
                .unwrap()
        );
    });
}

#[test]
fn capability_changes_and_delegable_touch_only_an_active_mapping() {
    runtime().block_on(async {
        let Some(pool) = test_pool().await else {
            return;
        };
        let bc = seed_bounded_context(&pool).await;
        let role = seed_role(&pool, false).await;
        seed_active_role_access_mapping(&pool, &role, &bc, AccessLevel::Admin).await;
        let names: std::collections::BTreeSet<String> = ["staff".to_string()].into();
        assert!(db::set_mapping_delegable(&pool, &role.id, &bc.name, &names)
            .await
            .unwrap());

        db::revoke_active_role_access_mapping(&pool, &role.id, &bc.name, Timestamp::now())
            .await
            .unwrap();
        assert!(
            !db::add_mapping_capability(&pool, &role.id, &bc.name, "staff")
                .await
                .unwrap()
        );
        assert!(
            !db::set_mapping_delegable(&pool, &role.id, &bc.name, &names)
                .await
                .unwrap()
        );
    });
}

#[test]
fn get_active_role_access_mapping_is_none_when_no_mapping_exists() {
    runtime().block_on(async {
        let Some(pool) = test_pool().await else {
            return;
        };
        let role = seed_role(&pool, false).await;
        let bc = seed_bounded_context(&pool).await;

        let loaded = db::get_active_role_access_mapping(&pool, &role.id, &bc.name)
            .await
            .unwrap();
        assert_eq!(loaded, None);
    });
}

#[test]
fn get_active_role_access_mapping_is_none_after_revocation() {
    runtime().block_on(async {
        let Some(pool) = test_pool().await else {
            return;
        };
        let role = seed_role(&pool, false).await;
        let bc = seed_bounded_context(&pool).await;
        seed_active_role_access_mapping(&pool, &role, &bc, AccessLevel::Write).await;

        db::revoke_active_role_access_mapping(&pool, &role.id, &bc.name, test_now())
            .await
            .unwrap();

        let loaded = db::get_active_role_access_mapping(&pool, &role.id, &bc.name)
            .await
            .unwrap();
        assert_eq!(loaded, None);
    });
}

#[test]
fn revoke_active_role_access_mapping_is_a_noop_when_none_is_active() {
    runtime().block_on(async {
        let Some(pool) = test_pool().await else {
            return;
        };
        let role = seed_role(&pool, false).await;
        let bc = seed_bounded_context(&pool).await;

        // No mapping exists at all yet - revoking should affect zero rows,
        // not error.
        db::revoke_active_role_access_mapping(&pool, &role.id, &bc.name, test_now())
            .await
            .unwrap();

        let loaded = db::get_active_role_access_mapping(&pool, &role.id, &bc.name)
            .await
            .unwrap();
        assert_eq!(loaded, None);
    });
}

#[test]
fn list_role_access_mappings_includes_active_and_revoked() {
    runtime().block_on(async {
        let Some(pool) = test_pool().await else {
            return;
        };
        let role = seed_role(&pool, false).await;
        let bc_active = seed_bounded_context(&pool).await;
        let bc_revoked = seed_bounded_context(&pool).await;
        let active =
            seed_active_role_access_mapping(&pool, &role, &bc_active, AccessLevel::Read).await;
        seed_active_role_access_mapping(&pool, &role, &bc_revoked, AccessLevel::Write).await;
        let revoked_at = test_now();
        db::revoke_active_role_access_mapping(&pool, &role.id, &bc_revoked.name, revoked_at)
            .await
            .unwrap();

        let loaded = db::list_role_access_mappings(&pool).await.unwrap();
        assert!(loaded.contains(&active));
        assert!(loaded.iter().any(|m| {
            m.role == role
                && m.bounded_context == bc_revoked
                && m.status == RoleStatus::Revoked
                && m.revoked_at == Some(revoked_at)
        }));
    });
}

#[test]
fn list_active_role_access_mappings_for_role_excludes_other_roles_and_revoked() {
    runtime().block_on(async {
        let Some(pool) = test_pool().await else {
            return;
        };
        let role_a = seed_role(&pool, false).await;
        let role_b = seed_role(&pool, false).await;
        let bc_a = seed_bounded_context(&pool).await;
        let bc_b = seed_bounded_context(&pool).await;
        let active =
            seed_active_role_access_mapping(&pool, &role_a, &bc_a, AccessLevel::Admin).await;
        seed_active_role_access_mapping(&pool, &role_a, &bc_b, AccessLevel::Read).await;
        db::revoke_active_role_access_mapping(&pool, &role_a.id, &bc_b.name, test_now())
            .await
            .unwrap();
        seed_active_role_access_mapping(&pool, &role_b, &bc_a, AccessLevel::Write).await;

        let loaded = db::list_active_role_access_mappings_for_role(&pool, &role_a.id)
            .await
            .unwrap();
        assert_eq!(loaded, vec![active]);
    });
}

#[test]
fn round_trips_a_command_type() {
    runtime().block_on(async {
        let Some(pool) = test_pool().await else {
            return;
        };
        let bc = seed_bounded_context(&pool).await;
        let ct = seed_command_type(&pool, &bc).await;

        let loaded = db::get_command_type(&pool, &bc.name, &ct.name)
            .await
            .unwrap();
        assert_eq!(loaded, Some(ct));
    });
}

#[test]
fn get_command_type_is_none_for_an_unknown_name() {
    runtime().block_on(async {
        let Some(pool) = test_pool().await else {
            return;
        };
        let bc = seed_bounded_context(&pool).await;

        let loaded = db::get_command_type(&pool, &bc.name, &unique_name("missing"))
            .await
            .unwrap();
        assert_eq!(loaded, None);
    });
}

/// Waits until a backend is waiting on a lock: the one with process id
/// `pid`, or else one whose statement is exactly `query` (only short
/// statements: `pg_stat_activity` keeps the first 1024 bytes). Gives up
/// after about 30 seconds: the wait can sit behind another test's deletion
/// queued on `roles`, which a loaded machine can make slow.
async fn wait_until_blocked(pool: &Pool, pid: Option<i32>, query: Option<&str>) -> i32 {
    for attempt in 0.. {
        let waiting: Option<(i32,)> = sqlx::query_as(
            "SELECT pid FROM pg_stat_activity WHERE wait_event_type = 'Lock' \
             AND ($1::int IS NULL OR pid = $1) AND ($2::text IS NULL OR query = $2)",
        )
        .bind(pid)
        .bind(query)
        .fetch_optional(pool)
        .await
        .unwrap();
        if let Some((pid,)) = waiting {
            return pid;
        }
        if attempt >= 3000 {
            let waiting: Vec<(i32, String)> = sqlx::query_as(
                "SELECT pid, query FROM pg_stat_activity WHERE wait_event_type = 'Lock'",
            )
            .fetch_all(pool)
            .await
            .unwrap();
            panic!("{pid:?} / {query:?} never waited on a lock; waiting: {waiting:?}");
        }
        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
    }
    unreachable!()
}

/// A pool of one connection to the test database, and that connection's
/// process id, so a test can tell when a call made through it waits.
async fn single_connection_pool(pool: &Pool) -> (Pool, i32) {
    let single = sqlx::postgres::PgPoolOptions::new()
        .max_connections(1)
        .min_connections(1)
        .idle_timeout(None)
        .max_lifetime(None)
        .connect_with((*pool.connect_options()).clone())
        .await
        .unwrap();
    let (pid,): (i32,) = sqlx::query_as("SELECT pg_backend_pid()")
        .fetch_one(&single)
        .await
        .unwrap();
    (single, pid)
}

/// Serializes tests that intentionally hold locks on `public.roles` across
/// awaits so two deletion-lock tests cannot form a 3-party lock-queue cycle
/// invisible to Postgres's deadlock detector.
static ROLES_LOCK_SERIAL: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

/// Waits until `pid` is blocked on a row lock inside `public.bounded_contexts`
/// (holding a granted lock on that relation while waiting on `Lock`), rather
/// than returning early if `pid` is queued behind another test on `public.roles`.
async fn wait_until_blocked_on_bounded_contexts_row(pool: &Pool, pid: i32) {
    for attempt in 0.. {
        let waiting: Option<(i32,)> = sqlx::query_as(
            "SELECT a.pid FROM pg_stat_activity a \
             WHERE a.pid = $1 AND a.wait_event_type = 'Lock' \
               AND EXISTS ( \
                   SELECT 1 FROM pg_locks l \
                   WHERE l.pid = a.pid \
                     AND l.relation = 'public.bounded_contexts'::regclass \
                     AND l.granted \
               )",
        )
        .bind(pid)
        .fetch_optional(pool)
        .await
        .unwrap();
        if waiting.is_some() {
            return;
        }
        if attempt >= 3000 {
            let waiting: Vec<(i32, String)> = sqlx::query_as(
                "SELECT pid, query FROM pg_stat_activity WHERE wait_event_type = 'Lock'",
            )
            .fetch_all(pool)
            .await
            .unwrap();
            panic!(
                "pid {pid} never waited on a public.bounded_contexts row lock; waiting: {waiting:?}"
            );
        }
        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
    }
}

/// `DROP SCHEMA ... CASCADE` locks the bounded context's tables, then
/// `public.roles` for the foreign keys into it. `get_command_type` once
/// locked `roles` before the context's `command_types`, so a command
/// submitted while its bounded context was deleted could deadlock with the
/// deletion (docs/architecture.md §251). The deletion's locks are taken
/// here by hand, in the drop's order, so the cycle forms or doesn't the
/// moment the second one is asked for, whatever the timing.
#[test]
fn a_command_type_lookup_does_not_deadlock_with_deleting_its_context() {
    runtime().block_on(async {
        let Some(pool) = test_pool().await else {
            return;
        };
        let _roles_serial = ROLES_LOCK_SERIAL.lock().await;
        let bc = seed_bounded_context(&pool).await;
        let ct = seed_command_type(&pool, &bc).await;
        let schema = format!("\"bc_{}\"", bc.name);

        // Each side on a connection of its own, opened before anything is
        // locked: while a deletion waits on `roles`, other tests' statements
        // on `roles` queue behind it holding the shared pool's connections.
        let (control, _) = single_connection_pool(&pool).await;
        let (deletion_pool, _) = single_connection_pool(&pool).await;
        let (lookup_pool, lookup_pid) = single_connection_pool(&pool).await;
        let lookup_pool_close = lookup_pool.clone();
        let mut deletion = deletion_pool.begin().await.unwrap();
        sqlx::query(sqlx::AssertSqlSafe(format!(
            "LOCK TABLE {schema}.command_types IN ACCESS EXCLUSIVE MODE"
        )))
        .execute(&mut *deletion)
        .await
        .unwrap();

        let lookup = tokio::spawn({
            let bc = bc.name.clone();
            let ct = ct.name.clone();
            async move { db::get_command_type(&lookup_pool, &bc, &ct).await }
        });
        wait_until_blocked(&control, Some(lookup_pid), None).await;

        sqlx::query("LOCK TABLE public.roles IN ACCESS EXCLUSIVE MODE")
            .execute(&mut *deletion)
            .await
            .expect("the deletion deadlocked with the lookup");
        sqlx::query(sqlx::AssertSqlSafe(format!("DROP SCHEMA {schema} CASCADE")))
            .execute(&mut *deletion)
            .await
            .unwrap();
        sqlx::query("DELETE FROM bounded_contexts WHERE name = $1")
            .bind(&bc.name)
            .execute(&mut *deletion)
            .await
            .unwrap();
        skilj_core::db::commit(deletion).await.unwrap();

        let loaded = lookup
            .await
            .unwrap()
            .expect("the lookup deadlocked with the deletion");
        assert_eq!(loaded, None, "a deleted context has no command type");
        lookup_pool_close.close().await;
        deletion_pool.close().await;
        control.close().await;
    });
}

/// The same race against the real `hard_delete_bounded_context`: held at
/// its `roles` lock (by a transaction reading `roles`) after it has the
/// context's tables, then a lookup arrives. The lookup waits for the
/// deletion and then reads as no such command type.
#[test]
fn a_command_type_lookup_during_a_deletion_reads_as_missing() {
    runtime().block_on(async {
        let Some(pool) = test_pool().await else {
            return;
        };
        let _roles_serial = ROLES_LOCK_SERIAL.lock().await;
        let bc = seed_bounded_context(&pool).await;
        let ct = seed_command_type(&pool, &bc).await;
        let schema = format!("\"bc_{}\"", bc.name);

        // Each side on a connection of its own, as above.
        let (control, _) = single_connection_pool(&pool).await;
        let (reader_pool, _) = single_connection_pool(&pool).await;
        let (deletion_pool, _) = single_connection_pool(&pool).await;
        let deletion_pool_close = deletion_pool.clone();
        let (lookup_pool, lookup_pid) = single_connection_pool(&pool).await;
        let lookup_pool_close = lookup_pool.clone();
        let mut reader = reader_pool.begin().await.unwrap();
        sqlx::query("SELECT count(*) FROM public.roles")
            .execute(&mut *reader)
            .await
            .unwrap();

        let deletion = tokio::spawn({
            let bc = bc.name.clone();
            async move { db::hard_delete_bounded_context(&deletion_pool, &bc).await }
        });
        wait_until_blocked(
            &control,
            None,
            Some(&format!("DROP SCHEMA {schema} CASCADE")),
        )
        .await;

        let lookup = tokio::spawn({
            let bc = bc.name.clone();
            let ct = ct.name.clone();
            async move { db::get_command_type(&lookup_pool, &bc, &ct).await }
        });
        wait_until_blocked(&control, Some(lookup_pid), None).await;

        skilj_core::db::commit(reader).await.unwrap();
        deletion.await.unwrap().expect("the deletion failed");
        let loaded = lookup.await.unwrap().expect("the lookup failed");
        assert_eq!(loaded, None, "a deleted context has no command type");
        lookup_pool_close.close().await;
        deletion_pool_close.close().await;
        reader_pool.close().await;
        control.close().await;
    });
}

/// A transaction holding `AccessShareLock` on `public.roles` until it ends.
async fn hold_roles(pool: &Pool) -> sqlx::Transaction<'static, sqlx::Postgres> {
    let mut reader = pool.begin().await.unwrap();
    sqlx::query("SELECT count(*) FROM public.roles")
        .execute(&mut *reader)
        .await
        .unwrap();
    reader
}

/// The order `a_command_type_lookup_does_not_deadlock_with_deleting_its_context`
/// takes by hand, checked on the real deletion: held at its `roles` lock by
/// a transaction reading `roles`, the drop already holds the context's
/// `command_types` and is still waiting for `public.roles`. Should Postgres
/// or the deletion change that order, this fails, and the rule in
/// docs/architecture.md §251 needs looking at again.
async fn assert_the_drop_locks_the_context_before_roles(trail: bool) {
    let Some(pool) = test_pool().await else {
        return;
    };
    let _roles_serial = ROLES_LOCK_SERIAL.lock().await;
    let bc = seed_bounded_context(&pool).await;
    let actor = seed_role(&pool, true).await;
    let schema = format!("\"bc_{}\"", bc.name);

    // Each side on a connection of its own, as above.
    let (control, _) = single_connection_pool(&pool).await;
    let (gate_pool, _) = single_connection_pool(&pool).await;
    let (reader_pool, _) = single_connection_pool(&pool).await;
    let (deletion_pool, deletion_pid) = single_connection_pool(&pool).await;
    let deletion_pool_close = deletion_pool.clone();

    // The trail variant reads `roles` (`require_admin_bounded_context`)
    // before it locks the `bounded_contexts` row. Holding that row first
    // keeps it there until the reader below has `roles`: had the reader
    // taken `roles` earlier, another test's deletion waiting on it could
    // queue that read behind itself, and this test would wait on itself.
    let mut gate = gate_pool.begin().await.unwrap();
    sqlx::query("SELECT name FROM bounded_contexts WHERE name = $1 FOR UPDATE")
        .bind(&bc.name)
        .execute(&mut *gate)
        .await
        .unwrap();
    // The plain variant touches nothing before its drop, so the reader takes
    // `roles` before it starts.
    let mut reader = None;
    if !trail {
        reader = Some(hold_roles(&reader_pool).await);
    }

    let deletion = tokio::spawn({
        let bc = bc.name.clone();
        async move {
            if trail {
                db::hard_delete_bounded_context_with_trail(&deletion_pool, &bc, &actor.id).await
            } else {
                db::hard_delete_bounded_context(&deletion_pool, &bc).await
            }
        }
    });
    if trail {
        wait_until_blocked_on_bounded_contexts_row(&control, deletion_pid).await;
        reader = Some(hold_roles(&reader_pool).await);
    }
    skilj_core::db::commit(gate).await.unwrap();

    let drop_pid = wait_until_blocked(
        &control,
        None,
        Some(&format!("DROP SCHEMA {schema} CASCADE")),
    )
    .await;

    let exclusive = |relation: String| {
        let control = control.clone();
        async move {
            let granted: Option<(bool,)> = sqlx::query_as(
                "SELECT granted FROM pg_locks WHERE pid = $1 \
                 AND mode = 'AccessExclusiveLock' AND relation = to_regclass($2)",
            )
            .bind(drop_pid)
            .bind(relation)
            .fetch_optional(&control)
            .await
            .unwrap();
            granted.map(|(granted,)| granted)
        }
    };
    let command_types = exclusive(format!("{schema}.command_types")).await;
    let roles = exclusive("public.roles".to_string()).await;

    skilj_core::db::commit(reader.unwrap()).await.unwrap();
    deletion.await.unwrap().expect("the deletion failed");
    assert_eq!(
        command_types,
        Some(true),
        "the drop holds the context's command_types"
    );
    assert_eq!(roles, Some(false), "the drop waits for public.roles");
    assert_eq!(
        db::get_bounded_context(&pool, &bc.name).await.unwrap(),
        None
    );
    deletion_pool_close.close().await;
    reader_pool.close().await;
    gate_pool.close().await;
    control.close().await;
}

#[test]
fn hard_delete_locks_the_context_before_roles() {
    runtime().block_on(assert_the_drop_locks_the_context_before_roles(false));
}

#[test]
fn hard_delete_with_trail_locks_the_context_before_roles() {
    runtime().block_on(assert_the_drop_locks_the_context_before_roles(true));
}

/// `load_consumed_event_types` and `rebuild_consumed_event_types` read a
/// consumed-event-types junction table and `event_types` in one statement,
/// and name `event_types` first because that is the order
/// `DROP SCHEMA ... CASCADE` locks them in; the other order deadlocked with
/// deleting the bounded context (docs/architecture.md §251). Checked on
/// the real deletion: held at the junction table by a reader, the drop
/// already holds `event_types` and is still waiting for the junction table.
/// Should Postgres or the schema change that order, this fails and the two
/// statements need looking at again.
async fn assert_the_drop_locks_event_types_before(junction: &str) {
    let Some(pool) = test_pool().await else {
        return;
    };
    let bc = seed_bounded_context(&pool).await;
    let schema = format!("\"bc_{}\"", bc.name);

    let (control, _) = single_connection_pool(&pool).await;
    let (reader_pool, _) = single_connection_pool(&pool).await;
    let (deletion_pool, _) = single_connection_pool(&pool).await;
    let deletion_pool_close = deletion_pool.clone();

    let mut reader = reader_pool.begin().await.unwrap();
    sqlx::query(sqlx::AssertSqlSafe(format!(
        "SELECT count(*) FROM {schema}.{junction}"
    )))
    .execute(&mut *reader)
    .await
    .unwrap();

    let deletion = tokio::spawn({
        let bc = bc.name.clone();
        async move { db::hard_delete_bounded_context(&deletion_pool, &bc).await }
    });
    let drop_pid = wait_until_blocked(
        &control,
        None,
        Some(&format!("DROP SCHEMA {schema} CASCADE")),
    )
    .await;

    let exclusive = |relation: String| {
        let control = control.clone();
        async move {
            let granted: Option<(bool,)> = sqlx::query_as(
                "SELECT granted FROM pg_locks WHERE pid = $1 \
                 AND mode = 'AccessExclusiveLock' AND relation = to_regclass($2)",
            )
            .bind(drop_pid)
            .bind(relation)
            .fetch_optional(&control)
            .await
            .unwrap();
            granted.map(|(granted,)| granted)
        }
    };
    let event_types = exclusive(format!("{schema}.event_types")).await;
    let junction_lock = exclusive(format!("{schema}.{junction}")).await;

    skilj_core::db::commit(reader).await.unwrap();
    deletion.await.unwrap().expect("the deletion failed");
    assert_eq!(
        event_types,
        Some(true),
        "the drop holds the context's event_types"
    );
    assert_eq!(
        junction_lock,
        Some(false),
        "the drop waits for the context's {junction}"
    );
    deletion_pool_close.close().await;
    reader_pool.close().await;
    control.close().await;
}

#[test]
fn hard_delete_locks_event_types_before_projection_consumed_event_types() {
    runtime().block_on(assert_the_drop_locks_event_types_before(
        "projection_consumed_event_types",
    ));
}

#[test]
fn hard_delete_locks_event_types_before_projection_rebuild_consumed_event_types() {
    runtime().block_on(assert_the_drop_locks_event_types_before(
        "projection_rebuild_consumed_event_types",
    ));
}

#[test]
fn upsert_command_type_updates_in_place() {
    runtime().block_on(async {
        let Some(pool) = test_pool().await else {
            return;
        };
        let bc = seed_bounded_context(&pool).await;
        let mut ct = seed_command_type(&pool, &bc).await;

        ct.schema_version = 2;
        ct.rest_trigger_allowed = false;
        db::upsert_command_type(&pool, &ct).await.unwrap();

        let loaded = db::get_command_type(&pool, &bc.name, &ct.name)
            .await
            .unwrap();
        assert_eq!(loaded, Some(ct));
    });
}

#[test]
fn round_trips_a_projection_with_no_consumed_event_types() {
    runtime().block_on(async {
        let Some(pool) = test_pool().await else {
            return;
        };
        let bc = seed_bounded_context(&pool).await;
        let projection = Projection {
            bounded_context: bc.clone(),
            name: unique_name("projection"),
            schema: r#"{"properties":{"balance":{"type":"number"}}}"#.to_string(),
            schema_version: 1,
            consumed_event_types: Vec::new(),
            sync: false,
            caught_up_to: None,
            owner_tag_key: None,
            requires_capability: None,
        };
        db::upsert_projection(&pool, &projection).await.unwrap();

        let loaded = db::get_projection(&pool, &bc.name, &projection.name)
            .await
            .unwrap();
        assert_eq!(loaded, Some(projection));
    });
}

#[test]
fn round_trips_a_projection_with_consumed_event_types() {
    runtime().block_on(async {
        let Some(pool) = test_pool().await else {
            return;
        };
        let bc = seed_bounded_context(&pool).await;
        let et_a = seed_event_type(&pool, &bc).await;
        let et_b = seed_event_type(&pool, &bc).await;
        let projection = Projection {
            bounded_context: bc.clone(),
            name: unique_name("projection"),
            schema: r#"{"properties":{"balance":{"type":"number"}}}"#.to_string(),
            schema_version: 1,
            consumed_event_types: vec![et_a.clone(), et_b.clone()],
            sync: true,
            caught_up_to: Some(41),
            owner_tag_key: None,
            requires_capability: None,
        };
        db::upsert_projection(&pool, &projection).await.unwrap();

        let mut loaded = db::get_projection(&pool, &bc.name, &projection.name)
            .await
            .unwrap()
            .unwrap();
        loaded
            .consumed_event_types
            .sort_by(|a, b| a.name.cmp(&b.name));
        let mut expected = vec![et_a, et_b];
        expected.sort_by(|a, b| a.name.cmp(&b.name));
        assert_eq!(loaded.consumed_event_types, expected);
        assert_eq!(loaded.caught_up_to, Some(41));
        assert!(loaded.sync);
    });
}

#[test]
fn upsert_projection_replaces_consumed_event_types() {
    runtime().block_on(async {
        let Some(pool) = test_pool().await else {
            return;
        };
        let bc = seed_bounded_context(&pool).await;
        let et_a = seed_event_type(&pool, &bc).await;
        let et_b = seed_event_type(&pool, &bc).await;
        let mut projection = Projection {
            bounded_context: bc.clone(),
            name: unique_name("projection"),
            schema: r#"{"properties":{}}"#.to_string(),
            schema_version: 1,
            consumed_event_types: vec![et_a.clone()],
            sync: false,
            caught_up_to: None,
            owner_tag_key: None,
            requires_capability: None,
        };
        db::upsert_projection(&pool, &projection).await.unwrap();

        // Replace et_a with et_b entirely - the old join row must be gone,
        // not just the new one added.
        projection.consumed_event_types = vec![et_b.clone()];
        db::upsert_projection(&pool, &projection).await.unwrap();

        let loaded = db::get_projection(&pool, &bc.name, &projection.name)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(loaded.consumed_event_types, vec![et_b]);
    });
}

#[test]
fn get_projection_is_none_for_an_unknown_name() {
    runtime().block_on(async {
        let Some(pool) = test_pool().await else {
            return;
        };
        let bc = seed_bounded_context(&pool).await;

        let loaded = db::get_projection(&pool, &bc.name, &unique_name("missing"))
            .await
            .unwrap();
        assert_eq!(loaded, None);
    });
}

#[test]
fn round_trips_a_projection_rebuild() {
    runtime().block_on(async {
        let Some(pool) = test_pool().await else {
            return;
        };
        let bc = seed_bounded_context(&pool).await;
        let et = seed_event_type(&pool, &bc).await;
        let projection = Projection {
            bounded_context: bc.clone(),
            name: unique_name("projection"),
            schema: r#"{"properties":{}}"#.to_string(),
            schema_version: 1,
            consumed_event_types: Vec::new(),
            sync: false,
            caught_up_to: Some(10),
            owner_tag_key: None,
            requires_capability: None,
        };
        db::upsert_projection(&pool, &projection).await.unwrap();

        let rebuild = ProjectionRebuild {
            projection: projection.clone(),
            schema: r#"{"properties":{"total":{"type":"number"}}}"#.to_string(),
            schema_version: 2,
            consumed_event_types: vec![et.clone()],
            sync: true,
            caught_up_to: None,
            status: ProjectionRebuildStatus::Pending,
        };
        db::upsert_projection_rebuild(&pool, &rebuild)
            .await
            .unwrap();

        let loaded = db::get_projection_rebuild(
            &pool,
            &bc.name,
            &projection.name,
            ProjectionRebuildStatus::Pending,
        )
        .await
        .unwrap();
        assert_eq!(loaded, Some(rebuild));
    });
}

#[test]
fn get_projection_rebuild_is_none_when_none_staged() {
    runtime().block_on(async {
        let Some(pool) = test_pool().await else {
            return;
        };
        let bc = seed_bounded_context(&pool).await;
        let projection = Projection {
            bounded_context: bc.clone(),
            name: unique_name("projection"),
            schema: r#"{"properties":{}}"#.to_string(),
            schema_version: 1,
            consumed_event_types: Vec::new(),
            sync: false,
            caught_up_to: None,
            owner_tag_key: None,
            requires_capability: None,
        };
        db::upsert_projection(&pool, &projection).await.unwrap();

        let loaded = db::get_projection_rebuild(
            &pool,
            &bc.name,
            &projection.name,
            ProjectionRebuildStatus::Pending,
        )
        .await
        .unwrap();
        assert_eq!(loaded, None);
    });
}

#[test]
fn upsert_projection_rebuild_restages_in_place_when_status_is_unchanged() {
    runtime().block_on(async {
        let Some(pool) = test_pool().await else {
            return;
        };
        let bc = seed_bounded_context(&pool).await;
        let projection = Projection {
            bounded_context: bc.clone(),
            name: unique_name("projection"),
            schema: r#"{"properties":{}}"#.to_string(),
            schema_version: 1,
            consumed_event_types: Vec::new(),
            sync: false,
            caught_up_to: None,
            owner_tag_key: None,
            requires_capability: None,
        };
        db::upsert_projection(&pool, &projection).await.unwrap();
        let first = ProjectionRebuild {
            projection: projection.clone(),
            schema: "{}".to_string(),
            schema_version: 2,
            consumed_event_types: Vec::new(),
            sync: false,
            caught_up_to: None,
            status: ProjectionRebuildStatus::Pending,
        };
        db::upsert_projection_rebuild(&pool, &first).await.unwrap();

        // A real restage, `RegisterProjection`'s own repeat-while-still-pending
        // case - same status, new schema_version.
        let restaged = ProjectionRebuild {
            schema_version: 3,
            ..first
        };
        db::upsert_projection_rebuild(&pool, &restaged)
            .await
            .unwrap();

        let loaded = db::get_projection_rebuild(
            &pool,
            &bc.name,
            &projection.name,
            ProjectionRebuildStatus::Pending,
        )
        .await
        .unwrap();
        // One row, not two - restaging at the same status replaces it in place.
        assert_eq!(loaded, Some(restaged));
    });
}

#[test]
fn a_pending_and_a_building_rebuild_coexist_for_the_same_projection() {
    runtime().block_on(async {
        let Some(pool) = test_pool().await else {
            return;
        };
        let bc = seed_bounded_context(&pool).await;
        let projection = Projection {
            bounded_context: bc.clone(),
            name: unique_name("projection"),
            schema: r#"{"properties":{}}"#.to_string(),
            schema_version: 1,
            consumed_event_types: Vec::new(),
            sync: false,
            caught_up_to: None,
            owner_tag_key: None,
            requires_capability: None,
        };
        db::upsert_projection(&pool, &projection).await.unwrap();

        // The deliberate case UniqueRebuildPerProjectionAndStatus names:
        // a build already replaying under an older staged definition...
        let building = ProjectionRebuild {
            projection: projection.clone(),
            schema: r#"{"properties":{"v2":{"type":"number"}}}"#.to_string(),
            schema_version: 2,
            consumed_event_types: Vec::new(),
            sync: false,
            caught_up_to: Some(5),
            status: ProjectionRebuildStatus::Building,
        };
        db::upsert_projection_rebuild(&pool, &building)
            .await
            .unwrap();
        // ...and a newer registration arriving mid-build, staged alongside
        // it rather than disturbing it.
        let pending = ProjectionRebuild {
            projection: projection.clone(),
            schema: r#"{"properties":{"v3":{"type":"number"}}}"#.to_string(),
            schema_version: 3,
            consumed_event_types: Vec::new(),
            sync: false,
            caught_up_to: None,
            status: ProjectionRebuildStatus::Pending,
        };
        db::upsert_projection_rebuild(&pool, &pending)
            .await
            .unwrap();

        // Both are independently retrievable by their own status - the
        // whole point of the fix (`projection_rebuilds`' own PRIMARY KEY
        // is now `(projection_name, status)`, not `projection_name` alone).
        assert_eq!(
            db::get_projection_rebuild(
                &pool,
                &bc.name,
                &projection.name,
                ProjectionRebuildStatus::Building
            )
            .await
            .unwrap(),
            Some(building)
        );
        assert_eq!(
            db::get_projection_rebuild(
                &pool,
                &bc.name,
                &projection.name,
                ProjectionRebuildStatus::Pending
            )
            .await
            .unwrap(),
            Some(pending)
        );

        // Discarding the pending one leaves the building one untouched.
        db::delete_projection_rebuild(
            &pool,
            &bc.name,
            &projection.name,
            ProjectionRebuildStatus::Pending,
        )
        .await
        .unwrap();
        assert_eq!(
            db::get_projection_rebuild(
                &pool,
                &bc.name,
                &projection.name,
                ProjectionRebuildStatus::Pending
            )
            .await
            .unwrap(),
            None
        );
        assert!(db::get_projection_rebuild(
            &pool,
            &bc.name,
            &projection.name,
            ProjectionRebuildStatus::Building
        )
        .await
        .unwrap()
        .is_some());
    });
}

#[test]
fn transition_projection_rebuild_to_building_replaces_the_pending_row() {
    runtime().block_on(async {
        let Some(pool) = test_pool().await else {
            return;
        };
        let bc = seed_bounded_context(&pool).await;
        let et = seed_event_type(&pool, &bc).await;
        let projection = Projection {
            bounded_context: bc.clone(),
            name: unique_name("projection"),
            schema: r#"{"properties":{}}"#.to_string(),
            schema_version: 1,
            consumed_event_types: Vec::new(),
            sync: false,
            caught_up_to: None,
            owner_tag_key: None,
            requires_capability: None,
        };
        db::upsert_projection(&pool, &projection).await.unwrap();
        let pending = ProjectionRebuild {
            projection: projection.clone(),
            schema: "{}".to_string(),
            schema_version: 2,
            consumed_event_types: vec![et],
            sync: false,
            caught_up_to: None,
            status: ProjectionRebuildStatus::Pending,
        };
        db::upsert_projection_rebuild(&pool, &pending)
            .await
            .unwrap();

        let building = ProjectionRebuild {
            status: ProjectionRebuildStatus::Building,
            ..pending
        };
        db::transition_projection_rebuild_to_building(&pool, &building)
            .await
            .unwrap();

        // The pending row is gone - not a second row alongside the new
        // building one.
        assert_eq!(
            db::get_projection_rebuild(
                &pool,
                &bc.name,
                &projection.name,
                ProjectionRebuildStatus::Pending
            )
            .await
            .unwrap(),
            None
        );
        assert_eq!(
            db::get_projection_rebuild(
                &pool,
                &bc.name,
                &projection.name,
                ProjectionRebuildStatus::Building
            )
            .await
            .unwrap(),
            Some(building)
        );
    });
}

#[test]
fn delete_projection_rebuild_removes_it() {
    runtime().block_on(async {
        let Some(pool) = test_pool().await else {
            return;
        };
        let bc = seed_bounded_context(&pool).await;
        let et = seed_event_type(&pool, &bc).await;
        let projection = Projection {
            bounded_context: bc.clone(),
            name: unique_name("projection"),
            schema: r#"{"properties":{}}"#.to_string(),
            schema_version: 1,
            consumed_event_types: Vec::new(),
            sync: false,
            caught_up_to: None,
            owner_tag_key: None,
            requires_capability: None,
        };
        db::upsert_projection(&pool, &projection).await.unwrap();
        let rebuild = ProjectionRebuild {
            projection: projection.clone(),
            schema: "{}".to_string(),
            schema_version: 2,
            consumed_event_types: vec![et],
            sync: false,
            caught_up_to: None,
            status: ProjectionRebuildStatus::Pending,
        };
        db::upsert_projection_rebuild(&pool, &rebuild)
            .await
            .unwrap();

        db::delete_projection_rebuild(
            &pool,
            &bc.name,
            &projection.name,
            ProjectionRebuildStatus::Pending,
        )
        .await
        .unwrap();

        let loaded = db::get_projection_rebuild(
            &pool,
            &bc.name,
            &projection.name,
            ProjectionRebuildStatus::Pending,
        )
        .await
        .unwrap();
        assert_eq!(loaded, None);
    });
}

/// Interleaving A of the rebuild/discard race: `rebuildProjection` reads
/// the pending row → `discardProjectionRebuild` deletes it →
/// `transition_projection_rebuild_to_building` runs with the stale read.
/// Before the fix the transition's 0-row DELETE was ignored and a building
/// row was resurrected from the stale snapshot; after the fix the
/// transition locks the parent projection row, re-checks the pending row
/// under the lock, and refuses with `NoProjectionRebuildStaged`.
#[test]
fn transition_projection_rebuild_to_building_refuses_when_the_pending_row_was_already_discarded() {
    runtime().block_on(async {
        let Some(pool) = test_pool().await else {
            return;
        };
        let bc = seed_bounded_context(&pool).await;
        let et = seed_event_type(&pool, &bc).await;
        let projection = Projection {
            bounded_context: bc.clone(),
            name: unique_name("projection"),
            schema: r#"{"properties":{}}"#.to_string(),
            schema_version: 1,
            consumed_event_types: Vec::new(),
            sync: false,
            caught_up_to: None,
            owner_tag_key: None,
            requires_capability: None,
        };
        db::upsert_projection(&pool, &projection).await.unwrap();
        let pending = ProjectionRebuild {
            projection: projection.clone(),
            schema: "{}".to_string(),
            schema_version: 2,
            consumed_event_types: vec![et],
            sync: false,
            caught_up_to: None,
            status: ProjectionRebuildStatus::Pending,
        };
        db::upsert_projection_rebuild(&pool, &pending)
            .await
            .unwrap();

        // Simulate the concurrent discard that deleted the pending row
        // before the transition ran - the exact window
        // `rebuildProjection`'s unlocked read-then-act leaves open.
        db::delete_projection_rebuild(
            &pool,
            &bc.name,
            &projection.name,
            ProjectionRebuildStatus::Pending,
        )
        .await
        .unwrap();

        let building = ProjectionRebuild {
            status: ProjectionRebuildStatus::Building,
            ..pending
        };
        match db::transition_projection_rebuild_to_building(&pool, &building).await {
            Err(err) => assert_eq!(
                err.code(),
                skilj_core::projections::Error::NoProjectionRebuildStaged.code()
            ),
            Ok(_) => panic!("expected NoProjectionRebuildStaged, not a resurrected building row"),
        }

        // No building row was resurrected - the discard's outcome stands.
        assert_eq!(
            db::get_projection_rebuild(
                &pool,
                &bc.name,
                &projection.name,
                ProjectionRebuildStatus::Building
            )
            .await
            .unwrap(),
            None
        );
        assert_eq!(
            db::get_projection_rebuild(
                &pool,
                &bc.name,
                &projection.name,
                ProjectionRebuildStatus::Pending
            )
            .await
            .unwrap(),
            None
        );
    });
}

/// Interleaving B of the rebuild/discard race: `discardProjectionRebuild`
/// reads the pending row → `transition_projection_rebuild_to_building`
/// commits first (pending→building) → `delete_projection_rebuild` runs
/// against the now-empty pending row. Before the fix the delete returned
/// `Ok(())` having deleted 0 rows; after the fix it checks the row count
/// and refuses with `NoProjectionRebuildStaged`.
#[test]
fn delete_projection_rebuild_refuses_when_the_pending_row_was_already_transitioned() {
    runtime().block_on(async {
        let Some(pool) = test_pool().await else {
            return;
        };
        let bc = seed_bounded_context(&pool).await;
        let et = seed_event_type(&pool, &bc).await;
        let projection = Projection {
            bounded_context: bc.clone(),
            name: unique_name("projection"),
            schema: r#"{"properties":{}}"#.to_string(),
            schema_version: 1,
            consumed_event_types: Vec::new(),
            sync: false,
            caught_up_to: None,
            owner_tag_key: None,
            requires_capability: None,
        };
        db::upsert_projection(&pool, &projection).await.unwrap();
        let pending = ProjectionRebuild {
            projection: projection.clone(),
            schema: "{}".to_string(),
            schema_version: 2,
            consumed_event_types: vec![et],
            sync: false,
            caught_up_to: None,
            status: ProjectionRebuildStatus::Pending,
        };
        db::upsert_projection_rebuild(&pool, &pending)
            .await
            .unwrap();

        // Simulate the concurrent transition that moved the pending row
        // to building before the discard ran - the exact window
        // `discardProjectionRebuild`'s unlocked read-then-act leaves open.
        let building = ProjectionRebuild {
            status: ProjectionRebuildStatus::Building,
            ..pending.clone()
        };
        db::transition_projection_rebuild_to_building(&pool, &building)
            .await
            .unwrap();

        match db::delete_projection_rebuild(
            &pool,
            &bc.name,
            &projection.name,
            ProjectionRebuildStatus::Pending,
        )
        .await
        {
            Err(err) => assert_eq!(
                err.code(),
                skilj_core::projections::Error::NoProjectionRebuildStaged.code()
            ),
            Ok(_) => panic!("expected NoProjectionRebuildStaged, not a silent no-op discard"),
        }

        // The building row the transition created is still there - the
        // discard was refused, not silently no-oped.
        assert_eq!(
            db::get_projection_rebuild(
                &pool,
                &bc.name,
                &projection.name,
                ProjectionRebuildStatus::Building
            )
            .await
            .unwrap(),
            Some(building)
        );
        assert_eq!(
            db::get_projection_rebuild(
                &pool,
                &bc.name,
                &projection.name,
                ProjectionRebuildStatus::Pending
            )
            .await
            .unwrap(),
            None
        );
    });
}

/// T18: on an archived bounded context, a discarded rebuild must not be
/// resurrected by a concurrent transition. Before the fix, the
/// transition's 0-row DELETE was ignored and a building row was
/// inserted; the background catch-up worker would then fold and promote
/// it, permanently overwriting the live projection registration on an
/// archived context where `register_projection` refuses to correct it.
/// After the fix, the transition refuses with `NoProjectionRebuildStaged`
/// and the live registration is unchanged.
#[test]
fn transition_refuses_to_resurrect_a_discarded_rebuild_on_an_archived_bounded_context() {
    runtime().block_on(async {
        let Some(pool) = test_pool().await else {
            return;
        };
        let bc = seed_bounded_context(&pool).await;
        let et = seed_event_type(&pool, &bc).await;
        let projection = Projection {
            bounded_context: bc.clone(),
            name: unique_name("projection"),
            schema: r#"{"properties":{}}"#.to_string(),
            schema_version: 1,
            consumed_event_types: Vec::new(),
            sync: false,
            caught_up_to: None,
            owner_tag_key: None,
            requires_capability: None,
        };
        db::upsert_projection(&pool, &projection).await.unwrap();
        let pending = ProjectionRebuild {
            projection: projection.clone(),
            schema: r#"{"properties":{"v2":{"type":"number"}}}"#.to_string(),
            schema_version: 2,
            consumed_event_types: vec![et],
            sync: false,
            caught_up_to: None,
            status: ProjectionRebuildStatus::Pending,
        };
        db::upsert_projection_rebuild(&pool, &pending)
            .await
            .unwrap();

        // Archive the context - the impact scenario from the bug report.
        db::update_bounded_context_status(&pool, &bc.name, BoundedContextStatus::Archived)
            .await
            .unwrap();

        // Discard the pending rebuild.
        db::delete_projection_rebuild(
            &pool,
            &bc.name,
            &projection.name,
            ProjectionRebuildStatus::Pending,
        )
        .await
        .unwrap();

        // A concurrent transition with a stale read must refuse, not
        // resurrect a building row.
        let building = ProjectionRebuild {
            status: ProjectionRebuildStatus::Building,
            ..pending
        };
        match db::transition_projection_rebuild_to_building(&pool, &building).await {
            Err(err) => assert_eq!(
                err.code(),
                skilj_core::projections::Error::NoProjectionRebuildStaged.code()
            ),
            Ok(_) => panic!("expected NoProjectionRebuildStaged, not a resurrected building row"),
        }

        // No building row was resurrected, and the live projection
        // registration is unchanged.
        assert_eq!(
            db::get_projection_rebuild(
                &pool,
                &bc.name,
                &projection.name,
                ProjectionRebuildStatus::Building
            )
            .await
            .unwrap(),
            None
        );
        let live = db::get_projection(&pool, &bc.name, &projection.name)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(live.schema_version, 1);
        assert_eq!(live.schema, projection.schema);
    });
}

// ---------------------------------------------------------------------
// Schema-per-bounded-context provisioning / hard deletion
// (docs/architecture.md §2.2.2, `DeleteBoundedContext` in
// specs/skilj.allium)
// ---------------------------------------------------------------------

/// `insert_bounded_context` provisions a real, independently-usable
/// `bc_<name>` schema, not just the `bounded_contexts` registry row -
/// every per-context table is there and empty, ready for
/// `seed_event_type`/etc. to write into without any further setup. Two
/// contexts get two entirely separate schemas: an `EventType` registered
/// in one is invisible from the other's, the isolation the whole design
/// exists for (docs/architecture.md §2.2.2).
#[test]
fn provisioning_creates_an_independently_queryable_schema_per_context() {
    runtime().block_on(async {
        let Some(pool) = test_pool().await else {
            return;
        };
        let bc_a = seed_bounded_context(&pool).await;
        let bc_b = seed_bounded_context(&pool).await;
        let et = seed_event_type(&pool, &bc_a).await;

        // Visible from the context it was registered in...
        assert_eq!(
            db::get_event_type(&pool, &bc_a.name, &et.name)
                .await
                .unwrap(),
            Some(et.clone())
        );
        // ...but not from a different context's own, separate schema.
        assert_eq!(
            db::get_event_type(&pool, &bc_b.name, &et.name)
                .await
                .unwrap(),
            None
        );
    });
}

/// `hard_delete_bounded_context` removes the schema (a query against it
/// afterward finds nothing - the same `None` a never-provisioned context
/// would give) and the `bounded_contexts` registry row together, and its
/// `role_access_mappings`/`access_token_index` rows are gone too, via the
/// `ON DELETE CASCADE` FK - no separate cleanup query needed. Afterward,
/// the same name is free to be reused by a fresh `insert_bounded_context`
/// call - a genuinely different context, not the old one reappearing.
#[test]
fn hard_delete_drops_the_schema_and_cascades_the_registry_row() {
    runtime().block_on(async {
        let Some(pool) = test_pool().await else {
            return;
        };
        let bc = seed_bounded_context(&pool).await;
        let et = seed_event_type(&pool, &bc).await;
        let role = seed_role(&pool, false).await;
        let mapping = seed_active_role_access_mapping(&pool, &role, &bc, AccessLevel::Admin).await;
        let token = ExternalEventToken {
            id: generate_token_id(),
            secret: generate_token_secret(),
            status: TokenStatus::Active,
            created_at: test_now(),
            revoked_at: None,
            event_type: et.clone(),
            scope: None,
        };
        db::insert_external_event_token(&pool, &token)
            .await
            .unwrap();

        db::hard_delete_bounded_context(&pool, &bc.name)
            .await
            .unwrap();

        assert_eq!(
            db::get_bounded_context(&pool, &bc.name).await.unwrap(),
            None
        );
        assert_eq!(
            db::get_active_role_access_mapping(&pool, &mapping.role.id, &bc.name)
                .await
                .unwrap(),
            None
        );
        assert_eq!(db::access_token_kind(&pool, &token.id).await.unwrap(), None);

        // The name is free again - a fresh context, not the old one back.
        let reused = BoundedContext {
            name: bc.name.clone(),
            status: BoundedContextStatus::Active,
            created_at: test_now(),
            created_by: ContextCreator::SystemCreator,
            template: None,
        };
        db::insert_bounded_context(&pool, &reused).await.unwrap();
        assert_eq!(
            db::get_bounded_context(&pool, &bc.name).await.unwrap(),
            Some(reused)
        );
        // The reused schema starts genuinely empty - the old EventType
        // doesn't resurface under the recycled name.
        assert_eq!(
            db::get_event_type(&pool, &bc.name, &et.name).await.unwrap(),
            None
        );
    });
}

/// A read against a bounded context that has been hard-deleted (or never
/// existed) must come back as an `Err`, not a panic: the caller's own
/// access check can pass just before a concurrent `DeleteBoundedContext`
/// lands, and a panic here takes the whole request task down with it
/// instead of surfacing as an ordinary error response.
#[test]
fn reading_a_hard_deleted_bounded_context_errors_instead_of_panicking() {
    runtime().block_on(async {
        let Some(pool) = test_pool().await else {
            return;
        };
        let bc = seed_bounded_context(&pool).await;
        db::hard_delete_bounded_context(&pool, &bc.name)
            .await
            .unwrap();

        assert!(db::list_events_for_bounded_context(&pool, &bc.name)
            .await
            .is_err());
    });
}

/// `list_events`/`list_events_from` take an `event_type_name` the caller
/// already resolved from somewhere else - a `hard_delete_bounded_context`
/// race can make it stale for the same reason a stale `bounded_context`
/// name can (`get_event_type` internally rechecks the registry row and
/// comes back `None` once it's gone) - but a plain unregistered name on a
/// bounded context that's still very much alive reaches the exact same
/// `require_event_type` call and used to panic identically. Cheaper to
/// trigger deterministically than the true race, and just as real a way
/// to reach it: any caller passing a name that was never registered for
/// this bounded context, not only a raced-out one.
#[test]
fn listing_events_for_an_unregistered_event_type_errors_instead_of_panicking() {
    runtime().block_on(async {
        let Some(pool) = test_pool().await else {
            return;
        };
        let bc = seed_bounded_context(&pool).await;

        assert!(db::list_events(&pool, &bc.name, "NoSuchEventType")
            .await
            .is_err());
        assert!(db::list_events_from(&pool, &bc.name, "NoSuchEventType", 0)
            .await
            .is_err());
    });
}

// --- EncryptionKey (§SubjectErasure) ---

#[test]
fn get_or_create_encryption_key_provisions_once_then_reuses_the_same_row() {
    runtime().block_on(async {
        let Some(pool) = test_pool().await else {
            return;
        };
        let bc = seed_bounded_context(&pool).await;
        let master = KeyService::new(InMemoryKeyProvider::from_bytes([1u8; 32]));

        let (first, first_id, _data_key) =
            db::get_or_create_encryption_key(&pool, &bc.name, "user", "42", &master)
                .await
                .unwrap();
        assert_eq!(first.subject_key, "user");
        assert_eq!(first.subject_value, "42");
        assert_eq!(first.status, EncryptionKeyStatus::Active);
        assert_eq!(first.destroyed_at, None);

        let (second, second_id, _data_key) =
            db::get_or_create_encryption_key(&pool, &bc.name, "user", "42", &master)
                .await
                .unwrap();
        assert_eq!(first_id, second_id);
        assert_eq!(first, second);
    });
}

/// An active `encryption_keys` row whose `wrapped_key` is NULL (no CHECK
/// constraint forbids it) must return `ProviderRefused` naming the row id
/// instead of panicking inside `stored_wrap`.
#[test]
fn active_encryption_key_without_wrapped_key_returns_provider_refused() {
    runtime().block_on(async {
        let Some(pool) = test_pool().await else {
            return;
        };
        let bc = seed_bounded_context(&pool).await;
        let schema = format!("\"bc_{}\"", bc.name);
        let master = KeyService::new(InMemoryKeyProvider::from_bytes([1u8; 32]));

        let (_key, key_id, _data_key) =
            db::get_or_create_encryption_key(&pool, &bc.name, "user", "42", &master)
                .await
                .unwrap();
        sqlx::query(sqlx::AssertSqlSafe(format!(
            "UPDATE {schema}.encryption_keys SET wrapped_key = NULL WHERE id = $1"
        )))
        .bind(key_id)
        .execute(&pool)
        .await
        .unwrap();

        let err = match db::get_active_data_key(&pool, &bc.name, "user", "42", &master).await {
            Err(err) => err,
            Ok(_) => panic!("expected ProviderRefused error for NULL wrapped_key, got Ok"),
        };
        let expected_id = key_id.to_string();
        assert!(
            matches!(
                &err,
                skilj_core::error::Error::Encryption(
                    skilj_core::encryption::Error::ProviderRefused { message, .. }
                ) if message.contains(&expected_id) && message.contains("wrapped key")
            ),
            "expected ProviderRefused naming row id {key_id} and 'wrapped key'; got: {err:?}"
        );
    });
}

#[test]
fn get_active_encryption_key_is_none_for_an_unknown_subject() {
    runtime().block_on(async {
        let Some(pool) = test_pool().await else {
            return;
        };
        let bc = seed_bounded_context(&pool).await;
        assert_eq!(
            db::get_active_encryption_key(&pool, &bc.name, "user", "nope")
                .await
                .unwrap(),
            None
        );
    });
}

/// Real crypto-shredding, not just a status flag: destroying nulls the
/// wrapped key material too (see `db::destroy_encryption_key`'s own doc
/// comment), and "a later event for the same subject provisions a new
/// active key; it does not revive this one" (`entity EncryptionKey`'s own
/// doc comment) - a genuinely different row, not the destroyed one back.
#[test]
fn destroy_encryption_key_is_irreversible_and_a_later_provision_is_a_new_key() {
    runtime().block_on(async {
        let Some(pool) = test_pool().await else {
            return;
        };
        let bc = seed_bounded_context(&pool).await;
        let master = KeyService::new(InMemoryKeyProvider::from_bytes([2u8; 32]));

        let (_key, original_id, _data_key) =
            db::get_or_create_encryption_key(&pool, &bc.name, "user", "7", &master)
                .await
                .unwrap();
        db::destroy_encryption_key(&pool, &bc.name, "user", "7", test_now())
            .await
            .unwrap();

        assert_eq!(
            db::get_active_encryption_key(&pool, &bc.name, "user", "7")
                .await
                .unwrap(),
            None
        );

        let (revived, revived_id, _data_key) =
            db::get_or_create_encryption_key(&pool, &bc.name, "user", "7", &master)
                .await
                .unwrap();
        assert_eq!(revived.status, EncryptionKeyStatus::Active);
        assert_ne!(revived_id, original_id);
    });
}

/// `destroy_encryption_key_by_id` scopes the destroy to the exact row that
/// was validated, not to "whatever active key exists for this subject at
/// destroy time". After a key is destroyed and a fresh one re-provisioned
/// (docs/architecture.md §107), destroying by the *old* key's id affects
/// zero rows and returns `encryption_key_not_active` instead of
/// crypto-shredding the re-provisioned key - the race the resolver's
/// read-validate-destroy window used to lose silently. The returned
/// `EncryptionKey` is built from the row actually destroyed (`RETURNING`),
/// not from the stale pre-sweep pure-rule clone.
#[test]
fn destroy_encryption_key_by_id_targets_the_validated_row_and_refuses_a_stale_one() {
    runtime().block_on(async {
        let Some(pool) = test_pool().await else {
            return;
        };
        let bc = seed_bounded_context(&pool).await;
        let master = KeyService::new(InMemoryKeyProvider::from_bytes([2u8; 32]));

        let (_k1, k1_id, _) =
            db::get_or_create_encryption_key(&pool, &bc.name, "user", "race", &master)
                .await
                .unwrap();
        let now = test_now();
        let destroyed = db::destroy_encryption_key_by_id(&pool, &bc.name, k1_id, now)
            .await
            .unwrap();
        assert_eq!(destroyed.status, EncryptionKeyStatus::Destroyed);
        assert_eq!(destroyed.subject_key, "user");
        assert_eq!(destroyed.subject_value, "race");
        assert_eq!(destroyed.destroyed_at, Some(now));

        // Re-provision a fresh key for the same subject (§107): a genuinely
        // different row, not the destroyed one revived.
        let (k2, k2_id, _) =
            db::get_or_create_encryption_key(&pool, &bc.name, "user", "race", &master)
                .await
                .unwrap();
        assert_eq!(k2.status, EncryptionKeyStatus::Active);
        assert_ne!(k2_id, k1_id);

        // Destroying by the *old* (already-destroyed) key's id must affect
        // zero rows and error, NOT shred the re-provisioned k2.
        let err = db::destroy_encryption_key_by_id(&pool, &bc.name, k1_id, now)
            .await
            .unwrap_err();
        assert_eq!(err.code(), "encryption_key_not_active");

        // The re-provisioned key survived.
        let active = db::get_active_encryption_key(&pool, &bc.name, "user", "race")
            .await
            .unwrap()
            .expect("the re-provisioned key must survive a stale destroy");
        assert_eq!(active.status, EncryptionKeyStatus::Active);

        // Destroying by k2's id does shred it, and returns k2 (not k1).
        let destroyed_k2 = db::destroy_encryption_key_by_id(&pool, &bc.name, k2_id, now)
            .await
            .unwrap();
        assert_eq!(destroyed_k2.status, EncryptionKeyStatus::Destroyed);
        assert_eq!(
            db::get_active_encryption_key(&pool, &bc.name, "user", "race")
                .await
                .unwrap(),
            None
        );

        // A non-existent key id is also `encryption_key_not_active`, not
        // a silent Ok.
        let err = db::destroy_encryption_key_by_id(&pool, &bc.name, 999_999, now)
            .await
            .unwrap_err();
        assert_eq!(err.code(), "encryption_key_not_active");
    });
}

/// `destroy_encryption_key_on` (the by-identity variant used by the secrets
/// path and by tests that call `destroy_encryption_key` directly) now
/// checks `rows_affected`: a destroy that matches zero rows is an error,
/// not a silent `Ok(())`.
#[test]
fn destroy_encryption_key_on_a_subject_with_no_active_key_errors_not_succeeds() {
    runtime().block_on(async {
        let Some(pool) = test_pool().await else {
            return;
        };
        let bc = seed_bounded_context(&pool).await;
        let err =
            db::destroy_encryption_key(&pool, &bc.name, "user", "never_provisioned", test_now())
                .await
                .unwrap_err();
        assert_eq!(err.code(), "encryption_key_not_active");
    });
}

// --- get_active_data_key (real decrypt-on-read) ---

/// `get_active_data_key` round-trips a provisioned key back to the
/// identical `DataKey` - proven indirectly (`DataKey` has no
/// `PartialEq`/`Debug` by design) by encrypting under the freshly
/// provisioned key and decrypting under the one this function returns.
#[test]
fn get_active_data_key_round_trips_a_provisioned_key() {
    runtime().block_on(async {
        let Some(pool) = test_pool().await else {
            return;
        };
        let bc = seed_bounded_context(&pool).await;
        let master = KeyService::new(InMemoryKeyProvider::from_bytes([3u8; 32]));

        let (_key, _id, provisioned) =
            db::get_or_create_encryption_key(&pool, &bc.name, "user", "42", &master)
                .await
                .unwrap();
        let ciphertext = skilj_core::encryption::encrypt_leaf(&provisioned, "hello");

        let fetched = db::get_active_data_key(&pool, &bc.name, "user", "42", &master)
            .await
            .unwrap()
            .expect("the key just provisioned is active");
        assert_eq!(
            skilj_core::encryption::decrypt_leaf(&fetched, &ciphertext).unwrap(),
            "hello"
        );
    });
}

#[test]
fn get_active_data_key_is_none_for_an_unknown_subject() {
    runtime().block_on(async {
        let Some(pool) = test_pool().await else {
            return;
        };
        let bc = seed_bounded_context(&pool).await;
        let master = KeyService::new(InMemoryKeyProvider::from_bytes([4u8; 32]));
        assert!(
            db::get_active_data_key(&pool, &bc.name, "user", "nope", &master)
                .await
                .unwrap()
                .is_none()
        );
    });
}

/// A destroyed key's own `wrapped_key`/`wrap_nonce` are nulled (real
/// crypto-shredding, see `destroy_encryption_key`'s own doc comment) -
/// `get_active_data_key` returns `None`, the identical treatment an
/// unknown subject gets, not an error.
#[test]
fn get_active_data_key_is_none_for_a_destroyed_key() {
    runtime().block_on(async {
        let Some(pool) = test_pool().await else {
            return;
        };
        let bc = seed_bounded_context(&pool).await;
        let master = KeyService::new(InMemoryKeyProvider::from_bytes([5u8; 32]));

        db::get_or_create_encryption_key(&pool, &bc.name, "user", "42", &master)
            .await
            .unwrap();
        db::destroy_encryption_key(&pool, &bc.name, "user", "42", test_now())
            .await
            .unwrap();

        assert!(
            db::get_active_data_key(&pool, &bc.name, "user", "42", &master)
                .await
                .unwrap()
                .is_none()
        );
    });
}

// --- list_active_data_keys_for_subject_value (real decrypt-on-read for
// Projections - no `subject_key` known ahead of time) ---

#[test]
fn list_active_data_keys_for_subject_value_finds_every_namespace_for_a_subject() {
    runtime().block_on(async {
        let Some(pool) = test_pool().await else {
            return;
        };
        let bc = seed_bounded_context(&pool).await;
        let master = KeyService::new(InMemoryKeyProvider::from_bytes([6u8; 32]));

        // Two different subject_key namespaces, the same subject_value -
        // both are real candidates for a projection instance keyed "42".
        db::get_or_create_encryption_key(&pool, &bc.name, "user", "42", &master)
            .await
            .unwrap();
        db::get_or_create_encryption_key(&pool, &bc.name, "employee", "42", &master)
            .await
            .unwrap();
        // An unrelated subject_value never matches.
        db::get_or_create_encryption_key(&pool, &bc.name, "user", "99", &master)
            .await
            .unwrap();

        let data_keys =
            db::list_active_data_keys_for_subject_value(&pool, &bc.name, "42", Some(&master))
                .await
                .unwrap();
        assert_eq!(data_keys.len(), 2);

        // Each resolved key genuinely decrypts something sealed under its
        // own real DataKey - proven indirectly (`DataKey` has no
        // `PartialEq`/`Debug` by design).
        for data_key in &data_keys {
            let ciphertext = skilj_core::encryption::encrypt_leaf(data_key, "hello");
            assert_eq!(
                skilj_core::encryption::decrypt_leaf(data_key, &ciphertext).unwrap(),
                "hello"
            );
        }
    });
}

#[test]
fn list_active_data_keys_for_subject_value_excludes_a_destroyed_key() {
    runtime().block_on(async {
        let Some(pool) = test_pool().await else {
            return;
        };
        let bc = seed_bounded_context(&pool).await;
        let master = KeyService::new(InMemoryKeyProvider::from_bytes([7u8; 32]));

        db::get_or_create_encryption_key(&pool, &bc.name, "user", "42", &master)
            .await
            .unwrap();
        db::destroy_encryption_key(&pool, &bc.name, "user", "42", test_now())
            .await
            .unwrap();

        let data_keys =
            db::list_active_data_keys_for_subject_value(&pool, &bc.name, "42", Some(&master))
                .await
                .unwrap();
        assert!(data_keys.is_empty());
    });
}

#[test]
fn list_active_data_keys_for_subject_value_is_empty_for_an_unknown_subject_with_no_master_key_needed(
) {
    runtime().block_on(async {
        let Some(pool) = test_pool().await else {
            return;
        };
        let bc = seed_bounded_context(&pool).await;

        let data_keys = db::list_active_data_keys_for_subject_value(&pool, &bc.name, "nope", None)
            .await
            .unwrap();
        assert!(data_keys.is_empty());
    });
}

/// A subject that *does* have an active key, queried with no master key
/// configured at all, is a real, actionable configuration error - not a
/// silent empty result - the identical precedent
/// `resolve_encryption_keys`/`resolve_data_keys_for_reading` already set.
#[test]
fn list_active_data_keys_for_subject_value_errors_when_master_key_missing_but_a_key_exists() {
    runtime().block_on(async {
        let Some(pool) = test_pool().await else {
            return;
        };
        let bc = seed_bounded_context(&pool).await;
        let master = KeyService::new(InMemoryKeyProvider::from_bytes([8u8; 32]));

        db::get_or_create_encryption_key(&pool, &bc.name, "user", "42", &master)
            .await
            .unwrap();

        // `Vec<DataKey>` has no `Debug` (`DataKey` deliberately doesn't),
        // so `unwrap_err()` can't be used here - matched by hand instead.
        match db::list_active_data_keys_for_subject_value(&pool, &bc.name, "42", None).await {
            Err(err) => assert_eq!(
                err.code(),
                skilj_core::encryption::Error::MasterKeyNotConfigured.code()
            ),
            Ok(_) => panic!("expected MasterKeyNotConfigured"),
        }
    });
}

/// A granted subject with no active key (forgotten) is recorded in the
/// accumulator as a miss, so a page of events sharing that subject looks
/// it up once rather than once per event.
#[test]
fn resolve_data_keys_for_reading_records_a_forgotten_subject_as_a_miss() {
    runtime().block_on(async {
        let Some(pool) = test_pool().await else {
            return;
        };
        let bc = seed_bounded_context(&pool).await;
        let role = seed_role(&pool, false).await;
        let mapping = RoleAccessMapping {
            can_read_sensitive: true,
            ..seed_active_role_access_mapping(&pool, &role, &bc, AccessLevel::Read).await
        };
        let master = KeyService::new(InMemoryKeyProvider::from_bytes([9u8; 32]));
        let sensitive_fields = [skilj_core::shared::SensitiveField {
            field: "email".into(),
            subject_key: "user".into(),
            subject_field: "user_id".into(),
        }];
        db::get_or_create_encryption_key(&pool, &bc.name, "user", "kept", &master)
            .await
            .unwrap();
        db::get_or_create_encryption_key(&pool, &bc.name, "user", "gone", &master)
            .await
            .unwrap();
        db::destroy_encryption_key(&pool, &bc.name, "user", "gone", test_now())
            .await
            .unwrap();

        let mut resolved = std::collections::HashMap::new();
        for user_id in ["kept", "gone"] {
            db::resolve_data_keys_for_reading(
                &pool,
                &bc.name,
                &sensitive_fields,
                &format!(r#"{{"user_id":"{user_id}","email":"x"}}"#),
                &mapping,
                Some(&master),
                &mut resolved,
            )
            .await
            .unwrap();
        }

        let entry = |v: &str| resolved.get(&("user".to_string(), v.to_string()));
        assert!(matches!(entry("kept"), Some(Some(_))));
        assert!(matches!(entry("gone"), Some(None)));
    });
}

/// `schedule_position`/`last_fired_at` belong to the scheduler once a row
/// exists. Re-registration (every instance re-registers every type at
/// startup) builds its `EventType` from an unlocked read; if the scheduler
/// fires between that read and the write, writing the stale copies back
/// would rewind the position and re-fire the occurrence. The one moment
/// registration does set the position - scheduling newly enabled - still
/// works.
#[test]
fn re_registration_never_rewinds_what_the_scheduler_advanced() {
    runtime().block_on(async {
        let Some(pool) = test_pool().await else {
            return;
        };
        let bc = seed_bounded_context(&pool).await;
        let et = seed_event_type(&pool, &bc).await;
        let enabled_at = test_now() - jiff::SignedDuration::from_hours(1);
        let enabled = EventType {
            system_triggered_allowed: true,
            system_triggered_schedule: Some("0 0 * * * * *".to_string()),
            missed_occurrence_policy: Some(
                skilj_core::event_store::MissedOccurrencePolicy::ReplayBacklog,
            ),
            schedule_position: Some(enabled_at),
            ..et.clone()
        };
        db::upsert_event_type(&pool, &enabled).await.unwrap();
        let stale = db::get_event_type(&pool, &bc.name, &et.name)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(
            stale.schedule_position,
            Some(enabled_at),
            "opting in sets it"
        );

        // The scheduler fires, after registration's read.
        let fired_at = test_now();
        sqlx::query(sqlx::AssertSqlSafe(format!(
            "UPDATE \"bc_{}\".event_types SET schedule_position = $1, last_fired_at = $1 \
             WHERE name = $2",
            bc.name
        )))
        .bind(fired_at.to_sqlx())
        .bind(&et.name)
        .execute(&pool)
        .await
        .unwrap();

        // Registration writes what it read.
        db::upsert_event_type(&pool, &stale).await.unwrap();
        let after = db::get_event_type(&pool, &bc.name, &et.name)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(after.schedule_position, Some(fired_at));
        assert_eq!(after.last_fired_at, Some(fired_at));
    });
}

/// docs/architecture.md §87: `delete_expired_idempotency_keys` removes
/// only keys recorded before the cutoff, at most `batch` per call.
#[test]
fn expired_idempotency_keys_are_deleted_in_bounded_batches() {
    runtime().block_on(async {
        let Some(pool) = test_pool().await else {
            return;
        };
        let bc = seed_bounded_context(&pool).await;
        let now = test_now();
        for (key, age_minutes) in [("a", 120), ("b", 90), ("c", 61), ("fresh", 5)] {
            sqlx::query(sqlx::AssertSqlSafe(format!(
                "INSERT INTO \"bc_{}\".idempotency_keys \
                 (command_type_name, client_id, idempotency_key, triggered_event_sequences, created_at) \
                 VALUES ('Withdraw', 'client', $1, '{{1}}', $2)",
                bc.name
            )))
            .bind(key)
            .bind((now - jiff::SignedDuration::from_mins(age_minutes)).to_sqlx())
            .execute(&pool)
            .await
            .unwrap();
        }

        let cutoff = now - jiff::SignedDuration::from_hours(1);
        let mut deleted = Vec::new();
        for _ in 0..3 {
            deleted.push(
                db::delete_expired_idempotency_keys(&pool, &bc.name, cutoff, 2)
                    .await
                    .unwrap(),
            );
        }
        assert_eq!(deleted, vec![2, 1, 0]);

        let remaining: Vec<String> = sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
            "SELECT idempotency_key FROM \"bc_{}\".idempotency_keys",
            bc.name
        )))
        .fetch_all(&pool)
        .await
        .unwrap();
        assert_eq!(remaining, vec!["fresh".to_string()]);
    });
}

/// docs/architecture.md §163: `delete_expired_deadlines` removes only
/// deadlines resolved before the cutoff, at most `batch` per call - never
/// a pending or firing one, however old.
#[test]
fn resolved_deadlines_past_their_retention_are_deleted_in_bounded_batches() {
    runtime().block_on(async {
        let Some(pool) = test_pool().await else {
            return;
        };
        let bc = seed_bounded_context(&pool).await;
        let now = test_now();
        let old = now - jiff::SignedDuration::from_hours(960);
        for (id, status, resolved_at) in [
            ("fired", "fired", Some(old)),
            ("cancelled", "cancelled", Some(old)),
            ("parked", "parked", Some(old)),
            ("forgotten", "forgotten", Some(old)),
            (
                "recent",
                "fired",
                Some(now - jiff::SignedDuration::from_hours(24)),
            ),
            ("pending", "pending", None),
            ("firing", "firing", None),
        ] {
            sqlx::query(sqlx::AssertSqlSafe(format!(
                "INSERT INTO \"bc_{}\".deadlines \
                 (id, schedule_name, fire_at, tags, target_bounded_context, target_command_type, \
                  payload, status, created_at, resolved_at) \
                 VALUES ($1, 's', $2, '[]'::jsonb, 'x', 'C', '{{}}', $3, $2, $4)",
                bc.name
            )))
            .bind(id)
            .bind(old.to_sqlx())
            .bind(status)
            .bind(resolved_at.map(|t| t.to_sqlx()))
            .execute(&pool)
            .await
            .unwrap();
        }

        let cutoff = now - jiff::SignedDuration::from_hours(720);
        let mut deleted = Vec::new();
        for _ in 0..3 {
            deleted.push(
                db::delete_expired_deadlines(&pool, &bc.name, cutoff, 3)
                    .await
                    .unwrap(),
            );
        }
        assert_eq!(deleted, vec![3, 1, 0]);

        let mut remaining: Vec<String> = sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
            "SELECT id FROM \"bc_{}\".deadlines",
            bc.name
        )))
        .fetch_all(&pool)
        .await
        .unwrap();
        remaining.sort();
        assert_eq!(remaining, vec!["firing", "pending", "recent"]);
    });
}

/// docs/architecture.md §107: `get_or_create_encryption_key`'s insert can
/// lose to a concurrent provisioner whose key a concurrent `forgetSubject`
/// then destroys before the loser re-reads it - no active key at all. That
/// used to `expect` and panic; it provisions again instead. Reproduced with
/// a trigger that skips the first insert (so it neither inserts nor
/// conflicts) while no active key exists.
#[test]
fn get_or_create_encryption_key_survives_a_key_vanishing_mid_provision() {
    runtime().block_on(async {
        let Some(pool) = test_pool().await else {
            return;
        };
        let bc = seed_bounded_context(&pool).await;
        let schema = format!("\"bc_{}\"", bc.name);
        sqlx::raw_sql(sqlx::AssertSqlSafe(format!(
            "CREATE SEQUENCE {schema}.skip_once;
             CREATE FUNCTION {schema}.skip_first_insert() RETURNS trigger AS $$
             BEGIN
                 IF nextval('{schema}.skip_once') = 1 THEN RETURN NULL; END IF;
                 RETURN NEW;
             END $$ LANGUAGE plpgsql;
             CREATE TRIGGER skip_first_insert BEFORE INSERT ON {schema}.encryption_keys
                 FOR EACH ROW EXECUTE FUNCTION {schema}.skip_first_insert();"
        )))
        .execute(&pool)
        .await
        .unwrap();

        let master = KeyService::new(InMemoryKeyProvider::from_bytes([4u8; 32]));
        let (key, _id, _data_key) =
            db::get_or_create_encryption_key(&pool, &bc.name, "user", "7", &master)
                .await
                .expect("provisioning must not fail (or panic) when the key vanished");
        assert_eq!(key.status, EncryptionKeyStatus::Active);
        assert!(db::get_active_encryption_key(&pool, &bc.name, "user", "7")
            .await
            .unwrap()
            .is_some());
    });
}

// --- Secrets (docs/architecture.md §Secret) ---
//
// The leak list this pass is checked against, item by item:
//   * rotation actually shreds the previous version's key (test 1);
//   * an adapter with no grant is refused (test 2);
//   * revoke shreds and ends the active version (test 3);
//   * a normal query / the inspector sees metadata only, never the value
//     (test 4), and at rest even the raw row is ciphertext (test 6);
//   * the read audit is a summary on the row, not an event per fetch
//     (test 5).
// Command payloads / idempotency / parked deliveries: a secret never
// enters one by construction - `SecretValue` is not `Serialize`, so it
// cannot be embedded in a payload at all - and skilj's own idempotency
// records store only event sequences, never a payload. See the
// architecture write-up.

fn secret_subject(name: &str, version: i64) -> String {
    skilj_core::secrets::subject_value(name, version)
}

/// Put a first version, then put again: the new version is active, the old
/// one is retired, and - the point - the old version's `EncryptionKey` is
/// genuinely destroyed (`wrapped_key` nulled), so nobody holding the master
/// key can recover the previous secret from a database dump.
#[test]
fn put_secret_value_rotates_and_shreds_the_previous_version_key() {
    runtime().block_on(async {
        let Some(pool) = test_pool().await else {
            return;
        };
        let bc = seed_bounded_context(&pool).await;
        let master = KeyService::new(InMemoryKeyProvider::from_bytes([21u8; 32]));
        let role = seed_role(&pool, false).await;
        let name = "github-oauth-refresh";

        let v1 = db::put_secret_value(
            &pool,
            &bc.name,
            name,
            &skilj_core::secrets::SecretValue::new("refresh-token-1"),
            None,
            &master,
            test_now(),
        )
        .await
        .unwrap();
        assert_eq!(v1.version, 1);
        assert_eq!(v1.status, skilj_core::secrets::SecretStatus::Active);
        assert!(
            db::get_active_encryption_key(
                &pool,
                &bc.name,
                skilj_core::secrets::SUBJECT_KEY,
                &secret_subject(name, 1),
            )
            .await
            .unwrap()
            .is_some(),
            "the first version must have provisioned a key"
        );

        let v2 = db::put_secret_value(
            &pool,
            &bc.name,
            name,
            &skilj_core::secrets::SecretValue::new("refresh-token-2"),
            None,
            &master,
            test_now(),
        )
        .await
        .unwrap();
        assert_eq!(v2.version, 2);
        assert_eq!(v2.status, skilj_core::secrets::SecretStatus::Active);

        // The previous version's key is gone - real crypto-shredding.
        assert_eq!(
            db::get_active_encryption_key(
                &pool,
                &bc.name,
                skilj_core::secrets::SUBJECT_KEY,
                &secret_subject(name, 1),
            )
            .await
            .unwrap(),
            None,
            "rotating must destroy the previous version's key"
        );

        db::grant_secret_access(&pool, &bc.name, name, &role.id, test_now())
            .await
            .unwrap();
        let fetched = db::fetch_secret_value(&pool, &bc.name, name, &role.id, &master, test_now())
            .await
            .unwrap();
        assert_eq!(fetched.expose(), "refresh-token-2");
    });
}

/// An adapter with no grant on this secret is refused - and, because the
/// grant is checked before the secret is even looked up, the refusal is the
/// same whether or not the secret exists.
#[test]
fn fetch_secret_value_refuses_an_adapter_without_a_grant() {
    runtime().block_on(async {
        let Some(pool) = test_pool().await else {
            return;
        };
        let bc = seed_bounded_context(&pool).await;
        let master = KeyService::new(InMemoryKeyProvider::from_bytes([22u8; 32]));
        let granted = seed_role(&pool, false).await;
        let stranger = seed_role(&pool, false).await;
        let name = "payments-api-key";

        db::put_secret_value(
            &pool,
            &bc.name,
            name,
            &skilj_core::secrets::SecretValue::new("sk_live_123"),
            None,
            &master,
            test_now(),
        )
        .await
        .unwrap();
        db::grant_secret_access(&pool, &bc.name, name, &granted.id, test_now())
            .await
            .unwrap();

        match db::fetch_secret_value(&pool, &bc.name, name, &stranger.id, &master, test_now()).await
        {
            Err(e) => assert_eq!(e.code(), "secret_access_not_granted"),
            Ok(_) => panic!("an ungranted adapter must be refused"),
        }
    });
}

/// Revoking ends the active version and shreds its key; a later fetch (even
/// by a still-granted adapter) finds nothing to decrypt.
#[test]
fn revoke_secret_shreds_and_ends_the_active_version() {
    runtime().block_on(async {
        let Some(pool) = test_pool().await else {
            return;
        };
        let bc = seed_bounded_context(&pool).await;
        let master = KeyService::new(InMemoryKeyProvider::from_bytes([23u8; 32]));
        let role = seed_role(&pool, false).await;
        let name = "expired-oauth-token";

        db::put_secret_value(
            &pool,
            &bc.name,
            name,
            &skilj_core::secrets::SecretValue::new("to-be-revoked"),
            None,
            &master,
            test_now(),
        )
        .await
        .unwrap();
        db::grant_secret_access(&pool, &bc.name, name, &role.id, test_now())
            .await
            .unwrap();

        let revoked = db::revoke_secret(&pool, &bc.name, name, test_now())
            .await
            .unwrap();
        assert_eq!(revoked.status, skilj_core::secrets::SecretStatus::Revoked);

        assert_eq!(
            db::get_active_secret(&pool, &bc.name, name).await.unwrap(),
            None
        );
        assert_eq!(
            db::get_active_encryption_key(
                &pool,
                &bc.name,
                skilj_core::secrets::SUBJECT_KEY,
                &secret_subject(name, 1),
            )
            .await
            .unwrap(),
            None
        );
        match db::fetch_secret_value(&pool, &bc.name, name, &role.id, &master, test_now()).await {
            Err(e) => assert_eq!(e.code(), "secret_not_active"),
            Ok(_) => panic!("a revoked secret must not be fetchable"),
        }
    });
}

/// A normal query returns `Secret` metadata only - the type physically has
/// no value field, so the plaintext cannot appear in `list_active_secrets`
/// or in a debug rendering of it.
#[test]
fn secret_metadata_never_carries_the_value() {
    runtime().block_on(async {
        let Some(pool) = test_pool().await else {
            return;
        };
        let bc = seed_bounded_context(&pool).await;
        let master = KeyService::new(InMemoryKeyProvider::from_bytes([24u8; 32]));
        let name = "stripe-secret";

        db::put_secret_value(
            &pool,
            &bc.name,
            name,
            &skilj_core::secrets::SecretValue::new("super-secret-plaintext-value"),
            None,
            &master,
            test_now(),
        )
        .await
        .unwrap();

        let listed = db::list_active_secrets(&pool, &bc.name).await.unwrap();
        let one = listed.iter().find(|s| s.name == name).unwrap();
        assert_eq!(one.version, 1);
        assert!(
            !format!("{one:?}").contains("super-secret-plaintext-value"),
            "a normal query's metadata must never contain the value"
        );
        let active = db::get_active_secret(&pool, &bc.name, name)
            .await
            .unwrap()
            .unwrap();
        assert!(!format!("{active:?}").contains("super-secret-plaintext-value"));
    });
}

/// A fetch updates the version row's own `last_read_at`/`last_read_by`
/// summary - the read audit, not an event per fetch.
#[test]
fn fetch_secret_value_records_a_last_read_summary() {
    runtime().block_on(async {
        let Some(pool) = test_pool().await else {
            return;
        };
        let bc = seed_bounded_context(&pool).await;
        let master = KeyService::new(InMemoryKeyProvider::from_bytes([25u8; 32]));
        let role = seed_role(&pool, false).await;
        let name = "audit-me";

        db::put_secret_value(
            &pool,
            &bc.name,
            name,
            &skilj_core::secrets::SecretValue::new("value"),
            None,
            &master,
            test_now(),
        )
        .await
        .unwrap();
        db::grant_secret_access(&pool, &bc.name, name, &role.id, test_now())
            .await
            .unwrap();
        assert_eq!(
            db::get_active_secret(&pool, &bc.name, name)
                .await
                .unwrap()
                .unwrap()
                .last_read_by,
            None
        );

        db::fetch_secret_value(&pool, &bc.name, name, &role.id, &master, test_now())
            .await
            .unwrap();

        let after = db::get_active_secret(&pool, &bc.name, name)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(after.last_read_by.as_deref(), Some(role.id.as_str()));
        assert!(after.last_read_at.is_some());
    });
}

/// A full database dump of a secret row yields ciphertext, not the value -
/// the same "encrypted at rest" property the inspector relies on for a
/// sensitive field. This is what makes the inspector safe without it
/// decrypting anything.
#[test]
fn secret_value_is_ciphertext_at_rest() {
    runtime().block_on(async {
        let Some(pool) = test_pool().await else {
            return;
        };
        let bc = seed_bounded_context(&pool).await;
        let master = KeyService::new(InMemoryKeyProvider::from_bytes([26u8; 32]));
        let name = "at-rest";

        db::put_secret_value(
            &pool,
            &bc.name,
            name,
            &skilj_core::secrets::SecretValue::new("plaintext-in-the-clear"),
            None,
            &master,
            test_now(),
        )
        .await
        .unwrap();

        let schema = format!("\"bc_{}\"", bc.name);
        let stored: String = sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
            "SELECT ciphertext FROM {schema}.secret_versions WHERE name = $1 AND status = 'active'"
        )))
        .bind(name)
        .fetch_one(&pool)
        .await
        .unwrap();
        assert_ne!(stored, "plaintext-in-the-clear");
        assert!(!stored.contains("plaintext-in-the-clear"));
    });
}

/// Two concurrent rotations of one secret serialize on the per-secret
/// advisory lock: both succeed, one is version 1 and the other version 2,
/// and exactly one version is left active.
#[test]
fn concurrent_rotations_of_one_secret_serialize() {
    runtime().block_on(async {
        let Some(pool) = test_pool().await else {
            return;
        };
        let bc = seed_bounded_context(&pool).await;
        let master = KeyService::new(InMemoryKeyProvider::from_bytes([27u8; 32]));
        let name = "concurrent-rotation";
        let value_a = skilj_core::secrets::SecretValue::new("a");
        let value_b = skilj_core::secrets::SecretValue::new("b");

        let (a, b) = tokio::join!(
            db::put_secret_value(&pool, &bc.name, name, &value_a, None, &master, test_now()),
            db::put_secret_value(&pool, &bc.name, name, &value_b, None, &master, test_now()),
        );
        let mut versions = [a.unwrap().version, b.unwrap().version];
        versions.sort();
        assert_eq!(versions, [1, 2]);

        let active = db::list_active_secrets(&pool, &bc.name)
            .await
            .unwrap()
            .into_iter()
            .filter(|s| s.name == name)
            .count();
        assert_eq!(active, 1);
    });
}

/// The public `destroy_encryption_key` refuses the secrets namespace, so the
/// only way to shred a secret version's key is its own rotation/revocation,
/// which retire the version row with it. After the refusal the secret is
/// untouched and still fetchable.
#[test]
fn destroy_encryption_key_refuses_a_secret_version_key() {
    runtime().block_on(async {
        let Some(pool) = test_pool().await else {
            return;
        };
        let bc = seed_bounded_context(&pool).await;
        let master = KeyService::new(InMemoryKeyProvider::from_bytes([28u8; 32]));
        let role = seed_role(&pool, false).await;
        let name = "linkedin-oauth";

        db::put_secret_value(
            &pool,
            &bc.name,
            name,
            &skilj_core::secrets::SecretValue::new("token"),
            None,
            &master,
            test_now(),
        )
        .await
        .unwrap();

        let err = db::destroy_encryption_key(
            &pool,
            &bc.name,
            skilj_core::secrets::SUBJECT_KEY,
            &secret_subject(name, 1),
            test_now(),
        )
        .await
        .unwrap_err();
        assert_eq!(
            err.code(),
            skilj_core::secrets::Error::ReservedSubjectKey.code()
        );

        db::grant_secret_access(&pool, &bc.name, name, &role.id, test_now())
            .await
            .unwrap();
        let fetched = db::fetch_secret_value(&pool, &bc.name, name, &role.id, &master, test_now())
            .await
            .unwrap();
        assert_eq!(fetched.expose(), "token");
    });
}

/// The public provisioning door refuses the secrets namespace too, so an
/// application cannot `get_or_create_encryption_key` its way onto a secret
/// version's key.
#[test]
fn get_or_create_encryption_key_refuses_the_secrets_namespace() {
    runtime().block_on(async {
        let Some(pool) = test_pool().await else {
            return;
        };
        let bc = seed_bounded_context(&pool).await;
        let master = KeyService::new(InMemoryKeyProvider::from_bytes([29u8; 32]));

        match db::get_or_create_encryption_key(
            &pool,
            &bc.name,
            skilj_core::secrets::SUBJECT_KEY,
            &secret_subject("linkedin", 1),
            &master,
        )
        .await
        {
            Err(e) => assert_eq!(
                e.code(),
                skilj_core::secrets::Error::ReservedSubjectKey.code()
            ),
            Ok(_) => panic!("the secrets namespace must be reserved for provisioning"),
        }
    });
}

/// The public unwrap door refuses it as well; the only way to a secret
/// version's `DataKey` is `fetch_secret_value`.
#[test]
fn get_active_data_key_refuses_the_secrets_namespace() {
    runtime().block_on(async {
        let Some(pool) = test_pool().await else {
            return;
        };
        let bc = seed_bounded_context(&pool).await;
        let master = KeyService::new(InMemoryKeyProvider::from_bytes([30u8; 32]));
        let name = "unwrap-door";
        db::put_secret_value(
            &pool,
            &bc.name,
            name,
            &skilj_core::secrets::SecretValue::new("v"),
            None,
            &master,
            test_now(),
        )
        .await
        .unwrap();

        match db::get_active_data_key(
            &pool,
            &bc.name,
            skilj_core::secrets::SUBJECT_KEY,
            &secret_subject(name, 1),
            &master,
        )
        .await
        {
            Err(e) => assert_eq!(
                e.code(),
                skilj_core::secrets::Error::ReservedSubjectKey.code()
            ),
            Ok(_) => panic!("the secrets namespace must be reserved for unwrapping"),
        }
    });
}

/// The projection decrypt-on-read lookup matches on `subject_value` across
/// every namespace and so excludes the reserved one: a subject value that
/// collides with a secret version's hand out the other namespace's key,
/// never the secret's.
#[test]
fn list_active_data_keys_for_subject_value_excludes_the_secrets_namespace() {
    runtime().block_on(async {
        let Some(pool) = test_pool().await else {
            return;
        };
        let bc = seed_bounded_context(&pool).await;
        let master = KeyService::new(InMemoryKeyProvider::from_bytes([31u8; 32]));
        let name = "shadowed";
        let subject_value = secret_subject(name, 1);

        db::put_secret_value(
            &pool,
            &bc.name,
            name,
            &skilj_core::secrets::SecretValue::new("secret-value"),
            None,
            &master,
            test_now(),
        )
        .await
        .unwrap();
        // A non-reserved key sharing the exact subject value.
        let (_key, _id, user_key) =
            db::get_or_create_encryption_key(&pool, &bc.name, "user", &subject_value, &master)
                .await
                .unwrap();
        let ciphertext = skilj_core::encryption::encrypt_leaf(&user_key, "user-value");

        let keys = db::list_active_data_keys_for_subject_value(
            &pool,
            &bc.name,
            &subject_value,
            Some(&master),
        )
        .await
        .unwrap();
        assert_eq!(keys.len(), 1, "the reserved key must be excluded");
        assert_eq!(
            skilj_core::encryption::decrypt_leaf(&keys[0], &ciphertext).unwrap(),
            "user-value"
        );
    });
}

/// An events row whose `origin_kind` this build doesn't know - as a
/// newer skilj version sharing the database writes - reads back as
/// `EventOrigin::Unknown` through both row decoders (the single-row one
/// and the batched one), instead of panicking the reader (issue #121).
/// Writing such an origin back is refused, not guessed at.
#[test]
fn an_origin_kind_from_a_newer_version_reads_back_as_unknown() {
    runtime().block_on(async {
        let Some(pool) = test_pool().await else {
            return;
        };
        let bc = seed_bounded_context(&pool).await;
        let et = seed_event_type(&pool, &bc).await;
        let schema = format!("\"bc_{}\"", bc.name);

        // A newer version widens the check before it writes a new kind.
        let constraint: (String,) = sqlx::query_as(sqlx::AssertSqlSafe(format!(
            "SELECT conname::text FROM pg_constraint \
             WHERE conrelid = '{schema}.events'::regclass AND contype = 'c' \
             AND pg_get_constraintdef(oid) LIKE '%origin_kind%'"
        )))
        .fetch_one(&pool)
        .await
        .unwrap();
        sqlx::query(sqlx::AssertSqlSafe(format!(
            "ALTER TABLE {schema}.events DROP CONSTRAINT \"{}\"",
            constraint.0
        )))
        .execute(&pool)
        .await
        .unwrap();
        sqlx::query(sqlx::AssertSqlSafe(format!(
            "INSERT INTO {schema}.events (sequence, event_type_name, payload, metadata_type, \
             metadata_version, metadata_client_id, metadata_created_at, tags, origin_kind) \
             VALUES (1, $1, '{{\"amount\":1}}', 'test', 1, 'system', now(), '[]', \
             'from_a_newer_version')"
        )))
        .bind(&et.name)
        .execute(&pool)
        .await
        .unwrap();

        let unknown = EventOrigin::Unknown {
            kind: "from_a_newer_version".to_string(),
        };
        let single = db::get_event_by_sequence(&pool, &bc.name, 1)
            .await
            .unwrap()
            .expect("the row is there");
        assert_eq!(single.origin, unknown);
        let listed = db::list_events_for_bounded_context(&pool, &bc.name)
            .await
            .unwrap();
        assert_eq!(listed.len(), 1);
        assert_eq!(listed[0].origin, unknown);

        let mut copy = single.clone();
        copy.sequence = 2;
        let refused = db::insert_event(&pool, &copy, None).await.unwrap_err();
        assert!(
            matches!(
                refused,
                skilj_core::error::Error::Unsupported {
                    what: "EventOrigin"
                }
            ),
            "{refused:?}"
        );
    });
}

/// An `external_triggered` event row with `origin_source_content` set to NULL
/// must return `sqlx::Error::Decode` naming the bounded context, sequence,
/// origin kind, and missing column on both single-row and batched reads,
/// instead of panicking. Uses an unprotected event type from `seed_event_type`
/// (no sensitive, private, or subject-scoped blob fields) so the
/// `protect_external_source` trigger leaves `origin_source_content` NULL.
#[test]
fn origin_without_companion_column_external_triggered_returns_decode_error() {
    runtime().block_on(async {
        let Some(pool) = test_pool().await else {
            return;
        };
        let bc = seed_bounded_context(&pool).await;
        let et = seed_event_type(&pool, &bc).await;
        let schema = format!("\"bc_{}\"", bc.name);

        sqlx::query(sqlx::AssertSqlSafe(format!(
            "INSERT INTO {schema}.events (sequence, event_type_name, payload, metadata_type, \
             metadata_version, metadata_client_id, metadata_created_at, tags, origin_kind, \
             origin_source_content) \
             VALUES (1, $1, '{{\"amount\":1}}', 'test', 1, 'system', now(), '[]', \
             'external_triggered', NULL)"
        )))
        .bind(&et.name)
        .execute(&pool)
        .await
        .unwrap();

        let single_err = db::get_event_by_sequence(&pool, &bc.name, 1)
            .await
            .unwrap_err();
        let list_err = db::list_events_for_bounded_context(&pool, &bc.name)
            .await
            .unwrap_err();
        for (reader, err) in [
            ("get_event_by_sequence", single_err),
            ("list_events_for_bounded_context", list_err),
        ] {
            assert!(
                matches!(
                    &err,
                    skilj_core::error::Error::Database(sqlx::Error::Decode(msg))
                        if {
                            let text = msg.to_string();
                            text.contains(&bc.name)
                                && text.contains("event sequence 1 ")
                                && text.contains("external_triggered")
                                && text.contains("origin_source_content")
                        }
                ),
                "{reader}: expected Decode error naming bounded context '{}', sequence 1, \
                 'external_triggered', and 'origin_source_content'; got: {err:?}",
                bc.name
            );
        }
    });
}

/// A `command_triggered` event row with `origin_command_id` set to NULL must
/// return `sqlx::Error::Decode` naming the bounded context, sequence, origin
/// kind, and missing column on both single-row and batched reads, instead of
/// panicking.
#[test]
fn origin_without_companion_column_command_triggered_returns_decode_error() {
    runtime().block_on(async {
        let Some(pool) = test_pool().await else {
            return;
        };
        let bc = seed_bounded_context(&pool).await;
        let et = seed_event_type(&pool, &bc).await;
        let schema = format!("\"bc_{}\"", bc.name);

        sqlx::query(sqlx::AssertSqlSafe(format!(
            "INSERT INTO {schema}.events (sequence, event_type_name, payload, metadata_type, \
             metadata_version, metadata_client_id, metadata_created_at, tags, origin_kind, \
             origin_command_id) \
             VALUES (1, $1, '{{\"amount\":1}}', 'test', 1, 'system', now(), '[]', \
             'command_triggered', NULL)"
        )))
        .bind(&et.name)
        .execute(&pool)
        .await
        .unwrap();

        let single_err = db::get_event_by_sequence(&pool, &bc.name, 1)
            .await
            .unwrap_err();
        let list_err = db::list_events_for_bounded_context(&pool, &bc.name)
            .await
            .unwrap_err();
        for (reader, err) in [
            ("get_event_by_sequence", single_err),
            ("list_events_for_bounded_context", list_err),
        ] {
            assert!(
                matches!(
                    &err,
                    skilj_core::error::Error::Database(sqlx::Error::Decode(msg))
                        if {
                            let text = msg.to_string();
                            text.contains(&bc.name)
                                && text.contains("event sequence 1 ")
                                && text.contains("command_triggered")
                                && text.contains("origin_command_id")
                        }
                ),
                "{reader}: expected Decode error naming bounded context '{}', sequence 1, \
                 'command_triggered', and 'origin_command_id'; got: {err:?}",
                bc.name
            );
        }
    });
}

#[test]
fn projection_subject_key_does_not_decrypt_other_namespaces_with_the_same_value() {
    runtime().block_on(async {
        let Some(pool) = test_pool().await else {
            return;
        };
        let bc = seed_bounded_context(&pool).await;
        let master = KeyService::new(InMemoryKeyProvider::from_bytes([6u8; 32]));
        db::get_or_create_encryption_key(&pool, &bc.name, "user", "42", &master)
            .await
            .unwrap();
        db::get_or_create_encryption_key(&pool, &bc.name, "account", "42", &master)
            .await
            .unwrap();
        let user_key = db::get_active_data_key(&pool, &bc.name, "user", "42", &master)
            .await
            .unwrap()
            .unwrap();
        let account_key =
            db::projection_subject_data_key(&pool, &bc.name, "account", "42", Some(&master))
                .await
                .unwrap()
                .unwrap();
        let user_ciphertext = skilj_core::encryption::encrypt_leaf(&user_key, "private user");
        let account_ciphertext =
            skilj_core::encryption::encrypt_leaf(&account_key, "private account");
        let state = serde_json::json!({ "user": user_ciphertext, "account": account_ciphertext })
            .to_string();
        let rendered: serde_json::Value = serde_json::from_str(
            &skilj_core::projections::read_projection(&state, &[account_key]),
        )
        .unwrap();
        assert_eq!(rendered["user"], user_ciphertext);
        assert_eq!(rendered["account"], "private account");
        assert!(
            db::projection_subject_data_key(&pool, &bc.name, "unknown", "42", None)
                .await
                .unwrap()
                .is_none()
        );
        db::destroy_encryption_key(&pool, &bc.name, "account", "42", test_now())
            .await
            .unwrap();
        assert!(
            db::projection_subject_data_key(&pool, &bc.name, "account", "42", None)
                .await
                .unwrap()
                .is_none()
        );
    });
}

#[test]
fn external_source_protection_scrubs_history_and_guards_legacy_writers() {
    runtime().block_on(async {
        let Some(pool) = test_pool().await else { return; };
        let bc = seed_bounded_context(&pool).await;
        let mut et = seed_event_type(&pool, &bc).await;
        let event = sample_event(&bc, &et, 0, "adapter");
        db::insert_event(&pool, &event, None).await.unwrap();
        et.private_fields.push(skilj_core::shared::PrivateField {
            field:"amount".into(),kind:skilj_core::shared::PrivateFieldKind::Own,capability:None,addressee_field:None,
        });
        db::upsert_event_type(&pool, &et).await.unwrap();
        let schema = format!("\"bc_{}\"",bc.name.replace('"',"\"\""));
        let raw = || sqlx::query_scalar::<_,String>(sqlx::AssertSqlSafe(format!("SELECT origin_source_content FROM {schema}.events WHERE sequence = 0")));
        assert_eq!(raw().fetch_one(&pool).await.unwrap(),"[redacted]");
        let loaded = db::get_event_by_sequence(&pool,&bc.name,0).await.unwrap().unwrap();
        assert_eq!(loaded.payload,event.payload); assert_eq!(loaded.metadata,event.metadata);
        assert!(matches!(loaded.origin,EventOrigin::ExternalTriggered {source_context:Some(ref source),..} if source=="adapter-1"));
        // A stale instance still sends an unprotected declaration and raw
        // source. The database uses the current declaration instead.
        db::insert_event(&pool, &sample_event(&bc,&event.event_type,1,"adapter"),None).await.unwrap();
        let stored: String = sqlx::query_scalar(sqlx::AssertSqlSafe(format!("SELECT origin_source_content FROM {schema}.events WHERE sequence = 1"))).fetch_one(&pool).await.unwrap();
        assert_eq!(stored,"[redacted]");
        // Simulate a pre-upgrade context, then migrate it concurrently.
        sqlx::raw_sql(sqlx::AssertSqlSafe(format!(
            "DROP TRIGGER protect_external_source ON {schema}.events; DROP TRIGGER protect_existing_external_sources ON {schema}.event_types; UPDATE {schema}.events SET origin_source_content='legacy plaintext';"
        ))).execute(&pool).await.unwrap();
        for result in futures_util::future::join_all((0..4).map(|_|db::ensure_source_content_protection(&pool,&bc.name))).await { result.unwrap(); }
        assert_eq!(raw().fetch_one(&pool).await.unwrap(),"[redacted]");
        db::ensure_source_content_protection(&pool,&bc.name).await.unwrap();
        // Removing a protection never restores discarded raw content.
        et.private_fields.clear();db::upsert_event_type(&pool,&et).await.unwrap();
        assert_eq!(raw().fetch_one(&pool).await.unwrap(),"[redacted]");
        let plain = seed_event_type(&pool,&bc).await;
        let plain_event=sample_event(&bc,&plain,2,"adapter");
        db::insert_event(&pool,&plain_event,None).await.unwrap();
        assert_eq!(db::get_event_by_sequence(&pool,&bc.name,2).await.unwrap().unwrap(),plain_event);
    });
}

#[test]
fn active_mapping_reads_reject_a_revoked_role() {
    runtime().block_on(async {
        let Some(pool) = test_pool().await else {
            return;
        };
        let role = seed_role(&pool, false).await;
        let revoked_role = Role {
            status: RoleStatus::Revoked,
            revoked_at: Some(test_now()),
            ..role.clone()
        };
        db::update_role(&pool, &revoked_role).await.unwrap();

        let bc = seed_bounded_context(&pool).await;
        let orphaned_active_mapping = RoleAccessMapping {
            role: revoked_role.clone(),
            bounded_context: bc.clone(),
            level: AccessLevel::Admin,
            can_read_sensitive: true,
            scope: None,
            capabilities: Default::default(),
            delegable: Default::default(),
            status: RoleStatus::Active,
            created_at: test_now(),
            revoked_at: None,
        };
        db::insert_role_access_mapping(&pool, &orphaned_active_mapping)
            .await
            .unwrap();

        assert_eq!(
            db::get_active_role_access_mapping(&pool, &revoked_role.id, &bc.name)
                .await
                .unwrap(),
            None
        );
        assert!(db::list_accessible_grants(&pool, &revoked_role.id)
            .await
            .unwrap()
            .is_empty());
        assert!(
            db::list_accessible_bounded_context_names(&pool, &revoked_role.id)
                .await
                .unwrap()
                .is_empty()
        );
        assert!(
            db::list_active_role_access_mappings_for_role(&pool, &revoked_role.id)
                .await
                .unwrap()
                .is_empty()
        );
        assert!(
            db::list_active_role_access_mappings_for_bounded_context(&pool, &bc)
                .await
                .unwrap()
                .is_empty()
        );
    });
}

/// `db::commit` refuses a transaction a failed statement aborted, where a
/// plain `COMMIT` would roll it back and report success, and keeps nothing
/// written in it; a healthy transaction commits as before
/// (docs/architecture.md §271).
#[test]
fn commit_refuses_a_transaction_postgres_already_aborted() {
    runtime().block_on(async {
        let Some(pool) = test_pool().await else {
            return;
        };
        sqlx::raw_sql("CREATE TABLE IF NOT EXISTS commit_probe (id int PRIMARY KEY)")
            .execute(&pool)
            .await
            .unwrap();
        sqlx::raw_sql("TRUNCATE commit_probe")
            .execute(&pool)
            .await
            .unwrap();

        // A write, then a failure the caller catches and carries on from.
        let mut tx = pool.begin().await.unwrap();
        sqlx::raw_sql("INSERT INTO commit_probe VALUES (1)")
            .execute(&mut *tx)
            .await
            .unwrap();
        assert!(sqlx::raw_sql("SELECT 1/0").execute(&mut *tx).await.is_err());
        let refused = db::commit(tx)
            .await
            .expect_err("an aborted transaction was committed");
        match refused {
            skilj_core::Error::Database(e) => assert_eq!(
                e.as_database_error().and_then(|d| d.code()).as_deref(),
                Some("25P02"),
                "{e}"
            ),
            other => panic!("not the aborted transaction's error: {other:?}"),
        }

        let mut tx = pool.begin().await.unwrap();
        sqlx::raw_sql("INSERT INTO commit_probe VALUES (2)")
            .execute(&mut *tx)
            .await
            .unwrap();
        db::commit(tx).await.unwrap();

        let ids: Vec<i32> = sqlx::query_scalar("SELECT id FROM commit_probe ORDER BY id")
            .fetch_all(&pool)
            .await
            .unwrap();
        assert_eq!(ids, vec![2]);
    });
}

async fn one_conn_pool(pool: &Pool) -> Pool {
    db::PgPoolOptions::new()
        .max_connections(1)
        .connect_with((*pool.connect_options()).clone())
        .await
        .unwrap()
}

async fn table_scans(pool: &Pool, bc_name: &str, table: &str) -> i64 {
    sqlx::query("SELECT pg_stat_force_next_flush()")
        .execute(pool)
        .await
        .unwrap();
    let row: Option<(i64,)> = sqlx::query_as(
        "SELECT COALESCE(seq_scan, 0)::bigint + COALESCE(idx_scan, 0)::bigint \
         FROM pg_stat_user_tables WHERE schemaname = $1 AND relname = $2",
    )
    .bind(format!("bc_{bc_name}"))
    .bind(table)
    .fetch_optional(pool)
    .await
    .unwrap();
    row.map_or(0, |(scans,)| scans)
}

#[test]
fn projection_headers_and_batched_consumed_event_types_parity_and_queries() {
    runtime().block_on(async {
        let Some(pool) = test_pool().await else {
            return;
        };
        let pool1 = one_conn_pool(&pool).await;
        let bc = seed_bounded_context(&pool1).await;

        let make_et = |name: &str| EventType {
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
        let et_z = make_et("ZetaEvent");
        let et_a = make_et("AlphaEvent");
        let et_m = make_et("MidEvent");
        for et in [&et_z, &et_a, &et_m] {
            db::upsert_event_type(&pool1, et).await.unwrap();
        }

        let proj_b = Projection {
            bounded_context: bc.clone(),
            name: "BetaProj".to_string(),
            schema: r#"{"properties":{"b":{"type":"integer"}}}"#.to_string(),
            schema_version: 2,
            consumed_event_types: vec![et_z.clone(), et_a.clone()],
            sync: true,
            caught_up_to: Some(5),
            owner_tag_key: Some("tenant".to_string()),
            requires_capability: Some("read_beta".to_string()),
        };
        let proj_a = Projection {
            bounded_context: bc.clone(),
            name: "AlphaProj".to_string(),
            schema: r#"{"properties":{"a":{"type":"string"}}}"#.to_string(),
            schema_version: 1,
            consumed_event_types: vec![et_m.clone(), et_a.clone(), et_z.clone()],
            sync: false,
            caught_up_to: None,
            owner_tag_key: None,
            requires_capability: None,
        };
        let proj_c = Projection {
            bounded_context: bc.clone(),
            name: "GammaProj".to_string(),
            schema: r#"{"properties":{}}"#.to_string(),
            schema_version: 3,
            consumed_event_types: Vec::new(),
            sync: false,
            caught_up_to: Some(1),
            owner_tag_key: None,
            requires_capability: Some("read_gamma".to_string()),
        };
        for p in [&proj_b, &proj_a, &proj_c] {
            db::upsert_projection(&pool1, p).await.unwrap();
        }

        // 1. Header helpers: parity, Rust str::cmp ordering, 0 scans on join/event_types tables.
        let before_join = table_scans(&pool1, &bc.name, "projection_consumed_event_types").await;
        let before_et = table_scans(&pool1, &bc.name, "event_types").await;
        let headers = db::list_projection_headers(&pool1, &bc.name).await.unwrap();
        let single_header = db::get_projection_header(&pool1, &bc.name, "BetaProj")
            .await
            .unwrap()
            .unwrap();
        assert_eq!(
            db::get_projection_header(&pool1, &bc.name, "MissingProj")
                .await
                .unwrap(),
            None
        );
        assert_eq!(
            table_scans(&pool1, &bc.name, "projection_consumed_event_types").await - before_join,
            0,
            "header reads must not scan projection_consumed_event_types"
        );
        assert_eq!(
            table_scans(&pool1, &bc.name, "event_types").await - before_et,
            0,
            "header reads must not scan event_types"
        );
        assert_eq!(
            headers.iter().map(|h| h.name.as_str()).collect::<Vec<_>>(),
            vec!["AlphaProj", "BetaProj", "GammaProj"]
        );
        assert_eq!(single_header.bounded_context_name, bc.name);
        assert_eq!(single_header.schema, proj_b.schema);
        assert_eq!(single_header.schema_version, proj_b.schema_version);
        assert_eq!(single_header.sync, proj_b.sync);
        assert_eq!(single_header.caught_up_to, proj_b.caught_up_to);
        assert_eq!(single_header.owner_tag_key, proj_b.owner_tag_key);
        assert_eq!(
            single_header.requires_capability,
            proj_b.requires_capability
        );

        // Unknown context returns None / empty.
        let missing_bc = unique_name("missing_bc");
        assert_eq!(
            db::get_projection_header(&pool1, &missing_bc, "AlphaProj")
                .await
                .unwrap(),
            None
        );
        assert!(db::list_projection_headers(&pool1, &missing_bc)
            .await
            .unwrap()
            .is_empty());

        // 2. Batched list_projections_for_bounded_context and get_projection: parity + <= 1 scan per call.
        let before_join = table_scans(&pool1, &bc.name, "projection_consumed_event_types").await;
        let before_et = table_scans(&pool1, &bc.name, "event_types").await;
        let full_list = db::list_projections_for_bounded_context(&pool1, &bc.name)
            .await
            .unwrap();
        let list_join_scans =
            table_scans(&pool1, &bc.name, "projection_consumed_event_types").await - before_join;
        let list_et_scans = table_scans(&pool1, &bc.name, "event_types").await - before_et;
        assert!(
            list_join_scans <= 1 && list_et_scans <= 1,
            "list_projections_for_bounded_context scanned join={list_join_scans} et={list_et_scans}"
        );
        assert_eq!(
            full_list
                .iter()
                .map(|p| p.name.as_str())
                .collect::<Vec<_>>(),
            vec!["AlphaProj", "BetaProj", "GammaProj"]
        );
        for (header, full) in headers.iter().zip(&full_list) {
            assert_eq!(header.bounded_context_name, full.bounded_context.name);
            assert_eq!(header.name, full.name);
            assert_eq!(header.schema, full.schema);
            assert_eq!(header.schema_version, full.schema_version);
            assert_eq!(header.sync, full.sync);
            assert_eq!(header.caught_up_to, full.caught_up_to);
            assert_eq!(header.owner_tag_key, full.owner_tag_key);
            assert_eq!(header.requires_capability, full.requires_capability);
        }
        assert_eq!(
            full_list[0]
                .consumed_event_types
                .iter()
                .map(|et| et.name.as_str())
                .collect::<Vec<_>>(),
            vec!["AlphaEvent", "MidEvent", "ZetaEvent"]
        );
        assert_eq!(
            full_list[1]
                .consumed_event_types
                .iter()
                .map(|et| et.name.as_str())
                .collect::<Vec<_>>(),
            vec!["AlphaEvent", "ZetaEvent"]
        );
        assert!(full_list[2].consumed_event_types.is_empty());

        let before_join = table_scans(&pool1, &bc.name, "projection_consumed_event_types").await;
        let before_et = table_scans(&pool1, &bc.name, "event_types").await;
        let single_full = db::get_projection(&pool1, &bc.name, "BetaProj")
            .await
            .unwrap()
            .unwrap();
        let get_join_scans =
            table_scans(&pool1, &bc.name, "projection_consumed_event_types").await - before_join;
        let get_et_scans = table_scans(&pool1, &bc.name, "event_types").await - before_et;
        assert!(
            get_join_scans <= 1 && get_et_scans <= 1,
            "get_projection scanned join={get_join_scans} et={get_et_scans}"
        );
        assert_eq!(single_full, full_list[1]);

        // 3. Hard-deleted context handling & concurrent deletion without panics.
        db::hard_delete_bounded_context(&pool1, &bc.name)
            .await
            .unwrap();
        assert_eq!(
            db::get_projection_header(&pool1, &bc.name, "BetaProj")
                .await
                .unwrap(),
            None
        );
        assert!(db::list_projection_headers(&pool1, &bc.name)
            .await
            .unwrap()
            .is_empty());

        for _ in 0..5 {
            let race_bc = seed_bounded_context(&pool).await;
            let race_et = EventType {
                bounded_context: race_bc.clone(),
                ..et_a.clone()
            };
            db::upsert_event_type(&pool, &race_et).await.unwrap();
            let race_proj = Projection {
                bounded_context: race_bc.clone(),
                name: "RaceProj".to_string(),
                schema: r#"{"properties":{}}"#.to_string(),
                schema_version: 1,
                consumed_event_types: vec![race_et],
                sync: false,
                caught_up_to: None,
                owner_tag_key: None,
                requires_capability: None,
            };
            db::upsert_projection(&pool, &race_proj).await.unwrap();

            let (r_get, r_list, r_hget, r_hlist, r_del) = tokio::join!(
                db::get_projection(&pool, &race_bc.name, "RaceProj"),
                db::list_projections_for_bounded_context(&pool, &race_bc.name),
                db::get_projection_header(&pool, &race_bc.name, "RaceProj"),
                db::list_projection_headers(&pool, &race_bc.name),
                db::hard_delete_bounded_context(&pool, &race_bc.name),
            );
            r_del.unwrap();
            let _ = (r_get, r_list, r_hget, r_hlist);
        }
    });
}
