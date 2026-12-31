//! Pre-implementation black-box specification tests for skilj-275.
//!
//! Covers the acceptance criteria testable through existing public APIs and
//! PostgreSQL wire surfaces:
//! - AC #3: single table-first join and cache self-healing for all four token
//!   getters (`get_external_event_token`, `get_direct_creation_token`,
//!   `get_event_read_token`, `get_command_token`).
//! - AC #4: single joined query and inactive/archived/templated filtering for
//!   `get_active_role_access_mapping`.
//! - AC #6: `pg_notify('skilj_events', ...)` emitted across all seven write
//!   paths (and omitted on rejection), verified with `QueryLog` and a real
//!   `PgListener` - after `COMMIT` since the owner moved it out of the
//!   write transaction (docs/architecture.md §278), not before it as first
//!   specified.
//! - AC #7: `BlindIndex` rotation, template tenant isolation, and multi-byte
//!   UTF-8 normalization parity.
//! - AC #8: `derive_query` snapshot/underived/multi-mapping/error-ordering/
//!   invalid-JSON/UTF-8/float boundary cases, `BatchedCommand` struct-literal
//!   compatibility, and `submit_command` under non-default
//!   `extra_float_digits = 3` with sensitive fields, blind tags, and a
//!   forgotten subject.
//!
//! Tests requiring new public items or crate-internal hooks/counters remain
//! deferred to unit/integration tests added alongside the implementation.
#![expect(
    clippy::unwrap_used,
    reason = "integration test helpers; allow-unwrap-in-tests skips only #[test] fns and #[cfg(test)] modules"
)]

use std::sync::{Arc, Mutex};
use std::time::Duration;

use jiff::Timestamp;
use ring::{hkdf, hmac};
use skilj_core::access_control::{
    self, AccessLevel, EventReadStartPosition, Role, RoleAccessMapping, RoleStatus, TokenStatus,
};
use skilj_core::blind::{
    normalize, BlindIndex, BlindIndexKey, BlindTagDeclaration, Erasure, Normalizer,
};
use skilj_core::bootstrap::ContextCreator;
use skilj_core::command_batcher::CommandBatcher;
use skilj_core::db::{
    self, BatchedCommand, CreateExternalEventOutcome, ExternalEventBatchDedupe,
    ExternalEventBatchItem, PgPoolOptions, Pool, SubmitCommandOutcome,
};
use skilj_core::encryption::{InMemoryKeyProvider, KeyService};
use skilj_core::error::SkiljRejection;
use skilj_core::event_cache::EventCache;
use skilj_core::event_store::{
    derive_query, BoundedContext, BoundedContextStatus, CommandType, Event, EventBroadcaster,
    EventOrigin, EventType, MissedOccurrencePolicy,
};
use skilj_core::plugin::{
    CommandDispatcher, DecisionContext, EventDispatcher, ProjectionDispatcher,
};
use skilj_core::shared::{
    generate_token_id, generate_token_secret, CommandDecision, EventSpec, Metadata, QueryItem,
    QueryItemMapping, SensitiveField, Tag, TagMapping,
};
use skilj_core::template_cache::TemplateCache;
use sqlx::postgres::PgListener;

// --- Shared QueryLog harness (matches skilj-core/src/db/commands/tests.rs) ---

#[derive(Clone, Default)]
struct QueryLog(Arc<Mutex<Vec<String>>>);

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
        let mut f = SqlFields::default();
        event.record(&mut f);
        let sql = if f.statement.is_empty() {
            f.summary
        } else {
            f.statement
        };
        self.0.lock().unwrap().push(sql.replace('\n', " "));
    }
}

fn captured_runtime() -> (tokio::runtime::Runtime, QueryLog, tracing::Dispatch) {
    use tracing_subscriber::layer::SubscriberExt;
    use tracing_subscriber::Layer as _;
    let log = QueryLog::default();
    let subscriber = tracing_subscriber::registry().with(
        log.clone()
            .with_filter(tracing_subscriber::filter::LevelFilter::DEBUG),
    );
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    (rt, log, tracing::Dispatch::new(subscriber))
}

async fn test_db_url() -> Option<String> {
    static URL: tokio::sync::OnceCell<Option<String>> = tokio::sync::OnceCell::const_new();
    URL.get_or_init(|| async {
        let url = skilj_test_support::database_url("skilj_275_spec_test").await?;
        let pool = match db::connect_with(&url, PgPoolOptions::new().max_connections(1)).await {
            Ok(pool) => pool,
            Err(e) => {
                eprintln!("skipping: connecting to the test database failed: {e}");
                return None;
            }
        };
        db::migrate(&pool)
            .await
            .expect("a migration failing is the code under test failing, never a skip");
        pool.close().await;
        Some(url)
    })
    .await
    .clone()
}

async fn pool_with_max(url: &str, max_connections: u32) -> Pool {
    db::connect_with(url, PgPoolOptions::new().max_connections(max_connections))
        .await
        .expect("connect pool to migrated test database")
}

fn schema_ident(bounded_context: &str) -> String {
    format!("\"bc_{}\"", bounded_context.replace('"', "\"\""))
}

fn unique_name(prefix: &str) -> String {
    format!("{prefix}_{}", generate_token_id())
}

fn test_now() -> Timestamp {
    Timestamp::now()
        .round(
            jiff::TimestampRound::new()
                .smallest(jiff::Unit::Microsecond)
                .mode(jiff::RoundMode::Trunc),
        )
        .unwrap()
}

fn make_role(name: &str, superadmin: bool) -> Role {
    Role {
        id: generate_token_id(),
        external_subject: unique_name("sub"),
        name: name.to_string(),
        superadmin,
        status: RoleStatus::Active,
        created_at: test_now(),
        revoked_at: None,
        identity_subject_key: None,
    }
}

fn make_bc(
    name: String,
    created_by: ContextCreator,
    template: Option<BoundedContext>,
) -> BoundedContext {
    BoundedContext {
        name,
        status: BoundedContextStatus::Active,
        created_at: test_now(),
        created_by,
        template: template.map(Box::new),
    }
}

fn make_mapping(
    role: Role,
    bc: BoundedContext,
    level: AccessLevel,
    can_read_sensitive: bool,
    scope: Option<&str>,
) -> RoleAccessMapping {
    RoleAccessMapping {
        role,
        bounded_context: bc,
        level,
        can_read_sensitive,
        scope: scope.map(str::to_string),
        capabilities: Default::default(),
        delegable: Default::default(),
        status: RoleStatus::Active,
        created_at: test_now(),
        revoked_at: None,
    }
}

fn make_event_type(bc: &BoundedContext, name: &str) -> EventType {
    EventType {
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
        external_creation_allowed: true,
        direct_creation_allowed: true,
        system_triggered_allowed: false,
        system_triggered_schedule: None,
        missed_occurrence_policy: None,
        schedule_position: None,
        last_fired_at: None,
        event_read_allowed: true,
    }
}

fn make_command_type(bc: &BoundedContext, name: &str) -> CommandType {
    CommandType {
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
    }
}

fn select_queries(queries: &[String]) -> Vec<&String> {
    queries
        .iter()
        .filter(|q| q.trim_start().to_ascii_uppercase().starts_with("SELECT "))
        .collect()
}

fn assert_token_join_table_first(sql: &str, schema: &str, type_table: &str) {
    let from_pos = sql
        .to_ascii_uppercase()
        .find(" FROM ")
        .unwrap_or_else(|| panic!("expected FROM clause in SQL: {sql}"));
    let tail = sql
        .get(from_pos..)
        .unwrap_or_else(|| panic!("invalid FROM offset in SQL: {sql}"));
    let access_tokens_table = format!("{schema}.access_tokens");
    let type_table_fq = format!("{schema}.{type_table}");

    let tok_pos = tail
        .find(&access_tokens_table)
        .unwrap_or_else(|| panic!("expected {access_tokens_table} in SQL: {sql}"));
    let type_pos = tail
        .find(&type_table_fq)
        .unwrap_or_else(|| panic!("expected {type_table_fq} in SQL: {sql}"));
    let bc_pos = tail
        .find("bounded_contexts")
        .unwrap_or_else(|| panic!("expected bounded_contexts join in SQL: {sql}"));
    let roles_pos = tail
        .find("roles")
        .unwrap_or_else(|| panic!("expected roles join in SQL: {sql}"));

    assert!(
        tok_pos < bc_pos && tok_pos < roles_pos,
        "§251 lock order violation: {access_tokens_table} must precede bounded_contexts and roles: {sql}"
    );
    assert!(
        type_pos < bc_pos && type_pos < roles_pos,
        "§251 lock order violation: {type_table_fq} must precede bounded_contexts and roles: {sql}"
    );
}

// --- AC #3: Token getters single table-first join & self-healing cache ---

#[test]
fn token_getters_use_single_table_first_join_and_self_heal_cache() {
    let (rt, log, dispatch) = captured_runtime();
    tracing::dispatcher::with_default(&dispatch, || {
        rt.block_on(async {
            let Some(url) = test_db_url().await else {
                return;
            };
            let pool = pool_with_max(&url, 2).await;

            let creator = make_role("Creator", true);
            db::insert_role(&pool, &creator).await.unwrap();
            let admin_role = make_role("Admin", false);
            db::insert_role(&pool, &admin_role).await.unwrap();

            let bc_name = unique_name("tok");
            let bc = make_bc(
                bc_name.clone(),
                ContextCreator::SuperadminCreator {
                    role: creator.clone(),
                },
                None,
            );
            db::insert_bounded_context(&pool, &bc).await.unwrap();
            let schema = schema_ident(&bc.name);

            let admin = make_mapping(admin_role, bc.clone(), AccessLevel::Admin, false, None);
            db::insert_role_access_mapping(&pool, &admin).await.unwrap();

            let et = make_event_type(&bc, "OrderCreated");
            let ct = make_command_type(&bc, "CreateOrder");
            db::upsert_event_type(&pool, &et).await.unwrap();
            db::upsert_command_type(&pool, &ct).await.unwrap();

            let ext = access_control::create_external_event_token(
                &admin,
                &et,
                generate_token_id(),
                generate_token_secret(),
                Some("tenant-a".to_string()),
                test_now(),
            )
            .unwrap();
            db::insert_external_event_token(&pool, &ext).await.unwrap();

            let direct = access_control::create_direct_creation_token(
                &admin,
                &et,
                generate_token_id(),
                generate_token_secret(),
                Some("tenant-a".to_string()),
                test_now(),
            )
            .unwrap();
            db::insert_direct_creation_token(&pool, &direct)
                .await
                .unwrap();

            let read = access_control::create_event_read_token(
                &admin,
                &et,
                generate_token_id(),
                generate_token_secret(),
                Some("tenant-a".to_string()),
                Some(EventReadStartPosition::AtSequence),
                Some(42),
                None,
                test_now(),
            )
            .unwrap();
            db::insert_event_read_token(&pool, &read).await.unwrap();

            let cmd = access_control::create_command_token(
                &admin,
                &ct,
                generate_token_id(),
                generate_token_secret(),
                Some("tenant-a".to_string()),
                test_now(),
            )
            .unwrap();
            db::insert_command_token(&pool, &cmd).await.unwrap();

            // 1. ExternalEventToken: cold=2, warm=1 table-first join, wrong-kind=1, live revoke=1.
            log.reset();
            let got = db::get_external_event_token(&pool, &ext.id)
                .await
                .unwrap()
                .unwrap();
            let q = log.snapshot();
            let s = select_queries(&q);
            assert_eq!(
                s.len(),
                2,
                "cold external token lookup must be 2 SELECTs: {s:?}"
            );
            assert_token_join_table_first(s[1], &schema, "event_types");
            assert_eq!(got.scope.as_deref(), Some("tenant-a"));
            assert_eq!(
                got.event_type.bounded_context.created_by,
                ContextCreator::SuperadminCreator {
                    role: creator.clone()
                }
            );

            log.reset();
            let got = db::get_external_event_token(&pool, &ext.id)
                .await
                .unwrap()
                .unwrap();
            let q = log.snapshot();
            let s = select_queries(&q);
            assert_eq!(
                s.len(),
                1,
                "warm external token lookup must be 1 SELECT: {s:?}"
            );
            assert_token_join_table_first(s[0], &schema, "event_types");
            assert_eq!(got.status, TokenStatus::Active);

            log.reset();
            assert!(db::get_command_token(&pool, &ext.id)
                .await
                .unwrap()
                .is_none());
            let q = log.snapshot();
            let s = select_queries(&q);
            assert_eq!(s.len(), 1, "wrong-kind lookup must be 1 SELECT: {s:?}");

            // Wrong-kind lookup must not evict token_contexts.
            log.reset();
            assert!(db::get_external_event_token(&pool, &ext.id)
                .await
                .unwrap()
                .is_some());
            let q = log.snapshot();
            assert_eq!(
                select_queries(&q).len(),
                1,
                "cache entry must remain warm: {q:?}"
            );

            let _revoked = access_control::revoke_token(
                &admin,
                &access_control::AccessToken::ExternalEventToken(ext.clone()),
                test_now(),
            )
            .unwrap();
            db::revoke_access_token(&pool, &ext.id, test_now())
                .await
                .unwrap();
            log.reset();
            let after_revoke = db::get_external_event_token(&pool, &ext.id)
                .await
                .unwrap()
                .unwrap();
            let q = log.snapshot();
            assert_eq!(
                select_queries(&q).len(),
                1,
                "post-revoke lookup must still be 1 SELECT: {q:?}"
            );
            assert_eq!(after_revoke.status, TokenStatus::Revoked);
            assert!(after_revoke.revoked_at.is_some());

            // 2. DirectCreationToken.
            log.reset();
            let got = db::get_direct_creation_token(&pool, &direct.id)
                .await
                .unwrap()
                .unwrap();
            let q = log.snapshot();
            let s = select_queries(&q);
            assert_eq!(
                s.len(),
                2,
                "cold direct token lookup must be 2 SELECTs: {s:?}"
            );
            assert_token_join_table_first(s[1], &schema, "event_types");
            assert_eq!(got.scope.as_deref(), Some("tenant-a"));

            log.reset();
            assert!(db::get_direct_creation_token(&pool, &direct.id)
                .await
                .unwrap()
                .is_some());
            let q = log.snapshot();
            let s = select_queries(&q);
            assert_eq!(
                s.len(),
                1,
                "warm direct token lookup must be 1 SELECT: {s:?}"
            );
            assert_token_join_table_first(s[0], &schema, "event_types");

            log.reset();
            assert!(db::get_external_event_token(&pool, &direct.id)
                .await
                .unwrap()
                .is_none());
            assert_eq!(select_queries(&log.snapshot()).len(), 1);
            log.reset();
            assert!(db::get_direct_creation_token(&pool, &direct.id)
                .await
                .unwrap()
                .is_some());
            assert_eq!(select_queries(&log.snapshot()).len(), 1);

            let _revoked = access_control::revoke_token(
                &admin,
                &access_control::AccessToken::DirectCreationToken(direct.clone()),
                test_now(),
            )
            .unwrap();
            db::revoke_access_token(&pool, &direct.id, test_now())
                .await
                .unwrap();
            log.reset();
            let after_revoke = db::get_direct_creation_token(&pool, &direct.id)
                .await
                .unwrap()
                .unwrap();
            assert_eq!(select_queries(&log.snapshot()).len(), 1);
            assert_eq!(after_revoke.status, TokenStatus::Revoked);
            assert!(after_revoke.revoked_at.is_some());

            // 3. EventReadToken.
            log.reset();
            let got = db::get_event_read_token(&pool, &read.id)
                .await
                .unwrap()
                .unwrap();
            let q = log.snapshot();
            let s = select_queries(&q);
            assert_eq!(
                s.len(),
                2,
                "cold event_read token lookup must be 2 SELECTs: {s:?}"
            );
            assert_token_join_table_first(s[1], &schema, "event_types");
            assert_eq!(got.start_from, EventReadStartPosition::AtSequence);
            assert_eq!(got.start_at_sequence, Some(42));
            assert_eq!(got.scope.as_deref(), Some("tenant-a"));

            log.reset();
            assert!(db::get_event_read_token(&pool, &read.id)
                .await
                .unwrap()
                .is_some());
            let q = log.snapshot();
            let s = select_queries(&q);
            assert_eq!(
                s.len(),
                1,
                "warm event_read token lookup must be 1 SELECT: {s:?}"
            );
            assert_token_join_table_first(s[0], &schema, "event_types");

            log.reset();
            assert!(db::get_direct_creation_token(&pool, &read.id)
                .await
                .unwrap()
                .is_none());
            assert_eq!(select_queries(&log.snapshot()).len(), 1);
            log.reset();
            assert!(db::get_event_read_token(&pool, &read.id)
                .await
                .unwrap()
                .is_some());
            assert_eq!(select_queries(&log.snapshot()).len(), 1);

            let _revoked = access_control::revoke_token(
                &admin,
                &access_control::AccessToken::EventReadToken(read.clone()),
                test_now(),
            )
            .unwrap();
            db::revoke_access_token(&pool, &read.id, test_now())
                .await
                .unwrap();
            log.reset();
            let after_revoke = db::get_event_read_token(&pool, &read.id)
                .await
                .unwrap()
                .unwrap();
            assert_eq!(select_queries(&log.snapshot()).len(), 1);
            assert_eq!(after_revoke.status, TokenStatus::Revoked);
            assert!(after_revoke.revoked_at.is_some());

            // 4. CommandToken.
            log.reset();
            let got = db::get_command_token(&pool, &cmd.id)
                .await
                .unwrap()
                .unwrap();
            let q = log.snapshot();
            let s = select_queries(&q);
            assert_eq!(
                s.len(),
                2,
                "cold command token lookup must be 2 SELECTs: {s:?}"
            );
            assert_token_join_table_first(s[1], &schema, "command_types");
            assert_eq!(got.scope.as_deref(), Some("tenant-a"));
            assert_eq!(got.command_type.name, "CreateOrder");

            log.reset();
            assert!(db::get_command_token(&pool, &cmd.id)
                .await
                .unwrap()
                .is_some());
            let q = log.snapshot();
            let s = select_queries(&q);
            assert_eq!(
                s.len(),
                1,
                "warm command token lookup must be 1 SELECT: {s:?}"
            );
            assert_token_join_table_first(s[0], &schema, "command_types");

            log.reset();
            assert!(db::get_event_read_token(&pool, &cmd.id)
                .await
                .unwrap()
                .is_none());
            assert_eq!(select_queries(&log.snapshot()).len(), 1);
            log.reset();
            assert!(db::get_command_token(&pool, &cmd.id)
                .await
                .unwrap()
                .is_some());
            assert_eq!(select_queries(&log.snapshot()).len(), 1);

            let _revoked = access_control::revoke_token(
                &admin,
                &access_control::AccessToken::CommandToken(cmd.clone()),
                test_now(),
            )
            .unwrap();
            db::revoke_access_token(&pool, &cmd.id, test_now())
                .await
                .unwrap();
            log.reset();
            let after_revoke = db::get_command_token(&pool, &cmd.id)
                .await
                .unwrap()
                .unwrap();
            assert_eq!(select_queries(&log.snapshot()).len(), 1);
            assert_eq!(after_revoke.status, TokenStatus::Revoked);
            assert!(after_revoke.revoked_at.is_some());

            // 5. Missing-row self-healing: move token row to bc2 behind token_contexts' back.
            let bc2 = make_bc(unique_name("tok2"), ContextCreator::SystemCreator, None);
            db::insert_bounded_context(&pool, &bc2).await.unwrap();
            let et2 = make_event_type(&bc2, "OrderCreated");
            db::upsert_event_type(&pool, &et2).await.unwrap();
            let schema2 = schema_ident(&bc2.name);

            sqlx::query(sqlx::AssertSqlSafe(format!(
                "DELETE FROM {schema}.access_tokens WHERE id = $1"
            )))
            .bind(&ext.id)
            .execute(&pool)
            .await
            .unwrap();
            sqlx::query(sqlx::AssertSqlSafe(format!(
                "INSERT INTO {schema2}.access_tokens (id, kind, secret, status, created_at, \
                 revoked_at, event_type_name, scope) \
                 VALUES ($1, 'external_event', $2, 'active', $3, NULL, $4, $5)"
            )))
            .bind(&ext.id)
            .bind(skilj_core::shared::hash_secret(&ext.secret))
            .bind(jiff_sqlx::Timestamp::from(ext.created_at))
            .bind(&et2.name)
            .bind("tenant-b")
            .execute(&pool)
            .await
            .unwrap();
            sqlx::query("UPDATE access_token_index SET bounded_context = $1 WHERE id = $2")
                .bind(&bc2.name)
                .bind(&ext.id)
                .execute(&pool)
                .await
                .unwrap();

            let healed = db::get_external_event_token(&pool, &ext.id)
                .await
                .unwrap()
                .expect("stale cache entry must self-heal via access_token_index");
            assert_eq!(healed.event_type.bounded_context.name, bc2.name);
            assert_eq!(healed.scope.as_deref(), Some("tenant-b"));

            log.reset();
            let warm_healed = db::get_external_event_token(&pool, &ext.id)
                .await
                .unwrap()
                .unwrap();
            assert_eq!(select_queries(&log.snapshot()).len(), 1);
            assert_eq!(warm_healed.event_type.bounded_context.name, bc2.name);

            // 6. 42P01 self-healing: hard-delete bc, getter drops stale cache entry and returns None;
            // recreating bc with same name + inserting token with same id works again.
            db::hard_delete_bounded_context(&pool, &bc.name)
                .await
                .unwrap();
            assert!(db::get_command_token(&pool, &cmd.id)
                .await
                .unwrap()
                .is_none());

            db::insert_bounded_context(&pool, &bc).await.unwrap();
            db::upsert_event_type(&pool, &et).await.unwrap();
            db::upsert_command_type(&pool, &ct).await.unwrap();
            db::insert_command_token(&pool, &cmd).await.unwrap();

            log.reset();
            let recreated = db::get_command_token(&pool, &cmd.id)
                .await
                .unwrap()
                .unwrap();
            let q = log.snapshot();
            assert_eq!(
                select_queries(&q).len(),
                2,
                "after 42P01 forget, lookup must go through access_token_index: {q:?}"
            );
            assert_eq!(recreated.id, cmd.id);
            assert_eq!(recreated.command_type.bounded_context.name, bc.name);

            log.reset();
            assert!(db::get_command_token(&pool, &cmd.id)
                .await
                .unwrap()
                .is_some());
            assert_eq!(select_queries(&log.snapshot()).len(), 1);

            pool.close().await;
        });
    });
}

// --- AC #4: get_active_role_access_mapping single join & inactive filtering ---

#[test]
fn get_active_role_access_mapping_uses_single_join_and_filters_inactive() {
    let (rt, log, dispatch) = captured_runtime();
    tracing::dispatcher::with_default(&dispatch, || {
        rt.block_on(async {
            let Some(url) = test_db_url().await else {
                return;
            };
            let pool = pool_with_max(&url, 2).await;

            let template_creator = make_role("TemplateCreator", true);
            let tenant_creator = make_role("TenantCreator", true);
            let target = make_role("Member", false);
            let revoked_role = make_role("RevokedMember", false);
            db::insert_role(&pool, &template_creator).await.unwrap();
            db::insert_role(&pool, &tenant_creator).await.unwrap();
            db::insert_role(&pool, &target).await.unwrap();
            db::insert_role(&pool, &revoked_role).await.unwrap();

            let template_bc = make_bc(
                unique_name("tpl"),
                ContextCreator::SuperadminCreator {
                    role: template_creator.clone(),
                },
                None,
            );
            db::insert_bounded_context(&pool, &template_bc)
                .await
                .unwrap();

            let tenant_bc = make_bc(
                unique_name("ten"),
                ContextCreator::SuperadminCreator {
                    role: tenant_creator.clone(),
                },
                Some(template_bc.clone()),
            );
            db::insert_bounded_context(&pool, &tenant_bc).await.unwrap();

            let sys_bc = make_bc(unique_name("sys"), ContextCreator::SystemCreator, None);
            db::insert_bounded_context(&pool, &sys_bc).await.unwrap();

            let mut mapping = make_mapping(
                target.clone(),
                tenant_bc.clone(),
                AccessLevel::Write,
                true,
                Some("org-1"),
            );
            mapping.capabilities.insert("cap-a".to_string());
            mapping.delegable.insert("cap-a".to_string());
            db::insert_role_access_mapping(&pool, &mapping)
                .await
                .unwrap();

            let sys_mapping = make_mapping(
                target.clone(),
                sys_bc.clone(),
                AccessLevel::Read,
                false,
                None,
            );
            db::insert_role_access_mapping(&pool, &sys_mapping)
                .await
                .unwrap();

            // Active mapping on templated BoundedContext with distinct creator Role: exactly 1 SELECT.
            log.reset();
            let got = db::get_active_role_access_mapping(&pool, &target.id, &tenant_bc.name)
                .await
                .unwrap()
                .unwrap();
            let q = log.snapshot();
            assert_eq!(
                select_queries(&q).len(),
                1,
                "get_active_role_access_mapping must issue exactly 1 SELECT: {q:?}"
            );
            assert_eq!(got.role.id, target.id);
            assert_eq!(got.bounded_context.name, tenant_bc.name);
            assert_eq!(
                got.bounded_context.created_by,
                ContextCreator::SuperadminCreator {
                    role: tenant_creator
                }
            );
            assert_eq!(
                got.bounded_context
                    .template
                    .as_ref()
                    .map(|t| t.name.as_str()),
                Some(template_bc.name.as_str())
            );
            assert_eq!(
                got.bounded_context.template.as_ref().unwrap().created_by,
                ContextCreator::SuperadminCreator {
                    role: template_creator
                }
            );
            assert_eq!(got.level, AccessLevel::Write);
            assert!(got.can_read_sensitive);
            assert_eq!(got.scope.as_deref(), Some("org-1"));
            assert!(got.capabilities.contains("cap-a"));
            assert!(got.delegable.contains("cap-a"));

            // Non-templated system-created BoundedContext: 1 SELECT.
            log.reset();
            let got_sys = db::get_active_role_access_mapping(&pool, &target.id, &sys_bc.name)
                .await
                .unwrap()
                .unwrap();
            assert_eq!(select_queries(&log.snapshot()).len(), 1);
            assert_eq!(
                got_sys.bounded_context.created_by,
                ContextCreator::SystemCreator
            );
            assert!(got_sys.bounded_context.template.is_none());

            // Missing mapping -> None in 1 SELECT.
            log.reset();
            assert!(db::get_active_role_access_mapping(
                &pool,
                &generate_token_id(),
                &tenant_bc.name
            )
            .await
            .unwrap()
            .is_none());
            assert_eq!(select_queries(&log.snapshot()).len(), 1);

            // Missing bounded context -> None in 1 SELECT.
            log.reset();
            assert!(
                db::get_active_role_access_mapping(&pool, &target.id, "does_not_exist")
                    .await
                    .unwrap()
                    .is_none()
            );
            assert_eq!(select_queries(&log.snapshot()).len(), 1);

            // Active mapping onto an archived BoundedContext is still returned in 1 SELECT.
            db::update_bounded_context_status(
                &pool,
                &tenant_bc.name,
                BoundedContextStatus::Archived,
            )
            .await
            .unwrap();
            log.reset();
            let archived = db::get_active_role_access_mapping(&pool, &target.id, &tenant_bc.name)
                .await
                .unwrap()
                .expect("active mapping onto archived bounded context must still be returned");
            assert_eq!(select_queries(&log.snapshot()).len(), 1);
            assert_eq!(
                archived.bounded_context.status,
                BoundedContextStatus::Archived
            );

            // Revoked role (with mapping row left active directly in SQL) -> None in 1 SELECT.
            let revoked_role_mapping = make_mapping(
                revoked_role.clone(),
                sys_bc.clone(),
                AccessLevel::Write,
                false,
                None,
            );
            db::insert_role_access_mapping(&pool, &revoked_role_mapping)
                .await
                .unwrap();
            sqlx::query("UPDATE roles SET status = 'revoked', revoked_at = $1 WHERE id = $2")
                .bind(jiff_sqlx::Timestamp::from(test_now()))
                .bind(&revoked_role.id)
                .execute(&pool)
                .await
                .unwrap();
            log.reset();
            assert!(
                db::get_active_role_access_mapping(&pool, &revoked_role.id, &sys_bc.name)
                    .await
                    .unwrap()
                    .is_none()
            );
            assert_eq!(select_queries(&log.snapshot()).len(), 1);

            // Revoked mapping -> None in 1 SELECT.
            db::revoke_active_role_access_mapping(&pool, &target.id, &sys_bc.name, test_now())
                .await
                .unwrap();
            log.reset();
            assert!(
                db::get_active_role_access_mapping(&pool, &target.id, &sys_bc.name)
                    .await
                    .unwrap()
                    .is_none()
            );
            assert_eq!(select_queries(&log.snapshot()).len(), 1);

            pool.close().await;
        });
    });
}

// --- AC #6: pg_notify after COMMIT on all seven write paths (§278) ---

struct AcceptOneDispatcher;

impl CommandDispatcher for AcceptOneDispatcher {
    fn dispatch(
        &self,
        _bc: &str,
        command_type: &str,
        payload: &str,
        _matching_events: &[Event],
    ) -> Option<skilj_core::error::Result<CommandDecision>> {
        if command_type == "RejectOrder" {
            return Some(Ok(CommandDecision::Rejected {
                reason: "nope".to_string(),
                kind: "nope".to_string(),
            }));
        }
        Some(Ok(CommandDecision::Accepted {
            events: vec![EventSpec {
                event_type: "OrderCreated".to_string(),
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
        _bc: &str,
        _command_type: &str,
        _payload: &str,
        _snapshot_json: &str,
        _matching_events: &[Event],
        _context: &DecisionContext,
    ) -> Option<skilj_core::error::Result<CommandDecision>> {
        unreachable!("no snapshots registered in this test")
    }
}

struct NoProjections;

impl ProjectionDispatcher for NoProjections {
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
}

struct ScheduledPayloadDispatcher;

impl EventDispatcher for ScheduledPayloadDispatcher {
    fn scheduled_payload(&self, _bc: &str, event_type: &str) -> Option<String> {
        (event_type == "HeartBeat").then(|| "{}".to_string())
    }
}

/// Waits for the post-commit `pg_notify('skilj_events', ...)` the write
/// queued, then checks it ran outside the write's transaction: after its
/// `COMMIT` (docs/architecture.md §278).
async fn assert_notify_after_commit(label: &str, log: &QueryLog, expect_batch_unnest: bool) {
    let is_notify = |q: &String| q.to_ascii_lowercase().contains("pg_notify('skilj_events'");
    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    let queries = loop {
        let queries = log.snapshot();
        if queries.iter().any(is_notify) || tokio::time::Instant::now() >= deadline {
            break queries;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    };
    let notify_indices: Vec<usize> = queries
        .iter()
        .enumerate()
        .filter(|(_, q)| is_notify(q))
        .map(|(i, _)| i)
        .collect();
    let commit_indices: Vec<usize> = queries
        .iter()
        .enumerate()
        .filter(|(_, q)| {
            let upper = q.trim().to_ascii_uppercase();
            upper == "COMMIT" || upper == "COMMIT;"
        })
        .map(|(i, _)| i)
        .collect();
    assert!(
        !queries
            .iter()
            .any(|q| q.to_ascii_lowercase().contains("savepoint skilj_notify")),
        "{label}: must not wrap pg_notify in SAVEPOINT skilj_notify: {queries:?}"
    );
    assert!(
        !notify_indices.is_empty(),
        "{label}: expected pg_notify('skilj_events', ...) after the commit: {queries:?}"
    );
    assert!(
        !commit_indices.is_empty(),
        "{label}: expected COMMIT statement in QueryLog: {queries:?}"
    );
    let last_commit = *commit_indices.last().unwrap();
    for idx in &notify_indices {
        assert!(
            *idx > last_commit,
            "{label}: pg_notify at index {idx} must run AFTER COMMIT at index {last_commit}: {queries:?}"
        );
    }
    if expect_batch_unnest {
        assert!(
            notify_indices
                .iter()
                .any(|&i| { queries[i].to_ascii_lowercase().contains("unnest(") }),
            "{label}: expected batched unnest pg_notify: {queries:?}"
        );
    }
}

async fn recv_notifications_for(
    listener: &mut PgListener,
    bc_name: &str,
    expected: usize,
) -> Vec<i64> {
    let mut seqs = Vec::with_capacity(expected);
    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    while seqs.len() < expected {
        let remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
        let notif = tokio::time::timeout(remaining, listener.recv())
            .await
            .expect("timed out waiting for skilj_events notification")
            .expect("PgListener recv failed");
        let v: serde_json::Value = serde_json::from_str(notif.payload()).unwrap();
        if v["bounded_context"].as_str() == Some(bc_name) {
            seqs.push(v["sequence"].as_i64().unwrap());
        }
    }
    seqs
}

#[test]
fn notify_runs_after_commit_on_all_write_paths() {
    let (rt, log, dispatch) = captured_runtime();
    tracing::dispatcher::with_default(&dispatch, || {
        rt.block_on(async {
            let Some(url) = test_db_url().await else {
                return;
            };
            let pool = pool_with_max(&url, 4).await;
            let mut listener = PgListener::connect(&url).await.unwrap();
            listener.listen("skilj_events").await.unwrap();

            let bc = make_bc(unique_name("ntf"), ContextCreator::SystemCreator, None);
            db::insert_bounded_context(&pool, &bc).await.unwrap();
            let schema = schema_ident(&bc.name);
            let admin_role = make_role("Admin", false);
            db::insert_role(&pool, &admin_role).await.unwrap();
            let admin = make_mapping(admin_role, bc.clone(), AccessLevel::Admin, false, None);
            db::insert_role_access_mapping(&pool, &admin).await.unwrap();

            let et = make_event_type(&bc, "OrderCreated");
            let ct = make_command_type(&bc, "CreateOrder");
            db::upsert_event_type(&pool, &et).await.unwrap();
            db::upsert_command_type(&pool, &ct).await.unwrap();

            let mut hb_et = make_event_type(&bc, "HeartBeat");
            hb_et.schema = r#"{"properties":{}}"#.to_string();
            hb_et.tag_mappings.clear();
            hb_et.external_creation_allowed = false;
            hb_et.direct_creation_allowed = false;
            hb_et.system_triggered_allowed = true;
            hb_et.system_triggered_schedule = Some("* * * * * * *".to_string());
            hb_et.missed_occurrence_policy = Some(MissedOccurrencePolicy::ReplayBacklog);
            hb_et.schedule_position = Some(test_now() - jiff::SignedDuration::from_secs(5));
            db::upsert_event_type(&pool, &hb_et).await.unwrap();

            let ext_token = access_control::create_external_event_token(
                &admin,
                &et,
                generate_token_id(),
                generate_token_secret(),
                None,
                test_now(),
            )
            .unwrap();
            let direct_token = access_control::create_direct_creation_token(
                &admin,
                &et,
                generate_token_id(),
                generate_token_secret(),
                None,
                test_now(),
            )
            .unwrap();

            let broadcaster = EventBroadcaster::new(64);
            let cache = EventCache::new(64);
            let blind = BlindIndex::default();
            let proj = NoProjections;
            let cmd_disp = AcceptOneDispatcher;
            let now = test_now();

            // 1. db::submit_command (accepted).
            log.reset();
            let out = db::submit_command(
                &pool,
                &cmd_disp,
                &proj,
                &broadcaster,
                &cache,
                &ct,
                r#"{"order_id":"s1"}"#,
                "client-1",
                None,
                None,
                &[],
                &[],
                &[],
                CommandDecision::Accepted {
                    events: vec![EventSpec {
                        event_type: "OrderCreated".to_string(),
                        payload: serde_json::json!({"order_id": "s1"}),
                    }],
                },
                None,
                now,
                None,
                &[],
                None,
                None,
                &DecisionContext::at(now),
            )
            .await
            .unwrap();
            let SubmitCommandOutcome::Accepted { events, .. } = out else {
                panic!("expected accepted outcome");
            };
            assert_notify_after_commit("submit_command", &log, false).await;
            assert_eq!(
                recv_notifications_for(&mut listener, &bc.name, 1).await,
                vec![events[0].sequence]
            );

            // 2. db::submit_command (rejected): zero pg_notify and no listener notification.
            log.reset();
            let rejected = db::submit_command(
                &pool,
                &cmd_disp,
                &proj,
                &broadcaster,
                &cache,
                &ct,
                r#"{"order_id":"s2"}"#,
                "client-1",
                None,
                None,
                &[],
                &[],
                &[],
                CommandDecision::Rejected {
                    reason: "nope".to_string(),
                    kind: "nope".to_string(),
                },
                None,
                now,
                None,
                &[],
                None,
                None,
                &DecisionContext::at(now),
            )
            .await
            .unwrap();
            assert!(matches!(rejected, SubmitCommandOutcome::Rejected { .. }));
            let rej_queries = log.snapshot();
            assert!(
                !rej_queries
                    .iter()
                    .any(|q| q.to_ascii_lowercase().contains("pg_notify('skilj_events'")),
                "rejected command must not emit pg_notify: {rej_queries:?}"
            );
            assert!(
                tokio::time::timeout(Duration::from_millis(150), listener.recv())
                    .await
                    .is_err(),
                "rejected command must not deliver a notification"
            );

            // 3. CommandBatcher multi-command batch (2 commands coalesced under one lock).
            let batcher = CommandBatcher::new()
                .with_max_batch_size(10)
                .with_max_concurrent_leaders(1);
            let cmd_arc: Arc<dyn CommandDispatcher> = Arc::new(AcceptOneDispatcher);
            let proj_arc: Arc<dyn ProjectionDispatcher> = Arc::new(NoProjections);

            let mut lock_tx = pool.begin().await.unwrap();
            sqlx::query(sqlx::AssertSqlSafe(format!(
                "SELECT next_value FROM {schema}.sequence FOR UPDATE"
            )))
            .fetch_one(&mut *lock_tx)
            .await
            .unwrap();

            log.reset();
            let (b1, b2, c1, c2, p1, p2, ct1, ct2, br1, br2, ca1, ca2, pool1, pool2) = (
                batcher.clone(),
                batcher.clone(),
                cmd_arc.clone(),
                cmd_arc.clone(),
                proj_arc.clone(),
                proj_arc.clone(),
                ct.clone(),
                ct.clone(),
                broadcaster.clone(),
                broadcaster.clone(),
                cache.clone(),
                cache.clone(),
                pool.clone(),
                pool.clone(),
            );
            let t1 = tokio::spawn(async move {
                b1.submit(
                    &pool1,
                    &c1,
                    &p1,
                    &br1,
                    &ca1,
                    &ct1,
                    r#"{"order_id":"b1"}"#,
                    "c1",
                    None,
                    None,
                    &[],
                    &[],
                    &[],
                    CommandDecision::Accepted {
                        events: vec![EventSpec {
                            event_type: "OrderCreated".to_string(),
                            payload: serde_json::json!({"order_id": "b1"}),
                        }],
                    },
                    None,
                    now,
                    None,
                    &[],
                    None,
                    None,
                )
                .await
                .unwrap()
            });
            tokio::time::sleep(Duration::from_millis(50)).await;
            let t2 = tokio::spawn(async move {
                b2.submit(
                    &pool2,
                    &c2,
                    &p2,
                    &br2,
                    &ca2,
                    &ct2,
                    r#"{"order_id":"b2"}"#,
                    "c2",
                    None,
                    None,
                    &[],
                    &[],
                    &[],
                    CommandDecision::Accepted {
                        events: vec![EventSpec {
                            event_type: "OrderCreated".to_string(),
                            payload: serde_json::json!({"order_id": "b2"}),
                        }],
                    },
                    None,
                    now,
                    None,
                    &[],
                    None,
                    None,
                )
                .await
                .unwrap()
            });
            tokio::time::sleep(Duration::from_millis(30)).await;
            drop(lock_tx);

            let (r1, r2) = (t1.await.unwrap(), t2.await.unwrap());
            let (
                SubmitCommandOutcome::Accepted { events: e1, .. },
                SubmitCommandOutcome::Accepted { events: e2, .. },
            ) = (r1, r2)
            else {
                panic!("expected both batched commands accepted");
            };
            assert_notify_after_commit("CommandBatcher multi-command", &log, true).await;
            let mut got_seqs = recv_notifications_for(&mut listener, &bc.name, 2).await;
            got_seqs.sort();
            let mut exp_seqs = vec![e1[0].sequence, e2[0].sequence];
            exp_seqs.sort();
            assert_eq!(got_seqs, exp_seqs);

            // 4. db::insert_event_and_update_sync_projections.
            let seq = db::next_sequence(&pool, &bc.name).await.unwrap();
            let direct_ev = Event {
                bounded_context: bc.clone(),
                event_type: et.clone(),
                payload: r#"{"order_id":"ins1"}"#.to_string(),
                metadata: Metadata {
                    r#type: et.name.clone(),
                    version: 1,
                    client_id: "system".to_string(),
                    created_at: now,
                    correlation_id: None,
                    causation_id: None,
                },
                sequence: seq,
                tags: vec![Tag {
                    key: "order".to_string(),
                    value: Some("ins1".to_string()),
                }],
                encryption_keys: Vec::new(),
                origin: EventOrigin::DirectlyCreated,
            };
            log.reset();
            db::insert_event_and_update_sync_projections(
                &pool,
                &direct_ev,
                None,
                &proj,
                &[],
                &broadcaster,
                &cache,
            )
            .await
            .unwrap();
            assert_notify_after_commit("insert_event_and_update_sync_projections", &log, false)
                .await;
            assert_eq!(
                recv_notifications_for(&mut listener, &bc.name, 1).await,
                vec![seq]
            );

            // 5. db::create_and_insert_external_event.
            log.reset();
            let CreateExternalEventOutcome::Created(ext_ev) = db::create_and_insert_external_event(
                &pool,
                &proj,
                &broadcaster,
                &cache,
                &ext_token,
                r#"{"order_id":"ext1"}"#.to_string(),
                "src".to_string(),
                None,
                None,
                None,
                None,
                now,
                None,
                &blind,
            )
            .await
            .unwrap() else {
                panic!("expected created external event");
            };
            assert_notify_after_commit("create_and_insert_external_event", &log, false).await;
            assert_eq!(
                recv_notifications_for(&mut listener, &bc.name, 1).await,
                vec![ext_ev.sequence]
            );

            // 6a. db::create_and_insert_external_events (1-item fast path).
            log.reset();
            let one_ext = db::create_and_insert_external_events(
                &pool,
                &proj,
                &broadcaster,
                &cache,
                &ext_token,
                vec![ExternalEventBatchItem {
                    payload: r#"{"order_id":"eb1"}"#.to_string(),
                    source_content: "src".to_string(),
                    source_context: None,
                    correlation_id: None,
                    causation_id: None,
                    dedupe: Some(ExternalEventBatchDedupe::Key("eb-k1".to_string())),
                }],
                None,
                &blind,
                false,
            )
            .await;
            let Ok(CreateExternalEventOutcome::Created(eb1)) = &one_ext[0] else {
                panic!("expected 1-item batch created: {one_ext:?}");
            };
            assert_notify_after_commit("create_and_insert_external_events (1-item)", &log, false)
                .await;
            assert_eq!(
                recv_notifications_for(&mut listener, &bc.name, 1).await,
                vec![eb1.sequence]
            );

            // 6b. db::create_and_insert_external_events (multi-item path).
            log.reset();
            let two_ext = db::create_and_insert_external_events(
                &pool,
                &proj,
                &broadcaster,
                &cache,
                &ext_token,
                vec![
                    ExternalEventBatchItem {
                        payload: r#"{"order_id":"eb2"}"#.to_string(),
                        source_content: "src".to_string(),
                        source_context: None,
                        correlation_id: None,
                        causation_id: None,
                        dedupe: Some(ExternalEventBatchDedupe::Key("eb-k2".to_string())),
                    },
                    ExternalEventBatchItem {
                        payload: r#"{"order_id":"eb3"}"#.to_string(),
                        source_content: "src".to_string(),
                        source_context: None,
                        correlation_id: None,
                        causation_id: None,
                        dedupe: Some(ExternalEventBatchDedupe::Key("eb-k3".to_string())),
                    },
                ],
                None,
                &blind,
                false,
            )
            .await;
            let (
                Ok(CreateExternalEventOutcome::Created(eb2)),
                Ok(CreateExternalEventOutcome::Created(eb3)),
            ) = (&two_ext[0], &two_ext[1])
            else {
                panic!("expected 2-item batch created: {two_ext:?}");
            };
            assert_notify_after_commit(
                "create_and_insert_external_events (multi-item)",
                &log,
                true,
            )
            .await;
            let mut got_seqs = recv_notifications_for(&mut listener, &bc.name, 2).await;
            got_seqs.sort();
            assert_eq!(got_seqs, vec![eb2.sequence, eb3.sequence]);

            // 7. db::create_and_insert_direct_event.
            log.reset();
            let direct_created = db::create_and_insert_direct_event(
                &pool,
                &proj,
                &broadcaster,
                &cache,
                &direct_token,
                r#"{"order_id":"dir1"}"#.to_string(),
                None,
                None,
                now,
                None,
                &blind,
            )
            .await
            .unwrap();
            assert_notify_after_commit("create_and_insert_direct_event", &log, false).await;
            assert_eq!(
                recv_notifications_for(&mut listener, &bc.name, 1).await,
                vec![direct_created.sequence]
            );

            // 8. db::fire_system_event.
            log.reset();
            let fired = db::fire_system_event(
                &pool,
                &proj,
                &ScheduledPayloadDispatcher,
                &broadcaster,
                &cache,
                &bc.name,
                "HeartBeat",
                now - jiff::SignedDuration::from_secs(2),
                now,
                None,
            )
            .await
            .unwrap()
            .expect("scheduled HeartBeat must fire");
            assert_notify_after_commit("fire_system_event", &log, false).await;
            assert_eq!(
                recv_notifications_for(&mut listener, &bc.name, 1).await,
                vec![fired.sequence]
            );

            drop(listener);
            pool.close().await;
        });
    });
}

// --- AC #7: BlindIndex rotation, templates, and multi-byte UTF-8 parity ---

fn manual_blind_tag(root: &[u8; 32], bc: &str, tag_key: &str, msg: &[u8]) -> String {
    let salt = hkdf::Salt::new(hkdf::HKDF_SHA256, b"skilj-blind-index-v1");
    let prk = salt.extract(root);
    let bc_len = (bc.len() as u64).to_be_bytes();
    let key_len = (tag_key.len() as u64).to_be_bytes();
    let info: [&[u8]; 5] = [&[], &bc_len, bc.as_bytes(), &key_len, tag_key.as_bytes()];
    let okm = prk.expand(&info, hmac::HMAC_SHA256).unwrap();
    let key = hmac::Key::from(okm);
    let digest = hmac::sign(&key, msg);
    digest.as_ref().iter().map(|b| format!("{b:02x}")).collect()
}

#[test]
fn blind_index_rotation_and_utf8_parity() {
    let k0 = [1u8; 32];
    let k1 = [2u8; 32];
    let k2 = [3u8; 32];

    let index = BlindIndex::new(
        BlindIndexKey::from_bytes(k2),
        [
            (
                "crm".to_string(),
                "email".to_string(),
                normalize::email as Normalizer,
            ),
            (
                "crm".to_string(),
                "iban".to_string(),
                normalize::compact_uppercase as Normalizer,
            ),
        ],
    )
    .with_previous_keys([BlindIndexKey::from_bytes(k0), BlindIndexKey::from_bytes(k1)]);

    assert_eq!(index.current_generation(), 2);

    // Multi-byte UTF-8 email normalization parity across repeated (cache-hit) calls.
    let raw_email = "  JOSE\u{0301}@EX\u{00c4}MPLE.DE  ";
    let norm_email = normalize::email(raw_email);
    let expected_g0 = manual_blind_tag(&k0, "crm", "email", norm_email.as_bytes());
    let expected_g1 = manual_blind_tag(&k1, "crm", "email", expected_g0.as_bytes());
    let expected_g2 = manual_blind_tag(&k2, "crm", "email", expected_g1.as_bytes());

    index.observe_generation("crm", "email", 0);
    let g0_first = index.blind("crm", "email", raw_email).unwrap();
    let g0_second = index
        .blind("crm", "email", "jose\u{0301}@ex\u{00e4}mple.de")
        .unwrap();
    assert_eq!(g0_first, expected_g0);
    assert_eq!(g0_second, expected_g0);

    // wrap() matches manual HMAC on cold and repeated warm calls.
    assert_eq!(
        index.wrap("crm", "email", 1, &g0_first).unwrap(),
        expected_g1
    );
    assert_eq!(
        index.wrap("crm", "email", 1, &g0_first).unwrap(),
        expected_g1
    );
    assert_eq!(
        index.wrap("crm", "email", 2, &expected_g1).unwrap(),
        expected_g2
    );
    assert_eq!(
        index.wrap("crm", "email", 2, &expected_g1).unwrap(),
        expected_g2
    );

    index.observe_generation("crm", "email", 1);
    assert_eq!(index.blind("crm", "email", raw_email).unwrap(), expected_g1);
    assert_eq!(index.blind("crm", "email", raw_email).unwrap(), expected_g1);

    index.observe_generation("crm", "email", 2);
    assert_eq!(index.blind("crm", "email", raw_email).unwrap(), expected_g2);
    assert_eq!(index.blind("crm", "email", raw_email).unwrap(), expected_g2);

    // Multi-byte UTF-8 compact_uppercase parity (`ß` -> `SS`, Turkish dotted `İ`).
    let raw_id = "  \u{00df}trasse\t\u{0130}stanbul  ";
    let expected_id_g0 = manual_blind_tag(
        &k0,
        "crm",
        "iban",
        normalize::compact_uppercase(raw_id).as_bytes(),
    );
    let expected_id_g1 = manual_blind_tag(&k1, "crm", "iban", expected_id_g0.as_bytes());
    let expected_id_g2 = manual_blind_tag(&k2, "crm", "iban", expected_id_g1.as_bytes());
    assert_eq!(index.blind("crm", "iban", raw_id).unwrap(), expected_id_g2);
    assert_eq!(index.blind("crm", "iban", raw_id).unwrap(), expected_id_g2);

    // Undeclared constraint and generation beyond configured keys.
    assert!(matches!(
        index.blind("other", "email", "a@b.c"),
        Err(skilj_core::blind::Error::NotDeclared { .. })
    ));
    index.observe_generation("crm", "email", 3);
    assert!(matches!(
        index.blind("crm", "email", "a@b.c"),
        Err(skilj_core::blind::Error::KeyNotConfigured { generation: 3, .. })
    ));
    assert!(matches!(
        index.wrap("crm", "email", 3, &expected_g2),
        Err(skilj_core::blind::Error::KeyNotConfigured { generation: 3, .. })
    ));
}

#[test]
fn blind_index_templates_isolate_tenants_across_rotations() {
    let rt = tokio::runtime::Runtime::new().unwrap();
    rt.block_on(async {
        let Some(url) = test_db_url().await else {
            return;
        };
        let pool = pool_with_max(&url, 2).await;

        let tpl = make_bc(unique_name("btpl"), ContextCreator::SystemCreator, None);
        let ten_a = make_bc(
            unique_name("bta"),
            ContextCreator::SystemCreator,
            Some(tpl.clone()),
        );
        let ten_b = make_bc(
            unique_name("btb"),
            ContextCreator::SystemCreator,
            Some(tpl.clone()),
        );
        db::insert_bounded_context(&pool, &tpl).await.unwrap();
        db::insert_bounded_context(&pool, &ten_a).await.unwrap();
        db::insert_bounded_context(&pool, &ten_b).await.unwrap();
        db::set_dispatch_template(&pool, &ten_a.name, &tpl.name)
            .await
            .unwrap();
        db::set_dispatch_template(&pool, &ten_b.name, &tpl.name)
            .await
            .unwrap();

        let templates = TemplateCache::new();
        templates.refresh(&pool).await.unwrap();

        let k0 = [7u8; 32];
        let k1 = [8u8; 32];
        let blind = BlindIndex::new(
            BlindIndexKey::from_bytes(k1),
            [(
                tpl.name.clone(),
                "email".to_string(),
                normalize::email as Normalizer,
            )],
        )
        .with_previous_keys([BlindIndexKey::from_bytes(k0)])
        .with_templates(templates);

        let a_g1 = blind
            .blind(&ten_a.name, "email", "Alice@Example.com")
            .unwrap();
        let a_g1_repeat = blind
            .blind(&ten_a.name, "email", " alice@example.com ")
            .unwrap();
        let b_g1 = blind
            .blind(&ten_b.name, "email", "Alice@Example.com")
            .unwrap();
        let t_g1 = blind
            .blind(&tpl.name, "email", "Alice@Example.com")
            .unwrap();

        assert_eq!(a_g1, a_g1_repeat);
        assert_ne!(a_g1, b_g1, "tenants must derive distinct blind tags");
        assert_ne!(a_g1, t_g1, "tenant tag must differ from template tag");
        assert_ne!(b_g1, t_g1, "tenant tag must differ from template tag");

        // Rotating tenant A alone does not affect tenant B's cached generation or key.
        blind.observe_generation(&ten_a.name, "email", 0);
        let a_g0 = blind
            .blind(&ten_a.name, "email", "alice@example.com")
            .unwrap();
        let expected_a_g0 = manual_blind_tag(&k0, &ten_a.name, "email", b"alice@example.com");
        assert_eq!(a_g0, expected_a_g0);
        assert_eq!(blind.wrap(&ten_a.name, "email", 1, &a_g0).unwrap(), a_g1);
        assert_eq!(
            blind
                .blind(&ten_b.name, "email", "alice@example.com")
                .unwrap(),
            b_g1
        );

        pool.close().await;
    });
}

// --- AC #8: derive_query boundary cases, BatchedCommand compat, non-default GUC ---

#[test]
fn derive_query_boundary_cases_and_batched_command_literal() {
    let blind = BlindIndex::new(
        BlindIndexKey::from_bytes([9u8; 32]),
        [(
            "crm".to_string(),
            "email".to_string(),
            normalize::email as Normalizer,
        )],
    );

    // 1. Snapshot mapping: scalar, list with duplicates, null, missing, empty list, non-scalars.
    let snap_mapping = QueryItemMapping {
        event_types: Vec::new(),
        tag_mappings: vec![TagMapping::new("account", "accounts")],
        latest: None,
        snapshot: Some("Balance".to_string()),
    };
    let derived = derive_query(
        std::slice::from_ref(&snap_mapping),
        r#"{"accounts":["a1","a2","a1"]}"#,
        &blind,
        "crm",
    )
    .unwrap();
    assert_eq!(
        derived,
        vec![
            QueryItem {
                event_types: Vec::new(),
                tags: vec![Tag {
                    key: "account".to_string(),
                    value: Some("a1".to_string()),
                }],
                latest: None,
                snapshot: Some("Balance".to_string()),
            },
            QueryItem {
                event_types: Vec::new(),
                tags: vec![Tag {
                    key: "account".to_string(),
                    value: Some("a2".to_string()),
                }],
                latest: None,
                snapshot: Some("Balance".to_string()),
            },
        ]
    );

    for empty_payload in [
        r#"{"accounts":null}"#,
        r#"{}"#,
        r#"{"accounts":[]}"#,
        r#"{"accounts":[null,{},[]]}"#,
        "{not json",
    ] {
        let items = derive_query(
            std::slice::from_ref(&snap_mapping),
            empty_payload,
            &blind,
            "crm",
        )
        .unwrap();
        assert_eq!(
            items,
            vec![QueryItem {
                event_types: Vec::new(),
                tags: Vec::new(),
                latest: None,
                snapshot: Some("Balance".to_string()),
            }],
            "payload {empty_payload} should yield one empty snapshot QueryItem"
        );
    }

    // 2. Multi-mapping query: snapshot + underived (preserving latest) + plain multi-tag + type-only.
    let mappings = vec![
        snap_mapping,
        QueryItemMapping::types(&["OrderCreated"])
            .tagged(vec![
                TagMapping::new("good", "order_id"),
                TagMapping::new("bad", "bad_list"),
            ])
            .last(3),
        QueryItemMapping::tags(vec![
            TagMapping::new("country", "address.country"),
            TagMapping::new("amount", "amount"),
        ]),
        QueryItemMapping::types(&["CompanyOpened"]).latest(),
    ];
    let payload = r#"{
        "accounts": ["a1"],
        "order_id": "ord-1",
        "bad_list": [{"nested": true}],
        "address": {"country": "München 日本語"},
        "amount": 0.30000000000000004
    }"#;
    let items = derive_query(&mappings, payload, &blind, "crm").unwrap();
    assert_eq!(items.len(), 4);
    assert_eq!(items[0].snapshot.as_deref(), Some("Balance"));
    assert_eq!(items[0].tags[0].value.as_deref(), Some("a1"));
    assert_eq!(
        items[1],
        QueryItem {
            event_types: Vec::new(),
            tags: Vec::new(),
            latest: Some(3),
            snapshot: None,
        },
        "underived tag must collapse item to empty while preserving latest"
    );
    assert_eq!(
        items[2].tags,
        vec![
            Tag {
                key: "country".to_string(),
                value: Some("München 日本語".to_string()),
            },
            Tag {
                key: "amount".to_string(),
                value: Some("0.30000000000000004".to_string()),
            },
        ]
    );
    assert_eq!(items[3].event_types, vec!["CompanyOpened"]);
    assert!(items[3].tags.is_empty());
    assert_eq!(items[3].latest, Some(1));

    // 3. Invalid JSON on non-snapshot mapping behaves identically to missing/null.
    let plain = vec![QueryItemMapping::types(&["OrderCreated"])
        .tagged(vec![TagMapping::new("order", "order_id")])];
    assert_eq!(
        derive_query(&plain, "{not json", &blind, "crm").unwrap(),
        derive_query(&plain, "{}", &blind, "crm").unwrap()
    );

    // 4. Blind error ordering: undeclared blind mapping and unconfigured generation.
    let err_mappings = vec![
        QueryItemMapping::tags(vec![TagMapping {
            key: "unknown".to_string(),
            field: "email".to_string(),
            blind: true,
        }]),
        QueryItemMapping::tags(vec![TagMapping {
            key: "email".to_string(),
            field: "email".to_string(),
            blind: true,
        }]),
    ];
    let err = derive_query(&err_mappings, r#"{"email":"a@b.c"}"#, &blind, "crm").unwrap_err();
    assert_eq!(
        err.code(),
        "blind_tag_not_declared",
        "expected blind_tag_not_declared, got {err:?}"
    );
    blind.observe_generation("crm", "email", 4);
    let err = derive_query(
        &[QueryItemMapping::tags(vec![TagMapping {
            key: "email".to_string(),
            field: "email".to_string(),
            blind: true,
        }])],
        r#"{"email":"a@b.c"}"#,
        &blind,
        "crm",
    )
    .unwrap_err();
    assert_eq!(
        err.code(),
        "blind_index_key_not_configured",
        "expected blind_index_key_not_configured, got {err:?}"
    );

    // 5. BatchedCommand public struct-literal compatibility (no new mandatory fields).
    let bc = make_bc("bc".to_string(), ContextCreator::SystemCreator, None);
    let ct = make_command_type(&bc, "CreateOrder");
    let _literal = BatchedCommand {
        command_type: ct,
        payload: "{}".to_string(),
        client_id: "c1".to_string(),
        correlation_id: None,
        causation_id: None,
        bounded_context_events: Vec::new(),
        covered_through: None,
        consistency_tags: Vec::new(),
        matching_events: Vec::new(),
        initial_decision: CommandDecision::Accepted { events: Vec::new() },
        now: test_now(),
        snapshot: None,
        snapshot_states: Vec::new(),
        idempotency_key: None,
        event_types_by_name: std::collections::HashMap::new(),
        resolved: std::collections::HashMap::new(),
        generation: None,
    };
}

#[test]
fn submit_command_sensitive_blind_and_forgotten_subject_with_extra_float_digits() {
    let rt = tokio::runtime::Runtime::new().unwrap();
    rt.block_on(async {
        let Some(url) = test_db_url().await else {
            return;
        };
        let pool = db::connect_with(
            &url,
            PgPoolOptions::new()
                .max_connections(2)
                .after_connect(|conn, _| {
                    Box::pin(async move {
                        sqlx::query("SET extra_float_digits = 3")
                            .execute(&mut *conn)
                            .await?;
                        Ok(())
                    })
                }),
        )
        .await
        .unwrap();

        let bc = make_bc(unique_name("guc"), ContextCreator::SystemCreator, None);
        db::insert_bounded_context(&pool, &bc).await.unwrap();

        let blind = BlindIndex::new(
            BlindIndexKey::from_bytes([11u8; 32]),
            [(bc.name.clone(), "email".to_string(), normalize::email as Normalizer)],
        );
        let fp = blind.fingerprint(&bc.name, "email", 0).unwrap();
        db::register_blind_tag(
            &pool,
            &bc.name,
            &BlindTagDeclaration {
                tag_key: "email".to_string(),
                normalizer_version: 1,
                erasure: Erasure::WithSubject {
                    subject_key: "customer".to_string(),
                    subject_tag: "customer".to_string(),
                },
                key_fingerprint: Some(fp),
                key_generation: 0,
            },
            test_now(),
        )
        .await
        .unwrap();

        let sensitive = vec![SensitiveField::new("email", "customer", "customer_id")];
        let tag_mappings = vec![
            TagMapping::new("customer", "customer_id"),
            TagMapping {
                key: "email".to_string(),
                field: "email".to_string(),
                blind: true,
            },
        ];
        let et = EventType {
            bounded_context: bc.clone(),
            name: "OrderCreated".to_string(),
            schema: r#"{"properties":{"customer_id":{"type":"string"},"email":{"type":"string"},"note":{"type":"string"},"amount":{"type":"number"}}}"#.to_string(),
            schema_version: 1,
            tag_mappings: tag_mappings.clone(),
            owner_tag_key: None,
            sensitive_fields: sensitive.clone(),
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
        let ct = CommandType {
            bounded_context: bc.clone(),
            name: "CreateOrder".to_string(),
            schema: et.schema.clone(),
            schema_version: 1,
            tag_mappings,
            owner_tag_key: None,
            sensitive_fields: sensitive,
            private_fields: Vec::new(),
            blob_fields: Vec::new(),
            rest_trigger_allowed: true,
        };
        db::upsert_event_type(&pool, &et).await.unwrap();
        db::upsert_command_type(&pool, &ct).await.unwrap();

        let key_service = KeyService::new(InMemoryKeyProvider::new());
        let broadcaster = EventBroadcaster::new(16);
        let cache = EventCache::new(16);
        let now = test_now();
        let payload = r#"{"customer_id":"cust-1","email":"JOSE\u0301@example.de","note":"München 日本語","amount":0.12345678901234568}"#;

        struct BlindAcceptOneDispatcher(BlindIndex);
        impl CommandDispatcher for BlindAcceptOneDispatcher {
            fn dispatch(
                &self,
                bc: &str,
                command_type: &str,
                payload: &str,
                matching_events: &[Event],
            ) -> Option<skilj_core::error::Result<CommandDecision>> {
                AcceptOneDispatcher.dispatch(bc, command_type, payload, matching_events)
            }
            fn required_role(&self, bc: &str, ct: &str) -> Option<Option<&'static str>> {
                AcceptOneDispatcher.required_role(bc, ct)
            }
            fn snapshot_name(&self, bc: &str, ct: &str) -> Option<Option<&'static str>> {
                AcceptOneDispatcher.snapshot_name(bc, ct)
            }
            fn dispatch_from_snapshot(
                &self,
                bc: &str,
                ct: &str,
                payload: &str,
                snap: &str,
                matching: &[Event],
                ctx: &DecisionContext,
            ) -> Option<skilj_core::error::Result<CommandDecision>> {
                AcceptOneDispatcher.dispatch_from_snapshot(bc, ct, payload, snap, matching, ctx)
            }
            fn blind_index(&self) -> BlindIndex {
                self.0.clone()
            }
        }
        let consistency_tags =
            skilj_core::event_store::derive_tags(&ct.tag_mappings, payload, &blind, &bc.name)
                .unwrap();

        let out = db::submit_command(
            &pool,
            &BlindAcceptOneDispatcher(blind),
            &NoProjections,
            &broadcaster,
            &cache,
            &ct,
            payload,
            "client-1",
            None,
            None,
            &[],
            &consistency_tags,
            &[],
            CommandDecision::Accepted {
                events: vec![EventSpec {
                    event_type: "OrderCreated".to_string(),
                    payload: serde_json::from_str(payload).unwrap(),
                }],
            },
            Some(&key_service),
            now,
            None,
            &[],
            None,
            None,
            &DecisionContext::at(now),
        )
        .await
        .unwrap();

        let SubmitCommandOutcome::Accepted { events, .. } = out else {
            panic!("expected accepted outcome");
        };
        assert_eq!(events.len(), 1);
        let stored: serde_json::Value = serde_json::from_str(&events[0].payload).unwrap();
        assert_ne!(stored["email"].as_str(), Some("JOSE\u{0301}@example.de"));
        assert_eq!(stored["note"].as_str(), Some("München 日本語"));
        assert_eq!(stored["amount"].as_f64(), Some(0.12345678901234568));
        assert!(events[0].encryption_keys.len() == 1);

        // Verify forget_subject_in_blind_tags and subject_forgotten_since under the same GUC pool.
        let since = now - jiff::SignedDuration::from_secs(1);
        assert!(!db::subject_forgotten_since(&pool, &ct, payload, since)
            .await
            .unwrap());
        let erased_at = now + jiff::SignedDuration::from_secs(1);
        db::destroy_encryption_key(&pool, &bc.name, "customer", "cust-1", erased_at)
            .await
            .unwrap();
        assert!(db::subject_forgotten_since(&pool, &ct, payload, since)
            .await
            .unwrap());

        pool.close().await;
    });
}
