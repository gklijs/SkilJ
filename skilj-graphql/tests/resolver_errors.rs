//! Error handling for GraphQL resolver race and closed-semaphore paths (docs/architecture.md §292).

use async_graphql::dynamic::{Field, FieldFuture, FieldValue, Object, Schema, TypeRef};
use skilj_core::access_control::{
    AccessLevel, RevocationBroadcaster, Role, RoleAccessMapping, RoleStatus,
};
use skilj_core::bootstrap::{BootstrapGate, ContextCreator};
use skilj_core::command_batcher::CommandBatcher;
use skilj_core::db::Pool;
use skilj_core::event_cache::EventCache;
use skilj_core::event_store::{BoundedContext, BoundedContextStatus, Event, EventBroadcaster};
use skilj_core::plugin::{CommandDispatcher, ProjectionDispatcher, SnapshotDispatcher};
use skilj_core::shared::CommandDecision;
use skilj_core::template_cache::TemplateCache;
use skilj_graphql::limits::GraphqlLimits;
use skilj_graphql::naming::Naming;
use skilj_graphql::resolvers::{bounded_context_creation, parked_deliveries};
use skilj_graphql::GraphqlState;
use sqlx::ConnectOptions as _;
use std::collections::BTreeSet;
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::OnceCell;

const DB_NAME: &str = "skilj_graphql_resolvers_test";
static TEST_DB: OnceCell<Option<String>> = OnceCell::const_new();

struct NoopCommandDispatcher;

impl CommandDispatcher for NoopCommandDispatcher {
    fn dispatch(
        &self,
        _: &str,
        _: &str,
        _: &str,
        _: &[Event],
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
        _: &str,
        _: &str,
        _: &str,
        _: &str,
        _: &[Event],
        _: &skilj_core::plugin::DecisionContext,
    ) -> Option<skilj_core::error::Result<CommandDecision>> {
        None
    }
}

struct NoopProjectionDispatcher;

impl ProjectionDispatcher for NoopProjectionDispatcher {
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

struct NoopSnapshotDispatcher;

impl SnapshotDispatcher for NoopSnapshotDispatcher {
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

async fn database() -> Option<Pool> {
    let url = TEST_DB
        .get_or_init(|| async {
            let server_url = match std::env::var("DATABASE_URL") {
                Ok(url) if !url.is_empty() => url,
                _ => {
                    eprintln!("skipping: Postgres unavailable: DATABASE_URL is not set");
                    return None;
                }
            };
            let options: sqlx::postgres::PgConnectOptions = match server_url.parse() {
                Ok(opts) => opts,
                Err(err) => {
                    eprintln!("skipping: Postgres unavailable: invalid DATABASE_URL: {err}");
                    return None;
                }
            };
            let admin = match sqlx::PgPool::connect(&server_url).await {
                Ok(pool) => pool,
                Err(err) => {
                    eprintln!("skipping: Postgres unavailable: {err}");
                    return None;
                }
            };
            let _ = sqlx::query(
                "SELECT pg_terminate_backend(pid) FROM pg_stat_activity \
                 WHERE datname = $1 AND pid <> pg_backend_pid()",
            )
            .bind(DB_NAME)
            .execute(&admin)
            .await;
            sqlx::query(sqlx::AssertSqlSafe(format!(
                "DROP DATABASE IF EXISTS {DB_NAME}"
            )))
            .execute(&admin)
            .await
            .expect("dropping test database must succeed");
            sqlx::query(sqlx::AssertSqlSafe(format!("CREATE DATABASE {DB_NAME}")))
                .execute(&admin)
                .await
                .expect("creating test database must succeed");
            admin.close().await;

            let db_url = options.database(DB_NAME).to_url_lossy().to_string();
            let pool = match skilj_core::db::connect(&db_url).await {
                Ok(pool) => pool,
                Err(err) => {
                    eprintln!("skipping: Postgres unavailable: {err}");
                    return None;
                }
            };
            skilj_core::db::migrate(&pool)
                .await
                .expect("migrations must succeed");
            pool.close().await;
            Some(db_url)
        })
        .await
        .clone()?;

    let pool = match skilj_core::db::connect(&url).await {
        Ok(pool) => pool,
        Err(err) => {
            eprintln!("skipping: Postgres unavailable: {err}");
            return None;
        }
    };
    Some(pool)
}

fn graphql_state(pool: Pool) -> GraphqlState {
    GraphqlState {
        pool,
        parked_delivery_retry_permits: Arc::new(tokio::sync::Semaphore::new(1)),
        bootstrap: BootstrapGate::new(None),
        identity: None,
        dispatcher: Arc::new(NoopCommandDispatcher),
        projection_dispatcher: Arc::new(NoopProjectionDispatcher),
        snapshot_dispatcher: Arc::new(NoopSnapshotDispatcher),
        projection_query_wait_timeout: Duration::from_secs(5),
        max_events_per_read: 100,
        limits: GraphqlLimits::default(),
        key_service: None,
        event_broadcaster: EventBroadcaster::new(16),
        revocation_broadcaster: RevocationBroadcaster::new(),
        event_cache: EventCache::new(0),
        template_cache: TemplateCache::new(),
        command_batcher: CommandBatcher::new(),
        naming: Naming::default(),
        federation: None,
    }
}

fn dummy_query() -> Object {
    Object::new("Query").field(Field::new(
        "ok",
        TypeRef::named_nn(TypeRef::BOOLEAN),
        |_| FieldFuture::new(async move { Ok(Some(FieldValue::value(true))) }),
    ))
}

fn error_code(response: &async_graphql::Response) -> Option<async_graphql::Value> {
    assert_eq!(
        response.errors.len(),
        1,
        "expected exactly one GraphQL error, got: {:?}",
        response.errors
    );
    response.errors[0]
        .extensions
        .as_ref()
        .and_then(|ext| ext.get("code"))
        .cloned()
}

#[tokio::test]
async fn add_bounded_context_missing_read_back_returns_not_found() {
    let Some(pool) = database().await else {
        return;
    };

    let bc_name = "bc_add_race";
    let role = Role {
        id: "role-super-race".into(),
        external_subject: "super-race".into(),
        name: "super".into(),
        superadmin: true,
        status: RoleStatus::Active,
        created_at: jiff::Timestamp::now(),
        revoked_at: None,
        identity_subject_key: None,
    };
    skilj_core::db::insert_role(&pool, &role)
        .await
        .expect("inserting superadmin role must succeed");

    sqlx::query(
        "CREATE OR REPLACE FUNCTION delete_raced_bc() RETURNS TRIGGER AS $$ \
         BEGIN \
             DELETE FROM bounded_contexts WHERE name = NEW.name; \
             RETURN NEW; \
         END; \
         $$ LANGUAGE plpgsql",
    )
    .execute(&pool)
    .await
    .expect("creating trigger function must succeed");
    sqlx::query(sqlx::AssertSqlSafe(format!(
        "CREATE TRIGGER trg_delete_raced_bc \
         AFTER INSERT ON bounded_contexts \
         FOR EACH ROW WHEN (NEW.name = '{bc_name}') \
         EXECUTE FUNCTION delete_raced_bc()"
    )))
    .execute(&pool)
    .await
    .expect("creating trigger must succeed");

    let naming = Naming::default();
    let bc_type = Object::new("BoundedContext").field(Field::new(
        "name",
        TypeRef::named_nn(TypeRef::STRING),
        |_| FieldFuture::new(async move { Ok(Some(FieldValue::value(""))) }),
    ));
    let mutation = Object::new("Mutation").field(bounded_context_creation::field(&naming));
    let schema = Schema::build("Query", Some("Mutation"), None)
        .register(dummy_query())
        .register(mutation)
        .register(bc_type)
        .data(graphql_state(pool.clone()))
        .finish()
        .expect("schema must build");

    let query = format!(r#"mutation {{ addBoundedContext(name: "{bc_name}") {{ name }} }}"#);
    let response = schema
        .execute(async_graphql::Request::new(query).data(Some(role)))
        .await;

    assert_eq!(
        error_code(&response),
        Some(async_graphql::Value::from("BoundedContext_not_found")),
        "unexpected errors: {:?}",
        response.errors
    );
    pool.close().await;
}

#[tokio::test]
async fn retry_parked_delivery_closed_semaphore_returns_graphql_error() {
    let Some(pool) = database().await else {
        return;
    };

    let bc_name = "bc_retry_closed";
    let now = jiff::Timestamp::now();
    let role = Role {
        id: "role-admin-closed".into(),
        external_subject: "admin-closed".into(),
        name: "admin".into(),
        superadmin: false,
        status: RoleStatus::Active,
        created_at: now,
        revoked_at: None,
        identity_subject_key: None,
    };
    let bc = BoundedContext {
        name: bc_name.into(),
        status: BoundedContextStatus::Active,
        created_at: now,
        created_by: ContextCreator::SystemCreator,
        template: None,
    };
    let mapping = RoleAccessMapping {
        role: role.clone(),
        bounded_context: bc.clone(),
        level: AccessLevel::Admin,
        can_read_sensitive: false,
        scope: None,
        capabilities: BTreeSet::new(),
        delegable: BTreeSet::new(),
        status: RoleStatus::Active,
        created_at: now,
        revoked_at: None,
    };
    skilj_core::db::insert_role(&pool, &role)
        .await
        .expect("inserting role must succeed");
    skilj_core::db::insert_bounded_context(&pool, &bc)
        .await
        .expect("inserting bounded context must succeed");
    skilj_core::db::insert_role_access_mapping(&pool, &mapping)
        .await
        .expect("inserting admin grant must succeed");

    let state = graphql_state(pool.clone());
    state.parked_delivery_retry_permits.close();

    let naming = Naming::default();
    let pd_type = Object::new("ParkedDelivery").field(Field::new(
        "id",
        TypeRef::named_nn(TypeRef::STRING),
        |_| FieldFuture::new(async move { Ok(Some(FieldValue::value(""))) }),
    ));
    let mutation =
        Object::new("Mutation").field(parked_deliveries::retry_parked_delivery_field(&naming));
    let schema = Schema::build("Query", Some("Mutation"), None)
        .register(dummy_query())
        .register(mutation)
        .register(pd_type)
        .data(state)
        .finish()
        .expect("schema must build");

    let query = format!(
        r#"mutation {{ retryParkedDelivery(boundedContext: "{bc_name}", id: "pd-1") {{ id }} }}"#
    );
    let response = schema
        .execute(async_graphql::Request::new(query).data(Some(role)))
        .await;

    assert_eq!(
        error_code(&response),
        Some(async_graphql::Value::from("error")),
        "unexpected errors: {:?}",
        response.errors
    );
    pool.close().await;
}
