//! Audit 2026-11-30, finding 1: a statement failing inside a command's
//! decide aborts the batch's shared transaction. Postgres answers the
//! later `COMMIT` with `ROLLBACK` and no error, so the batch must fail
//! rather than report its earlier commands accepted.
use super::*;
use crate::bootstrap::ContextCreator;
use crate::event_store::{BoundedContext, BoundedContextStatus, CommandType, EventType};
use crate::plugin::{CommandDispatcher, ProjectionDispatcher};
use crate::shared::{CommandDecision, EventSpec, TagMapping};

struct NoRedispatch;

impl CommandDispatcher for NoRedispatch {
    fn dispatch(
        &self,
        _: &str,
        _: &str,
        _: &str,
        _: &[Event],
    ) -> Option<crate::error::Result<CommandDecision>> {
        unreachable!("both commands arrive decided and nothing conflicts")
    }
    fn required_role(&self, _: &str, _: &str) -> Option<Option<&'static str>> {
        Some(None)
    }
    fn snapshot_name(&self, _: &str, _: &str) -> Option<Option<&'static str>> {
        Some(None)
    }
    fn dispatch_from_snapshot(
        &self,
        _: &str,
        _: &str,
        _: &str,
        _: &str,
        _: &[Event],
        _: &crate::plugin::DecisionContext,
    ) -> Option<crate::error::Result<CommandDecision>> {
        unreachable!()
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
    ) -> Option<crate::error::Result<String>> {
        None
    }
    fn default_state(&self, _: &str, _: &str) -> Option<String> {
        None
    }
    fn owner_tag_key(&self, _: &str, _: &str) -> Option<Option<&'static str>> {
        None
    }
}

async fn pool() -> Option<Pool> {
    static POOL: tokio::sync::OnceCell<Option<Pool>> = tokio::sync::OnceCell::const_new();
    POOL.get_or_init(|| async {
        let url = skilj_test_support::database_url("skilj_commands_unit_test").await?;
        let pool = connect(&url).await.unwrap();
        migrate(&pool).await.unwrap();
        Some(pool)
    })
    .await
    .clone()
}

fn now() -> Timestamp {
    Timestamp::now()
        .round(
            jiff::TimestampRound::new()
                .smallest(jiff::Unit::Microsecond)
                .mode(jiff::RoundMode::Trunc),
        )
        .unwrap()
}

fn batched(ct: &CommandType, events: usize, idempotency_key: Option<&str>) -> BatchedCommand {
    BatchedCommand {
        command_type: ct.clone(),
        payload: r#"{"order_id":"A"}"#.to_string(),
        client_id: "client-1".to_string(),
        correlation_id: None,
        causation_id: None,
        bounded_context_events: Vec::new(),
        covered_through: None,
        consistency_tags: Vec::new(),
        matching_events: Vec::new(),
        initial_decision: CommandDecision::Accepted {
            events: (0..events)
                .map(|i| EventSpec {
                    event_type: "OrderShipped".to_string(),
                    payload: serde_json::json!({ "order_id": format!("A{i}") }),
                })
                .collect(),
        },
        now: now(),
        snapshot: None,
        snapshot_states: Vec::new(),
        idempotency_key: idempotency_key.map(str::to_string),
        event_types_by_name: std::collections::HashMap::new(),
        resolved: std::collections::HashMap::new(),
        generation: None,
    }
}

#[tokio::test]
async fn a_decide_statement_aborting_the_shared_transaction_fails_the_whole_batch() {
    let Some(pool) = pool().await else {
        return;
    };
    let bc = BoundedContext {
        name: format!("abort_{}", crate::shared::generate_token_id()),
        status: BoundedContextStatus::Active,
        created_at: now(),
        created_by: ContextCreator::SystemCreator,
        template: None,
    };
    insert_bounded_context(&pool, &bc).await.unwrap();
    let mapping = TagMapping {
        key: "order".to_string(),
        field: "order_id".to_string(),
        blind: false,
    };
    upsert_event_type(
        &pool,
        &EventType {
            bounded_context: bc.clone(),
            name: "OrderShipped".to_string(),
            schema: r#"{"properties":{"order_id":{"type":"string"}}}"#.to_string(),
            schema_version: 1,
            tag_mappings: vec![mapping.clone()],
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
        },
    )
    .await
    .unwrap();
    let ct = CommandType {
        bounded_context: bc.clone(),
        name: "ShipOrder".to_string(),
        schema: r#"{"properties":{"order_id":{"type":"string"}}}"#.to_string(),
        schema_version: 1,
        tag_mappings: vec![mapping],
        owner_tag_key: None,
        sensitive_fields: Vec::new(),
        private_fields: Vec::new(),
        blob_fields: Vec::new(),
        rest_trigger_allowed: true,
    };
    upsert_command_type(&pool, &ct).await.unwrap();

    // The second command's idempotency lookup is the statement that fails:
    // its table is gone, as a statement timeout or a deadlock would make
    // any read fail. The first command never touches that table.
    let schema = schema_ident(&bc.name);
    sqlx::raw_sql(sqlx::AssertSqlSafe(format!(
        "ALTER TABLE {schema}.idempotency_keys RENAME TO idempotency_keys_gone"
    )))
    .execute(&pool)
    .await
    .unwrap();

    // Two events for the first command take exactly the two sequence
    // numbers the pool reserves, so nothing is left for `shrink_back` to
    // write after the failure: no later statement would surface the abort.
    let batch = vec![batched(&ct, 2, None), batched(&ct, 1, Some("retry-1"))];
    let leader = begin_command_batch_leader_tx(&pool, &bc.name, None)
        .await
        .unwrap();
    let CommandBatchLeaderTx {
        mut tx,
        bounded_context_name,
        locked_highest,
        sync_projections,
        payload_limits,
        generation,
    } = leader;
    let limits = payload_limits.apply(NoProjections.payload_limits());
    let replayed = commit_command_batch_per_command(
        &mut tx,
        &NoRedispatch,
        &NoProjections,
        None,
        &bounded_context_name,
        locked_highest,
        &sync_projections,
        &generation,
        batch,
        None,
        &limits,
    )
    .await;
    assert!(
        replayed.is_err(),
        "the batch must fail once a decide statement aborted its transaction, got {:?}",
        replayed.map(|(results, _)| results)
    );
    drop(tx);

    let events = list_events_for_bounded_context(&pool, &bc.name)
        .await
        .unwrap();
    assert!(events.is_empty());
}
