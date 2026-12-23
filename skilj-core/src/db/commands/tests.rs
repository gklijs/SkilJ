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

async fn db_url() -> Option<String> {
    static URL: tokio::sync::OnceCell<Option<String>> = tokio::sync::OnceCell::const_new();
    URL.get_or_init(|| async {
        let url = skilj_test_support::database_url("skilj_commands_unit_test").await?;
        let pool = connect_with(&url, PgPoolOptions::new().max_connections(1))
            .await
            .unwrap();
        migrate(&pool).await.unwrap();
        pool.close().await;
        Some(url)
    })
    .await
    .clone()
}

async fn pool() -> Option<Pool> {
    let url = db_url().await?;
    Some(
        connect_with(&url, PgPoolOptions::new().max_connections(2))
            .await
            .unwrap(),
    )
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
    let batch = vec![
        PreparedBatchCommand::from_batched(batched(&ct, 2, None)),
        PreparedBatchCommand::from_batched(batched(&ct, 1, Some("retry-1"))),
    ];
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
    pool.close().await;
}

#[test]
fn extra_event_index_matches_all_query_item_shapes_and_dedups() {
    use super::batch_set::{ExtraCommittedEvents, ExtraEventIndex, PlannedCommand};
    use crate::retraction::{
        DOUBTED_EVENT_TYPE, DOUBTS_TAG_KEY, DOUBT_LIFTED_EVENT_TYPE, RETRACTED_EVENT_TYPE,
        RETRACTS_TAG_KEY,
    };
    use crate::shared::{Metadata, QueryItem, Tag};

    let ts = now();
    let bc = BoundedContext {
        name: "idx_bc".to_string(),
        status: BoundedContextStatus::Active,
        created_at: ts,
        created_by: ContextCreator::SystemCreator,
        template: None,
    };
    let make_event = |seq: i64, et_name: &str, tags: Vec<Tag>| {
        let et = EventType {
            bounded_context: bc.clone(),
            name: et_name.to_string(),
            schema: "{}".to_string(),
            schema_version: 1,
            tag_mappings: Vec::new(),
            owner_tag_key: None,
            sensitive_fields: Vec::new(),
            private_fields: Vec::new(),
            blob_fields: Vec::new(),
            external_creation_allowed: false,
            direct_creation_allowed: true,
            system_triggered_allowed: false,
            system_triggered_schedule: None,
            missed_occurrence_policy: None,
            schedule_position: None,
            last_fired_at: None,
            event_read_allowed: true,
        };
        Event {
            bounded_context: bc.clone(),
            event_type: et,
            payload: "{}".to_string(),
            metadata: Metadata {
                r#type: et_name.to_string(),
                version: 1,
                client_id: "c".to_string(),
                created_at: ts,
                correlation_id: None,
                causation_id: None,
            },
            sequence: seq,
            tags,
            encryption_keys: Vec::new(),
            origin: EventOrigin::DirectlyCreated,
        }
    };
    let tag = |k: &str, v: Option<&str>| Tag {
        key: k.to_string(),
        value: v.map(str::to_string),
    };
    let dummy_cmd = |id: &str| Command {
        id: id.to_string(),
        bounded_context: bc.clone(),
        command_type: CommandType {
            bounded_context: bc.clone(),
            name: "Cmd".to_string(),
            schema: "{}".to_string(),
            schema_version: 1,
            tag_mappings: Vec::new(),
            owner_tag_key: None,
            sensitive_fields: Vec::new(),
            private_fields: Vec::new(),
            blob_fields: Vec::new(),
            rest_trigger_allowed: true,
        },
        payload: "{}".to_string(),
        metadata: Metadata {
            r#type: "Cmd".to_string(),
            version: 1,
            client_id: "c".to_string(),
            created_at: ts,
            correlation_id: None,
            causation_id: None,
        },
        consistency_tags: Vec::new(),
        consistency_boundary: None,
        consistency_query: Vec::new(),
        encryption_keys: Vec::new(),
    };

    let events = vec![
        make_event(
            1,
            "OrderPlaced",
            vec![
                tag("order", Some("o1")),
                tag("order", Some("o1")), // duplicate tag on same event
                tag("region", Some("eu")),
                tag("note", None),
            ],
        ),
        make_event(
            2,
            "OrderShipped",
            vec![tag("order", Some("o1")), tag("region", Some("us"))],
        ),
        make_event(3, "OtherEvent", vec![tag("order", Some("o2"))]),
        make_event(
            4,
            RETRACTED_EVENT_TYPE,
            vec![tag(RETRACTS_TAG_KEY, Some("1"))],
        ),
        make_event(5, DOUBTED_EVENT_TYPE, vec![tag(DOUBTS_TAG_KEY, Some("2"))]),
        make_event(
            6,
            DOUBT_LIFTED_EVENT_TYPE,
            vec![tag(DOUBTS_TAG_KEY, Some("2"))],
        ),
        make_event(7, DOUBTED_EVENT_TYPE, vec![tag(DOUBTS_TAG_KEY, Some("3"))]),
    ];

    let mut planned = Vec::new();
    let mut index = ExtraEventIndex::default();
    for (pi, ev) in events.iter().cloned().enumerate() {
        index.push(pi, 0, &ev);
        planned.push(PlannedCommand {
            index: pi,
            command: dummy_cmd(&format!("c-{pi}")),
            events: vec![ev],
            command_key_ids: Vec::new(),
            event_key_ids: Vec::new(),
            idempotency_key: None,
            now: ts,
            blob_claims: Vec::new(),
        });
    }
    let indexed = ExtraCommittedEvents::Indexed {
        planned: &planned,
        index: &index,
    };
    let slice = ExtraCommittedEvents::Slice(&events);
    let seqs = |evs: Vec<Event>| evs.into_iter().map(|e| e.sequence).collect::<Vec<_>>();

    // Empty QueryItem matches nothing.
    let empty_q = vec![QueryItem {
        event_types: Vec::new(),
        tags: Vec::new(),
        latest: None,
        snapshot: None,
    }];
    assert_eq!(seqs(indexed.matching_after(&empty_q, 0)), Vec::<i64>::new());
    assert_eq!(seqs(slice.matching_after(&empty_q, 0)), Vec::<i64>::new());

    // Null-valued tag matches exact None tag.
    let null_q = vec![QueryItem {
        event_types: Vec::new(),
        tags: vec![tag("note", None)],
        latest: None,
        snapshot: None,
    }];
    assert_eq!(seqs(indexed.matching_after(&null_q, 0)), vec![1]);
    assert_eq!(seqs(indexed.matching_after(&null_q, 1)), Vec::<i64>::new());

    // Multi-tag AND intersection.
    let multi_tag = vec![QueryItem {
        event_types: Vec::new(),
        tags: vec![tag("order", Some("o1")), tag("region", Some("eu"))],
        latest: None,
        snapshot: None,
    }];
    assert_eq!(seqs(indexed.matching_after(&multi_tag, 0)), vec![1]);
    assert_eq!(
        seqs(indexed.matching_after(&multi_tag, 0)),
        seqs(slice.matching_after(&multi_tag, 0))
    );

    // Tagless event-type-only QueryItem.
    let type_only = vec![QueryItem {
        event_types: vec!["OrderShipped".to_string(), "OtherEvent".to_string()],
        tags: Vec::new(),
        latest: None,
        snapshot: None,
    }];
    assert_eq!(seqs(indexed.matching_after(&type_only, 0)), vec![2, 3]);
    assert_eq!(seqs(indexed.matching_after(&type_only, 2)), vec![3]);

    // Multi-item overlap deduplication + ascending sequence order + duplicate tag event.
    let overlap = vec![
        QueryItem {
            event_types: vec!["OrderShipped".to_string()],
            tags: Vec::new(),
            latest: None,
            snapshot: None,
        },
        QueryItem {
            event_types: Vec::new(),
            tags: vec![tag("order", Some("o1"))],
            latest: None,
            snapshot: None,
        },
    ];
    assert_eq!(seqs(indexed.matching_after(&overlap, 0)), vec![1, 2]);
    assert_eq!(
        seqs(indexed.matching_after(&overlap, 0)),
        seqs(slice.matching_after(&overlap, 0))
    );

    // Unrelated tag returns empty.
    let miss = vec![QueryItem {
        event_types: Vec::new(),
        tags: vec![tag("order", Some("missing"))],
        latest: None,
        snapshot: None,
    }];
    assert!(indexed.matching_after(&miss, 0).is_empty());

    // Sequence lookup, retraction, and doubt state.
    assert_eq!(
        indexed.find_by_sequence(2).map(|(name, _)| name),
        Some("OrderShipped".to_string())
    );
    assert!(indexed.find_by_sequence(99).is_none());
    assert!(indexed.is_retracted("1"));
    assert!(!indexed.is_retracted("2"));
    assert_eq!(indexed.latest_doubt_is_open("2"), Some(false));
    assert_eq!(indexed.latest_doubt_is_open("3"), Some(true));
    assert_eq!(indexed.latest_doubt_is_open("1"), None);
    assert_eq!(
        indexed.latest_doubt_is_open("2"),
        slice.latest_doubt_is_open("2")
    );
    assert_eq!(
        indexed.latest_doubt_is_open("3"),
        slice.latest_doubt_is_open("3")
    );
}

#[derive(Clone, Default)]
struct QueryLog(std::sync::Arc<std::sync::Mutex<Vec<String>>>);

impl QueryLog {
    /// Empties the log and makes sure the next statements reach it.
    ///
    /// `tracing` caches each callsite's interest globally. When another
    /// test, on another thread, first hits a `sqlx::query` callsite while
    /// this test's capturing dispatcher is being registered, that callsite
    /// can be cached as uninteresting to every dispatcher, and the log
    /// then stays empty. Rebuilding the cache while the capturing
    /// dispatcher is alive settles it.
    fn reset(&self) {
        self.0.lock().unwrap().clear();
        tracing::callsite::rebuild_interest_cache();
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

#[test]
fn ensure_leader_tx_usable_distinguishes_usable_and_aborted_tx() {
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    rt.block_on(async {
        let Some(pool) = pool().await else {
            eprintln!("skipping: no test database");
            return;
        };
        let mut ok_tx = pool.begin().await.unwrap();
        let cause = crate::error::Error::NoDeciderRegistered;
        assert!(ensure_leader_tx_usable(&mut ok_tx, &cause).await.is_ok());
        ok_tx.rollback().await.unwrap();

        let mut bad_tx = pool.begin().await.unwrap();
        let db_err = sqlx::query("SELECT * FROM nonexistent_table_skilj_274")
            .execute(&mut *bad_tx)
            .await
            .unwrap_err();
        let err = crate::error::Error::Database(db_err);
        let checked = ensure_leader_tx_usable(&mut bad_tx, &err).await;
        assert!(checked.is_err());
        drop(bad_tx);
        pool.close().await;
    });
}

#[test]
fn record_blob_claims_with_timestamps_preserves_per_item_timestamps_and_first_wins() {
    use futures_util::StreamExt;
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    rt.block_on(async {
        let Some(pool) = pool().await else {
            eprintln!("skipping: no test database");
            return;
        };
        let bc = BoundedContext {
            name: format!("blobts_{}", crate::shared::generate_token_id()),
            status: BoundedContextStatus::Active,
            created_at: now(),
            created_by: ContextCreator::SystemCreator,
            template: None,
        };
        insert_bounded_context(&pool, &bc).await.unwrap();
        let schema = schema_ident(&bc.name);
        let store = PostgresBlobStore::new(pool.clone());
        let upload = |bytes: &'static [u8]| {
            let pool = pool.clone();
            let store = store.clone();
            let bc_name = bc.name.clone();
            async move {
                upload_blob(
                    &pool,
                    &store,
                    &bc_name,
                    "application/octet-stream",
                    futures_util::stream::iter(vec![Ok(bytes.to_vec())]).boxed(),
                    crate::blob::DEFAULT_MAX_BLOB_BYTES,
                    None,
                    now(),
                )
                .await
                .unwrap()
            }
        };
        let b1 = upload(b"first").await;
        let b2 = upload(b"second").await;
        let t1 = now();
        let t2 = t1.checked_add(jiff::SignedDuration::from_secs(10)).unwrap();
        let t3 = t1.checked_add(jiff::SignedDuration::from_secs(30)).unwrap();

        let c1 = BlobClaim {
            event_sequence: Some(0),
            field: "doc".to_string(),
            reference: b1.clone(),
            subject: None,
        };
        let c2 = BlobClaim {
            event_sequence: Some(1),
            field: "doc".to_string(),
            reference: b2.clone(),
            subject: None,
        };
        let c3 = BlobClaim {
            event_sequence: Some(2),
            field: "doc".to_string(),
            reference: b1.clone(),
            subject: None,
        };
        // Seed events 0, 1, 2 so FK on event_sequence holds.
        let et = EventType {
            bounded_context: bc.clone(),
            name: "DocAdded".to_string(),
            schema: "{}".to_string(),
            schema_version: 1,
            tag_mappings: Vec::new(),
            owner_tag_key: None,
            sensitive_fields: Vec::new(),
            private_fields: Vec::new(),
            blob_fields: Vec::new(),
            external_creation_allowed: false,
            direct_creation_allowed: true,
            system_triggered_allowed: false,
            system_triggered_schedule: None,
            missed_occurrence_policy: None,
            schedule_position: None,
            last_fired_at: None,
            event_read_allowed: true,
        };
        upsert_event_type(&pool, &et).await.unwrap();
        for seq in 0..3 {
            let ev = Event {
                bounded_context: bc.clone(),
                event_type: et.clone(),
                payload: "{}".to_string(),
                metadata: crate::shared::Metadata {
                    r#type: "DocAdded".to_string(),
                    version: 1,
                    client_id: "c".to_string(),
                    created_at: t1,
                    correlation_id: None,
                    causation_id: None,
                },
                sequence: seq,
                tags: Vec::new(),
                encryption_keys: Vec::new(),
                origin: EventOrigin::DirectlyCreated,
            };
            insert_event(&pool, &ev, None).await.unwrap();
        }

        let mut tx = pool.begin().await.unwrap();
        record_blob_claims_with_timestamps(
            &mut tx,
            &bc.name,
            &[(&c1, None, t1), (&c2, None, t2), (&c3, None, t3)],
        )
        .await
        .unwrap();
        crate::db::commit(tx).await.unwrap();

        let ts1: jiff_sqlx::Timestamp = sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
            "SELECT referenced_at FROM {schema}.blobs WHERE id = $1"
        )))
        .bind(&b1.id)
        .fetch_one(&pool)
        .await
        .unwrap();
        let ts2: jiff_sqlx::Timestamp = sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
            "SELECT referenced_at FROM {schema}.blobs WHERE id = $1"
        )))
        .bind(&b2.id)
        .fetch_one(&pool)
        .await
        .unwrap();
        assert_eq!(ts1.to_jiff(), t1, "first claim in batch order must win");
        assert_eq!(ts2.to_jiff(), t2, "each blob must carry its own timestamp");
        pool.close().await;
    });
}

#[test]
fn write_command_batch_as_set_statement_batching_and_single_item_non_regression() {
    use crate::blind::{BlindIndex, BlindIndexKey, BlindTagDeclaration, Erasure, Normalizer};
    use crate::blob::{BlobField, DEFAULT_MAX_BLOB_BYTES};
    use crate::projections::Projection;
    use futures_util::StreamExt;

    struct FullDispatcher {
        blind: BlindIndex,
    }
    impl CommandDispatcher for FullDispatcher {
        fn dispatch(
            &self,
            _: &str,
            _: &str,
            _: &str,
            _: &[Event],
        ) -> Option<crate::error::Result<CommandDecision>> {
            unreachable!()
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
        fn blind_index(&self) -> BlindIndex {
            self.blind.clone()
        }
    }

    struct CompatTwoSync;
    impl ProjectionDispatcher for CompatTwoSync {
        fn keys(&self, _: &str, name: &str, event: &Event) -> Option<Vec<String>> {
            (matches!(name, "Alpha" | "Beta") && event.event_type.name == "OrderShipped")
                .then(|| vec![String::new()])
        }
        fn project(
            &self,
            _: &str,
            name: &str,
            state_json: &str,
            _: &Event,
            _: &str,
        ) -> Option<crate::error::Result<String>> {
            if !matches!(name, "Alpha" | "Beta") {
                return None;
            }
            let n: i64 = state_json.parse().unwrap();
            Some(Ok((n + 1).to_string()))
        }
        fn default_state(&self, _: &str, name: &str) -> Option<String> {
            matches!(name, "Alpha" | "Beta").then(|| "0".to_string())
        }
        fn owner_tag_key(&self, _: &str, name: &str) -> Option<Option<&'static str>> {
            matches!(name, "Alpha" | "Beta").then_some(None)
        }
        fn live_fold_compatible(&self, _: &str, _: &str) -> bool {
            true
        }
    }

    let (rt, log, dispatch) = captured_runtime();
    tracing::dispatcher::with_default(&dispatch, || {
        rt.block_on(async {
            let Some(pool) = pool().await else {
                eprintln!("skipping: no test database");
                return;
            };
            let bc = BoundedContext {
                name: format!("batchq_{}", crate::shared::generate_token_id()),
                status: BoundedContextStatus::Active,
                created_at: now(),
                created_by: ContextCreator::SystemCreator,
                template: None,
            };
            insert_bounded_context(&pool, &bc).await.unwrap();
            let schema = schema_ident(&bc.name);
            let role = Role {
                identity_subject_key: None,
                id: crate::shared::generate_token_id(),
                external_subject: format!("bq_{}", crate::shared::generate_token_id()),
                name: "Role".to_string(),
                superadmin: false,
                status: RoleStatus::Active,
                created_at: now(),
                revoked_at: None,
            };
            insert_role(&pool, &role).await.unwrap();
            let mapping = RoleAccessMapping {
                role,
                bounded_context: bc.clone(),
                level: AccessLevel::Admin,
                can_read_sensitive: false,
                scope: None,
                capabilities: Default::default(),
                delegable: Default::default(),
                status: RoleStatus::Active,
                created_at: now(),
                revoked_at: None,
            };
            insert_role_access_mapping(&pool, &mapping).await.unwrap();

            let blind_key = BlindIndexKey::from_bytes([5; 32]);
            let blind = BlindIndex::new(
                blind_key,
                [(
                    bc.name.clone(),
                    "email".to_string(),
                    crate::blind::normalize::email as Normalizer,
                )],
            );
            let fp = blind.fingerprint(&bc.name, "email", 0).unwrap();
            register_blind_tag(
                &pool,
                &bc.name,
                &BlindTagDeclaration {
                    tag_key: "email".to_string(),
                    normalizer_version: 1,
                    erasure: Erasure::Keep,
                    key_fingerprint: Some(fp),
                    key_generation: 0,
                },
                now(),
            )
            .await
            .unwrap();

            let et = EventType {
                bounded_context: bc.clone(),
                name: "OrderShipped".to_string(),
                schema: r#"{"properties":{"email":{"type":"string"},"doc":{"type":"object"}}}"#
                    .to_string(),
                schema_version: 1,
                tag_mappings: vec![TagMapping {
                    key: "email".to_string(),
                    field: "email".to_string(),
                    blind: true,
                }],
                owner_tag_key: None,
                sensitive_fields: Vec::new(),
                private_fields: Vec::new(),
                blob_fields: vec![BlobField::new("doc")],
                external_creation_allowed: true,
                direct_creation_allowed: true,
                system_triggered_allowed: false,
                system_triggered_schedule: None,
                missed_occurrence_policy: None,
                schedule_position: None,
                last_fired_at: None,
                event_read_allowed: true,
            };
            upsert_event_type(&pool, &et).await.unwrap();
            let ct = CommandType {
                bounded_context: bc.clone(),
                name: "ShipOrder".to_string(),
                schema: r#"{"properties":{"email":{"type":"string"},"doc":{"type":"object"}}}"#
                    .to_string(),
                schema_version: 1,
                tag_mappings: vec![TagMapping {
                    key: "email".to_string(),
                    field: "email".to_string(),
                    blind: true,
                }],
                owner_tag_key: None,
                sensitive_fields: Vec::new(),
                private_fields: Vec::new(),
                blob_fields: vec![BlobField::new("doc")],
                rest_trigger_allowed: true,
            };
            upsert_command_type(&pool, &ct).await.unwrap();
            for name in ["Alpha", "Beta"] {
                upsert_projection(
                    &pool,
                    &Projection {
                        bounded_context: bc.clone(),
                        name: name.to_string(),
                        schema: "{}".to_string(),
                        schema_version: 1,
                        consumed_event_types: vec![et.clone()],
                        sync: true,
                        caught_up_to: None,
                        owner_tag_key: None,
                        requires_capability: None,
                    },
                )
                .await
                .unwrap();
            }

            let store = PostgresBlobStore::new(pool.clone());
            let mut blobs = Vec::new();
            for b in [b"b0".as_slice(), b"b1", b"b2", b"b3", b"b4", b"b5"] {
                blobs.push(
                    upload_blob(
                        &pool,
                        &store,
                        &bc.name,
                        "application/pdf",
                        futures_util::stream::iter(vec![Ok(b.to_vec())]).boxed(),
                        DEFAULT_MAX_BLOB_BYTES,
                        None,
                        now(),
                    )
                    .await
                    .unwrap(),
                );
            }
            let disp = FullDispatcher {
                blind: blind.clone(),
            };
            let make_cmd = |idx: usize, key: Option<&str>| {
                let email = format!("u{idx}@example.com");
                let payload =
                    serde_json::json!({ "email": email, "doc": blobs[idx] }).to_string();
                let tag_val = blind.blind(&bc.name, "email", &email).unwrap();
                let mut item = batched(&ct, 0, key);
                item.payload = payload.clone();
                item.consistency_tags = vec![Tag {
                    key: "email".to_string(),
                    value: Some(tag_val),
                }];
                item.initial_decision = CommandDecision::Accepted {
                    events: vec![EventSpec {
                        event_type: "OrderShipped".to_string(),
                        payload: serde_json::from_str(&payload).unwrap(),
                    }],
                };
                item.event_types_by_name
                    .insert("OrderShipped".to_string(), et.clone());
                item
            };

            // (a) 3-command batch with 3 distinct keys, blind tags, blobs, 2 sync projections.
            let leader = begin_command_batch_leader_tx(&pool, &bc.name, None)
                .await
                .unwrap();
            log.reset();
            let out = commit_command_batch(
                leader,
                &disp,
                &CompatTwoSync,
                None,
                vec![
                    make_cmd(0, Some("k0")),
                    make_cmd(1, Some("k1")),
                    make_cmd(2, Some("k2")),
                ],
                None,
            )
            .await
            .unwrap();
            assert!(out.iter().all(Result::is_ok));
            let queries: Vec<String> = log
                .0
                .lock()
                .unwrap()
                .iter()
                .filter(|q| q.contains(&schema))
                .cloned()
                .collect();
            let count = |pred: &dyn Fn(&str) -> bool| queries.iter().filter(|q| pred(q)).count();
            assert_eq!(
                count(&|q| q.starts_with("SELECT ") && q.contains(".idempotency_keys")),
                1,
                "expected 1 bulk idempotency lookup, got {queries:?}"
            );
            assert!(
                queries
                    .iter()
                    .any(|q| q.contains(".idempotency_keys") && q.contains("unnest(")),
                "expected unnest idempotency lookup, got {queries:?}"
            );
            assert_eq!(
                count(&|q| q.contains(".blind_tags")),
                1,
                "expected at most 1 refresh_blind_generations query, got {queries:?}"
            );
            assert_eq!(
                count(&|q| q.starts_with("SELECT ")
                    && q.contains(".blobs")
                    && q.contains("ORDER BY id FOR SHARE")),
                1,
                "expected 1 batched FOR SHARE blob lookup, got {queries:?}"
            );
            assert_eq!(
                count(&|q| q.starts_with("SELECT ")
                    && q.contains(".projections ")
                    && q.contains("ORDER BY name FOR NO KEY UPDATE")),
                1,
                "expected 1 batched projections lock query, got {queries:?}"
            );
            assert_eq!(
                count(&|q| q.contains(".projection_rebuilds")),
                0,
                "compatible projections must skip projection_rebuilds, got {queries:?}"
            );

            // (b) External 1-item batch (OP-1): no bulk ANY($2) pre-fetch, no SAVEPOINT.
            let token = crate::access_control::create_external_event_token(
                &mapping,
                &et,
                crate::shared::generate_token_id(),
                crate::shared::generate_token_secret(),
                None,
                now(),
            )
            .unwrap();
            insert_external_event_token(&pool, &token).await.unwrap();
            let broadcaster = crate::event_store::EventBroadcaster::new(64);
            let cache = crate::event_cache::EventCache::new(100);
            let make_ext = |idx: usize, dedupe: Option<ExternalEventBatchDedupe>| {
                ExternalEventBatchItem {
                    payload: serde_json::json!({
                        "email": format!("e{idx}@example.com"),
                        "doc": blobs[idx],
                    })
                    .to_string(),
                    source_content: "kafka".to_string(),
                    source_context: None,
                    correlation_id: None,
                    causation_id: None,
                    dedupe,
                }
            };
            log.reset();
            let one_ext = create_and_insert_external_events(
                &pool,
                &CompatTwoSync,
                &broadcaster,
                &cache,
                &token,
                vec![make_ext(
                    3,
                    Some(ExternalEventBatchDedupe::Watermark {
                        partition_key: "p0".to_string(),
                        sequence: 1,
                    }),
                )],
                None,
                &blind,
                false,
            )
            .await;
            assert!(one_ext[0].is_ok());
            let ext1_queries: Vec<String> = log.0.lock().unwrap().clone();
            assert!(
                !ext1_queries
                    .iter()
                    .any(|q| q.contains("external_message_cursors") && q.contains("ANY(")),
                "OP-1: 1-item external batch must skip bulk cursor pre-fetch, got {ext1_queries:?}"
            );
            assert!(
                !ext1_queries.iter().any(|q| q.contains("SAVEPOINT")),
                "OP-1: 1-item external batch must avoid savepoint overhead, got {ext1_queries:?}"
            );

            // (c) External 2-item batch (PLAN-1): 1 bulk cursor pre-fetch, 1 bulk key
            // pre-fetch, 1 bulk FOR SHARE blob lookup, 1 sequence bump, 1 unnest insert,
            // 1 projections lock query.
            log.reset();
            let two_ext = create_and_insert_external_events(
                &pool,
                &CompatTwoSync,
                &broadcaster,
                &cache,
                &token,
                vec![
                    make_ext(
                        4,
                        Some(ExternalEventBatchDedupe::Watermark {
                            partition_key: "p0".to_string(),
                            sequence: 2,
                        }),
                    ),
                    make_ext(5, Some(ExternalEventBatchDedupe::Key("ek-5".to_string()))),
                ],
                None,
                &blind,
                false,
            )
            .await;
            assert!(two_ext.iter().all(Result::is_ok));
            let ext2_queries: Vec<String> = log
                .0
                .lock()
                .unwrap()
                .iter()
                .filter(|q| q.contains(&schema))
                .cloned()
                .collect();
            let c2 = |pred: &dyn Fn(&str) -> bool| ext2_queries.iter().filter(|q| pred(q)).count();
            assert_eq!(
                c2(&|q| q.starts_with("SELECT ") && q.contains(".external_message_cursors")),
                1,
                "got {ext2_queries:?}"
            );
            assert_eq!(
                c2(&|q| q.starts_with("SELECT ") && q.contains(".external_message_keys")),
                1,
                "got {ext2_queries:?}"
            );
            assert_eq!(
                c2(&|q| q.starts_with("SELECT ")
                    && q.contains(".blobs")
                    && q.contains("ORDER BY id FOR SHARE")),
                1,
                "got {ext2_queries:?}"
            );
            assert_eq!(
                c2(&|q| q.contains(".sequence SET next_value = next_value + 2")),
                1,
                "got {ext2_queries:?}"
            );
            assert_eq!(
                c2(&|q| q.contains("INSERT INTO") && q.contains(".events ") && q.contains("unnest(")),
                1,
                "got {ext2_queries:?}"
            );
            assert_eq!(
                c2(&|q| q.starts_with("SELECT ")
                    && q.contains(".projections ")
                    && q.contains("ORDER BY name FOR NO KEY UPDATE")),
                1,
                "got {ext2_queries:?}"
            );

            // (d) 1-command batch with 1 idempotency key and 1 sync projection reuses single-row SQL.
            let bc1 = BoundedContext {
                name: format!("onecmd_{}", crate::shared::generate_token_id()),
                status: BoundedContextStatus::Active,
                created_at: now(),
                created_by: ContextCreator::SystemCreator,
                template: None,
            };
            insert_bounded_context(&pool, &bc1).await.unwrap();
            let schema1 = schema_ident(&bc1.name);
            let mut et1 = et.clone();
            et1.bounded_context = bc1.clone();
            et1.tag_mappings.clear();
            et1.blob_fields.clear();
            upsert_event_type(&pool, &et1).await.unwrap();
            let mut ct1 = ct.clone();
            ct1.bounded_context = bc1.clone();
            ct1.tag_mappings.clear();
            ct1.blob_fields.clear();
            upsert_command_type(&pool, &ct1).await.unwrap();
            upsert_projection(
                &pool,
                &Projection {
                    bounded_context: bc1.clone(),
                    name: "Alpha".to_string(),
                    schema: "{}".to_string(),
                    schema_version: 1,
                    consumed_event_types: vec![et1.clone()],
                    sync: true,
                    caught_up_to: None,
                    owner_tag_key: None,
                    requires_capability: None,
                },
            )
            .await
            .unwrap();
            let mut one_item = batched(&ct1, 1, Some("single-k"));
            one_item.event_types_by_name.insert("OrderShipped".to_string(), et1);
            let leader1 = begin_command_batch_leader_tx(&pool, &bc1.name, None)
                .await
                .unwrap();
            log.reset();
            let out1 = commit_command_batch(leader1, &NoRedispatch, &CompatTwoSync, None, vec![one_item], None)
                .await
                .unwrap();
            assert!(out1[0].is_ok());
            let q1: Vec<String> = log
                .0
                .lock()
                .unwrap()
                .iter()
                .filter(|q| q.contains(&schema1))
                .cloned()
                .collect();
            assert!(
                !q1.iter().any(|q| q.starts_with("SELECT ") && q.contains(".idempotency_keys") && q.contains("unnest(")),
                "OP-1: 1 key should reuse single-row lookup_idempotency_key, got {q1:?}"
            );
            assert!(
                !q1.iter().any(|q| q.starts_with("SELECT ") && q.contains(".projections ") && q.contains("ANY(")),
                "OP-1: 1 sync projection should reuse single-row lock_projection_and_check_paused, got {q1:?}"
            );
            assert!(!q1.iter().any(|q| q.contains(".blobs")));
            pool.close().await;
        });
    });
}

#[test]
fn write_command_batch_as_set_fallback_reuses_intact_batch_inputs() {
    use crate::encryption::{InMemoryKeyProvider, KeyService};
    use crate::shared::SensitiveField;

    struct FallbackDispatcher {
        key_service: KeyService,
    }
    impl CommandDispatcher for FallbackDispatcher {
        fn key_service(&self) -> Option<&KeyService> {
            Some(&self.key_service)
        }
        fn dispatch(
            &self,
            _: &str,
            _: &str,
            payload: &str,
            matching_events: &[Event],
        ) -> Option<crate::error::Result<CommandDecision>> {
            if !matching_events.is_empty() {
                return Some(Ok(CommandDecision::Rejected {
                    reason: "conflict".to_string(),
                    kind: "conflict".to_string(),
                }));
            }
            let v: serde_json::Value = serde_json::from_str(payload).unwrap();
            Some(Ok(CommandDecision::Accepted {
                events: vec![EventSpec {
                    event_type: "OrderShipped".to_string(),
                    payload: v,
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

    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    rt.block_on(async {
        let Some(pool) = pool().await else {
            eprintln!("skipping: no test database");
            return;
        };
        let bc = BoundedContext {
            name: format!("fb_{}", crate::shared::generate_token_id()),
            status: BoundedContextStatus::Active,
            created_at: now(),
            created_by: ContextCreator::SystemCreator,
            template: None,
        };
        insert_bounded_context(&pool, &bc).await.unwrap();
        let schema = schema_ident(&bc.name);
        let et = EventType {
            bounded_context: bc.clone(),
            name: "OrderShipped".to_string(),
            schema: r#"{"properties":{"order_id":{"type":"string"},"cust":{"type":"string"},"note":{"type":"string"}}}"#.to_string(),
            schema_version: 1,
            tag_mappings: vec![TagMapping {
                key: "order".to_string(),
                field: "order_id".to_string(),
                blind: false,
            }],
            owner_tag_key: None,
            sensitive_fields: vec![SensitiveField::new("note", "cust", "cust")],
            private_fields: Vec::new(),
            blob_fields: Vec::new(),
            external_creation_allowed: false,
            direct_creation_allowed: true,
            system_triggered_allowed: false,
            system_triggered_schedule: None,
            missed_occurrence_policy: None,
            schedule_position: None,
            last_fired_at: None,
            event_read_allowed: true,
        };
        upsert_event_type(&pool, &et).await.unwrap();
        let ct = CommandType {
            bounded_context: bc.clone(),
            name: "ShipOrder".to_string(),
            schema: et.schema.clone(),
            schema_version: 1,
            tag_mappings: et.tag_mappings.clone(),
            owner_tag_key: None,
            sensitive_fields: Vec::new(),
            private_fields: Vec::new(),
            blob_fields: Vec::new(),
            rest_trigger_allowed: true,
        };
        upsert_command_type(&pool, &ct).await.unwrap();

        sqlx::raw_sql(sqlx::AssertSqlSafe(format!(
            "CREATE FUNCTION {schema}.fail_cmd_ev() RETURNS trigger AS $$ \
             BEGIN \
                 IF NEW.payload LIKE '%\"o2\"%' THEN \
                     RAISE EXCEPTION 'simulated set-write error'; \
                 END IF; \
                 RETURN NEW; \
             END; $$ LANGUAGE plpgsql; \
             CREATE TRIGGER fail_cmd_ev BEFORE INSERT ON {schema}.events \
             FOR EACH ROW EXECUTE FUNCTION {schema}.fail_cmd_ev();"
        )))
        .execute(&pool)
        .await
        .unwrap();

        let key_service = KeyService::new(InMemoryKeyProvider::from_bytes([8; 32]));
        let make = |order: &str, cust: &str, note: &str, key: Option<&str>, rej: bool| {
            let payload = serde_json::json!({
                "order_id": order,
                "cust": cust,
                "note": note,
            })
            .to_string();
            let mut item = batched(&ct, 0, key);
            item.payload = payload.clone();
            item.consistency_tags = vec![Tag {
                key: "order".to_string(),
                value: Some(order.to_string()),
            }];
            item.initial_decision = if rej {
                CommandDecision::Rejected {
                    reason: "nope".to_string(),
                    kind: "nope".to_string(),
                }
            } else {
                CommandDecision::Accepted {
                    events: vec![EventSpec {
                        event_type: "OrderShipped".to_string(),
                        payload: serde_json::from_str(&payload).unwrap(),
                    }],
                }
            };
            item
        };
        let mut batch = vec![
            make("o1", "alice", "secret-note-1", Some("k1"), false),
            make("o2", "bob", "boom", None, false),
            make("o3", "carol", "secret-note-3", None, true),
            make("o1", "alice", "secret-note-1", Some("k1"), false), // intra-batch dedup
            make("o1", "alice", "secret-note-1", None, false),       // redispatched conflict
        ];
        for item in &mut batch {
            let (ets, res, gen) = warm_up_event_types_and_encryption_keys(
                &pool,
                &bc.name,
                &item.command_type,
                &item.payload,
                &item.initial_decision,
                Some(&key_service),
            )
            .await
            .unwrap();
            item.event_types_by_name = ets;
            item.resolved = res;
            item.generation = gen;
        }
        let leader = begin_command_batch_leader_tx(&pool, &bc.name, None)
            .await
            .unwrap();
        let dispatcher = FallbackDispatcher {
            key_service: key_service.clone(),
        };
        let results = commit_command_batch(
            leader,
            &dispatcher,
            &NoProjections,
            dispatcher.key_service(),
            batch,
            None,
        )
        .await
        .unwrap();
        let seq0 = match &results[0] {
            Ok(SubmitCommandOutcome::Accepted { events, .. }) => events[0].sequence,
            other => panic!("cmd 0 must accept, got {other:?}"),
        };
        assert!(results[1].is_err(), "cmd 1 must fail alone: {:?}", results[1]);
        assert!(matches!(
            &results[2],
            Ok(SubmitCommandOutcome::Rejected { kind, .. }) if kind == "nope"
        ));
        assert!(matches!(
            &results[3],
            Ok(SubmitCommandOutcome::Deduplicated { triggered_event_sequences })
                if triggered_event_sequences == &vec![seq0]
        ));
        assert!(matches!(
            &results[4],
            Ok(SubmitCommandOutcome::Rejected { kind, .. }) if kind == "conflict"
        ));
        let stored = list_events_for_bounded_context(&pool, &bc.name).await.unwrap();
        assert_eq!(stored.len(), 1);
        assert!(!stored[0].payload.contains("secret-note-1"));
        pool.close().await;
    });
}

#[test]
fn external_batch_prefetch_abort_fails_whole_batch() {
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    rt.block_on(async {
        let Some(pool) = pool().await else {
            eprintln!("skipping: no test database");
            return;
        };
        let bc = BoundedContext {
            name: format!("extab_{}", crate::shared::generate_token_id()),
            status: BoundedContextStatus::Active,
            created_at: now(),
            created_by: ContextCreator::SystemCreator,
            template: None,
        };
        insert_bounded_context(&pool, &bc).await.unwrap();
        let role = Role {
            identity_subject_key: None,
            id: crate::shared::generate_token_id(),
            external_subject: format!("ea_{}", crate::shared::generate_token_id()),
            name: "Role".to_string(),
            superadmin: false,
            status: RoleStatus::Active,
            created_at: now(),
            revoked_at: None,
        };
        insert_role(&pool, &role).await.unwrap();
        let mapping = RoleAccessMapping {
            role,
            bounded_context: bc.clone(),
            level: AccessLevel::Admin,
            can_read_sensitive: false,
            scope: None,
            capabilities: Default::default(),
            delegable: Default::default(),
            status: RoleStatus::Active,
            created_at: now(),
            revoked_at: None,
        };
        insert_role_access_mapping(&pool, &mapping).await.unwrap();
        let et = EventType {
            bounded_context: bc.clone(),
            name: "OrderPlaced".to_string(),
            schema: "{}".to_string(),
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
        upsert_event_type(&pool, &et).await.unwrap();
        let token = crate::access_control::create_external_event_token(
            &mapping,
            &et,
            crate::shared::generate_token_id(),
            crate::shared::generate_token_secret(),
            None,
            now(),
        )
        .unwrap();
        insert_external_event_token(&pool, &token).await.unwrap();

        let schema = schema_ident(&bc.name);
        sqlx::raw_sql(sqlx::AssertSqlSafe(format!(
            "ALTER TABLE {schema}.external_message_cursors RENAME TO external_message_cursors_gone"
        )))
        .execute(&pool)
        .await
        .unwrap();

        let outcomes = create_and_insert_external_events(
            &pool,
            &NoProjections,
            &crate::event_store::EventBroadcaster::new(8),
            &crate::event_cache::EventCache::new(16),
            &token,
            vec![
                ExternalEventBatchItem {
                    payload: "{}".to_string(),
                    source_content: "kafka".to_string(),
                    source_context: None,
                    correlation_id: None,
                    causation_id: None,
                    dedupe: Some(ExternalEventBatchDedupe::Watermark {
                        partition_key: "p0".to_string(),
                        sequence: 1,
                    }),
                },
                ExternalEventBatchItem {
                    payload: "{}".to_string(),
                    source_content: "kafka".to_string(),
                    source_context: None,
                    correlation_id: None,
                    causation_id: None,
                    dedupe: None,
                },
            ],
            None,
            &crate::blind::BlindIndex::default(),
            false,
        )
        .await;
        assert_eq!(outcomes.len(), 2);
        assert!(outcomes.iter().all(Result::is_err), "got {outcomes:?}");
        assert!(list_events_for_bounded_context(&pool, &bc.name)
            .await
            .unwrap()
            .is_empty());
        pool.close().await;
    });
}

#[test]
fn fold_events_into_sync_projections_missing_row_and_lock_order() {
    let (rt, log, dispatch) = captured_runtime();
    tracing::dispatcher::with_default(&dispatch, || {
        rt.block_on(async {
            let Some(pool) = pool().await else {
                eprintln!("skipping: no test database");
                return;
            };
            let bc = BoundedContext {
                name: format!("foldmiss_{}", crate::shared::generate_token_id()),
                status: BoundedContextStatus::Active,
                created_at: now(),
                created_by: ContextCreator::SystemCreator,
                template: None,
            };
            insert_bounded_context(&pool, &bc).await.unwrap();
            let et = EventType {
                bounded_context: bc.clone(),
                name: "E".to_string(),
                schema: "{}".to_string(),
                schema_version: 1,
                tag_mappings: Vec::new(),
                owner_tag_key: None,
                sensitive_fields: Vec::new(),
                private_fields: Vec::new(),
                blob_fields: Vec::new(),
                external_creation_allowed: false,
                direct_creation_allowed: true,
                system_triggered_allowed: false,
                system_triggered_schedule: None,
                missed_occurrence_policy: None,
                schedule_position: None,
                last_fired_at: None,
                event_read_allowed: true,
            };
            let ev = Event {
                bounded_context: bc.clone(),
                event_type: et,
                payload: "{}".to_string(),
                metadata: crate::shared::Metadata {
                    r#type: "E".to_string(),
                    version: 1,
                    client_id: "c".to_string(),
                    created_at: now(),
                    correlation_id: None,
                    causation_id: None,
                },
                sequence: 0,
                tags: Vec::new(),
                encryption_keys: Vec::new(),
                origin: EventOrigin::DirectlyCreated,
            };
            let mut tx = pool.begin().await.unwrap();
            log.reset();
            let err = fold_events_into_sync_projections_in_tx(
                &mut tx,
                &bc.name,
                &[&ev],
                &NoProjections,
                &["Zeta".to_string(), "Alpha".to_string()],
            )
            .await
            .unwrap_err();
            assert!(
                matches!(err, crate::error::Error::Database(sqlx::Error::RowNotFound)),
                "expected RowNotFound, got {err:?}"
            );
            let queries = log.0.lock().unwrap().clone();
            assert!(
                queries
                    .iter()
                    .any(|q| q.contains("ORDER BY name FOR NO KEY UPDATE")),
                "expected deterministic ORDER BY name FOR NO KEY UPDATE, got {queries:?}"
            );
            drop(tx);
            pool.close().await;
        });
    });
}

#[tokio::test]
async fn notify_guard_skips_pressure_oversized_rejects_aborted_tx_and_keeps_order() {
    let Some(url) = skilj_test_support::database_url("skilj_notify_guard_test").await else {
        eprintln!("skipping: no test database");
        return;
    };
    let pool = match connect_with(&url, PgPoolOptions::new().max_connections(3)).await {
        Ok(pool) => pool,
        Err(e) => {
            eprintln!("skipping: connecting to the test database failed: {e}");
            return;
        }
    };
    migrate(&pool)
        .await
        .expect("a migration failing is the code under test failing, never a skip");

    let mut listener = sqlx::postgres::PgListener::connect(&url).await.unwrap();
    listener.listen("skilj_events").await.unwrap();

    let make_event = |bc_name: String, seq: i64| {
        let bc = BoundedContext {
            name: bc_name,
            status: BoundedContextStatus::Active,
            created_at: Timestamp::UNIX_EPOCH,
            created_by: crate::bootstrap::ContextCreator::SystemCreator,
            template: None,
        };
        Event {
            bounded_context: bc.clone(),
            event_type: EventType {
                bounded_context: bc,
                name: "Ev".to_string(),
                schema: "{}".to_string(),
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
            },
            payload: "{}".to_string(),
            metadata: Metadata {
                r#type: "Ev".to_string(),
                version: 1,
                client_id: "c".to_string(),
                created_at: Timestamp::UNIX_EPOCH,
                correlation_id: None,
                causation_id: None,
            },
            sequence: seq,
            tags: Vec::new(),
            encryption_keys: Vec::new(),
            origin: EventOrigin::DirectlyCreated,
        }
    };

    // 1. Threshold 0.0 skips pg_notify and commits durably with zero notifications.
    let ev_normal = make_event(format!("ntf0_{}", crate::shared::generate_token_id()), 1);
    let mut tx = pool.begin().await.unwrap();
    let sent = notify_payloads_on(&mut *tx, &notify_payloads(&[&ev_normal], "inst-a"), 0.0)
        .await
        .unwrap();
    assert!(!sent, "threshold=0.0 must skip pg_notify");
    crate::db::commit(tx).await.unwrap();
    assert!(
        tokio::time::timeout(std::time::Duration::from_millis(120), listener.recv())
            .await
            .is_err(),
        "skipped notification must not reach listener"
    );

    // 2. Oversized (>= 8000 byte) payload skips pg_notify without 22023 and commits durably.
    let ev_big = make_event("x".repeat(8100), 2);
    let mut tx = pool.begin().await.unwrap();
    let sent = notify_payloads_on(&mut *tx, &notify_payloads(&[&ev_big], "inst-a"), 0.80)
        .await
        .unwrap();
    assert!(sent, "oversized payload is skipped cleanly in Rust");
    crate::db::commit(tx).await.unwrap();
    assert!(
        tokio::time::timeout(std::time::Duration::from_millis(120), listener.recv())
            .await
            .is_err(),
        "oversized payload must not emit pg_notify"
    );

    // 3. Pre-aborted tx (25P02) fails commit_and_notify instead of silently
    // rolling back, and queues no notification.
    let broadcaster = crate::event_store::EventBroadcaster::new(8);
    let mut tx = pool.begin().await.unwrap();
    let _ = sqlx::query("SELECT 1 / 0").execute(&mut *tx).await;
    let err = commit_and_notify(tx, &pool, &broadcaster, &[&ev_normal])
        .await
        .unwrap_err();
    let msg = err.to_string();
    assert!(
        msg.contains("25P02") || msg.to_ascii_lowercase().contains("aborted"),
        "expected 25P02 aborted transaction error, got {msg}"
    );
    assert!(
        tokio::time::timeout(std::time::Duration::from_millis(120), listener.recv())
            .await
            .is_err(),
        "a failed commit must not notify"
    );

    // 4. Committed writes notify after commit, in commit order
    // (docs/architecture.md §278).
    let bc_name = format!("ntf_order_{}", crate::shared::generate_token_id());
    let ordered: Vec<Event> = (1..=20)
        .map(|seq| make_event(bc_name.clone(), seq))
        .collect();
    for event in &ordered {
        let tx = pool.begin().await.unwrap();
        commit_and_notify(tx, &pool, &broadcaster, &[event])
            .await
            .unwrap();
    }
    let mut received = Vec::new();
    while received.len() < ordered.len() {
        let notification = tokio::time::timeout(std::time::Duration::from_secs(5), listener.recv())
            .await
            .expect("timed out waiting for a post-commit notification")
            .unwrap();
        let payload: serde_json::Value = serde_json::from_str(notification.payload()).unwrap();
        assert_eq!(payload["origin_instance_id"], broadcaster.instance_id());
        received.push(payload["sequence"].as_i64().unwrap());
    }
    assert_eq!(received, (1..=20).collect::<Vec<i64>>());

    pool.close().await;
}

#[tokio::test]
async fn command_pipeline_reuses_parsed_payload_and_pre_derived_query() {
    let Some(url) = skilj_test_support::database_url("skilj_cmd_reuse_test").await else {
        eprintln!("skipping: no test database");
        return;
    };
    let pool = match connect_with(&url, PgPoolOptions::new().max_connections(2)).await {
        Ok(pool) => pool,
        Err(e) => {
            eprintln!("skipping: connecting to the test database failed: {e}");
            return;
        }
    };
    migrate(&pool)
        .await
        .expect("a migration failing is the code under test failing, never a skip");

    let bc_name = format!("reuse_{}", crate::shared::generate_token_id());
    let bc = BoundedContext {
        name: bc_name.clone(),
        status: BoundedContextStatus::Active,
        created_at: Timestamp::UNIX_EPOCH,
        created_by: crate::bootstrap::ContextCreator::SystemCreator,
        template: None,
    };
    insert_bounded_context(&pool, &bc).await.unwrap();
    let et = EventType {
        bounded_context: bc.clone(),
        name: "Ev".to_string(),
        schema: r#"{"type":"object"}"#.to_string(),
        schema_version: 1,
        tag_mappings: vec![TagMapping {
            key: "acct".to_string(),
            field: "account".to_string(),
            blind: false,
        }],
        owner_tag_key: None,
        sensitive_fields: vec![SensitiveField {
            field: "secret".to_string(),
            subject_key: "user".to_string(),
            subject_field: "user_id".to_string(),
        }],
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
    let ct = CommandType {
        bounded_context: bc.clone(),
        name: "Cmd".to_string(),
        schema: r#"{"type":"object"}"#.to_string(),
        schema_version: 1,
        tag_mappings: vec![TagMapping {
            key: "acct".to_string(),
            field: "account".to_string(),
            blind: false,
        }],
        owner_tag_key: None,
        sensitive_fields: vec![SensitiveField {
            field: "secret".to_string(),
            subject_key: "user".to_string(),
            subject_field: "user_id".to_string(),
        }],
        private_fields: Vec::new(),
        blob_fields: Vec::new(),
        rest_trigger_allowed: true,
    };
    upsert_event_type(&pool, &et).await.unwrap();
    upsert_command_type(&pool, &ct).await.unwrap();

    let payload = r#"{"account":"a1","user_id":"u1","secret":"s1"}"#;
    let parsed: serde_json::Value = serde_json::from_str(payload).unwrap();
    let specs = vec![crate::shared::EventSpec {
        event_type: "Ev".to_string(),
        payload: serde_json::json!({"account":"a1","user_id":"u2","secret":"s2"}),
    }];
    let mut et_map = std::collections::HashMap::new();
    et_map.insert("Ev".to_string(), et.clone());
    let needed = missing_encryption_subjects(
        &ct,
        payload,
        Some(&parsed),
        &specs,
        &et_map,
        &std::collections::HashMap::new(),
    )
    .unwrap();
    assert_eq!(
        needed,
        vec![
            ("user".to_string(), "u1".to_string()),
            ("user".to_string(), "u2".to_string()),
        ]
    );

    // Pre-derived empty-matching query skips batch_recheck_delta DB scan completely.
    let mut bc_cmd = batched(&ct, 1, None);
    bc_cmd.payload = payload.to_string();
    bc_cmd.consistency_tags = vec![Tag {
        key: "acct".to_string(),
        value: Some("a1".to_string()),
    }];
    bc_cmd.event_types_by_name = et_map;
    let prepared = PreparedBatchCommand {
        command: bc_cmd,
        consistency_query: Some(vec![QueryItem {
            event_types: Vec::new(),
            tags: Vec::new(),
            latest: None,
            snapshot: None,
        }]),
    };
    let mut conn = pool.acquire().await.unwrap();
    let delta = batch_recheck_delta(&mut conn, &NoRedispatch, &[prepared], 10)
        .await
        .unwrap();
    assert!(
        delta.is_none(),
        "query_reads_nothing pre-derived query must skip delta"
    );

    // Blind rotation still returns Rotated even when a pre-derived query is supplied.
    struct BlindDispatcher(crate::blind::BlindIndex);
    impl crate::plugin::CommandDispatcher for BlindDispatcher {
        fn dispatch(
            &self,
            _: &str,
            _: &str,
            _: &str,
            _: &[Event],
        ) -> Option<crate::error::Result<crate::shared::CommandDecision>> {
            None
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
        ) -> Option<crate::error::Result<crate::shared::CommandDecision>> {
            None
        }
        fn blind_index(&self) -> crate::blind::BlindIndex {
            self.0.clone()
        }
    }
    let root0 = crate::blind::BlindIndexKey::from_bytes([1u8; 32]);
    let root1 = crate::blind::BlindIndexKey::from_bytes([2u8; 32]);
    let blind = crate::blind::BlindIndex::new(
        root1,
        [(
            bc_name.clone(),
            "acct".to_string(),
            crate::blind::normalize::email as crate::blind::Normalizer,
        )],
    )
    .with_previous_keys([root0]);
    blind.observe_generation(&bc_name, "acct", 1);
    let mut blind_ct = ct.clone();
    blind_ct.tag_mappings[0].blind = true;
    let stale_tag = Tag {
        key: "acct".to_string(),
        value: Some("stale-old-gen".to_string()),
    };
    let err = decide_command_in_tx(
        &mut conn,
        &BlindDispatcher(blind),
        &blind_ct,
        payload,
        Some(&parsed),
        Some(&[]),
        "c",
        &[],
        &[stale_tag],
        &[],
        crate::shared::CommandDecision::Accepted { events: Vec::new() },
        None,
        &[],
        None,
        0,
        ExtraCommittedEvents::Empty,
        std::collections::HashMap::new(),
        None,
        None,
        None,
        None,
        &crate::plugin::DecisionContext::at(Timestamp::UNIX_EPOCH),
        false,
    )
    .await;
    assert!(
        matches!(
            err,
            Err(crate::error::Error::Blind(
                crate::blind::Error::Rotated { .. }
            ))
        ),
        "expected blind::Error::Rotated even with pre-derived query"
    );

    drop(conn);
    pool.close().await;
}
