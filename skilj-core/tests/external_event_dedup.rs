//! Tests for `db::create_and_insert_external_event`'s own `dedupe`
//! parameter ([docs/architecture.md §39](../../docs/architecture.md#external-message-dedup-create-external-event), specs/skilj.allium's own `rule
//! CreateExternalEvent` - the `dedupe_partition_key?`/`dedupe_sequence?`
//! pair on `SubmitExternalEvent`). `event_creation_surfaces.rs` already
//! covers the pure `event_store::create_external_event` function (which
//! this dedup mechanism never touches - it lives entirely in the `db`
//! layer, exactly like `submit_command`'s own idempotency-key check);
//! this file is the real-Postgres counterpart, the same
//! `DATABASE_URL`-then-embedded-Postgres-then-skip harness as
//! `skilj-core/tests/submit_command.rs` - see its own doc comment for
//! the details, not repeated a third time here.
#![expect(
    clippy::unwrap_used,
    reason = "integration test helpers; allow-unwrap-in-tests skips only #[test] fns and #[cfg(test)] modules"
)]

use jiff::Timestamp;
use skilj_core::access_control::{self, DirectCreationToken, ExternalEventToken, TokenStatus};
use skilj_core::bootstrap::ContextCreator;
use skilj_core::db::{self, CreateExternalEventOutcome, DedupeCursor, ExternalEventDedupe, Pool};
use skilj_core::encryption::{InMemoryKeyProvider, KeyService};
use skilj_core::error::SkiljRejection;
use skilj_core::event_cache::EventCache;
use skilj_core::event_store::{
    BoundedContext, BoundedContextStatus, Event, EventBroadcaster, EventType,
};
use skilj_core::plugin::ProjectionDispatcher;
use skilj_core::shared::{generate_token_id, SensitiveField, TagMapping};

/// Nothing in this file registers a projection - every method reports
/// "pair isn't registered at all", the same convention every other
/// `None` return in this trait already uses.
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

// --- provisioning: DATABASE_URL, else embedded Postgres, else skip ---

struct TestDb {
    pool: Pool,
}

static TEST_DB: tokio::sync::OnceCell<Option<TestDb>> = tokio::sync::OnceCell::const_new();

fn runtime() -> &'static tokio::runtime::Runtime {
    static RUNTIME: std::sync::OnceLock<tokio::runtime::Runtime> = std::sync::OnceLock::new();
    RUNTIME.get_or_init(|| {
        tokio::runtime::Runtime::new()
            .expect("failed to build a tokio runtime for external_event_dedup tests")
    })
}

async fn test_pool() -> Option<Pool> {
    TEST_DB
        .get_or_init(provision)
        .await
        .as_ref()
        .map(|db| db.pool.clone())
}

async fn connect_and_migrate(database_url: &str, label: &str) -> Option<Pool> {
    let pool = match db::connect(database_url).await {
        Ok(pool) => pool,
        Err(e) => {
            eprintln!("skipping: connecting to {label} failed: {e}");
            return None;
        }
    };
    if let Err(e) = db::migrate(&pool).await {
        eprintln!("skipping: {label} migration failed: {e}");
        return None;
    }
    Some(pool)
}

async fn provision() -> Option<TestDb> {
    let database_url = skilj_test_support::database_url("skilj_external_event_dedup_test").await?;

    let pool = connect_and_migrate(&database_url, "the test database").await?;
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

async fn seed_order_placed_event_type(pool: &Pool, bc: &BoundedContext) -> EventType {
    let et = EventType {
        bounded_context: bc.clone(),
        name: "OrderPlaced".to_string(),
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

fn adapter(event_type: EventType, id: &str) -> ExternalEventToken {
    ExternalEventToken {
        id: id.to_string(),
        secret: "s3cr3t".to_string(),
        status: TokenStatus::Active,
        created_at: test_now(),
        revoked_at: None,
        event_type,
        scope: None,
    }
}

async fn create(
    pool: &Pool,
    broadcaster: &EventBroadcaster,
    event_cache: &EventCache,
    token: &ExternalEventToken,
    order_id: &str,
    dedupe: Option<DedupeCursor<'_>>,
) -> CreateExternalEventOutcome {
    create_with(
        pool,
        broadcaster,
        event_cache,
        token,
        order_id,
        dedupe.map(ExternalEventDedupe::Watermark),
    )
    .await
}

async fn create_with(
    pool: &Pool,
    broadcaster: &EventBroadcaster,
    event_cache: &EventCache,
    token: &ExternalEventToken,
    order_id: &str,
    dedupe: Option<ExternalEventDedupe<'_>>,
) -> CreateExternalEventOutcome {
    db::create_and_insert_external_event(
        pool,
        &NoopProjectionDispatcher,
        broadcaster,
        event_cache,
        token,
        format!(r#"{{"order_id":"{order_id}"}}"#),
        "kafka".to_string(),
        None,
        None,
        None,
        dedupe,
        test_now(),
        None,
        &skilj_core::blind::BlindIndex::default(),
    )
    .await
    .unwrap()
}

/// [docs/architecture.md §39](../../docs/architecture.md#external-message-dedup-create-external-event): a submission carrying neither
/// `dedupe_partition_key` nor `dedupe_sequence` behaves exactly as every
/// submission did before this mechanism existed - no lookup, no write to
/// `external_message_cursors`, an event created every time, even for the
/// exact same payload submitted twice in a row.
/// (`ExternalEventIngestion.OmittingTheDedupePairChangesNothing`.)
#[test]
fn omitting_dedupe_creates_an_event_every_time() {
    runtime().block_on(async {
        let Some(pool) = test_pool().await else {
            return;
        };
        let bc = seed_bounded_context(&pool).await;
        let et = seed_order_placed_event_type(&pool, &bc).await;
        let token = adapter(et, "adapter-1");
        let broadcaster = EventBroadcaster::new(16);
        let event_cache = EventCache::new(1000);

        let first = create(&pool, &broadcaster, &event_cache, &token, "A", None).await;
        let second = create(&pool, &broadcaster, &event_cache, &token, "A", None).await;

        assert!(matches!(first, CreateExternalEventOutcome::Created(_)));
        assert!(matches!(second, CreateExternalEventOutcome::Created(_)));

        let events = db::list_events_for_bounded_context(&pool, &bc.name)
            .await
            .unwrap();
        assert_eq!(
            events.len(),
            2,
            "no dedupe means no dedupe, even for an identical payload"
        );
    });
}

/// [docs/architecture.md §39](../../docs/architecture.md#external-message-dedup-create-external-event): a genuinely new, higher `dedupe_sequence`
/// for a `(adapter, partition_key)` pair is created exactly as it always
/// was, and becomes the new watermark.
#[test]
fn a_new_higher_sequence_is_created_and_advances_the_watermark() {
    runtime().block_on(async {
        let Some(pool) = test_pool().await else {
            return;
        };
        let bc = seed_bounded_context(&pool).await;
        let et = seed_order_placed_event_type(&pool, &bc).await;
        let token = adapter(et, "adapter-1");
        let broadcaster = EventBroadcaster::new(16);
        let event_cache = EventCache::new(1000);

        let first = create(
            &pool,
            &broadcaster,
            &event_cache,
            &token,
            "A",
            Some(DedupeCursor {
                partition_key: "orders-topic:0",
                sequence: 10,
            }),
        )
        .await;
        let second = create(
            &pool,
            &broadcaster,
            &event_cache,
            &token,
            "B",
            Some(DedupeCursor {
                partition_key: "orders-topic:0",
                sequence: 11,
            }),
        )
        .await;

        assert!(matches!(first, CreateExternalEventOutcome::Created(_)));
        assert!(matches!(second, CreateExternalEventOutcome::Created(_)));
        let events = db::list_events_for_bounded_context(&pool, &bc.name)
            .await
            .unwrap();
        assert_eq!(events.len(), 2);
    });
}

/// The central case: a redelivered message (same or lower
/// `dedupe_sequence` for the same `(adapter, partition_key)`) creates no
/// event at all - `CreateExternalEventOutcome::Redelivered`, nothing
/// written. Proves both "same sequence again" (the exact retry case) and
/// "lower sequence" (an out-of-order-but-already-superseded redelivery)
/// are both recognised. (`ARedeliveryProducesNoEventAndNoOutcome`.)
#[test]
fn a_redelivered_or_stale_sequence_creates_no_event() {
    runtime().block_on(async {
        let Some(pool) = test_pool().await else {
            return;
        };
        let bc = seed_bounded_context(&pool).await;
        let et = seed_order_placed_event_type(&pool, &bc).await;
        let token = adapter(et, "adapter-1");
        let broadcaster = EventBroadcaster::new(16);
        let event_cache = EventCache::new(1000);

        let first = create(
            &pool,
            &broadcaster,
            &event_cache,
            &token,
            "A",
            Some(DedupeCursor {
                partition_key: "orders-topic:0",
                sequence: 10,
            }),
        )
        .await;
        assert!(matches!(first, CreateExternalEventOutcome::Created(_)));

        // Exact redelivery of the same message.
        let redelivered = create(
            &pool,
            &broadcaster,
            &event_cache,
            &token,
            "A",
            Some(DedupeCursor {
                partition_key: "orders-topic:0",
                sequence: 10,
            }),
        )
        .await;
        assert!(matches!(
            redelivered,
            CreateExternalEventOutcome::Redelivered { sequence: None }
        ));

        // A stale replay from further back in the partition.
        let stale = create(
            &pool,
            &broadcaster,
            &event_cache,
            &token,
            "C",
            Some(DedupeCursor {
                partition_key: "orders-topic:0",
                sequence: 3,
            }),
        )
        .await;
        assert!(matches!(
            stale,
            CreateExternalEventOutcome::Redelivered { sequence: None }
        ));

        // Only the one, real, non-redelivered event actually exists.
        let events = db::list_events_for_bounded_context(&pool, &bc.name)
            .await
            .unwrap();
        assert_eq!(
            events.len(),
            1,
            "a redelivery/stale replay must write nothing"
        );
    });
}

/// [docs/architecture.md §39](../../docs/architecture.md#external-message-dedup-create-external-event): scoped to `(adapter, partition_key)` alone,
/// not per event type - two different adapters for the *same* event type
/// independently choosing the identical partition key string never
/// deduplicate each other's messages, exactly the cross-tenant collision
/// class [docs/architecture.md §37](../../docs/architecture.md#idempotency-keys-client-id-scoping) closed for `idempotency_keys`.
#[test]
fn two_different_adapters_sharing_a_partition_key_string_do_not_collide() {
    runtime().block_on(async {
        let Some(pool) = test_pool().await else {
            return;
        };
        let bc = seed_bounded_context(&pool).await;
        let et = seed_order_placed_event_type(&pool, &bc).await;
        let adapter_a = adapter(et.clone(), "adapter-a");
        let adapter_b = adapter(et, "adapter-b");
        let broadcaster = EventBroadcaster::new(16);
        let event_cache = EventCache::new(1000);

        let a = create(
            &pool,
            &broadcaster,
            &event_cache,
            &adapter_a,
            "A",
            Some(DedupeCursor {
                partition_key: "0",
                sequence: 5,
            }),
        )
        .await;
        // Same literal partition_key string, a completely different
        // adapter, a lower sequence than adapter_a's own watermark -
        // must still be created for real, not swallowed as if it were
        // adapter_a's own redelivery.
        let b = create(
            &pool,
            &broadcaster,
            &event_cache,
            &adapter_b,
            "B",
            Some(DedupeCursor {
                partition_key: "0",
                sequence: 1,
            }),
        )
        .await;

        assert!(matches!(a, CreateExternalEventOutcome::Created(_)));
        assert!(
            matches!(b, CreateExternalEventOutcome::Created(_)),
            "adapter_b's own lower sequence must not collide with adapter_a's watermark, \
             got {b:?}"
        );
        let events = db::list_events_for_bounded_context(&pool, &bc.name)
            .await
            .unwrap();
        assert_eq!(events.len(), 2);
    });
}

/// [docs/architecture.md §39](../../docs/architecture.md#external-message-dedup-create-external-event): a different `partition_key` from the *same*
/// adapter has its own, independent watermark - a low sequence on a
/// fresh partition is not mistaken for a stale replay of a different,
/// already-advanced partition.
#[test]
fn different_partitions_from_the_same_adapter_have_independent_watermarks() {
    runtime().block_on(async {
        let Some(pool) = test_pool().await else {
            return;
        };
        let bc = seed_bounded_context(&pool).await;
        let et = seed_order_placed_event_type(&pool, &bc).await;
        let token = adapter(et, "adapter-1");
        let broadcaster = EventBroadcaster::new(16);
        let event_cache = EventCache::new(1000);

        let partition_0 = create(
            &pool,
            &broadcaster,
            &event_cache,
            &token,
            "A",
            Some(DedupeCursor {
                partition_key: "orders-topic:0",
                sequence: 100,
            }),
        )
        .await;
        let partition_1 = create(
            &pool,
            &broadcaster,
            &event_cache,
            &token,
            "B",
            Some(DedupeCursor {
                partition_key: "orders-topic:1",
                sequence: 1,
            }),
        )
        .await;

        assert!(matches!(
            partition_0,
            CreateExternalEventOutcome::Created(_)
        ));
        assert!(
            matches!(partition_1, CreateExternalEventOutcome::Created(_)),
            "partition 1's own low sequence must not be judged against partition 0's \
             watermark, got {partition_1:?}"
        );
    });
}

/// docs/architecture.md §141: every `requires` of `rule
/// CreateExternalEvent` comes before the redelivery case, so a revoked
/// adapter's redelivery is refused, not answered `Redelivered`.
#[test]
fn a_revoked_adapters_redelivery_is_refused_not_recognised() {
    runtime().block_on(async {
        let Some(pool) = test_pool().await else {
            return;
        };
        let bc = seed_bounded_context(&pool).await;
        let et = seed_order_placed_event_type(&pool, &bc).await;
        let mut token = adapter(et, "adapter-1");
        let broadcaster = EventBroadcaster::new(16);
        let event_cache = EventCache::new(1000);
        let dedupe = || DedupeCursor {
            partition_key: "orders-topic:0",
            sequence: 10,
        };
        let first = create(
            &pool,
            &broadcaster,
            &event_cache,
            &token,
            "A",
            Some(dedupe()),
        )
        .await;
        assert!(matches!(first, CreateExternalEventOutcome::Created(_)));

        token.status = TokenStatus::Revoked;
        let err = db::create_and_insert_external_event(
            &pool,
            &NoopProjectionDispatcher,
            &broadcaster,
            &event_cache,
            &token,
            r#"{"order_id":"A"}"#.to_string(),
            "kafka".to_string(),
            None,
            None,
            None,
            Some(ExternalEventDedupe::Watermark(dedupe())),
            test_now(),
            None,
            &skilj_core::blind::BlindIndex::default(),
        )
        .await
        .expect_err("a revoked adapter's submission must be refused");
        assert_eq!(err.code(), access_control::Error::TokenNotActive.code());
    });
}

/// docs/architecture.md §141: a submission its rule refuses provisions no
/// `EncryptionKey` - it used to get-or-create one for every subject its
/// payload named before any `requires` ran, so a revoked token, or any
/// payload failing the schema, could create keys at will. External and
/// direct creation alike.
#[test]
fn a_refused_submission_provisions_no_encryption_key() {
    runtime().block_on(async {
        let Some(pool) = test_pool().await else {
            return;
        };
        let bc = seed_bounded_context(&pool).await;
        let et = EventType {
            name: "CardCharged".to_string(),
            schema: r#"{"properties":{"customer_id":{"type":"string"},"card":{"type":"string"}}}"#
                .to_string(),
            tag_mappings: Vec::new(),
            direct_creation_allowed: true,
            sensitive_fields: vec![SensitiveField {
                field: "card".into(),
                subject_key: "customer".into(),
                subject_field: "customer_id".into(),
            }],
            ..seed_order_placed_event_type(&pool, &bc).await
        };
        db::upsert_event_type(&pool, &et).await.unwrap();
        let master_key = KeyService::new(InMemoryKeyProvider::from_bytes([7u8; 32]));
        let broadcaster = EventBroadcaster::new(16);
        let event_cache = EventCache::new(1000);
        let active = adapter(et, "adapter-1");
        let revoked = ExternalEventToken {
            status: TokenStatus::Revoked,
            ..active.clone()
        };

        let (pool_ref, broadcaster, event_cache, master_key) =
            (&pool, &broadcaster, &event_cache, &master_key);
        let submit = move |token: ExternalEventToken, payload: &'static str| async move {
            db::create_and_insert_external_event(
                pool_ref,
                &NoopProjectionDispatcher,
                broadcaster,
                event_cache,
                &token,
                payload.to_string(),
                "kafka".to_string(),
                None,
                None,
                None,
                None,
                test_now(),
                Some(master_key),
                &skilj_core::blind::BlindIndex::default(),
            )
            .await
        };
        let key_exists = |customer: &'static str| {
            let pool = pool.clone();
            let bc = bc.name.clone();
            async move {
                db::get_active_encryption_key(&pool, &bc, "customer", customer)
                    .await
                    .unwrap()
                    .is_some()
            }
        };

        let err = submit(revoked, r#"{"customer_id":"c1","card":"4111"}"#)
            .await
            .expect_err("a revoked token's submission must be refused");
        assert_eq!(err.code(), access_control::Error::TokenNotActive.code());
        assert!(!key_exists("c1").await, "a revoked token provisioned a key");

        let err = submit(active.clone(), r#"{"customer_id":"c2","card":4111}"#)
            .await
            .expect_err("a payload failing the schema must be refused");
        assert_eq!(
            err.code(),
            skilj_core::event_store::Error::PayloadDoesNotMatchSchema.code()
        );
        assert!(
            !key_exists("c2").await,
            "an invalid payload provisioned a key"
        );

        // `CreateDirectEvent` alike.
        let err = db::create_and_insert_direct_event(
            pool_ref,
            &NoopProjectionDispatcher,
            broadcaster,
            event_cache,
            &DirectCreationToken {
                id: "direct-1".to_string(),
                secret: "s3cr3t".to_string(),
                status: TokenStatus::Revoked,
                created_at: test_now(),
                revoked_at: Some(test_now()),
                event_type: active.event_type.clone(),
                scope: None,
            },
            r#"{"customer_id":"c4","card":"4111"}"#.to_string(),
            None,
            None,
            test_now(),
            Some(master_key),
            &skilj_core::blind::BlindIndex::default(),
        )
        .await
        .expect_err("a revoked direct token's submission must be refused");
        assert_eq!(err.code(), access_control::Error::TokenNotActive.code());
        assert!(
            !key_exists("c4").await,
            "a revoked direct token provisioned a key"
        );

        // The control: an accepted submission does provision one.
        submit(active, r#"{"customer_id":"c3","card":"4111"}"#)
            .await
            .unwrap();
        assert!(key_exists("c3").await);
    });
}

/// docs/architecture.md §175: a key recognises its own message whatever
/// arrived in between - the out-of-order redelivery a watermark drops.
/// A repeated key creates nothing and names the event it already became.
#[test]
fn an_idempotency_key_recognises_its_message_in_any_order() {
    runtime().block_on(async {
        let Some(pool) = test_pool().await else {
            return;
        };
        let bc = seed_bounded_context(&pool).await;
        let et = seed_order_placed_event_type(&pool, &bc).await;
        let token = adapter(et, "adapter-1");
        let broadcaster = EventBroadcaster::new(16);
        let event_cache = EventCache::new(1000);
        let keyed = |key: &'static str| Some(ExternalEventDedupe::Key(key));

        // Stream positions 10 and 9, recorded in that order.
        let ten = create_with(&pool, &broadcaster, &event_cache, &token, "B", keyed("s:10")).await;
        let nine = create_with(&pool, &broadcaster, &event_cache, &token, "A", keyed("s:9")).await;
        let CreateExternalEventOutcome::Created(nine) = nine else {
            panic!("a key not seen before must create its event, whatever came first: {nine:?}");
        };
        assert!(matches!(ten, CreateExternalEventOutcome::Created(_)));

        let again = create_with(&pool, &broadcaster, &event_cache, &token, "A", keyed("s:9")).await;
        assert!(
            matches!(again, CreateExternalEventOutcome::Redelivered { sequence: Some(s) } if s == nine.sequence),
            "a repeated key must create nothing and name its event: {again:?}"
        );

        // Scoped to the adapter, like the watermark.
        let other = adapter(token.event_type.clone(), "adapter-2");
        let elsewhere = create_with(&pool, &broadcaster, &event_cache, &other, "A", keyed("s:9")).await;
        assert!(matches!(elsewhere, CreateExternalEventOutcome::Created(_)));

        let events = db::list_events_for_bounded_context(&pool, &bc.name)
            .await
            .unwrap();
        assert_eq!(events.len(), 3);
    });
}

/// docs/architecture.md §175: message keys expire with command
/// idempotency keys. One gone is unseen, so its message is created anew.
#[test]
fn an_expired_message_key_no_longer_deduplicates() {
    runtime().block_on(async {
        let Some(pool) = test_pool().await else {
            return;
        };
        let bc = seed_bounded_context(&pool).await;
        let et = seed_order_placed_event_type(&pool, &bc).await;
        let token = adapter(et, "adapter-1");
        let broadcaster = EventBroadcaster::new(16);
        let event_cache = EventCache::new(1000);
        let keyed = Some(ExternalEventDedupe::Key("s:1"));

        create_with(&pool, &broadcaster, &event_cache, &token, "A", keyed).await;
        let kept = db::delete_expired_external_message_keys(
            &pool,
            &bc.name,
            test_now() - jiff::SignedDuration::from_secs(1),
            10,
        )
        .await
        .unwrap();
        assert_eq!(kept, 0, "a key recorded after the cutoff must stay");
        let deleted = db::delete_expired_external_message_keys(
            &pool,
            &bc.name,
            test_now() + jiff::SignedDuration::from_secs(1),
            10,
        )
        .await
        .unwrap();
        assert_eq!(deleted, 1);

        let again = create_with(&pool, &broadcaster, &event_cache, &token, "A", keyed).await;
        assert!(matches!(again, CreateExternalEventOutcome::Created(_)));
    });
}
