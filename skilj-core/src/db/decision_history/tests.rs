//! Issue #174: locked validation experiments. No prepared evidence escapes
//! this test module; the production path still authenticates every leaf.
use super::*;
use crate::encryption::provider::BoxFuture;
use crate::encryption::{
    Error as KeyError, InMemoryKeyProvider, KeyProvider, KeyVersions, WrappedDataKey,
};
use crate::error::SkiljRejection;
use crate::plugin::{CommandDispatcher, DecisionContext};
use crate::shared::CommandDecision;
use std::sync::{
    atomic::{AtomicBool, AtomicUsize, Ordering::SeqCst},
    Arc,
};
use std::time::{Duration, Instant};

type TestResult = crate::error::Result<super::super::commands::DecideOutcome>;

struct Provider {
    inner: InMemoryKeyProvider,
    fail: AtomicBool,
    delay: Duration,
    unwraps: AtomicUsize,
}
impl KeyProvider for Provider {
    fn name(&self) -> &str {
        self.inner.name()
    }
    fn wrap<'a>(&'a self, key: &'a [u8; 32]) -> BoxFuture<'a, Result<WrappedDataKey, KeyError>> {
        self.inner.wrap(key)
    }
    fn unwrap<'a>(
        &'a self,
        wrapped: &'a WrappedDataKey,
    ) -> BoxFuture<'a, Result<[u8; 32], KeyError>> {
        Box::pin(async move {
            self.unwraps.fetch_add(1, SeqCst);
            if !self.delay.is_zero() {
                tokio::time::sleep(self.delay).await;
            }
            if self.fail.load(SeqCst) {
                return Err(KeyError::DecryptFailed);
            }
            self.inner.unwrap(wrapped).await
        })
    }
    fn versions(&self) -> BoxFuture<'_, Result<KeyVersions, KeyError>> {
        self.inner.versions()
    }
    fn rotate(&self) -> BoxFuture<'_, Result<u32, KeyError>> {
        self.inner.rotate()
    }
    fn retire_below(&self, version: u32) -> BoxFuture<'_, Result<(), KeyError>> {
        self.inner.retire_below(version)
    }
    fn key(&self, key: &str) -> Result<Arc<dyn KeyProvider>, KeyError> {
        self.inner.key(key)
    }
    fn create(&self) -> BoxFuture<'_, Result<bool, KeyError>> {
        self.inner.create()
    }
    fn delete(&self) -> BoxFuture<'_, Result<(), KeyError>> {
        self.inner.delete()
    }
}

struct Fixture {
    pool: Pool,
    bc: BoundedContext,
    provider: Arc<Provider>,
    service: KeyService,
    events: Vec<Event>,
    calls: AtomicUsize,
}
impl CommandDispatcher for Fixture {
    fn key_service(&self) -> Option<&KeyService> {
        Some(&self.service)
    }
    fn dispatch(
        &self,
        _: &str,
        _: &str,
        _: &str,
        events: &[Event],
    ) -> Option<crate::error::Result<CommandDecision>> {
        self.calls.fetch_add(1, SeqCst);
        for event in events
            .iter()
            .filter(|e| !e.event_type.sensitive_fields.is_empty())
        {
            let payload: serde_json::Value = serde_json::from_str(&event.payload).unwrap();
            assert_eq!(payload["secret"], "plaintext confined to decision");
        }
        Some(Ok(if events.len() > self.events.len() {
            CommandDecision::Rejected {
                reason: "probe".into(),
                kind: "probe".into(),
            }
        } else {
            CommandDecision::Accepted { events: vec![] }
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
        _: &DecisionContext,
    ) -> Option<crate::error::Result<CommandDecision>> {
        unreachable!()
    }
}

async fn db_url() -> Option<String> {
    static URL: tokio::sync::OnceCell<Option<String>> = tokio::sync::OnceCell::const_new();
    URL.get_or_init(|| async {
        let url = skilj_test_support::database_url("skilj_decision_history_test").await?;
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
    static POOL: tokio::sync::OnceCell<Option<Pool>> = tokio::sync::OnceCell::const_new();
    POOL.get_or_init(|| async {
        let url = db_url().await?;
        Some(connect(&url).await.unwrap())
    })
    .await
    .clone()
}

async fn local_pool() -> Option<Pool> {
    let url = db_url().await?;
    Some(
        connect_with(&url, PgPoolOptions::new().max_connections(2))
            .await
            .unwrap(),
    )
}
impl Fixture {
    async fn new(pool: Pool, count: usize, sensitive_every: usize, delay: Duration) -> Self {
        let now = Timestamp::now();
        let bc = BoundedContext {
            name: format!("history_{}", crate::shared::generate_token_id()),
            status: BoundedContextStatus::Active,
            created_at: now,
            created_by: ContextCreator::SystemCreator,
            template: None,
        };
        insert_bounded_context(&pool, &bc).await.unwrap();
        let provider = Arc::new(Provider {
            inner: InMemoryKeyProvider::from_bytes([42; 32]),
            fail: AtomicBool::new(false),
            delay,
            unwraps: AtomicUsize::new(0),
        });
        let service = KeyService::from_arc(provider.clone());
        let (_, _, key) = get_or_create_encryption_key(&pool, &bc.name, "user", "alice", &service)
            .await
            .unwrap();
        let ciphertext = encryption::encrypt_leaf(&key, "plaintext confined to decision");
        let ty = EventType {
            bounded_context: bc.clone(),
            name: "Sensitive".into(),
            schema: "{}".into(),
            schema_version: 1,
            tag_mappings: vec![],
            owner_tag_key: None,
            sensitive_fields: vec![SensitiveField {
                field: "secret".into(),
                subject_key: "user".into(),
                subject_field: "user_id".into(),
            }],
            private_fields: vec![],
            blob_fields: vec![],
            external_creation_allowed: false,
            direct_creation_allowed: true,
            system_triggered_allowed: false,
            system_triggered_schedule: None,
            missed_occurrence_policy: None,
            schedule_position: None,
            last_fired_at: None,
            event_read_allowed: true,
        };
        upsert_event_type(&pool, &ty).await.unwrap();
        let plain = EventType {
            name: "Plain".into(),
            sensitive_fields: vec![],
            ..ty.clone()
        };
        upsert_event_type(&pool, &plain).await.unwrap();
        let events = (0..count).map(|i| Event {
            bounded_context: bc.clone(), event_type: if i % sensitive_every == 0 { ty.clone() } else { plain.clone() },
            payload: serde_json::json!({"user_id":"alice", "secret":ciphertext, "padding":"x".repeat(1024)}).to_string(),
            sequence: i as i64, tags: vec![Tag { key: "user".into(), value: Some("alice".into()) }],
            metadata: Metadata { r#type: "event".into(), version: 1, client_id: "probe".into(), created_at: now, correlation_id: None, causation_id: None },
            encryption_keys: vec![], origin: EventOrigin::DirectlyCreated,
        }).collect();
        Self {
            pool,
            bc,
            provider,
            service,
            events,
            calls: AtomicUsize::new(0),
        }
    }
    async fn prepare(&self) {
        let history =
            decision_history(&mut Db::Pool(&self.pool), &self.events, Some(&self.service))
                .await
                .unwrap();
        let decision = self
            .dispatch(&self.bc.name, "Probe", "{}", &history)
            .unwrap()
            .unwrap();
        assert!(matches!(decision, CommandDecision::Accepted { .. }));
    }
    async fn decide(&self, conn: &mut sqlx::PgConnection, extra: &[Event]) -> TestResult {
        self.decide_at(conn, extra, self.events.len() as i64 - 1, Some(&[]))
            .await
    }
    async fn decide_at(
        &self,
        conn: &mut sqlx::PgConnection,
        extra: &[Event],
        locked_highest: i64,
        batch_delta: Option<&[Event]>,
    ) -> TestResult {
        let ct = CommandType {
            bounded_context: self.bc.clone(),
            name: "Probe".into(),
            schema: "{}".into(),
            schema_version: 1,
            tag_mappings: vec![],
            owner_tag_key: None,
            sensitive_fields: vec![],
            private_fields: vec![],
            blob_fields: vec![],
            rest_trigger_allowed: false,
        };
        super::super::commands::decide_command_in_tx(
            conn,
            self,
            &ct,
            "{}",
            None,
            None,
            "probe",
            &self.events,
            &[Tag {
                key: "user".into(),
                value: Some("alice".into()),
            }],
            &self.events,
            CommandDecision::Accepted { events: vec![] },
            None,
            &[],
            None,
            locked_highest,
            super::super::commands::ExtraCommittedEvents::Slice(extra),
            Default::default(),
            Some(self.events.len() as i64 - 1),
            None,
            batch_delta,
            None,
            &DecisionContext {
                now: Timestamp::now(),
                deadline: None,
            },
            true,
        )
        .await
    }
}

#[test]
fn erasure_after_preparation_refuses_even_with_warm_cached_key() {
    runtime().block_on(async {
        let Some(pool) = pool().await else { return };
        let f = Fixture::new(pool, 2, 2, Duration::ZERO).await;
        f.prepare().await;
        destroy_encryption_key(&f.pool, &f.bc.name, "user", "alice", Timestamp::now())
            .await
            .unwrap();
        let mut tx = f.pool.begin().await.unwrap();
        let error = f.decide(&mut tx, &[]).await.err().unwrap();
        assert_eq!(error.code(), "sensitive_history_unavailable");
        // Even reprovisioning the same subject cannot authenticate the old leaves.
        get_or_create_encryption_key(&f.pool, &f.bc.name, "user", "alice", &f.service)
            .await
            .unwrap();
        let error = f.decide(&mut tx, &[]).await.err().unwrap();
        assert_eq!(error.code(), "sensitive_history_unavailable");
        assert_eq!(f.calls.load(SeqCst), 1);
    });
}

#[test]
fn provider_failure_or_retirement_after_preparation_refuses_cold_unwrap() {
    runtime().block_on(async {
        let Some(pool) = pool().await else { return };
        for retirement in [false, true] {
            let f = Fixture::new(pool.clone(), 1, 1, Duration::ZERO).await;
            f.prepare().await;
            if retirement {
                f.provider.rotate().await.unwrap();
                f.provider.retire_below(2).await.unwrap();
            } else {
                f.provider.fail.store(true, SeqCst);
            }
            // Supported skilj retirement clears the cache; out-of-band provider
            // retirement alone does not promise immediate cache invalidation.
            f.service.clear_cache();
            let mut tx = f.pool.begin().await.unwrap();
            assert!(f.decide(&mut tx, &[]).await.is_err());
            assert_eq!(f.calls.load(SeqCst), 1);
        }
    });
}

#[test]
fn locked_validation_keeps_subject_row_locked_until_transaction_end() {
    runtime().block_on(async {
    let Some(pool) = pool().await else { return };
    let f = Fixture::new(pool, 1, 1, Duration::ZERO).await;
    f.prepare().await;
    let mut tx = f.pool.begin().await.unwrap();
    f.decide(&mut tx, &[]).await.unwrap();
    let mut eraser = f.pool.begin().await.unwrap();
    sqlx::query("SET LOCAL lock_timeout = '100ms'")
        .execute(&mut *eraser)
        .await
        .unwrap();
    let error = destroy_encryption_key_on(
        &mut *eraser,
        &schema_ident(&f.bc.name),
        "user",
        "alice",
        Timestamp::now(),
    )
    .await
    .unwrap_err();
    assert!(
        matches!(error, crate::error::Error::Database(ref e) if e.as_database_error().is_some_and(|e| e.code().as_deref() == Some("55P03")))
    );
    eraser.rollback().await.unwrap();
    crate::db::commit(tx).await.unwrap();
    destroy_encryption_key(&f.pool, &f.bc.name, "user", "alice", Timestamp::now())
        .await
        .unwrap();
    });
}

#[test]
fn concurrent_append_redispatches_plaintext_but_returns_ciphertext_rejection_history() {
    runtime().block_on(async {
        let Some(pool) = pool().await else { return };
        let f = Fixture::new(pool, 1, 1, Duration::ZERO).await;
        f.prepare().await;
        // Same-transaction append is the extra_committed_events path used by batches.
        let mut extra = f.events[0].clone();
        extra.sequence = 1;
        let mut tx = f.pool.begin().await.unwrap();
        let result = f.decide(&mut tx, &[extra]).await.unwrap();
        let super::super::commands::DecideOutcome::Terminal(SubmitCommandOutcome::Rejected {
            matching_events,
            ..
        }) = result
        else {
            panic!("expected rejection")
        };
        assert_eq!(matching_events.len(), 2);
        assert!(matching_events
            .iter()
            .all(|e| !e.payload.contains("plaintext confined")));
        assert_eq!(f.calls.load(SeqCst), 2);
        assert!(!f.events[0].payload.contains("plaintext confined"));
    });
}

#[test]
fn changed_sensitive_registration_and_malformed_ciphertext_are_not_evidence() {
    runtime().block_on(async {
        let Some(pool) = pool().await else { return };
        let mut f = Fixture::new(pool, 1, 1, Duration::ZERO).await;
        f.prepare().await;
        // A freshly resolved history carries current registrations. The old
        // prepared history itself is not refreshed here: see the investigation.
        let mut changed = f.events[0].event_type.clone();
        changed.sensitive_fields[0].subject_key = "another_subject".into();
        upsert_event_type(&f.pool, &changed).await.unwrap();
        let mut tx = f.pool.begin().await.unwrap();
        // Existing prepared history retains the registration it was read with.
        // Record that limit explicitly; a future evidence API needs a generation.
        f.decide(&mut tx, &[]).await.unwrap();
        f.events[0].event_type = get_event_type(&f.pool, &f.bc.name, "Sensitive")
            .await
            .unwrap()
            .unwrap();
        assert_eq!(
            f.decide(&mut tx, &[]).await.err().unwrap().code(),
            "sensitive_history_unavailable"
        );
        f.events[0].event_type.sensitive_fields[0].subject_key = "user".into();
        f.events[0].payload = r#"{"user_id":"alice","secret":"malformed"}"#.into();
        assert_eq!(
            f.decide(&mut tx, &[]).await.err().unwrap().code(),
            "sensitive_history_unavailable"
        );
    });
}

/// Test-only upper bound: a proof of prior authentication would have to bind
/// these subject identities to exact ciphertext, registrations and decision.
/// It still reads/locks the authoritative row and uses the real unwrap path.
async fn validation_prototype(f: &Fixture, conn: &mut sqlx::PgConnection) {
    let row: EncryptionKeyRow = sqlx::query_as(sqlx::AssertSqlSafe(format!(
        "SELECT {ENCRYPTION_KEY_COLUMNS} FROM {}.encryption_keys WHERE subject_key = 'user' AND subject_value = 'alice' AND status = 'active' FOR NO KEY UPDATE", schema_ident(&f.bc.name)
    ))).fetch_one(&mut *conn).await.unwrap();
    unwrap_row(&mut Db::Conn(conn), &f.bc.name, &f.service, &row, true)
        .await
        .unwrap();
}

#[test]
#[ignore = "explicit Postgres sensitive-history experiment"]
fn benchmark_locked_sensitive_history() {
    runtime().block_on(async {
        let pool = pool().await.expect("Postgres required for the experiment");
        println!(
            "events,sensitive_every,provider_delay_ms,cache,conflict,path,median_us,p95_us,unwraps"
        );
        for n in [100, 1000] {
            for sensitive_every in [1, 100] {
                for delay in [Duration::ZERO, Duration::from_millis(10)] {
                    let f = Fixture::new(pool.clone(), n, sensitive_every, delay).await;
                    f.prepare().await;
                    let mut extra = f.events[0].clone();
                    extra.sequence = n as i64;
                    for cold in [false, true] {
                        for conflict in [false, true] {
                            for prototype in [false, true] {
                                if prototype && conflict {
                                    continue;
                                }
                                let mut times = Vec::new();
                                let before = f.provider.unwraps.load(SeqCst);
                                for _ in 0..25 {
                                    if cold {
                                        f.service.clear_cache();
                                    }
                                    let mut tx = f.pool.begin().await.unwrap();
                                    super::super::commands::lock_bounded_context_sequence(
                                        &mut tx, &f.bc.name,
                                    )
                                    .await
                                    .unwrap();
                                    let started = Instant::now();
                                    if prototype {
                                        validation_prototype(&f, &mut tx).await;
                                    } else {
                                        f.decide(
                                            &mut tx,
                                            if conflict {
                                                std::slice::from_ref(&extra)
                                            } else {
                                                &[]
                                            },
                                        )
                                        .await
                                        .unwrap();
                                    }
                                    tx.rollback().await.unwrap();
                                    times.push(started.elapsed().as_micros());
                                }
                                times.sort_unstable();
                                println!(
                                    "{n},{sensitive_every},{},{},{conflict},{},{},{},{}",
                                    delay.as_millis(),
                                    if cold { "cold" } else { "warm" },
                                    if prototype {
                                        "key-only-prototype"
                                    } else {
                                        "production"
                                    },
                                    times[12],
                                    times[23],
                                    f.provider.unwraps.load(SeqCst) - before
                                );
                            }
                        }
                    }
                }
            }
        }
    });
}

fn runtime() -> &'static tokio::runtime::Runtime {
    static RUNTIME: std::sync::OnceLock<tokio::runtime::Runtime> = std::sync::OnceLock::new();
    RUNTIME.get_or_init(|| tokio::runtime::Runtime::new().unwrap())
}

#[test]
fn committed_append_after_preparation_is_read_and_redispatched() {
    runtime().block_on(async {
        let Some(pool) = pool().await else { return };
        let f = Fixture::new(pool, 1, 1, Duration::ZERO).await;
        assert_eq!(next_sequence(&f.pool, &f.bc.name).await.unwrap(), 0);
        insert_event(&f.pool, &f.events[0], None).await.unwrap();
        f.prepare().await;
        let mut appended = f.events[0].clone();
        appended.sequence = next_sequence(&f.pool, &f.bc.name).await.unwrap();
        insert_event(&f.pool, &appended, None).await.unwrap();
        let mut tx = f.pool.begin().await.unwrap();
        let highest = super::super::commands::lock_bounded_context_sequence(&mut tx, &f.bc.name)
            .await
            .unwrap();
        let outcome = f.decide_at(&mut tx, &[], highest, None).await.unwrap();
        let super::super::commands::DecideOutcome::Terminal(SubmitCommandOutcome::Rejected {
            matching_events,
            ..
        }) = outcome
        else {
            panic!("expected rejection")
        };
        assert_eq!(matching_events.len(), 2);
        assert!(matching_events
            .iter()
            .all(|e| !e.payload.contains("plaintext confined")));
        assert_eq!(f.calls.load(SeqCst), 2);
    });
}

#[test]
fn rewrap_after_preparation_uses_the_current_wrap() {
    runtime().block_on(async {
        let Some(pool) = pool().await else { return };
        let f = Fixture::new(pool, 1, 1, Duration::ZERO).await;
        f.prepare().await;
        let schema = schema_ident(&f.bc.name);
        let old: EncryptionKeyRow = sqlx::query_as(sqlx::AssertSqlSafe(format!(
            "SELECT {ENCRYPTION_KEY_COLUMNS} FROM {schema}.encryption_keys"
        )))
        .fetch_one(&f.pool)
        .await
        .unwrap();
        f.provider.rotate().await.unwrap();
        let wrapped = WrappedDataKey {
            version: old.master_key_version.unwrap() as u32,
            ciphertext: old.wrapped_key.unwrap(),
        };
        let mut new = f.provider.rewrap(&[wrapped]).await.unwrap();
        let new = new.remove(0).unwrap();
        sqlx::query(sqlx::AssertSqlSafe(format!(
            "UPDATE {schema}.encryption_keys SET wrapped_key = $1, master_key_version = $2"
        )))
        .bind(new.ciphertext)
        .bind(new.version as i32)
        .execute(&f.pool)
        .await
        .unwrap();
        // Keep the old cached data key: the stored-wrap digest must miss it.
        let before = f.provider.unwraps.load(SeqCst);
        let mut tx = f.pool.begin().await.unwrap();
        f.decide(&mut tx, &[]).await.unwrap();
        assert_eq!(f.provider.unwraps.load(SeqCst), before + 1);
        assert_eq!(f.calls.load(SeqCst), 1);
    });
}

#[test]
fn mixed_history_preserves_unprotected_payload_bytes_and_source_ciphertext() {
    runtime().block_on(async {
        let Some(pool) = pool().await else { return };
        let mut f = Fixture::new(pool, 2, 2, Duration::ZERO).await;
        f.events[1].payload = "{ \"n\" : 1e2, \"ordered\" : true }\n".into();
        let original = f.events[0].payload.clone();
        let history = decision_history(&mut Db::Pool(&f.pool), &f.events, Some(&f.service))
            .await
            .unwrap();
        assert!(matches!(history, Cow::Owned(_)));
        assert_eq!(history[1].payload, f.events[1].payload);
        assert!(history[0].payload.contains("plaintext confined"));
        assert_eq!(f.events[0].payload, original);
        let plain = decision_history(&mut Db::Pool(&f.pool), &f.events[1..], None)
            .await
            .unwrap();
        assert!(matches!(plain, Cow::Borrowed(_)));
    });
}

#[test]
fn batched_phase1_locks_all_subjects_and_reports_first_failure_in_history_order() {
    use tracing_subscriber::layer::SubscriberExt;
    use tracing_subscriber::Layer as _;

    #[derive(Clone, Default)]
    struct QueryLog(Arc<std::sync::Mutex<Vec<String>>>);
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

    let log = QueryLog::default();
    let subscriber = tracing_subscriber::registry().with(
        log.clone()
            .with_filter(tracing_subscriber::filter::LevelFilter::DEBUG),
    );
    let dispatch = tracing::Dispatch::new(subscriber);
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();

    tracing::dispatcher::with_default(&dispatch, || {
        rt.block_on(async {
            let Some(pool) = local_pool().await else {
                eprintln!("skipping: no test database");
                return;
            };
            let now = Timestamp::now();
            let bc = BoundedContext {
                name: format!("dhbat_{}", crate::shared::generate_token_id()),
                status: BoundedContextStatus::Active,
                created_at: now,
                created_by: ContextCreator::SystemCreator,
                template: None,
            };
            insert_bounded_context(&pool, &bc).await.unwrap();
            let schema = schema_ident(&bc.name);
            let service = KeyService::new(InMemoryKeyProvider::from_bytes([17; 32]));
            let et = EventType {
                bounded_context: bc.clone(),
                name: "Secret".into(),
                schema: "{}".into(),
                schema_version: 1,
                tag_mappings: vec![],
                owner_tag_key: None,
                sensitive_fields: vec![SensitiveField {
                    field: "secret".into(),
                    subject_key: "user".into(),
                    subject_field: "user_id".into(),
                }],
                private_fields: vec![],
                blob_fields: vec![],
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
            let make_ev = |seq: i64, ev_type: &EventType, payload: String| Event {
                bounded_context: bc.clone(),
                event_type: ev_type.clone(),
                payload,
                metadata: Metadata {
                    r#type: ev_type.name.clone(),
                    version: 1,
                    client_id: "t".into(),
                    created_at: now,
                    correlation_id: None,
                    causation_id: None,
                },
                sequence: seq,
                tags: vec![],
                encryption_keys: vec![],
                origin: EventOrigin::DirectlyCreated,
            };

            // Seed [bob, alice, carol] + unreferenced dave.
            let mut events = Vec::new();
            for (seq, user) in [(0, "bob"), (1, "alice"), (2, "carol")] {
                let (_, _, key) =
                    get_or_create_encryption_key(&pool, &bc.name, "user", user, &service)
                        .await
                        .unwrap();
                let ct = encryption::encrypt_leaf(&key, &format!("{user}-plain"));
                events.push(make_ev(
                    seq,
                    &et,
                    serde_json::json!({ "user_id": user, "secret": ct }).to_string(),
                ));
            }
            get_or_create_encryption_key(&pool, &bc.name, "user", "dave", &service)
                .await
                .unwrap();

            // 1. Single batched `FOR NO KEY UPDATE OF k` query locks bob, alice, carol, not dave.
            let mut tx = pool.begin().await.unwrap();
            log.0.lock().unwrap().clear();
            let hist = decision_history(&mut Db::Conn(&mut tx), &events, Some(&service))
                .await
                .unwrap();
            assert_eq!(hist.len(), 3);
            let key_queries: Vec<String> = log
                .0
                .lock()
                .unwrap()
                .iter()
                .filter(|q| q.contains(&schema) && q.contains(".encryption_keys"))
                .cloned()
                .collect();
            assert_eq!(
                key_queries.len(),
                1,
                "expected 1 batched encryption_keys query, got {key_queries:?}"
            );
            assert!(
                key_queries[0].contains("unnest(")
                    && key_queries[0].contains("ORDER BY k.subject_key, k.subject_value")
                    && key_queries[0].contains("FOR NO KEY UPDATE OF k"),
                "unexpected Phase 1 query shape: {}",
                key_queries[0]
            );
            for locked_user in ["bob", "alice", "carol"] {
                let mut eraser = pool.begin().await.unwrap();
                sqlx::query("SET LOCAL lock_timeout = '100ms'")
                    .execute(&mut *eraser)
                    .await
                    .unwrap();
                let err = destroy_encryption_key_on(&mut *eraser, &schema, "user", locked_user, now)
                    .await
                    .unwrap_err();
                assert!(
                    matches!(err, crate::error::Error::Database(ref e) if e.as_database_error().is_some_and(|de| de.code().as_deref() == Some("55P03"))),
                    "subject {locked_user} must be locked, got {err:?}"
                );
                eraser.rollback().await.unwrap();
            }
            // Unreferenced dave is NOT locked.
            let mut dave_tx = pool.begin().await.unwrap();
            sqlx::query("SET LOCAL lock_timeout = '100ms'")
                .execute(&mut *dave_tx)
                .await
                .unwrap();
            destroy_encryption_key_on(&mut *dave_tx, &schema, "user", "dave", now)
                .await
                .unwrap();
            dave_tx.rollback().await.unwrap();
            tx.rollback().await.unwrap();

            // 2. Earlier missing DB key wins over later malformed JSON.
            let missing_ev = make_ev(
                10,
                &et,
                serde_json::json!({ "user_id": "nobody", "secret": "cipher" }).to_string(),
            );
            let bad_json_ev = make_ev(11, &et, "{not-json".to_string());
            let err = decision_history(
                &mut Db::Pool(&pool),
                &[missing_ev, bad_json_ev.clone()],
                Some(&service),
            )
            .await
            .unwrap_err();
            assert_eq!(err.code(), "sensitive_history_unavailable");
            assert!(err.to_string().contains("event 10"), "got {err}");

            // 3. Earlier malformed JSON runs 0 encryption_keys queries and wins over later missing key.
            let missing_later = make_ev(
                12,
                &et,
                serde_json::json!({ "user_id": "nobody", "secret": "cipher" }).to_string(),
            );
            log.0.lock().unwrap().clear();
            let err = decision_history(
                &mut Db::Pool(&pool),
                &[bad_json_ev, missing_later],
                Some(&service),
            )
            .await
            .unwrap_err();
            assert_eq!(err.code(), "sensitive_history_unavailable");
            assert!(err.to_string().contains("event 11"), "got {err}");
            assert_eq!(
                log.0
                    .lock()
                    .unwrap()
                    .iter()
                    .filter(|q| q.contains(".encryption_keys"))
                    .count(),
                0
            );

            // 4. Reserved subject key fails with SensitiveHistoryUnavailable and 0 DB queries.
            let mut reserved_et = et.clone();
            reserved_et.sensitive_fields[0].subject_key = crate::secrets::SUBJECT_KEY.to_string();
            let reserved_ev = make_ev(
                13,
                &reserved_et,
                serde_json::json!({ "user_id": "s1", "secret": "cipher" }).to_string(),
            );
            log.0.lock().unwrap().clear();
            let err = decision_history(&mut Db::Pool(&pool), &[reserved_ev], Some(&service))
                .await
                .unwrap_err();
            assert_eq!(err.code(), "sensitive_history_unavailable");
            assert!(err.to_string().contains("event 13"), "got {err}");
            assert_eq!(
                log.0
                    .lock()
                    .unwrap()
                    .iter()
                    .filter(|q| q.contains(".encryption_keys"))
                    .count(),
                0
            );

            // 5. Erased key returns SensitiveHistoryUnavailable for its exact event.
            destroy_encryption_key(&pool, &bc.name, "user", "alice", now)
                .await
                .unwrap();
            let err = decision_history(&mut Db::Pool(&pool), &events, Some(&service))
                .await
                .unwrap_err();
            assert_eq!(err.code(), "sensitive_history_unavailable");
            assert!(err.to_string().contains("event 1"), "got {err}");
            pool.close().await;
        });
    });
}
