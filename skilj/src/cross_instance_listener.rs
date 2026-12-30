//! Cross-instance Postgres `LISTEN`/`NOTIFY` dispatch loop
//! (docs/architecture.md §83, §176, §272, §278).

use crate::{contain_panic, observe_epoch, StopSignal, BACKGROUND_TASK_ERRORS};
use opentelemetry::KeyValue;
use skilj_core::access_control::RevocationBroadcaster;
use skilj_core::cross_instance::Message;
use skilj_core::db::Pool;
use skilj_core::event_store::EventBroadcaster;
use skilj_core::template_cache::TemplateCache;
use skilj_graphql::schema::SchemaRegistry;
use skilj_graphql::GraphqlState;
use std::collections::BTreeMap;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use tokio::sync::{mpsc, Notify};
use tracing::Instrument;

const READER_CHANNEL_CAPACITY: usize = 1024;
const MAX_DRAIN_BATCH: usize = 256;

struct ReaderSignals {
    registration_changed: AtomicBool,
    resync: AtomicBool,
    wake: Notify,
}

impl Default for ReaderSignals {
    fn default() -> Self {
        Self {
            registration_changed: AtomicBool::new(false),
            resync: AtomicBool::new(false),
            wake: Notify::new(),
        }
    }
}

/// Non-blocking enqueue from the dedicated `PgListener` reader task.
/// `RegistrationChanged` and `Resync` (and unknown variants) set atomic flags
/// without consuming channel slots; a full channel sheds the item and sets
/// `resync = true` so `listener.recv()` never parks behind slow rebuilds.
/// Returns `false` when the receiver half has closed.
fn reader_enqueue(tx: &mpsc::Sender<Message>, signals: &ReaderSignals, message: Message) -> bool {
    match message {
        Message::RegistrationChanged => {
            signals.registration_changed.store(true, Ordering::Release);
            signals.wake.notify_one();
            true
        }
        Message::Resync => {
            signals.resync.store(true, Ordering::Release);
            signals.wake.notify_one();
            true
        }
        msg @ (Message::EventAppended { .. }
        | Message::Revoked { .. }
        | Message::RoleRevoked { .. }) => match tx.try_send(msg) {
            Ok(()) => {
                signals.wake.notify_one();
                true
            }
            Err(mpsc::error::TrySendError::Full(_)) => {
                tracing::warn!(
                    "cross-instance notification queue full; shedding item and scheduling resync"
                );
                signals.resync.store(true, Ordering::Release);
                signals.wake.notify_one();
                true
            }
            Err(mpsc::error::TrySendError::Closed(_)) => false,
        },
        _ => {
            tracing::warn!(
                "cross-instance notification this build does not support - \
                 treating it as a resync; update all skilj crates to the same version"
            );
            signals.resync.store(true, Ordering::Release);
            signals.wake.notify_one();
            true
        }
    }
}

async fn run_reader(
    mut stop: StopSignal,
    pool: Pool,
    tx: mpsc::Sender<Message>,
    signals: Arc<ReaderSignals>,
) {
    let mut listener = loop {
        match skilj_core::cross_instance::Listener::connect(&pool).await {
            Ok(listener) => break listener,
            Err(err) => {
                tracing::warn!(
                    error = %err,
                    "cross-instance listener failed to connect, retrying"
                );
                BACKGROUND_TASK_ERRORS.add(
                    1,
                    &[
                        KeyValue::new("task", "cross_instance"),
                        KeyValue::new("reason", "connect_failed"),
                    ],
                );
                if stop.sleep(std::time::Duration::from_secs(5)).await {
                    return;
                }
            }
        }
    };
    loop {
        let received = tokio::select! {
            () = stop.stopped() => return,
            received = listener
                .recv()
                .instrument(tracing::info_span!("cross_instance_recv")) => received,
        };
        let message = match received {
            Ok(message) => message,
            Err(err) => {
                tracing::warn!(error = %err, "cross-instance listener error, retrying");
                BACKGROUND_TASK_ERRORS.add(
                    1,
                    &[
                        KeyValue::new("task", "cross_instance"),
                        KeyValue::new("reason", "recv_failed"),
                    ],
                );
                if stop.sleep(std::time::Duration::from_secs(1)).await {
                    return;
                }
                continue;
            }
        };
        if !reader_enqueue(&tx, &signals, message) {
            return;
        }
    }
}

#[expect(
    clippy::too_many_arguments,
    reason = "internal dispatch helper carrying the listener loop's shared handles and drained batch"
)]
pub(crate) async fn dispatch_batch(
    pool: &Pool,
    event_broadcaster: &EventBroadcaster,
    revocation_broadcaster: &RevocationBroadcaster,
    schema_registry: &Arc<SchemaRegistry>,
    template_cache: &TemplateCache,
    state: &GraphqlState,
    messages: Vec<Message>,
    reg_changed: bool,
    resync: bool,
) {
    dispatch_batch_with(
        pool,
        event_broadcaster,
        revocation_broadcaster,
        messages,
        reg_changed,
        resync,
        || async {
            if let Err(err) = schema_registry.rebuild(state.clone()).await {
                tracing::warn!(error = %err, "cross-instance schema rebuild failed");
            }
        },
        || async {
            if let Err(err) = template_cache.refresh(pool).await {
                tracing::warn!(
                    error = %err,
                    "cross-instance template cache refresh failed"
                );
            }
        },
        || observe_epoch(pool),
    )
    .await;
}

#[expect(
    clippy::too_many_arguments,
    reason = "internal dispatch helper accepting maintenance hooks for unit tests"
)]
async fn dispatch_batch_with<R, RFut, T, TFut, O, OFut>(
    pool: &Pool,
    event_broadcaster: &EventBroadcaster,
    revocation_broadcaster: &RevocationBroadcaster,
    messages: Vec<Message>,
    reg_changed: bool,
    resync: bool,
    rebuild: R,
    refresh: T,
    observe: O,
) where
    R: FnOnce() -> RFut,
    RFut: std::future::Future<Output = ()>,
    T: FnOnce() -> TFut,
    TFut: std::future::Future<Output = ()>,
    O: FnOnce() -> OFut,
    OFut: std::future::Future<Output = ()>,
{
    let mut events_by_context: BTreeMap<String, Vec<i64>> = BTreeMap::new();

    for message in messages {
        match message {
            Message::EventAppended {
                bounded_context,
                sequence,
                origin_instance_id,
            } => {
                // Self-NOTIFY dedup (ultra-review bug_001): Postgres delivers
                // a NOTIFY to every listening backend, including ones opened
                // by the same process that sent it, so this instance's own
                // writes echo back here too. The write path already called
                // `event_broadcaster.publish(&event)` directly at commit time
                // (`db::submit_command` and friends) - refetching and
                // republishing that identical event into that identical
                // broadcaster again would deliver it twice to every local
                // `EventSubscription` subscriber. See
                // `EventBroadcaster::instance_id`'s own doc comment for the
                // full explanation.
                if origin_instance_id == event_broadcaster.instance_id() {
                    continue;
                }
                if event_broadcaster.has_subscribers() {
                    events_by_context
                        .entry(bounded_context)
                        .or_default()
                        .push(sequence);
                }
            }
            // Same self-NOTIFY dedup as EventAppended above, against
            // RevocationBroadcaster::instance_id instead - the write path
            // already published this revocation into
            // revocation_broadcaster directly.
            Message::Revoked {
                revoked,
                origin_instance_id,
            } => {
                if origin_instance_id != revocation_broadcaster.instance_id() {
                    revocation_broadcaster.publish(revoked);
                }
            }
            Message::RoleRevoked {
                revoked,
                origin_instance_id,
            } => {
                if origin_instance_id != revocation_broadcaster.instance_id() {
                    revocation_broadcaster.publish_role(revoked);
                }
            }
            Message::RegistrationChanged | Message::Resync => {}
            _ => {}
        }
    }

    if event_broadcaster.has_subscribers() {
        for (bounded_context, mut sequences) in events_by_context {
            if !event_broadcaster.has_subscribers() {
                break;
            }
            sequences.sort_unstable();
            sequences.dedup();
            // The plain, uncached read - deliberately, not the cached
            // `get_event_by_sequence_cached` path. A one-shot read triggered
            // by a notification has no repeated-read benefit to gain from
            // the cache, so there's nothing this trades away; going through
            // the cache here would also risk double-appending an event
            // `EventCache::try_event_by_sequence`'s own `freshen()` backfill
            // already has no dedup against. A sequence already gone by the
            // time this instance looks - a deleted bounded context, most
            // plausibly - is simply not returned: nothing to deliver, not an
            // error.
            match skilj_core::db::list_events_by_sequences(pool, &bounded_context, &sequences).await
            {
                Ok(events) => {
                    for event in events {
                        event_broadcaster.publish(&event);
                    }
                }
                Err(err) => tracing::warn!(
                    error = %err,
                    bounded_context = %bounded_context,
                    count = sequences.len(),
                    "cross-instance batched event refetch failed"
                ),
            }
        }
    }

    if reg_changed || resync {
        contain_panic("cross_instance", "schema_rebuild".to_string(), rebuild()).await;
        // issue #13 - see the note in `SkiljBuilder::build` for why this
        // shares the same notification `schema_registry.rebuild` does.
        refresh().await;
        // docs/architecture.md §83: notifications were lost while the
        // listener was reconnecting. Signalled after the rebuild above, so
        // a subscriber that reconnects in response finds the fresh schema.
        if resync {
            // A failover always drops the listener's connection, so this is
            // where one is noticed (docs/architecture.md §176).
            observe().await;
            event_broadcaster.signal_gap();
            revocation_broadcaster.signal_gap();
        }
    }
}

pub(crate) async fn run(
    mut stop: StopSignal,
    pool: Pool,
    event_broadcaster: EventBroadcaster,
    revocation_broadcaster: RevocationBroadcaster,
    schema_registry: Arc<SchemaRegistry>,
    template_cache: TemplateCache,
    state: GraphqlState,
) {
    let (tx, mut rx) = mpsc::channel(READER_CHANNEL_CAPACITY);
    let signals = Arc::new(ReaderSignals::default());
    // Aborted when `run` returns, unwinds from a panic in `dispatch_batch`,
    // or is aborted by `Skilj::shutdown`'s timeout, so the reader never
    // outlives the loop holding its `PgListener` connection.
    let mut reader = ReaderTask(tokio::spawn(run_reader(
        crate::StopSignal(stop.0.clone()),
        pool.clone(),
        tx,
        signals.clone(),
    )));

    loop {
        let mut messages = Vec::new();
        let reg_changed;
        let resync;
        {
            let notified = signals.wake.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();

            while messages.len() < MAX_DRAIN_BATCH {
                match rx.try_recv() {
                    Ok(msg) => messages.push(msg),
                    Err(_) => break,
                }
            }
            reg_changed = signals.registration_changed.swap(false, Ordering::AcqRel);
            resync = signals.resync.swap(false, Ordering::AcqRel);

            if messages.is_empty() && !reg_changed && !resync {
                tokio::select! {
                    () = stop.stopped() => return,
                    () = notified => {}
                    // The reader ends on its own only by panicking: its
                    // `tx` is dropped without a wake, so without this arm
                    // the loop would park here until shutdown.
                    ended = &mut reader.0 => {
                        reader_ended(ended);
                        return;
                    }
                }
                continue;
            }
        }

        dispatch_batch(
            &pool,
            &event_broadcaster,
            &revocation_broadcaster,
            &schema_registry,
            &template_cache,
            &state,
            messages,
            reg_changed,
            resync,
        )
        .await;
    }
}

/// The reader task's handle, aborted on drop.
struct ReaderTask(tokio::task::JoinHandle<()>);

impl Drop for ReaderTask {
    fn drop(&mut self) {
        self.0.abort();
    }
}

/// The reader stopped without the loop being stopped. A panic is logged,
/// counted and re-raised, so the `cross_instance` task ends the way it did
/// before the reader was split out of it.
fn reader_ended(ended: Result<(), tokio::task::JoinError>) {
    let Err(err) = ended else {
        return;
    };
    tracing::error!(error = %err, "cross-instance listener reader task ended unexpectedly");
    BACKGROUND_TASK_ERRORS.add(
        1,
        &[
            KeyValue::new("task", "cross_instance"),
            KeyValue::new("reason", "reader_ended"),
        ],
    );
    if err.is_panic() {
        std::panic::resume_unwind(err.into_panic());
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::AtomicUsize;
    use std::sync::Mutex;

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

    fn peer_event(bc: &str, sequence: i64) -> Message {
        Message::EventAppended {
            bounded_context: bc.to_string(),
            sequence,
            origin_instance_id: "peer-instance".to_string(),
        }
    }

    #[test]
    fn reader_enqueue_compacts_flags_and_sets_resync_when_full() {
        let (tx, mut rx) = mpsc::channel(2);
        let signals = ReaderSignals::default();

        // RegistrationChanged and Resync set flags without consuming channel slots.
        assert!(reader_enqueue(&tx, &signals, Message::RegistrationChanged));
        assert!(signals.registration_changed.load(Ordering::Acquire));
        assert_eq!(tx.capacity(), 2);

        assert!(reader_enqueue(&tx, &signals, Message::Resync));
        assert!(signals.resync.load(Ordering::Acquire));
        assert_eq!(tx.capacity(), 2);

        signals.resync.store(false, Ordering::Release);
        assert!(reader_enqueue(&tx, &signals, peer_event("a", 1)));
        assert!(reader_enqueue(&tx, &signals, peer_event("a", 2)));
        assert!(!signals.resync.load(Ordering::Acquire));

        // Channel full: returns non-blockingly and sets resync = true.
        assert!(reader_enqueue(&tx, &signals, peer_event("a", 3)));
        assert!(signals.resync.load(Ordering::Acquire));

        assert!(rx.try_recv().is_ok());
        assert!(rx.try_recv().is_ok());
        assert!(rx.try_recv().is_err());

        // Receiver dropped: returns false.
        drop(rx);
        assert!(!reader_enqueue(&tx, &signals, peer_event("a", 4)));
    }

    async fn seed_context_with_events(pool: &Pool, prefix: &str, seqs: &[i64]) -> String {
        let bc = skilj_core::event_store::BoundedContext {
            name: format!("{prefix}_{}", skilj_core::shared::generate_token_id()),
            status: skilj_core::event_store::BoundedContextStatus::Active,
            created_at: jiff::Timestamp::UNIX_EPOCH,
            created_by: skilj_core::bootstrap::ContextCreator::SystemCreator,
            template: None,
        };
        skilj_core::db::insert_bounded_context(pool, &bc)
            .await
            .unwrap();
        let et = skilj_core::event_store::EventType {
            bounded_context: bc.clone(),
            name: "Ev".to_string(),
            schema: r#"{"type":"object"}"#.to_string(),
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
        skilj_core::db::upsert_event_type(pool, &et).await.unwrap();
        let schema = format!("\"bc_{}\"", bc.name);
        for &seq in seqs {
            sqlx::query(sqlx::AssertSqlSafe(format!(
                "INSERT INTO {schema}.events \
                 (event_type_name, sequence, payload, metadata_type, metadata_version, \
                  metadata_client_id, metadata_created_at, tags, origin_kind) \
                 VALUES ('Ev', $1, '{{}}', 'Ev', 1, 'c', $2, '[]'::jsonb, 'directly_created')"
            )))
            .bind(seq)
            .bind(jiff_sqlx::Timestamp::from(jiff::Timestamp::UNIX_EPOCH))
            .execute(pool)
            .await
            .unwrap();
        }
        bc.name
    }

    #[test]
    fn dispatch_batch_skips_event_refetch_without_subscribers_and_delivers_with_subscriber() {
        use tracing_subscriber::layer::SubscriberExt;
        use tracing_subscriber::Layer as _;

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
                let Some(url) = skilj_test_support::database_url("skilj_dispatch_skip_test").await
                else {
                    eprintln!("skipping: no test database");
                    return;
                };
                let pool = match skilj_core::db::connect_with(
                    &url,
                    skilj_core::db::PgPoolOptions::new().max_connections(2),
                )
                .await
                {
                    Ok(pool) => pool,
                    Err(e) => {
                        eprintln!("skipping: connecting to the test database failed: {e}");
                        return;
                    }
                };
                skilj_core::db::migrate(&pool)
                    .await
                    .expect("a migration failing is the code under test failing, never a skip");
                let bc = seed_context_with_events(&pool, "xskip", &[1, 2]).await;
                let eb = EventBroadcaster::new(16);
                let rb = RevocationBroadcaster::new();

                // Zero subscribers: zero queries touching .events.
                log.reset();
                dispatch_batch_with(
                    &pool,
                    &eb,
                    &rb,
                    vec![peer_event(&bc, 1), peer_event(&bc, 2)],
                    false,
                    false,
                    || async {},
                    || async {},
                    || async {},
                )
                .await;
                let queries = log.snapshot();
                assert!(
                    !queries.iter().any(|q| q.contains(".events")),
                    "must not query .events with 0 subscribers: {queries:?}"
                );

                // With 1 subscriber: both events delivered in ascending order.
                let mut sub = eb.subscribe();
                log.reset();
                dispatch_batch_with(
                    &pool,
                    &eb,
                    &rb,
                    vec![peer_event(&bc, 2), peer_event(&bc, 1)],
                    false,
                    false,
                    || async {},
                    || async {},
                    || async {},
                )
                .await;
                assert_eq!(sub.try_recv().unwrap().sequence, 1);
                assert_eq!(sub.try_recv().unwrap().sequence, 2);

                pool.close().await;
            });
        });
    }

    #[test]
    fn dispatch_batch_batches_peer_events_and_coalesces_registration_and_resync() {
        use tracing_subscriber::layer::SubscriberExt;
        use tracing_subscriber::Layer as _;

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
                let Some(url) = skilj_test_support::database_url("skilj_dispatch_batch_test").await
                else {
                    eprintln!("skipping: no test database");
                    return;
                };
                let pool = match skilj_core::db::connect_with(
                    &url,
                    skilj_core::db::PgPoolOptions::new().max_connections(2),
                )
                .await
                {
                    Ok(pool) => pool,
                    Err(e) => {
                        eprintln!("skipping: connecting to the test database failed: {e}");
                        return;
                    }
                };
                skilj_core::db::migrate(&pool)
                    .await
                    .expect("a migration failing is the code under test failing, never a skip");
                let bc1 = seed_context_with_events(&pool, "xb1", &[1, 2, 3]).await;
                let bc2 = seed_context_with_events(&pool, "xb2", &[10, 20]).await;
                let eb = EventBroadcaster::new(32);
                let rb = RevocationBroadcaster::new();
                let mut sub = eb.subscribe();
                let ev_gaps = eb.subscribe_gaps();
                let rev_gaps = rb.subscribe_gaps();

                let rebuilds = Arc::new(AtomicUsize::new(0));
                let refreshes = Arc::new(AtomicUsize::new(0));
                let observes = Arc::new(AtomicUsize::new(0));

                log.reset();
                dispatch_batch_with(
                    &pool,
                    &eb,
                    &rb,
                    vec![
                        peer_event(&bc1, 3),
                        peer_event(&bc2, 20),
                        peer_event(&bc1, 1),
                        peer_event(&bc1, 3),
                        peer_event(&bc2, 10),
                        peer_event(&bc1, 2),
                        Message::EventAppended {
                            bounded_context: bc1.clone(),
                            sequence: 99,
                            origin_instance_id: eb.instance_id().to_string(),
                        },
                    ],
                    true,
                    false,
                    {
                        let rebuilds = rebuilds.clone();
                        move || async move {
                            rebuilds.fetch_add(1, Ordering::AcqRel);
                        }
                    },
                    {
                        let refreshes = refreshes.clone();
                        move || async move {
                            refreshes.fetch_add(1, Ordering::AcqRel);
                        }
                    },
                    {
                        let observes = observes.clone();
                        move || async move {
                            observes.fetch_add(1, Ordering::AcqRel);
                        }
                    },
                )
                .await;

                let queries = log.snapshot();
                assert_eq!(
                    queries
                        .iter()
                        .filter(|q| q.contains("WHERE sequence = ANY($1) ORDER BY sequence"))
                        .count(),
                    2,
                    "expected 1 batched query per context: {queries:?}"
                );
                let mut by_bc: BTreeMap<String, Vec<i64>> = BTreeMap::new();
                while let Ok(ev) = sub.try_recv() {
                    by_bc
                        .entry(ev.bounded_context.name)
                        .or_default()
                        .push(ev.sequence);
                }
                assert_eq!(by_bc.get(&bc1), Some(&vec![1, 2, 3]));
                assert_eq!(by_bc.get(&bc2), Some(&vec![10, 20]));
                assert_eq!(rebuilds.load(Ordering::Acquire), 1);
                assert_eq!(refreshes.load(Ordering::Acquire), 1);
                assert_eq!(observes.load(Ordering::Acquire), 0);
                assert!(!ev_gaps.has_changed().unwrap());
                assert!(!rev_gaps.has_changed().unwrap());

                // Both reg_changed and resync -> still 1 rebuild + 1 refresh + observe_epoch + gap signals.
                dispatch_batch_with(
                    &pool,
                    &eb,
                    &rb,
                    Vec::new(),
                    true,
                    true,
                    {
                        let rebuilds = rebuilds.clone();
                        move || async move {
                            rebuilds.fetch_add(1, Ordering::AcqRel);
                        }
                    },
                    {
                        let refreshes = refreshes.clone();
                        move || async move {
                            refreshes.fetch_add(1, Ordering::AcqRel);
                        }
                    },
                    {
                        let observes = observes.clone();
                        move || async move {
                            observes.fetch_add(1, Ordering::AcqRel);
                        }
                    },
                )
                .await;
                assert_eq!(rebuilds.load(Ordering::Acquire), 2);
                assert_eq!(refreshes.load(Ordering::Acquire), 2);
                assert_eq!(observes.load(Ordering::Acquire), 1);
                assert!(ev_gaps.has_changed().unwrap());
                assert!(rev_gaps.has_changed().unwrap());

                pool.close().await;
            });
        });
    }

    #[tokio::test]
    async fn dropping_reader_task_aborts_the_reader() {
        let handle = tokio::spawn(std::future::pending::<()>());
        let abort = handle.abort_handle();
        drop(ReaderTask(handle));
        for _ in 0..100 {
            if abort.is_finished() {
                return;
            }
            tokio::task::yield_now().await;
        }
        panic!("the reader task outlived its ReaderTask guard");
    }

    #[tokio::test]
    async fn reader_ended_reraises_a_reader_panic() {
        let ended = tokio::spawn(async { panic!("reader boom") }).await;
        let raised = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| reader_ended(ended)))
            .expect_err("a reader panic is re-raised");
        assert_eq!(raised.downcast_ref::<&str>(), Some(&"reader boom"));
        reader_ended(Ok(()));
    }

    #[tokio::test]
    async fn dispatch_batch_with_contains_rebuild_panic() {
        let pool = sqlx::postgres::PgPoolOptions::new()
            .connect_lazy("postgres://127.0.0.1:1/unused")
            .unwrap();
        let eb = EventBroadcaster::new(8);
        let rb = RevocationBroadcaster::new();
        let ev_gaps = eb.subscribe_gaps();
        let rev_gaps = rb.subscribe_gaps();
        let refreshes = Arc::new(AtomicUsize::new(0));
        let observes = Arc::new(AtomicUsize::new(0));

        dispatch_batch_with(
            &pool,
            &eb,
            &rb,
            Vec::new(),
            true,
            true,
            || async {
                panic!("rebuild boom");
            },
            {
                let refreshes = refreshes.clone();
                move || async move {
                    refreshes.fetch_add(1, Ordering::AcqRel);
                }
            },
            {
                let observes = observes.clone();
                move || async move {
                    observes.fetch_add(1, Ordering::AcqRel);
                }
            },
        )
        .await;

        assert_eq!(refreshes.load(Ordering::Acquire), 1);
        assert_eq!(observes.load(Ordering::Acquire), 1);
        assert!(ev_gaps.has_changed().unwrap());
        assert!(rev_gaps.has_changed().unwrap());
    }
}
