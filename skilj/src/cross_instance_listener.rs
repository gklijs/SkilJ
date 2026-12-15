//! Cross-instance Postgres `LISTEN`/`NOTIFY` dispatch loop
//! (docs/architecture.md §83, §176, §272).

use crate::{observe_epoch, StopSignal, BACKGROUND_TASK_ERRORS};
use opentelemetry::KeyValue;
use skilj_core::access_control::RevocationBroadcaster;
use skilj_core::db::Pool;
use skilj_core::event_store::EventBroadcaster;
use skilj_core::template_cache::TemplateCache;
use skilj_graphql::schema::SchemaRegistry;
use skilj_graphql::GraphqlState;
use std::sync::Arc;
use tracing::Instrument;

pub(crate) async fn run(
    mut stop: StopSignal,
    pool: Pool,
    event_broadcaster: EventBroadcaster,
    revocation_broadcaster: RevocationBroadcaster,
    schema_registry: Arc<SchemaRegistry>,
    template_cache: TemplateCache,
    state: GraphqlState,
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
        // Waiting for a notification is this loop's idle point.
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
        match message {
            skilj_core::cross_instance::Message::EventAppended {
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
                // The plain, uncached read - deliberately, not
                // `get_event_by_sequence_cached`. A one-shot read triggered by
                // a notification has no repeated-read benefit to gain from the
                // cache, so there's nothing this trades away; going through
                // the cache here would also risk double-appending an event
                // `EventCache::try_event_by_sequence`'s own `freshen()`
                // backfill already has no dedup against.
                match skilj_core::db::get_event_by_sequence(&pool, &bounded_context, sequence).await
                {
                    Ok(Some(event)) => event_broadcaster.publish(&event),
                    // Already gone by the time this instance looked - a
                    // deleted bounded context, most plausibly. Nothing to
                    // deliver, not an error.
                    Ok(None) => {}
                    Err(err) => tracing::warn!(
                        error = %err,
                        bounded_context = %bounded_context,
                        sequence,
                        "cross-instance event refetch failed"
                    ),
                }
            }
            skilj_core::cross_instance::Message::Revoked {
                revoked,
                origin_instance_id,
            } => {
                // Same self-NOTIFY dedup as EventAppended above, against
                // RevocationBroadcaster::instance_id instead - the write path
                // already published this revocation into
                // revocation_broadcaster directly.
                if origin_instance_id != revocation_broadcaster.instance_id() {
                    revocation_broadcaster.publish(revoked);
                }
            }
            skilj_core::cross_instance::Message::RoleRevoked {
                revoked,
                origin_instance_id,
            } => {
                if origin_instance_id != revocation_broadcaster.instance_id() {
                    revocation_broadcaster.publish_role(revoked);
                }
            }
            message => {
                if !matches!(
                    message,
                    skilj_core::cross_instance::Message::RegistrationChanged
                        | skilj_core::cross_instance::Message::Resync
                ) {
                    tracing::warn!(
                        "cross-instance notification this build does not support - \
                         treating it as a resync; update all skilj crates to the same version"
                    );
                }
                if let Err(err) = schema_registry.rebuild(state.clone()).await {
                    tracing::warn!(error = %err, "cross-instance schema rebuild failed");
                }
                // issue #13 - see the note in `SkiljBuilder::build` for why
                // this shares the same notification `schema_registry.rebuild`
                // does.
                if let Err(err) = template_cache.refresh(&pool).await {
                    tracing::warn!(
                        error = %err,
                        "cross-instance template cache refresh failed"
                    );
                }
                // docs/architecture.md §83: notifications were lost while the
                // listener was reconnecting. Signalled after the rebuild above,
                // so a subscriber that reconnects in response finds the fresh
                // schema.
                if !matches!(
                    message,
                    skilj_core::cross_instance::Message::RegistrationChanged
                ) {
                    // A failover always drops the listener's connection, so
                    // this is where one is noticed (docs/architecture.md §176).
                    observe_epoch(&pool).await;
                    event_broadcaster.signal_gap();
                    revocation_broadcaster.signal_gap();
                }
            }
        }
    }
}
