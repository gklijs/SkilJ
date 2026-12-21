//! The post-commit, in-order sender of `skilj_events` notifications
//! (docs/architecture.md §83, §278).

use super::{notify_payloads_on, Pool, NOTIFY_QUEUE_USAGE_THRESHOLD};
use std::sync::{Arc, OnceLock};
use tokio::sync::mpsc;

/// One instance's id and its queue of `skilj_events` payloads waiting to
/// be sent, shared by every clone of its
/// [`EventBroadcaster`](crate::event_store::EventBroadcaster).
///
/// Write paths queue their committed events' payloads here and return
/// without waiting. One task, started on the first queue, sends them in
/// the order they were queued, draining whatever has piled up into one
/// `pg_notify` statement, so one commit of the notify lock covers many
/// writes. That task uses the pool it was started with and stops once
/// every clone of the broadcaster is dropped.
pub(crate) struct AppendNotifier {
    /// The `origin_instance_id` every payload carries, which peers use to
    /// skip their own writes.
    instance_id: String,
    sender: OnceLock<mpsc::UnboundedSender<Vec<String>>>,
}

impl AppendNotifier {
    /// A notifier with a fresh instance id, or the OS randomness failure.
    pub(crate) fn try_new() -> crate::error::Result<Arc<Self>> {
        Ok(Arc::new(Self {
            instance_id: crate::shared::try_generate_token_id()?,
            sender: OnceLock::new(),
        }))
    }

    pub(crate) fn instance_id(&self) -> &str {
        &self.instance_id
    }

    /// Queues `payloads` to be sent on `pool` (on the first call; later
    /// calls reuse that pool).
    pub(crate) fn queue(&self, pool: &Pool, payloads: Vec<String>) {
        if payloads.is_empty() {
            return;
        }
        let sender = self.sender.get_or_init(|| {
            let (sender, receiver) = mpsc::unbounded_channel();
            match tokio::runtime::Handle::try_current() {
                Ok(runtime) => {
                    runtime.spawn(send_in_order(pool.clone(), receiver));
                }
                // Unreachable from the async write paths that queue here;
                // the dropped receiver makes every send below warn.
                Err(_) => drop(receiver),
            }
            sender
        });
        if sender.send(payloads).is_err() {
            tracing::warn!(
                "NOTIFY skilj_events skipped: the notification sender is not running - \
                 other instances may miss these events' live push until their next \
                 poll-based read"
            );
        }
    }
}

async fn send_in_order(pool: Pool, mut receiver: mpsc::UnboundedReceiver<Vec<String>>) {
    while let Some(mut payloads) = receiver.recv().await {
        while let Ok(more) = receiver.try_recv() {
            payloads.extend(more);
        }
        if let Err(err) = notify_payloads_on(&pool, &payloads, NOTIFY_QUEUE_USAGE_THRESHOLD).await {
            tracing::warn!(
                error = %err,
                count = payloads.len(),
                "NOTIFY skilj_events failed - other instances may miss these events' live push \
                 until their next poll-based read"
            );
        }
    }
}
