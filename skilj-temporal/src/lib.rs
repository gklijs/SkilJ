//! A bridge from skilj's own event stream to Temporal - phase 2/3 of the
//! plan in [docs/architecture.md §34](../../docs/architecture.md#skilj-temporal-plan). Wire-protocol client only, on both
//! sides: this crate speaks skilj's REST surface (`GET /v1/events/consume`
//! and `POST /v1/events/consume/ack`, `docs/rest-event-reading.md`) and
//! Temporal's `temporalio-client` gRPC client - zero dependency on any
//! other skilj crate, the same "independently usable, wire protocol
//! only" posture `skilj-tui` already has, from the outside. It also
//! deliberately depends on `temporalio-client` alone, not the full
//! `temporalio-sdk` worker/Activity-authoring crate - starting or
//! signaling a workflow execution from outside needs only the former;
//! the latter is a separate, much larger dependency a consuming
//! application's own Workflow/Activity code may or may not ever touch.
//!
//! # Correlation
//!
//! A skilj event maps to a Temporal action (`MappingAction::Signal` or
//! `MappingAction::Start`) via a configured [`EventTypeMapping`]. Which
//! *workflow execution* an action targets is derived automatically from
//! one of the event's own DCB tags - the fixed convention
//! `workflow_id = "{bounded_context}:{tag_key}:{tag_value}"`
//! ([`correlation_workflow_id`]), the same "derived from a tag, not a
//! fresh concept" register `Projection::OWNER_TAG_KEY` already
//! established. Reusing this identical id for both a `Start` and every
//! later `Signal` is what makes Temporal's own idempotent-start-by-
//! workflow-id semantics (`WorkflowIdConflictPolicy::UseExisting`) do
//! the correlation's own dedup work for free - this crate writes none of
//! its own.
//!
//! # Idempotency
//!
//! A redelivered skilj event (manual-ack mode - `docs/rest-event-reading.md`'s
//! own "redeliver on crash before ack, handler must be safe to run
//! twice" contract) must not double-signal or double-start. `Start`
//! already gets this for free from `WorkflowIdConflictPolicy::UseExisting`
//! above. `Signal` does not have an equivalent server-side dedup by
//! workflow id alone - Temporal's own answer is `WorkflowSignalOptions::request_id`,
//! and this crate derives one from the event's own `(bounded_context,
//! event_type, sequence)` - stable across a redelivery of the identical
//! event, unique across every other one, the same
//! `"{run_id}:{activity_id}"` reasoning `docs/temporal-integration.md`
//! already applies to Activity idempotency, one level further out.

use serde::Deserialize;
use std::time::Duration;
use temporalio_client::errors::{WorkflowInteractionError, WorkflowStartError};
use temporalio_client::{
    Client, UntypedSignal, WorkflowIdConflictPolicy, WorkflowIdReusePolicy, WorkflowSignalOptions,
    WorkflowStartOptions,
};
use temporalio_common::data_converters::{PayloadConverter, RawValue};
use temporalio_common::UntypedWorkflow;

// docs/architecture.md §165: the skilj side the bridges share.
pub use skilj_bridge::{http_client, HTTP_REQUEST_TIMEOUT};

/// One skilj `EventType`'s own mapping to a Temporal action.
pub struct EventTypeMapping {
    /// The `EventType::NAME` this mapping applies to.
    pub event_type: String,
    /// An `EventReadToken` credential (`"{id}.{secret}"`) scoped to this
    /// event type - `EventReadToken` is always scoped to exactly one
    /// `EventType` (`docs/rest-event-reading.md`), so one token per
    /// mapped event type, not one for the whole bounded context.
    pub credential: String,
    /// Which of this event type's own tag keys supplies the correlation
    /// value - see [`correlation_workflow_id`].
    pub correlation_tag_key: String,
    pub action: MappingAction,
}

/// Which Temporal call a mapped event triggers.
#[non_exhaustive]
pub enum MappingAction {
    /// `SignalWorkflowExecution` - the "await external event /
    /// human-in-the-loop" leg (Axon's `awaitEvent`, done by Temporal).
    Signal { signal_name: String },
    /// `StartWorkflowExecution` - a fresh workflow run (Axon's
    /// `@Workflow(startOnEvent = ...)`, done by Temporal).
    Start {
        workflow_type: String,
        task_queue: String,
    },
}

/// One event served by skilj's own `GET /v1/events/consume` - the subset
/// of `EventDto`'s wire shape (`skilj-rest/src/routes/mod.rs`) this
/// bridge actually needs: enough to derive the correlation id and
/// forward the payload, nothing this crate doesn't use.
#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ConsumedEvent {
    pub sequence: i64,
    pub event_type: String,
    pub payload: serde_json::Value,
    pub tags: Vec<Tag>,
}

#[derive(Debug, Deserialize)]
pub struct Tag {
    pub key: String,
    pub value: Option<String>,
}

impl From<skilj_bridge::ConsumedEvent> for ConsumedEvent {
    fn from(event: skilj_bridge::ConsumedEvent) -> Self {
        ConsumedEvent {
            sequence: event.sequence,
            event_type: event.event_type,
            payload: event.payload,
            tags: event
                .tags
                .into_iter()
                .map(|tag| Tag {
                    key: tag.key,
                    value: tag.value,
                })
                .collect(),
        }
    }
}

/// The fixed correlation convention ([docs/architecture.md §34](../../docs/architecture.md#skilj-temporal-plan)):
/// `"{bounded_context}:{tag_key}:{tag_value}"`, derived from whichever
/// one of `event.tags` matches `tag_key`. `None` when the tag is
/// altogether absent, or present with a `null` value (`Tag.value` is
/// `None` when the mapped payload field was itself absent at write time,
/// see `value Tag` in the spec) - either way there is no value to
/// correlate on, and retrying can't produce one where the event itself
/// never carried it.
pub fn correlation_workflow_id(
    bounded_context: &str,
    tag_key: &str,
    tags: &[Tag],
) -> Option<String> {
    let value = tags.iter().find(|t| t.key == tag_key)?.value.as_deref()?;
    Some(format!("{bounded_context}:{tag_key}:{value}"))
}

/// The Activity-idempotency-style `request_id` this crate derives for
/// every `Signal` action - see this module's own doc comment.
fn signal_request_id(bounded_context: &str, event_type: &str, sequence: i64) -> String {
    format!("{bounded_context}:{event_type}:{sequence}")
}

#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum BridgeError {
    #[error("calling skilj's own REST surface: {0}")]
    Skilj(#[from] reqwest::Error),
    #[error("skilj returned {status}: {body}")]
    SkiljStatus {
        status: reqwest::StatusCode,
        body: String,
    },
    #[error("starting a Temporal workflow: {0}")]
    TemporalStart(#[from] WorkflowStartError),
    #[error("signaling a Temporal workflow: {0}")]
    TemporalSignal(#[from] WorkflowInteractionError),
    /// A mapped event's own correlation tag was absent - see
    /// [`correlation_workflow_id`]'s own doc comment on why this is
    /// unrecoverable rather than retried: acknowledged anyway (the
    /// caller's own `poll_once` does this), logged, never silently
    /// dropped without a trace.
    #[error(
        "event #{sequence} ({event_type}) has no \"{tag_key}\" tag to correlate a workflow id from"
    )]
    NoCorrelationTag {
        sequence: i64,
        event_type: String,
        tag_key: String,
    },
    /// `EventTypeMapping::event_type` doesn't match what the
    /// `EventReadToken` given as its own `credential` actually serves -
    /// almost certainly a copy-paste misconfiguration (a mapping's
    /// credential wired to the wrong event type's own token). Returned
    /// before any event is even looked at, since every event this
    /// credential could ever serve would be equally misrouted.
    #[error(
        "EventTypeMapping declares event_type \"{declared}\", but its own credential is scoped \
         to \"{actual}\" - wrong token for this mapping"
    )]
    EventTypeMismatch { declared: String, actual: String },
    /// A `skilj_bridge::SkiljError` this bridge predates - a newer
    /// `skilj-bridge` than it was released with (docs/architecture.md
    /// §219). Retried like any other failure.
    #[error(transparent)]
    OtherSkilj(skilj_bridge::SkiljError),
}

impl From<skilj_bridge::SkiljError> for BridgeError {
    fn from(error: skilj_bridge::SkiljError) -> Self {
        match error {
            skilj_bridge::SkiljError::Http(e) => BridgeError::Skilj(e),
            skilj_bridge::SkiljError::SkiljStatus { status, body } => {
                BridgeError::SkiljStatus { status, body }
            }
            skilj_bridge::SkiljError::EventTypeMismatch { declared, actual } => {
                BridgeError::EventTypeMismatch { declared, actual }
            }
            other => BridgeError::OtherSkilj(other),
        }
    }
}

/// Dispatches one mapped event to Temporal - the one place `MappingAction`
/// is interpreted. `workflow_id` is already-derived
/// ([`correlation_workflow_id`]'s own output), not recomputed here.
async fn dispatch(
    client: &Client,
    workflow_id: &str,
    action: &MappingAction,
    event: &ConsumedEvent,
    bounded_context: &str,
) -> Result<(), BridgeError> {
    let converter = PayloadConverter::default();
    let raw = RawValue::from_value(&event.payload, &converter);
    match action {
        MappingAction::Signal { signal_name } => {
            let handle = client.get_workflow_handle::<UntypedWorkflow>(workflow_id.to_string());
            let request_id = signal_request_id(bounded_context, &event.event_type, event.sequence);
            handle
                .signal(
                    UntypedSignal::new(signal_name.clone()),
                    raw,
                    WorkflowSignalOptions::builder()
                        .request_id(request_id)
                        .build(),
                )
                .await?;
        }
        MappingAction::Start {
            workflow_type,
            task_queue,
        } => {
            let result = client
                .start_workflow(
                    UntypedWorkflow::new(workflow_type.clone()),
                    raw,
                    WorkflowStartOptions::new(task_queue.clone(), workflow_id.to_string())
                        // Two different questions, two different Temporal
                        // policies (easy to conflate - see this module's
                        // own doc comment): `id_conflict_policy` governs a
                        // workflow *currently running* under this id -
                        // `UseExisting` makes a redelivered Start that
                        // raced ahead of its own ack attach to that run
                        // instead of erroring. `id_reuse_policy` governs
                        // one that has already *closed* under this id -
                        // `RejectDuplicate` (rather than the default
                        // `AllowDuplicate`) is what stops a Start
                        // redelivered *after* the original run already
                        // finished from creating a second, independent
                        // execution: the whole reason this bridge's own
                        // correlation id is deterministic is that a given
                        // business entity gets exactly one workflow
                        // execution, ever, not one at a time. The
                        // `AlreadyStarted` this produces in that case is
                        // caught just below and treated as the success it
                        // actually is.
                        .id_conflict_policy(WorkflowIdConflictPolicy::UseExisting)
                        .id_reuse_policy(WorkflowIdReusePolicy::RejectDuplicate)
                        .build(),
                )
                .await;
            match result {
                Ok(_) => {}
                Err(WorkflowStartError::AlreadyStarted { .. }) => {
                    // Not an error from this bridge's own point of view:
                    // a workflow already exists under this id (running,
                    // via `id_conflict_policy` above, or already closed,
                    // via `id_reuse_policy` above) - either way "ensure a
                    // workflow exists for this business entity" already
                    // holds, which is all a `Start` action ever promised.
                }
                Err(e) => return Err(e.into()),
            }
        }
    }
    Ok(())
}

/// One fetch-dispatch-ack cycle for a single [`EventTypeMapping`] -
/// `run` (below) is just this in a loop. Exposed separately so it can be
/// driven directly in tests without needing to interrupt a running
/// loop. Returns how many events were served this cycle (0 when the
/// mapping's own read cursor is already caught up) - not how many
/// dispatched successfully, since a `NoCorrelationTag` skip is still a
/// served, acknowledged event.
///
/// A failed dispatch drops what this call was served: calling it in a
/// loop of your own after an error waits out the consume's checkout
/// lease (5 minutes by default) before those events come back. [`run`]
/// keeps them and retries them next cycle - use it for a long-running
/// bridge (docs/architecture.md §99).
pub async fn poll_once(
    http: &reqwest::Client,
    skilj_base_url: &str,
    temporal: &Client,
    bounded_context: &str,
    mapping: &EventTypeMapping,
) -> Result<usize, BridgeError> {
    poll_with_pending(
        http,
        skilj_base_url,
        temporal,
        bounded_context,
        mapping,
        &mut Pending::default(),
        None,
    )
    .await
}

/// Contiguous handled events at the head of a mapping's consumed page that
/// have not yet been acknowledged together.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct UnackedRun {
    head: i64,
    last: i64,
    count: usize,
}

/// One mapping's events served but not yet acknowledged, any contiguous
/// handled run waiting to be acknowledged together, and the database epoch
/// they were served in - sent back with each acknowledgement
/// (docs/architecture.md §176, §280).
#[derive(Default)]
struct Pending {
    events: std::collections::VecDeque<ConsumedEvent>,
    unacked: Option<UnackedRun>,
    epoch: Option<String>,
}

/// The retry state of the event at the front of one mapping's pending
/// queue (docs/architecture.md §147): which event it is, how often its
/// dispatch has failed, since when, and when it may be tried again. The
/// same shape as `skilj_kafka::OutboundRetryState`.
#[derive(Debug, Clone, Copy)]
struct HeadRetryState {
    sequence: i64,
    attempt: u32,
    first_failed_at: std::time::Instant,
    next_attempt_at: std::time::Instant,
}

/// Computes the next failure attempt count and `first_failed_at` timestamp
/// for `sequence`, saturating at `u32::MAX`.
fn next_attempt(
    state: Option<&HeadRetryState>,
    sequence: i64,
    now: std::time::Instant,
) -> (u32, std::time::Instant) {
    match state {
        Some(s) if s.sequence == sequence => (s.attempt.saturating_add(1), s.first_failed_at),
        _ => (1, now),
    }
}

/// Computes the next retry deadline from `now` and `backoff` without
/// panicking on extreme durations or platform `Instant` bounds.
///
/// Caps `backoff` via [`skilj_retry::cap_wait`] (30 years, matching Tokio's
/// internal `far_future` bound). If a platform's `Instant` range rejects that
/// offset, steps down through conservative day/hour/minute/second fallbacks
/// before returning `now` rather than collapsing straight to an immediate
/// retry.
fn next_retry_deadline(
    now: std::time::Instant,
    backoff: std::time::Duration,
) -> std::time::Instant {
    let wait = skilj_retry::cap_wait(backoff);
    if let Some(deadline) = now.checked_add(wait) {
        return deadline;
    }
    for secs in [86_400_u64, 3_600, 60, 1] {
        let fallback = std::time::Duration::from_secs(secs).min(wait);
        if let Some(deadline) = now.checked_add(fallback) {
            return deadline;
        }
    }
    now
}

trait EventDispatcher {
    async fn dispatch(
        &mut self,
        workflow_id: &str,
        action: &MappingAction,
        event: &ConsumedEvent,
        bounded_context: &str,
    ) -> Result<(), BridgeError>;
}

struct TemporalDispatcher<'a>(&'a Client);

impl EventDispatcher for TemporalDispatcher<'_> {
    async fn dispatch(
        &mut self,
        workflow_id: &str,
        action: &MappingAction,
        event: &ConsumedEvent,
        bounded_context: &str,
    ) -> Result<(), BridgeError> {
        dispatch(self.0, workflow_id, action, event, bounded_context).await
    }
}

/// Whether skilj refused an acknowledgement because another consumer sharing
/// the read token already advanced the read cursor past `sequence`
/// (`409 acknowledgement_regresses`, docs/architecture.md §75, §280).
fn is_acknowledgement_regresses(error: &skilj_bridge::SkiljError) -> bool {
    match error {
        skilj_bridge::SkiljError::SkiljStatus { status, body } => {
            *status == reqwest::StatusCode::CONFLICT
                && serde_json::from_str::<serde_json::Value>(body)
                    .ok()
                    .and_then(|value| value.get("code")?.as_str().map(str::to_string))
                    .as_deref()
                    == Some("acknowledgement_regresses")
        }
        _ => false,
    }
}

/// Flushes `pending.unacked` with a single `POST /v1/events/consume/ack`.
///
/// Returns `Ok(true)` when there was nothing to flush or the acknowledgement
/// succeeded. Returns `Ok(false)` on `409 epoch_changed` or
/// `409 acknowledgement_regresses` after clearing `pending` and `retry_state`.
/// Other errors leave `pending` and `retry_state` intact so the next cycle
/// retries only the acknowledgement without re-dispatching already-handled
/// events or charging `HeadRetryState`.
async fn flush_unacked(
    http: &reqwest::Client,
    skilj_base_url: &str,
    mapping: &EventTypeMapping,
    pending: &mut Pending,
    retry_state: Option<&mut Option<HeadRetryState>>,
    worked_through: &mut usize,
) -> Result<bool, BridgeError> {
    let Some(run) = pending.unacked else {
        return Ok(true);
    };
    match skilj_bridge::ack(
        http,
        skilj_base_url,
        &mapping.credential,
        run.last,
        pending.epoch.as_deref(),
    )
    .await
    {
        Ok(()) => {
            *worked_through += run.count;
            pending.unacked = None;
            if pending.events.is_empty() {
                pending.epoch = None;
            }
            Ok(true)
        }
        // docs/architecture.md §176: served before a failover or restore.
        // The rest of the batch is stale too; the next consume serves from
        // the read cursor as the new history has it - nothing skipped there,
        // at-least-once as before.
        Err(e) if e.is_epoch_changed() => {
            tracing::error!(
                event_type = %mapping.event_type,
                first_sequence = run.head,
                last_sequence = run.last,
                error = %e,
                "the database's epoch changed (a failover or restore) since these events \
                 were consumed - dropping them unacknowledged and consuming again. Workflows \
                 already started or signalled from them may refer to events that no longer \
                 exist"
            );
            pending.events.clear();
            pending.unacked = None;
            pending.epoch = None;
            if let Some(state) = retry_state {
                *state = None;
            }
            Ok(false)
        }
        // docs/architecture.md §75, §280: another consumer sharing this read
        // token received an overlapping batch after `read_cursor_checkout_lease`
        // expired and already acknowledged past `run.last`. Retrying this
        // stale acknowledgement can never succeed, so drop the superseded
        // batch and resync from the shared read cursor on the next consume.
        Err(e) if is_acknowledgement_regresses(&e) => {
            tracing::warn!(
                event_type = %mapping.event_type,
                first_sequence = run.head,
                last_sequence = run.last,
                error = %e,
                "another consumer already acknowledged past this batch after its checkout \
                 lease expired - dropping the superseded batch and consuming again from the \
                 shared read cursor"
            );
            pending.events.clear();
            pending.unacked = None;
            pending.epoch = None;
            if let Some(state) = retry_state {
                *state = None;
            }
            Ok(false)
        }
        Err(e) => Err(e.into()),
    }
}

/// [`poll_once`] with a buffer of events already served but not yet
/// acknowledged (docs/architecture.md §99). A manual-ack consume claims
/// what it serves for `read_cursor_checkout_lease` (five minutes by
/// default): until that runs out, or the events are acknowledged, the same
/// token's next consume is served *nothing*, so that two bridge instances
/// sharing a token never both get them. So a caller whose dispatch fails
/// must keep the events and retry them itself - consuming again would
/// wait out the lease. When `pending` is empty this consumes into it;
/// either way it dispatches from the front and coalesces contiguous
/// handled events (successful dispatches, `NoCorrelationTag` skips, and
/// events skipped once a bounded `RetryPolicy` is exhausted) into a
/// single `POST /v1/events/consume/ack` at the end of `pending.events` and
/// ahead of a non-exhausted dispatch failure or backoff boundary
/// (docs/architecture.md §280). Coalescing holds the checkout lease across
/// the full page's dispatch rather than a single event; if a slow page
/// outlasts the lease and a second consumer sharing the token processes
/// overlapping events and advances the cursor, Temporal deduplicates the
/// redelivered `Start` (`UseExisting`/`RejectDuplicate`) and `Signal`
/// (`request_id`) calls, and a `409 acknowledgement_regresses` reply clears
/// `pending` and `HeadRetryState` so the lagging consumer resyncs instead
/// of wedging. A transient acknowledgement failure leaves
/// `pending.unacked`, any remaining `pending.events`, and `pending.epoch`
/// intact without re-dispatching handled events or charging
/// `HeadRetryState`; a `409 epoch_changed` clears `pending` and
/// `HeadRetryState` without acknowledging again and returns
/// `Ok(worked_through)`.
///
/// With `retry`, a failed dispatch is counted against the event at the
/// front (docs/architecture.md §147): once the policy is exhausted the
/// event is logged, included in the coalesced acknowledgement, and
/// skipped, rather than blocking every event behind it forever - a
/// `Signal` for a workflow that has already completed fails the same way
/// on every attempt.
async fn poll_with_pending(
    http: &reqwest::Client,
    skilj_base_url: &str,
    temporal: &Client,
    bounded_context: &str,
    mapping: &EventTypeMapping,
    pending: &mut Pending,
    retry: Option<(&skilj_retry::RetryPolicy, &mut Option<HeadRetryState>)>,
) -> Result<usize, BridgeError> {
    poll_with_pending_using(
        http,
        skilj_base_url,
        bounded_context,
        mapping,
        pending,
        retry,
        &mut TemporalDispatcher(temporal),
    )
    .await
}

async fn poll_with_pending_using(
    http: &reqwest::Client,
    skilj_base_url: &str,
    bounded_context: &str,
    mapping: &EventTypeMapping,
    pending: &mut Pending,
    mut retry: Option<(&skilj_retry::RetryPolicy, &mut Option<HeadRetryState>)>,
    dispatcher: &mut impl EventDispatcher,
) -> Result<usize, BridgeError> {
    let mut worked_through = 0;
    if pending.unacked.is_some() {
        let flushed_was_tail = pending.events.is_empty();
        let retry_state = retry.as_mut().map(|(_, state)| &mut **state);
        if !flush_unacked(
            http,
            skilj_base_url,
            mapping,
            pending,
            retry_state,
            &mut worked_through,
        )
        .await?
        {
            return Ok(worked_through);
        }
        if flushed_was_tail {
            return Ok(worked_through);
        }
    }

    if pending.events.is_empty() {
        let consumed = skilj_bridge::consume(
            http,
            skilj_base_url,
            &mapping.credential,
            &mapping.event_type,
        )
        .await?;
        pending.events = consumed
            .events
            .into_iter()
            .map(ConsumedEvent::from)
            .collect();
        pending.epoch = if pending.events.is_empty() {
            None
        } else {
            consumed.epoch
        };
    }

    while let Some(event) = pending.events.front() {
        let sequence = event.sequence;
        let event_type = event.event_type.as_str();
        match correlation_workflow_id(bounded_context, &mapping.correlation_tag_key, &event.tags) {
            Some(workflow_id) => {
                let dispatched = dispatcher
                    .dispatch(&workflow_id, &mapping.action, event, bounded_context)
                    .await;
                match (dispatched, retry.as_mut()) {
                    (Ok(()), Some((_, state))) => {
                        **state = None;
                    }
                    (Ok(()), None) => {}
                    (Err(e), None) => {
                        if !flush_unacked(
                            http,
                            skilj_base_url,
                            mapping,
                            pending,
                            None,
                            &mut worked_through,
                        )
                        .await?
                        {
                            return Ok(worked_through);
                        }
                        return Err(e);
                    }
                    (Err(e), Some((policy, state))) => {
                        let now = std::time::Instant::now();
                        let (attempt, first_failed_at) =
                            next_attempt(state.as_ref(), sequence, now);
                        if !policy.is_exhausted(attempt, now - first_failed_at) {
                            if !flush_unacked(
                                http,
                                skilj_base_url,
                                mapping,
                                pending,
                                Some(&mut **state),
                                &mut worked_through,
                            )
                            .await?
                            {
                                return Ok(worked_through);
                            }
                            **state = Some(HeadRetryState {
                                sequence,
                                attempt,
                                first_failed_at,
                                next_attempt_at: next_retry_deadline(
                                    now,
                                    policy.next_backoff(attempt),
                                ),
                            });
                            return Err(e);
                        }
                        tracing::error!(
                            event_type = %event_type,
                            sequence,
                            attempt,
                            error = %e,
                            "giving up on this event after repeated failures - skipping it \
                             (acknowledging it without it ever reaching Temporal) so the events \
                             behind it aren't blocked forever"
                        );
                        **state = None;
                    }
                }
            }
            None => {
                let error = BridgeError::NoCorrelationTag {
                    sequence,
                    event_type: event_type.to_string(),
                    tag_key: mapping.correlation_tag_key.clone(),
                };
                tracing::warn!(
                    "{error} - acknowledging it anyway, since retrying can never produce a \
                     value the event itself never carried"
                );
            }
        }
        pending.events.pop_front();
        match &mut pending.unacked {
            Some(run) => {
                run.last = sequence;
                run.count += 1;
            }
            None => {
                pending.unacked = Some(UnackedRun {
                    head: sequence,
                    last: sequence,
                    count: 1,
                });
            }
        }
    }

    let retry_state = retry.as_mut().map(|(_, state)| &mut **state);
    flush_unacked(
        http,
        skilj_base_url,
        mapping,
        pending,
        retry_state,
        &mut worked_through,
    )
    .await?;
    Ok(worked_through)
}

/// Runs [`poll_once`] forever, one mapping at a time in the order given,
/// sleeping `poll_interval` between cycles that served nothing. Never
/// returns: a transient failure (a network blip against skilj or
/// Temporal, either one briefly unreachable) is logged and retried after
/// `poll_interval`, not propagated - the one thing this function exists
/// to guarantee over calling [`poll_once`] directly is that one bad
/// cycle doesn't silently end the loop. A real deployment runs one
/// [`EventTypeMapping`] per task (`tokio::spawn`) rather than calling
/// this with more than one mapping serially - exposed this way (a plain
/// `&[EventTypeMapping]`, not pre-spawned) so the caller's own process
/// decides that, the same "caller's own responsibility" register the
/// rest of this crate already uses.
///
/// This is also what makes a `Signal` mapping racing ahead of its own
/// correlated `Start` mapping (both polled independently, backlog
/// catch-up or ordinary latency skew can deliver `PaymentConfirmed`
/// before `OrderPlaced` finishes being dispatched) self-healing rather
/// than a permanently stuck event: the failed cycle retries next
/// `poll_interval`, by which point the `Start` has ordinarily already
/// landed. `signal_with_start_workflow` (atomically starting-if-absent
/// and signaling in one call) was considered instead of relying on this
/// retry - and rejected: it would need fabricating the workflow's own
/// starting input from whichever event's payload lost the race, `Start`
/// or `Signal`, silently starting the workflow from the wrong shape
/// when the race actually happens, which is worse than a delayed but
/// correct signal.
pub async fn run(
    skilj_base_url: &str,
    temporal: &Client,
    bounded_context: &str,
    mappings: &[EventTypeMapping],
    poll_interval: Duration,
) -> ! {
    run_until(
        skilj_base_url,
        temporal,
        bounded_context,
        mappings,
        poll_interval,
        std::future::pending(),
    )
    .await;
    unreachable!("run_until only returns once `stop` resolves, and `pending()` never does")
}

/// [`run`] until `stop` resolves (docs/architecture.md §129): the cycle in
/// progress - an event being started or signaled - completes, then this
/// returns, instead of the task being aborted mid-dispatch. `stop` is
/// raced only against the idle sleep between cycles and checked after
/// each cycle. Events served but not yet acknowledged when it returns come
/// back after the consume lease, as they would after a crash.
///
/// Retries a failed dispatch every `poll_interval`, forever - see
/// [`run_until_with_retry`] for a policy that gives up on an event.
pub async fn run_until(
    skilj_base_url: &str,
    temporal: &Client,
    bounded_context: &str,
    mappings: &[EventTypeMapping],
    poll_interval: Duration,
    stop: impl std::future::Future<Output = ()>,
) {
    run_until_with_retry(
        skilj_base_url,
        temporal,
        bounded_context,
        mappings,
        poll_interval,
        &skilj_retry::RetryPolicy::unbounded(poll_interval, 1.0, poll_interval),
        stop,
    )
    .await;
}

/// [`run`] with a `retry_policy` for failed dispatches
/// (docs/architecture.md §147) - the shape the Kafka/AMQP/NATS outbound
/// loops already take. An event whose dispatch keeps failing is retried
/// with the policy's backoff, and once the policy is exhausted it is
/// logged, acknowledged and skipped, so the events behind it aren't held
/// up forever. `RetryPolicy::unbounded` never skips; [`run`] is this with
/// an unbounded policy backing off by `poll_interval`.
pub async fn run_with_retry(
    skilj_base_url: &str,
    temporal: &Client,
    bounded_context: &str,
    mappings: &[EventTypeMapping],
    poll_interval: Duration,
    retry_policy: &skilj_retry::RetryPolicy,
) -> ! {
    run_until_with_retry(
        skilj_base_url,
        temporal,
        bounded_context,
        mappings,
        poll_interval,
        retry_policy,
        std::future::pending(),
    )
    .await;
    unreachable!(
        "run_until_with_retry only returns once `stop` resolves, and `pending()` never does"
    )
}

/// [`run_with_retry`] until `stop` resolves - see [`run_until`].
pub async fn run_until_with_retry(
    skilj_base_url: &str,
    temporal: &Client,
    bounded_context: &str,
    mappings: &[EventTypeMapping],
    poll_interval: Duration,
    retry_policy: &skilj_retry::RetryPolicy,
    stop: impl std::future::Future<Output = ()>,
) {
    let mut stop = std::pin::pin!(stop);
    let http = http_client();
    // Per mapping, what it was served but hasn't acknowledged yet - kept
    // across cycles so a failed dispatch is retried next cycle rather
    // than waiting out the consume lease (docs/architecture.md §99) - and
    // the retry state of the event at its front (§147).
    let mut pending: Vec<Pending> = mappings.iter().map(|_| Pending::default()).collect();
    let mut retry_states: Vec<Option<HeadRetryState>> = vec![None; mappings.len()];
    loop {
        let mut served_any = false;
        for ((mapping, pending), retry_state) in mappings
            .iter()
            .zip(pending.iter_mut())
            .zip(retry_states.iter_mut())
        {
            // A failing event waits out its backoff; the other mappings
            // don't wait with it.
            if retry_state.is_some_and(|s| std::time::Instant::now() < s.next_attempt_at) {
                continue;
            }
            match poll_with_pending(
                &http,
                skilj_base_url,
                temporal,
                bounded_context,
                mapping,
                pending,
                Some((retry_policy, retry_state)),
            )
            .await
            {
                Ok(served) => served_any |= served > 0,
                Err(e) => {
                    tracing::error!(
                        event_type = %mapping.event_type,
                        "poll cycle failed, retrying: {e}"
                    );
                }
            }
        }
        let idle = if served_any {
            Duration::ZERO
        } else {
            poll_interval
        };
        tokio::select! {
            biased;
            () = &mut stop => return,
            () = tokio::time::sleep(idle) => {}
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn tag(key: &str, value: &str) -> Tag {
        Tag {
            key: key.to_string(),
            value: Some(value.to_string()),
        }
    }

    #[test]
    fn derives_the_fixed_convention_from_the_matching_tag() {
        let tags = vec![tag("company", "acme"), tag("order", "o-1")];
        assert_eq!(
            correlation_workflow_id("orders", "order", &tags),
            Some("orders:order:o-1".to_string())
        );
    }

    #[test]
    fn returns_none_when_the_tag_key_is_entirely_absent() {
        let tags = vec![tag("company", "acme")];
        assert_eq!(correlation_workflow_id("orders", "order", &tags), None);
    }

    #[test]
    fn returns_none_when_the_tag_is_present_but_its_value_is_null() {
        let tags = vec![Tag {
            key: "order".to_string(),
            value: None,
        }];
        assert_eq!(correlation_workflow_id("orders", "order", &tags), None);
    }

    #[test]
    fn the_same_tag_key_in_a_different_bounded_context_derives_a_different_id() {
        let tags = vec![tag("order", "o-1")];
        let a = correlation_workflow_id("orders", "order", &tags).unwrap();
        let b = correlation_workflow_id("returns", "order", &tags).unwrap();
        assert_ne!(a, b, "bounded_context must be part of the derived id");
    }

    #[test]
    fn signal_request_id_is_stable_across_a_simulated_redelivery() {
        // The whole point: the same event redelivered (same sequence)
        // derives the identical request_id, so Temporal's own dedup
        // sees it as the same signal, not two.
        let first = signal_request_id("orders", "PaymentConfirmed", 42);
        let redelivered = signal_request_id("orders", "PaymentConfirmed", 42);
        assert_eq!(first, redelivered);
    }

    #[test]
    fn signal_request_id_differs_for_a_different_event() {
        let a = signal_request_id("orders", "PaymentConfirmed", 42);
        let b = signal_request_id("orders", "PaymentConfirmed", 43);
        assert_ne!(a, b);
    }

    mod ack_coalescing {
        use super::*;
        use axum::extract::State;
        use axum::http::StatusCode;
        use axum::routing::{get, post};
        use axum::{Json, Router};
        use serde_json::{json, Value};
        use std::collections::VecDeque;
        use std::sync::atomic::{AtomicUsize, Ordering};
        use std::sync::{Arc, Mutex};

        type ConsumePage = (Option<String>, Vec<Value>);
        type AckAttempt = (i64, Option<String>);

        #[derive(Clone, Default)]
        struct MockState {
            consumes: Arc<AtomicUsize>,
            consume_pages: Arc<Mutex<VecDeque<ConsumePage>>>,
            ack_responses: Arc<Mutex<VecDeque<(StatusCode, Value)>>>,
            ack_attempts: Arc<Mutex<Vec<AckAttempt>>>,
        }

        async fn consume_handler(State(state): State<MockState>) -> Json<Value> {
            state.consumes.fetch_add(1, Ordering::SeqCst);
            let (epoch, events) = state
                .consume_pages
                .lock()
                .unwrap()
                .pop_front()
                .unwrap_or((None, Vec::new()));
            Json(json!({
                "events": events,
                "eventTypeName": "PaymentConfirmed",
                "epoch": epoch,
            }))
        }

        async fn ack_handler(
            State(state): State<MockState>,
            Json(body): Json<Value>,
        ) -> (StatusCode, Json<Value>) {
            let sequence = body["sequence"].as_i64().expect("sequence");
            let epoch = body["epoch"].as_str().map(str::to_string);
            state.ack_attempts.lock().unwrap().push((sequence, epoch));
            let (status, payload) = state
                .ack_responses
                .lock()
                .unwrap()
                .pop_front()
                .unwrap_or((StatusCode::OK, json!({})));
            (status, Json(payload))
        }

        async fn serve_mock(state: MockState) -> String {
            let app = Router::new()
                .route("/v1/events/consume", get(consume_handler))
                .route("/v1/events/consume/ack", post(ack_handler))
                .with_state(state);
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let addr = listener.local_addr().unwrap();
            tokio::spawn(async move {
                axum::serve(listener, app).await.unwrap();
            });
            format!("http://{addr}")
        }

        fn event_json(sequence: i64, order: &str) -> Value {
            json!({
                "sequence": sequence,
                "eventType": "PaymentConfirmed",
                "payload": { "order": order },
                "tags": [{ "key": "order", "value": order }],
            })
        }

        fn mapping() -> EventTypeMapping {
            EventTypeMapping {
                event_type: "PaymentConfirmed".to_string(),
                credential: "tok.secret".to_string(),
                correlation_tag_key: "order".to_string(),
                action: MappingAction::Signal {
                    signal_name: "paid".to_string(),
                },
            }
        }

        struct ScriptedDispatcher {
            count: Arc<AtomicUsize>,
            dispatched: Arc<Mutex<Vec<i64>>>,
            failures: VecDeque<(i64, StatusCode)>,
        }

        impl ScriptedDispatcher {
            fn ok_all() -> Self {
                Self {
                    count: Arc::new(AtomicUsize::new(0)),
                    dispatched: Arc::new(Mutex::new(Vec::new())),
                    failures: VecDeque::new(),
                }
            }

            fn with_failures(failures: impl IntoIterator<Item = (i64, StatusCode)>) -> Self {
                Self {
                    count: Arc::new(AtomicUsize::new(0)),
                    dispatched: Arc::new(Mutex::new(Vec::new())),
                    failures: failures.into_iter().collect(),
                }
            }
        }

        impl EventDispatcher for ScriptedDispatcher {
            async fn dispatch(
                &mut self,
                _workflow_id: &str,
                _action: &MappingAction,
                event: &ConsumedEvent,
                _bounded_context: &str,
            ) -> Result<(), BridgeError> {
                self.count.fetch_add(1, Ordering::SeqCst);
                self.dispatched.lock().unwrap().push(event.sequence);
                if self
                    .failures
                    .front()
                    .is_some_and(|(seq, _)| *seq == event.sequence)
                {
                    let (_, status) = self.failures.pop_front().unwrap();
                    return Err(BridgeError::SkiljStatus {
                        status,
                        body: "simulated dispatch failure".to_string(),
                    });
                }
                Ok(())
            }
        }

        fn pending_sequences(pending: &Pending) -> Vec<i64> {
            pending.events.iter().map(|e| e.sequence).collect()
        }

        #[tokio::test]
        async fn end_of_page_transient_ack_retry_does_not_redispatch_or_charge_retry_state() {
            let state = MockState::default();
            state.consume_pages.lock().unwrap().push_back((
                Some("epoch-1".to_string()),
                vec![
                    event_json(1, "o-1"),
                    event_json(2, "o-2"),
                    event_json(3, "o-3"),
                ],
            ));
            state.ack_responses.lock().unwrap().push_back((
                StatusCode::INTERNAL_SERVER_ERROR,
                json!({ "code": "internal" }),
            ));
            let base_url = serve_mock(state.clone()).await;
            let http = reqwest::Client::new();
            let mapping = mapping();
            let policy = skilj_retry::RetryPolicy::bounded(
                Duration::from_secs(60),
                1.0,
                Duration::from_secs(60),
                2,
            );
            let mut pending = Pending::default();
            let mut retry_state = None;
            let mut dispatcher = ScriptedDispatcher::ok_all();
            let count = dispatcher.count.clone();

            let err = poll_with_pending_using(
                &http,
                &base_url,
                "orders",
                &mapping,
                &mut pending,
                Some((&policy, &mut retry_state)),
                &mut dispatcher,
            )
            .await
            .expect_err("transient ack 500 must be returned");
            assert!(matches!(
                err,
                BridgeError::SkiljStatus {
                    status: reqwest::StatusCode::INTERNAL_SERVER_ERROR,
                    ..
                }
            ));
            assert_eq!(count.load(Ordering::SeqCst), 3);
            assert_eq!(state.consumes.load(Ordering::SeqCst), 1);
            assert!(retry_state.is_none());
            assert!(pending.events.is_empty());
            assert_eq!(
                pending.unacked,
                Some(UnackedRun {
                    head: 1,
                    last: 3,
                    count: 3,
                })
            );
            assert_eq!(pending.epoch.as_deref(), Some("epoch-1"));

            let worked = poll_with_pending_using(
                &http,
                &base_url,
                "orders",
                &mapping,
                &mut pending,
                Some((&policy, &mut retry_state)),
                &mut dispatcher,
            )
            .await
            .expect("retry must flush retained tail ack");
            assert_eq!(worked, 3);
            assert_eq!(count.load(Ordering::SeqCst), 3);
            assert_eq!(state.consumes.load(Ordering::SeqCst), 1);
            assert!(retry_state.is_none());
            assert!(pending.events.is_empty());
            assert_eq!(pending.unacked, None);
            assert_eq!(pending.epoch, None);
            assert_eq!(
                state.ack_attempts.lock().unwrap().as_slice(),
                &[
                    (3, Some("epoch-1".to_string())),
                    (3, Some("epoch-1".to_string())),
                ]
            );
        }

        #[tokio::test]
        async fn mid_page_transient_ack_retry_retains_state_and_does_not_double_ack() {
            let state = MockState::default();
            state.consume_pages.lock().unwrap().push_back((
                Some("epoch-1".to_string()),
                vec![
                    event_json(1, "o-1"),
                    event_json(2, "o-2"),
                    event_json(3, "o-3"),
                    event_json(4, "o-4"),
                ],
            ));
            state.ack_responses.lock().unwrap().push_back((
                StatusCode::INTERNAL_SERVER_ERROR,
                json!({ "code": "internal" }),
            ));
            let base_url = serve_mock(state.clone()).await;
            let http = reqwest::Client::new();
            let mapping = mapping();
            let policy = skilj_retry::RetryPolicy::bounded(
                Duration::from_secs(60),
                1.0,
                Duration::from_secs(60),
                3,
            );
            let mut pending = Pending::default();
            let mut retry_state = None;
            let mut dispatcher = ScriptedDispatcher::with_failures([
                (3, StatusCode::SERVICE_UNAVAILABLE),
                (3, StatusCode::SERVICE_UNAVAILABLE),
                (3, StatusCode::SERVICE_UNAVAILABLE),
            ]);
            let dispatched = dispatcher.dispatched.clone();

            // Cycle 1: 1 and 2 succeed, 3 fails dispatch, flush ack(2) fails 500.
            let err = poll_with_pending_using(
                &http,
                &base_url,
                "orders",
                &mapping,
                &mut pending,
                Some((&policy, &mut retry_state)),
                &mut dispatcher,
            )
            .await
            .expect_err("mid-page transient ack failure must return 500");
            assert!(matches!(
                err,
                BridgeError::SkiljStatus {
                    status: reqwest::StatusCode::INTERNAL_SERVER_ERROR,
                    ..
                }
            ));
            assert_eq!(dispatched.lock().unwrap().as_slice(), &[1, 2, 3]);
            assert!(
                retry_state.is_none(),
                "ack failure must not charge HeadRetryState"
            );
            assert_eq!(pending_sequences(&pending), vec![3, 4]);
            assert_eq!(
                pending.unacked,
                Some(UnackedRun {
                    head: 1,
                    last: 2,
                    count: 2,
                })
            );
            assert_eq!(pending.epoch.as_deref(), Some("epoch-1"));

            // Cycle 2: ack(2) succeeds, 3 fails again (attempt 1); ack(2) is not sent again.
            let err = poll_with_pending_using(
                &http,
                &base_url,
                "orders",
                &mapping,
                &mut pending,
                Some((&policy, &mut retry_state)),
                &mut dispatcher,
            )
            .await
            .expect_err("dispatch failure on event 3 must surface");
            assert!(matches!(
                err,
                BridgeError::SkiljStatus {
                    status: reqwest::StatusCode::SERVICE_UNAVAILABLE,
                    ..
                }
            ));
            assert_eq!(dispatched.lock().unwrap().as_slice(), &[1, 2, 3, 3]);
            assert_eq!(pending_sequences(&pending), vec![3, 4]);
            assert_eq!(pending.unacked, None);
            assert_eq!(pending.epoch.as_deref(), Some("epoch-1"));
            let first_state = retry_state.expect("HeadRetryState must record attempt 1 for seq 3");
            assert_eq!(first_state.sequence, 3);
            assert_eq!(first_state.attempt, 1);
            assert!(
                first_state.next_attempt_at
                    >= first_state.first_failed_at + Duration::from_secs(60)
            );
            assert_eq!(
                state.ack_attempts.lock().unwrap().as_slice(),
                &[
                    (2, Some("epoch-1".to_string())),
                    (2, Some("epoch-1".to_string())),
                ]
            );

            // Cycle 3: 3 fails again (attempt 2); preserves first_failed_at and sends no ack.
            let _ = poll_with_pending_using(
                &http,
                &base_url,
                "orders",
                &mapping,
                &mut pending,
                Some((&policy, &mut retry_state)),
                &mut dispatcher,
            )
            .await
            .expect_err("second dispatch failure on event 3 must surface");
            let second_state = retry_state.expect("HeadRetryState must remain set");
            assert_eq!(second_state.sequence, 3);
            assert_eq!(second_state.attempt, 2);
            assert_eq!(second_state.first_failed_at, first_state.first_failed_at);
            assert_eq!(state.ack_attempts.lock().unwrap().len(), 2);

            // Cycle 4: 3 succeeds, 4 succeeds -> single ack(4), events 1 and 2 never re-dispatched.
            let worked = poll_with_pending_using(
                &http,
                &base_url,
                "orders",
                &mapping,
                &mut pending,
                Some((&policy, &mut retry_state)),
                &mut dispatcher,
            )
            .await
            .expect("final retry must succeed");
            assert_eq!(worked, 2);
            assert_eq!(
                dispatched.lock().unwrap().as_slice(),
                &[1, 2, 3, 3, 3, 3, 4]
            );
            assert_eq!(state.consumes.load(Ordering::SeqCst), 1);
            assert!(retry_state.is_none());
            assert!(pending.events.is_empty());
            assert_eq!(pending.unacked, None);
            assert_eq!(pending.epoch, None);
            assert_eq!(
                state.ack_attempts.lock().unwrap().as_slice(),
                &[
                    (2, Some("epoch-1".to_string())),
                    (2, Some("epoch-1".to_string())),
                    (4, Some("epoch-1".to_string())),
                ]
            );
        }

        #[tokio::test]
        async fn mid_page_transient_ack_failure_with_retry_none_surfaces_ack_error() {
            let state = MockState::default();
            state.consume_pages.lock().unwrap().push_back((
                Some("epoch-1".to_string()),
                vec![event_json(1, "o-1"), event_json(2, "o-2")],
            ));
            state.ack_responses.lock().unwrap().push_back((
                StatusCode::INTERNAL_SERVER_ERROR,
                json!({ "code": "internal" }),
            ));
            let base_url = serve_mock(state.clone()).await;
            let http = reqwest::Client::new();
            let mapping = mapping();
            let mut pending = Pending::default();
            let mut dispatcher =
                ScriptedDispatcher::with_failures([(2, StatusCode::SERVICE_UNAVAILABLE)]);

            let err = poll_with_pending_using(
                &http,
                &base_url,
                "orders",
                &mapping,
                &mut pending,
                None,
                &mut dispatcher,
            )
            .await
            .expect_err("ack error must surface");
            assert!(matches!(
                err,
                BridgeError::SkiljStatus {
                    status: reqwest::StatusCode::INTERNAL_SERVER_ERROR,
                    ..
                }
            ));
            assert_eq!(pending_sequences(&pending), vec![2]);
            assert_eq!(
                pending.unacked,
                Some(UnackedRun {
                    head: 1,
                    last: 1,
                    count: 1,
                })
            );
        }

        #[tokio::test]
        async fn epoch_changed_on_end_of_page_ack_clears_pending_and_retry_state() {
            let state = MockState::default();
            state
                .ack_responses
                .lock()
                .unwrap()
                .push_back((StatusCode::CONFLICT, json!({ "code": "epoch_changed" })));
            let base_url = serve_mock(state.clone()).await;
            let http = reqwest::Client::new();
            let mapping = mapping();
            let policy = skilj_retry::RetryPolicy::bounded(
                Duration::from_secs(60),
                1.0,
                Duration::from_secs(60),
                2,
            );
            let now = std::time::Instant::now();
            let mut pending = Pending {
                events: VecDeque::new(),
                unacked: Some(UnackedRun {
                    head: 1,
                    last: 2,
                    count: 2,
                }),
                epoch: Some("epoch-1".to_string()),
            };
            let mut retry_state = Some(HeadRetryState {
                sequence: 99,
                attempt: 1,
                first_failed_at: now,
                next_attempt_at: now,
            });
            let mut dispatcher = ScriptedDispatcher::ok_all();
            let count = dispatcher.count.clone();

            let worked = poll_with_pending_using(
                &http,
                &base_url,
                "orders",
                &mapping,
                &mut pending,
                Some((&policy, &mut retry_state)),
                &mut dispatcher,
            )
            .await
            .expect("epoch_changed must return Ok(0)");
            assert_eq!(worked, 0);
            assert_eq!(count.load(Ordering::SeqCst), 0);
            assert_eq!(state.consumes.load(Ordering::SeqCst), 0);
            assert!(pending.events.is_empty());
            assert_eq!(pending.unacked, None);
            assert_eq!(pending.epoch, None);
            assert!(retry_state.is_none());
            assert_eq!(
                state.ack_attempts.lock().unwrap().as_slice(),
                &[(2, Some("epoch-1".to_string()))]
            );
        }

        #[tokio::test]
        async fn epoch_changed_on_mid_page_ack_clears_pending_and_retry_state() {
            let state = MockState::default();
            state.consume_pages.lock().unwrap().push_back((
                Some("epoch-1".to_string()),
                vec![
                    event_json(1, "o-1"),
                    event_json(2, "o-2"),
                    event_json(3, "o-3"),
                ],
            ));
            state
                .ack_responses
                .lock()
                .unwrap()
                .push_back((StatusCode::CONFLICT, json!({ "code": "epoch_changed" })));
            let base_url = serve_mock(state.clone()).await;
            let http = reqwest::Client::new();
            let mapping = mapping();
            let policy = skilj_retry::RetryPolicy::bounded(
                Duration::from_secs(60),
                1.0,
                Duration::from_secs(60),
                2,
            );
            let mut pending = Pending::default();
            let mut retry_state = None;
            let mut dispatcher =
                ScriptedDispatcher::with_failures([(2, StatusCode::SERVICE_UNAVAILABLE)]);

            let worked = poll_with_pending_using(
                &http,
                &base_url,
                "orders",
                &mapping,
                &mut pending,
                Some((&policy, &mut retry_state)),
                &mut dispatcher,
            )
            .await
            .expect("mid-page epoch_changed must return Ok(0)");
            assert_eq!(worked, 0);
            assert!(pending.events.is_empty());
            assert_eq!(pending.unacked, None);
            assert_eq!(pending.epoch, None);
            assert!(retry_state.is_none());
            assert_eq!(
                state.ack_attempts.lock().unwrap().as_slice(),
                &[(1, Some("epoch-1".to_string()))]
            );

            // Same behavior when retry is None.
            state.consume_pages.lock().unwrap().push_back((
                Some("epoch-2".to_string()),
                vec![event_json(10, "o-10"), event_json(11, "o-11")],
            ));
            state
                .ack_responses
                .lock()
                .unwrap()
                .push_back((StatusCode::CONFLICT, json!({ "code": "epoch_changed" })));
            let mut dispatcher =
                ScriptedDispatcher::with_failures([(11, StatusCode::SERVICE_UNAVAILABLE)]);
            let worked = poll_with_pending_using(
                &http,
                &base_url,
                "orders",
                &mapping,
                &mut pending,
                None,
                &mut dispatcher,
            )
            .await
            .expect("mid-page epoch_changed with retry=None must return Ok(0)");
            assert_eq!(worked, 0);
            assert!(pending.events.is_empty());
            assert_eq!(pending.unacked, None);
            assert_eq!(pending.epoch, None);
        }

        #[tokio::test]
        async fn exhausted_retry_skip_coalesces_for_max_attempts_1_and_2() {
            // max_attempts = 1: single coalesced ack at seq 3.
            let state = MockState::default();
            state.consume_pages.lock().unwrap().push_back((
                Some("epoch-1".to_string()),
                vec![
                    event_json(1, "o-1"),
                    event_json(2, "o-2"),
                    event_json(3, "o-3"),
                ],
            ));
            let base_url = serve_mock(state.clone()).await;
            let http = reqwest::Client::new();
            let mapping = mapping();
            let policy_1 = skilj_retry::RetryPolicy::bounded(
                Duration::from_secs(60),
                1.0,
                Duration::from_secs(60),
                1,
            );
            let mut pending = Pending::default();
            let mut retry_state = None;
            let mut dispatcher =
                ScriptedDispatcher::with_failures([(2, StatusCode::SERVICE_UNAVAILABLE)]);
            let worked = poll_with_pending_using(
                &http,
                &base_url,
                "orders",
                &mapping,
                &mut pending,
                Some((&policy_1, &mut retry_state)),
                &mut dispatcher,
            )
            .await
            .expect("max_attempts=1 must skip and coalesce");
            assert_eq!(worked, 3);
            assert!(retry_state.is_none());
            assert_eq!(
                state.ack_attempts.lock().unwrap().as_slice(),
                &[(3, Some("epoch-1".to_string()))]
            );

            // max_attempts = 2: flushes seq 1 before backoff, then coalesces exhausted seq 2 with seq 3.
            let state = MockState::default();
            state.consume_pages.lock().unwrap().push_back((
                Some("epoch-1".to_string()),
                vec![
                    event_json(1, "o-1"),
                    event_json(2, "o-2"),
                    event_json(3, "o-3"),
                ],
            ));
            let base_url = serve_mock(state.clone()).await;
            let policy_2 = skilj_retry::RetryPolicy::bounded(
                Duration::from_secs(60),
                1.0,
                Duration::from_secs(60),
                2,
            );
            let mut pending = Pending::default();
            let mut retry_state = None;
            let mut dispatcher = ScriptedDispatcher::with_failures([
                (2, StatusCode::SERVICE_UNAVAILABLE),
                (2, StatusCode::SERVICE_UNAVAILABLE),
            ]);
            let _ = poll_with_pending_using(
                &http,
                &base_url,
                "orders",
                &mapping,
                &mut pending,
                Some((&policy_2, &mut retry_state)),
                &mut dispatcher,
            )
            .await
            .expect_err("first failure enters backoff");
            assert_eq!(retry_state.expect("retry state set").attempt, 1);
            assert_eq!(
                state.ack_attempts.lock().unwrap().as_slice(),
                &[(1, Some("epoch-1".to_string()))]
            );

            let worked = poll_with_pending_using(
                &http,
                &base_url,
                "orders",
                &mapping,
                &mut pending,
                Some((&policy_2, &mut retry_state)),
                &mut dispatcher,
            )
            .await
            .expect("second failure exhausts and coalesces tail");
            assert_eq!(worked, 2);
            assert!(retry_state.is_none());
            assert_eq!(
                state.ack_attempts.lock().unwrap().as_slice(),
                &[
                    (1, Some("epoch-1".to_string())),
                    (3, Some("epoch-1".to_string())),
                ]
            );
        }

        #[tokio::test]
        async fn empty_page_clears_stale_epoch_and_sends_no_ack() {
            let state = MockState::default();
            state
                .consume_pages
                .lock()
                .unwrap()
                .push_back((Some("epoch-2".to_string()), Vec::new()));
            let base_url = serve_mock(state.clone()).await;
            let http = reqwest::Client::new();
            let mapping = mapping();
            let mut pending = Pending {
                events: VecDeque::new(),
                unacked: None,
                epoch: Some("stale-epoch".to_string()),
            };
            let mut dispatcher = ScriptedDispatcher::ok_all();
            let worked = poll_with_pending_using(
                &http,
                &base_url,
                "orders",
                &mapping,
                &mut pending,
                None,
                &mut dispatcher,
            )
            .await
            .expect("empty page must succeed");
            assert_eq!(worked, 0);
            assert_eq!(pending.epoch, None);
            assert!(state.ack_attempts.lock().unwrap().is_empty());
        }

        #[tokio::test]
        async fn none_epoch_is_passed_through_on_ack() {
            let state = MockState::default();
            state
                .consume_pages
                .lock()
                .unwrap()
                .push_back((None, vec![event_json(1, "o-1"), event_json(2, "o-2")]));
            let base_url = serve_mock(state.clone()).await;
            let http = reqwest::Client::new();
            let mapping = mapping();
            let mut pending = Pending::default();
            let mut dispatcher = ScriptedDispatcher::ok_all();
            let worked = poll_with_pending_using(
                &http,
                &base_url,
                "orders",
                &mapping,
                &mut pending,
                None,
                &mut dispatcher,
            )
            .await
            .expect("none epoch page must succeed");
            assert_eq!(worked, 2);
            assert_eq!(pending.epoch, None);
            assert_eq!(state.ack_attempts.lock().unwrap().as_slice(), &[(2, None)]);
        }

        #[tokio::test]
        async fn different_sequence_does_not_inherit_prior_head_retry_state() {
            let state = MockState::default();
            let base_url = serve_mock(state.clone()).await;
            let http = reqwest::Client::new();
            let mapping = mapping();
            let policy = skilj_retry::RetryPolicy::bounded(
                Duration::from_secs(60),
                1.0,
                Duration::from_secs(60),
                2,
            );
            let now = std::time::Instant::now();
            let earlier = now - Duration::from_secs(10);
            let mut pending = Pending {
                events: VecDeque::from([serde_json::from_value(event_json(2, "o-2")).unwrap()]),
                unacked: None,
                epoch: Some("epoch-1".to_string()),
            };
            let mut retry_state = Some(HeadRetryState {
                sequence: 1,
                attempt: 1,
                first_failed_at: earlier,
                next_attempt_at: now,
            });
            let mut dispatcher =
                ScriptedDispatcher::with_failures([(2, StatusCode::SERVICE_UNAVAILABLE)]);

            let err = poll_with_pending_using(
                &http,
                &base_url,
                "orders",
                &mapping,
                &mut pending,
                Some((&policy, &mut retry_state)),
                &mut dispatcher,
            )
            .await
            .expect_err("sequence 2 must fail on attempt 1 rather than exhausting");
            assert!(matches!(
                err,
                BridgeError::SkiljStatus {
                    status: reqwest::StatusCode::SERVICE_UNAVAILABLE,
                    ..
                }
            ));
            assert!(
                state.ack_attempts.lock().unwrap().is_empty(),
                "sequence 2 must not be skipped or acknowledged"
            );
            assert_eq!(pending_sequences(&pending), vec![2]);
            assert_eq!(pending.unacked, None);
            let updated = retry_state.expect("retry state must be reset for sequence 2");
            assert_eq!(updated.sequence, 2);
            assert_eq!(updated.attempt, 1);
            assert!(
                updated.first_failed_at > earlier,
                "new sequence must start a fresh first_failed_at window"
            );
        }

        #[tokio::test]
        async fn ok_dispatch_clears_prepopulated_head_retry_state() {
            let state = MockState::default();
            let base_url = serve_mock(state.clone()).await;
            let http = reqwest::Client::new();
            let mapping = mapping();
            let policy = skilj_retry::RetryPolicy::bounded(
                Duration::from_secs(60),
                1.0,
                Duration::from_secs(60),
                3,
            );
            let now = std::time::Instant::now();
            let mut pending = Pending {
                events: VecDeque::from([serde_json::from_value(event_json(2, "o-2")).unwrap()]),
                unacked: None,
                epoch: Some("epoch-1".to_string()),
            };
            let mut retry_state = Some(HeadRetryState {
                sequence: 2,
                attempt: 1,
                first_failed_at: now - Duration::from_secs(1),
                next_attempt_at: now,
            });
            let mut dispatcher = ScriptedDispatcher::ok_all();

            let worked = poll_with_pending_using(
                &http,
                &base_url,
                "orders",
                &mapping,
                &mut pending,
                Some((&policy, &mut retry_state)),
                &mut dispatcher,
            )
            .await
            .expect("ok dispatch must succeed");
            assert_eq!(worked, 1);
            assert!(retry_state.is_none());
            assert_eq!(
                state.ack_attempts.lock().unwrap().as_slice(),
                &[(2, Some("epoch-1".to_string()))]
            );
        }

        #[test]
        fn is_acknowledgement_regresses_matches_only_409_code() {
            let matching = skilj_bridge::SkiljError::SkiljStatus {
                status: reqwest::StatusCode::CONFLICT,
                body: r#"{"code":"acknowledgement_regresses"}"#.to_string(),
            };
            let epoch_changed = skilj_bridge::SkiljError::SkiljStatus {
                status: reqwest::StatusCode::CONFLICT,
                body: r#"{"code":"epoch_changed"}"#.to_string(),
            };
            let wrong_status = skilj_bridge::SkiljError::SkiljStatus {
                status: reqwest::StatusCode::INTERNAL_SERVER_ERROR,
                body: r#"{"code":"acknowledgement_regresses"}"#.to_string(),
            };
            let invalid_json = skilj_bridge::SkiljError::SkiljStatus {
                status: reqwest::StatusCode::CONFLICT,
                body: "not json".to_string(),
            };
            assert!(is_acknowledgement_regresses(&matching));
            assert!(!is_acknowledgement_regresses(&epoch_changed));
            assert!(!is_acknowledgement_regresses(&wrong_status));
            assert!(!is_acknowledgement_regresses(&invalid_json));
        }

        #[tokio::test]
        async fn acknowledgement_regresses_on_end_of_page_ack_clears_pending_and_retry_state() {
            let state = MockState::default();
            state.ack_responses.lock().unwrap().push_back((
                StatusCode::CONFLICT,
                json!({ "code": "acknowledgement_regresses" }),
            ));
            let base_url = serve_mock(state.clone()).await;
            let http = reqwest::Client::new();
            let mapping = mapping();
            let policy = skilj_retry::RetryPolicy::bounded(
                Duration::from_secs(60),
                1.0,
                Duration::from_secs(60),
                2,
            );
            let now = std::time::Instant::now();
            let mut pending = Pending {
                events: VecDeque::new(),
                unacked: Some(UnackedRun {
                    head: 1,
                    last: 2,
                    count: 2,
                }),
                epoch: Some("epoch-1".to_string()),
            };
            let mut retry_state = Some(HeadRetryState {
                sequence: 99,
                attempt: 1,
                first_failed_at: now,
                next_attempt_at: now,
            });
            let mut dispatcher = ScriptedDispatcher::ok_all();
            let count = dispatcher.count.clone();

            let worked = poll_with_pending_using(
                &http,
                &base_url,
                "orders",
                &mapping,
                &mut pending,
                Some((&policy, &mut retry_state)),
                &mut dispatcher,
            )
            .await
            .expect("acknowledgement_regresses must return Ok(0)");
            assert_eq!(worked, 0);
            assert_eq!(count.load(Ordering::SeqCst), 0);
            assert_eq!(state.consumes.load(Ordering::SeqCst), 0);
            assert!(pending.events.is_empty());
            assert_eq!(pending.unacked, None);
            assert_eq!(pending.epoch, None);
            assert!(retry_state.is_none());
            assert_eq!(
                state.ack_attempts.lock().unwrap().as_slice(),
                &[(2, Some("epoch-1".to_string()))]
            );
        }

        #[tokio::test]
        async fn acknowledgement_regresses_on_mid_page_ack_clears_pending_and_retry_state() {
            let state = MockState::default();
            state.consume_pages.lock().unwrap().push_back((
                Some("epoch-1".to_string()),
                vec![
                    event_json(1, "o-1"),
                    event_json(2, "o-2"),
                    event_json(3, "o-3"),
                ],
            ));
            state.ack_responses.lock().unwrap().push_back((
                StatusCode::CONFLICT,
                json!({ "code": "acknowledgement_regresses" }),
            ));
            let base_url = serve_mock(state.clone()).await;
            let http = reqwest::Client::new();
            let mapping = mapping();
            let policy = skilj_retry::RetryPolicy::bounded(
                Duration::from_secs(60),
                1.0,
                Duration::from_secs(60),
                2,
            );
            let mut pending = Pending::default();
            let mut retry_state = None;
            let mut dispatcher =
                ScriptedDispatcher::with_failures([(2, StatusCode::SERVICE_UNAVAILABLE)]);

            let worked = poll_with_pending_using(
                &http,
                &base_url,
                "orders",
                &mapping,
                &mut pending,
                Some((&policy, &mut retry_state)),
                &mut dispatcher,
            )
            .await
            .expect("mid-page acknowledgement_regresses must return Ok(0)");
            assert_eq!(worked, 0);
            assert!(pending.events.is_empty());
            assert_eq!(pending.unacked, None);
            assert_eq!(pending.epoch, None);
            assert!(retry_state.is_none());
            assert_eq!(
                state.ack_attempts.lock().unwrap().as_slice(),
                &[(1, Some("epoch-1".to_string()))]
            );

            // Same behavior when retry is None.
            state.consume_pages.lock().unwrap().push_back((
                Some("epoch-1".to_string()),
                vec![event_json(10, "o-10"), event_json(11, "o-11")],
            ));
            state.ack_responses.lock().unwrap().push_back((
                StatusCode::CONFLICT,
                json!({ "code": "acknowledgement_regresses" }),
            ));
            let mut dispatcher =
                ScriptedDispatcher::with_failures([(11, StatusCode::SERVICE_UNAVAILABLE)]);
            let worked = poll_with_pending_using(
                &http,
                &base_url,
                "orders",
                &mapping,
                &mut pending,
                None,
                &mut dispatcher,
            )
            .await
            .expect("mid-page acknowledgement_regresses with retry=None must return Ok(0)");
            assert_eq!(worked, 0);
            assert!(pending.events.is_empty());
            assert_eq!(pending.unacked, None);
            assert_eq!(pending.epoch, None);
        }

        #[tokio::test]
        async fn poll_with_pending_using_max_backoff_does_not_panic() {
            let state = MockState::default();
            state
                .consume_pages
                .lock()
                .unwrap()
                .push_back((Some("epoch-1".to_string()), vec![event_json(1, "o-1")]));
            let base_url = serve_mock(state).await;
            let http = reqwest::Client::new();
            let mapping = mapping();
            let policy = skilj_retry::RetryPolicy::unbounded(Duration::MAX, 2.0, Duration::MAX);
            let mut pending = Pending::default();
            let mut retry_state = None;
            let mut dispatcher =
                ScriptedDispatcher::with_failures([(1, StatusCode::SERVICE_UNAVAILABLE)]);

            let before = std::time::Instant::now();
            let err = poll_with_pending_using(
                &http,
                &base_url,
                "orders",
                &mapping,
                &mut pending,
                Some((&policy, &mut retry_state)),
                &mut dispatcher,
            )
            .await
            .expect_err("dispatcher 503 must be returned");
            assert!(matches!(err, BridgeError::SkiljStatus { .. }));
            let recorded = retry_state.expect("retry state must be recorded");
            assert_eq!(recorded.sequence, 1);
            assert_eq!(recorded.attempt, 1);
            let thirty_years = Duration::from_secs(30 * 365 * 24 * 60 * 60);
            let wait = recorded.next_attempt_at.saturating_duration_since(before);
            assert!(wait >= thirty_years - Duration::from_secs(60));
            assert!(wait <= thirty_years + Duration::from_secs(60));
        }

        #[test]
        fn next_attempt_saturates_at_u32_max() {
            let first_failed_at = std::time::Instant::now();
            let now = first_failed_at + Duration::from_secs(10);
            let state = HeadRetryState {
                sequence: 7,
                attempt: u32::MAX,
                first_failed_at,
                next_attempt_at: now,
            };
            assert_eq!(
                next_attempt(Some(&state), 7, now),
                (u32::MAX, first_failed_at)
            );
            assert_eq!(next_attempt(Some(&state), 8, now), (1, now));
            assert_eq!(next_attempt(None, 7, now), (1, now));
        }

        #[test]
        fn next_retry_deadline_does_not_panic_on_duration_max() {
            let now = std::time::Instant::now();
            let deadline = next_retry_deadline(now, Duration::MAX);
            assert_eq!(
                deadline.duration_since(now),
                skilj_retry::cap_wait(Duration::MAX)
            );
            assert_eq!(
                next_retry_deadline(now, Duration::from_secs(5)).duration_since(now),
                Duration::from_secs(5)
            );
        }
    }
}
