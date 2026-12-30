//! A bridge between skilj's own event stream and NATS JetStream -
//! [docs/architecture.md §42](../../docs/architecture.md#skilj-nats-bridge), a third sibling alongside `skilj-kafka`
//! ([§40](../../docs/architecture.md#skilj-kafka-bridge)) and `skilj-amqp` ([§41](../../docs/architecture.md#skilj-amqp-bridge)), each for a genuinely different
//! delivery model. Wire-protocol client only, on both sides: zero
//! dependency on any other skilj crate, the same "independently usable"
//! posture the other two bridges already have.
//!
//! # Why JetStream, not core NATS
//!
//! Core NATS pub/sub is fire-and-forget - a message published to a
//! subject with no active subscriber is simply gone, and there is no
//! concept of redelivery at all. That makes every mechanism this bridge
//! (and `skilj-kafka`/`skilj-amqp`) exists to use - `dedupe` ([§39](../../docs/architecture.md#external-message-dedup-create-external-event)),
//! `Idempotency-Key` ([§21](../../docs/architecture.md#optional-idempotency-key-submission)) - meaningless: there is nothing to guard
//! against redelivering if delivery was never guaranteed once. JetStream,
//! NATS's own persistence layer, is what actually gives an at-least-once
//! guarantee worth building a redelivery-safe bridge around.
//!
//! # A third, genuinely different delivery model again
//!
//! Unlike Kafka's partitioned log or AMQP 1.0's queue/topic address,
//! JetStream has no partition concept at all - one stream is one
//! ordered sequence, addressed by subject. Every message JetStream ever
//! delivers carries a real, broker-assigned `(stream, stream-sequence)`
//! pair (`fe2o3-amqp`'s own `group-id`/`group-sequence` are sender-
//! optional by contrast; JetStream's own equivalent is never optional -
//! confirmed against the real `Info` struct returned by every consumed
//! message, not assumed) - closer to Kafka's own guaranteed-metadata
//! story than AMQP's. The one genuinely optional piece is `Nats-Msg-Id`
//! (a header, set via [`async_nats::jetstream::context::Publish::message_id`]) -
//! used for `Idempotency-Key` on the inbound `Trigger` path exactly the
//! way AMQP's own `message-id` is, and by *this crate's own* outbound
//! half to get JetStream's own native, server-side idempotent-publish
//! deduplication for free (`PublishAck.duplicate`) - a real, favourable
//! difference from both Kafka (producer-side idempotence, unbounded for
//! the life of one producer session) and AMQP (no built-in publish-side
//! dedup at all).
//!
//! # Correlation (outbound)
//!
//! NATS has no Kafka-style "key routes to a partition" concept -
//! JetStream streams aren't partitioned, so there's no routing decision
//! a key could influence. What a DCB tag maps onto instead is a plain
//! header (`Skilj-Correlation-Key`, see [`OutboundMapping::key_tag_key`]) -
//! informational for whatever downstream consumer wants to filter or
//! group by it, not something this crate or NATS itself acts on.
//!
//! # Redelivery safety
//!
//! Outbound: [`produce_once`] sets `Nats-Msg-Id` to
//! `"{bounded_context}:{sequence}"` (the same
//! `"{bounded_context}:{event_type}:{sequence}"`-shaped convention
//! `skilj_temporal::signal_request_id` already uses, one field
//! narrower since a stream has no separate event-type dimension to
//! disambiguate) - a crash between a successful publish and skilj's own
//! ack redelivers the identical event next cycle, and JetStream's own
//! server-side dedup window recognises the repeated `Nats-Msg-Id` and
//! reports `duplicate: true` rather than storing a second message.
//! Inbound: [`InboundAction::Record`] sends the message's own
//! always-present `"{stream}:{stream_sequence}"` as its `Idempotency-Key`,
//! a per-message key ([§175](../../docs/architecture.md#external-message-keys)), not as [§39](../../docs/architecture.md#external-message-dedup-create-external-event)'s `dedupe` pair: JetStream
//! redelivers an unacknowledged message after `ack_wait`, after newer
//! ones, so a per-stream watermark would drop the redelivery as already
//! seen - after a bridge restart, say, or with several bridge instances
//! on one consumer, which is therefore safe too.
//! [`InboundAction::Trigger`] uses `Nats-Msg-Id` (when the upstream
//! sender populated one) as `Idempotency-Key` - omitted, never
//! fabricated, when absent, the same "omitting it is always fine"
//! register every other bridge in this workspace already has.
//! A key skilj would refuse - over 255 characters, or starting with
//! `skilj-` - is sent as its SHA-256 instead
//! (`skilj_bridge::wire_idempotency_key`, [§195](../../docs/architecture.md#review-since-0-0-9)),
//! for the message and its parked-delivery report alike.
//!
//! # Inbound batching
//!
//! Messages that are already received go to skilj together, in one call
//! to its batch route (`POST /v1/events/external/batch` or `POST
//! /v1/commands/trigger/batch`, docs/architecture.md §227), still in the
//! order received and decided in that order. A lone message still goes
//! through the single route, so a quiet source pays nothing extra.
//! [`InboundBatching`] sets the most messages a call (`max_items`, 100 by
//! default, skilj's own default limit) and how long to wait for more
//! before sending a batch that isn't full (`linger`, zero by default: what
//! has arrived is sent at once, and batches grow by themselves when
//! messages arrive faster than skilj answers). Pass it to
//! `run_inbound_until_with`; [`InboundBatching::off`] sends one message a
//! call. How many are ready at once also depends on the pull consumer's own
//! batch.
//!
//! A batch is sent with `stopAtFirstFailure`, so nothing after a message
//! that fails is processed. That message is retried and finally parked on
//! its own, exactly as without batching, and the rest follow it - the
//! order and the redelivery safety below hold unchanged. An older skilj
//! without the batch routes answers 404, and the bridge goes on one
//! message at a time; a skilj whose `max_items_per_batch` is lower
//! refuses the batch as too large, and the bridge halves its batch until
//! skilj takes it.
//!
//! # Dead-letter/parking (issue #21)
//!
//! Both directions apply a [`skilj_retry::RetryPolicy`], but to different
//! ends - see docs/architecture.md's parked-deliveries section for the
//! full design, only summarised here (identical shape to
//! `skilj_kafka`/`skilj_amqp`'s own "Dead-letter/parking" sections):
//!
//! - **Inbound**: a message that keeps failing to dispatch is retried
//!   with backoff, *for that one message*, before this consumer ever
//!   pulls its next message ([`run_inbound`]) - not tracked via
//!   JetStream's own redelivery, which only replays after this
//!   consumer's own ack-wait timeout elapses, not on the very next pull
//!   in the same session. Once the policy exhausts, the message is
//!   reported to skilj's own `POST /v1/parked-deliveries`
//!   (`report_parked_delivery`) and acked anyway - without that, a
//!   poison message would keep being redelivered by JetStream forever,
//!   on every ack-wait timeout. Permanent park refusals
//!   (`is_permanent_park_refusal`) are logged, counted via
//!   `skilj_bridge::record_unparkable_message`, and acked past so they do not
//!   loop forever, while credential/auth (`401`, `token_not_active`,
//!   `wrong_token_variant`), `5xx`, and transport errors remain unacked.
//! - **Outbound**: an event that keeps failing to publish is retried with
//!   backoff across [`produce_once`] calls (state threaded through
//!   [`OutboundRetryState`]), same as inbound - but the default policy is
//!   [`skilj_retry::RetryPolicy::unbounded`], not bounded: a JetStream
//!   outage should self-heal once the broker is back, not give up. If a
//!   caller configures a bounded policy anyway, exhausting it skips that
//!   one event (acknowledges it to skilj without ever publishing it) and
//!   moves on, logged loudly - no parked-delivery record, since there is
//!   nothing wrong with the *message*, only (temporarily) with reaching
//!   the broker.

use async_nats::jetstream::consumer::pull::Config as PullConfig;
use async_nats::jetstream::consumer::Consumer;
use async_nats::jetstream::context::Context as Jetstream;
use async_nats::jetstream::message::PublishMessage;
use async_nats::jetstream::Message as JetstreamMessage;
use jiff::Timestamp;

/// A pull consumer, already bound to its own stream and subject filter
/// at creation - see [`InboundMapping`]'s own doc comment for why
/// [`run_inbound`] doesn't need a lookup table keyed by address the way
/// `skilj_kafka::run_inbound` does.
pub type PullConsumer = Consumer<PullConfig>;
use futures_util::{FutureExt, TryStreamExt};
use std::collections::VecDeque;

// docs/architecture.md §165: the skilj side every bridge shares.
use skilj_bridge::parked_payload;
// `skilj_bridge::BridgeError` is the trait each crate's `BridgeError` enum
// implements - imported anonymously so its methods are in scope for calls
// like `e.another_instance_can_do_it()`, without colliding with the local
// `BridgeError` enum name.
use skilj_bridge::BridgeError as _;
pub use skilj_bridge::{
    correlation_key, http_client, ConsumedEvent, ConsumedEventMetadata, InboundAction,
    InboundBatching, InboundMapping, OutboundMapping, OutboundRetryState, Tag,
    HTTP_REQUEST_TIMEOUT,
};

/// Header names for the two issue #18 ids this bridge carries,
/// both directions. **Deliberately not `Skilj-Correlation-Key`** -
/// that's a pre-existing, unrelated header (a DCB-tag-derived value for
/// a downstream consumer's own filtering/grouping, see
/// [`OutboundMapping::key_tag_key`]/[`correlation_key`]), not a
/// business-transaction id - the two must not be conflated, hence `-Id`
/// rather than `-Key` here.
const CORRELATION_ID_HEADER: &str = "Skilj-Correlation-Id";
const CAUSATION_ID_HEADER: &str = "Skilj-Causation-Id";

// --- outbound: skilj event -> NATS JetStream ---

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
    #[error("publishing to JetStream: {0}")]
    Publish(#[from] async_nats::jetstream::context::PublishError),
    /// `OutboundMapping::event_type` doesn't match what the
    /// `EventReadToken` given as its own `credential` actually serves -
    /// the identical check `skilj_kafka::produce_once`/
    /// `skilj_amqp::produce_once` already make.
    #[error(
        "OutboundMapping declares event_type \"{declared}\", but its own credential is scoped \
         to \"{actual}\" - wrong token for this mapping"
    )]
    EventTypeMismatch { declared: String, actual: String },
    /// A JetStream message's own body wasn't valid JSON - unrecoverable
    /// the same way every other bridge's `MalformedPayload` is.
    /// [`run_inbound`] parks it on the first failure, raw content kept,
    /// and acks it - it doesn't retry (docs/architecture.md §144).
    #[error("JetStream message payload is not valid JSON: {0}")]
    MalformedPayload(#[from] serde_json::Error),
    /// Reading a consumed message's own `(stream, stream_sequence)` -
    /// only fails for a message that isn't genuinely a JetStream
    /// delivery at all (see `Message::info`'s own doc comment), which
    /// should be unreachable via [`run_inbound`]'s own pull-consumer
    /// source.
    #[error("reading a JetStream message's own stream/sequence info: {0}")]
    MessageInfo(#[source] async_nats::Error),
    /// A `skilj_bridge::SkiljError` this bridge predates - a newer
    /// `skilj-bridge` than it was released with (docs/architecture.md
    /// §219). Retried like any other failure.
    #[error(transparent)]
    OtherSkilj(skilj_bridge::SkiljError),
    /// A mapping's `InboundAction` this bridge predates - a newer
    /// `skilj-bridge` than it was released with (docs/architecture.md
    /// §219). Neither retried nor parked: the consumer halts, keeping the
    /// message claimed, until the process restarts on an updated build. A
    /// mapping with such an action halts before consuming anything.
    #[error("{what} has a value this bridge does not support; update all skilj crates to the same version")]
    Unsupported { what: &'static str },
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

impl skilj_bridge::BridgeError for BridgeError {
    fn another_instance_can_do_it(&self) -> bool {
        match self {
            BridgeError::SkiljStatus { body, .. } => skilj_bridge::another_instance_refusal(body),
            _ => false,
        }
    }

    fn is_too_large(&self) -> bool {
        match self {
            BridgeError::SkiljStatus { body, .. } => skilj_bridge::too_large_refusal(body),
            _ => false,
        }
    }

    fn is_permanent(&self) -> bool {
        matches!(self, BridgeError::MalformedPayload(_))
    }

    fn is_permanent_park_refusal(&self) -> bool {
        match self {
            BridgeError::SkiljStatus { status, body } => {
                skilj_bridge::permanent_park_refusal(*status, body)
            }
            BridgeError::OtherSkilj(err) => err.is_permanent_park_refusal(),
            _ => false,
        }
    }
}

/// JetStream's own half of [`skilj_bridge::outbound_cycle`]: publishes
/// one event to the mapping's subject and waits for JetStream's publish
/// acknowledgement. The `Nats-Msg-Id` this sets (see this module's own
/// "Redelivery safety" doc section) is what keeps an event published
/// again - after its acknowledgement to skilj failed - from landing
/// twice, via JetStream's own server-side dedup window.
struct JetstreamSink<'a> {
    jetstream: &'a Jetstream,
    bounded_context: &'a str,
    mapping: &'a OutboundMapping,
}

impl skilj_bridge::OutboundSink for JetstreamSink<'_> {
    type Error = BridgeError;

    fn broker_name(&self) -> &'static str {
        "JetStream"
    }

    async fn deliver(&mut self, event: &ConsumedEvent) -> Result<(), BridgeError> {
        let payload = event.payload.to_string().into_bytes();
        let message_id = format!("{}:{}", self.bounded_context, event.sequence);
        let mut publish = PublishMessage::build()
            .payload(payload.into())
            .message_id(message_id);
        if let Some(key) = correlation_key(self.mapping.key_tag_key.as_deref(), &event.tags) {
            publish = publish.header("Skilj-Correlation-Key", key.as_str());
        }
        // issue #18 - always present on correlation_id (the spec's
        // own CorrelationIdIsAlwaysRecorded invariant), absent for a root
        // event's causation_id. Distinct headers from `Skilj-Correlation-Key`
        // above - see this module's own doc comment on `CORRELATION_ID_HEADER`.
        if let Some(id) = &event.metadata.correlation_id {
            publish = publish.header(CORRELATION_ID_HEADER, id.as_str());
        }
        if let Some(id) = &event.metadata.causation_id {
            publish = publish.header(CAUSATION_ID_HEADER, id.as_str());
        }
        self.jetstream
            .send_publish(self.mapping.destination.clone(), publish)
            .await?
            .await?;
        Ok(())
    }
}

/// One fetch-publish-ack cycle for a single [`OutboundMapping`] -
/// [`run_outbound`] is just this in a loop. Exposed separately so it can
/// be driven directly in tests, the identical shape
/// `skilj_kafka::produce_once`/`skilj_amqp::produce_once` already have.
/// See [`skilj_bridge::outbound_cycle`] for what a cycle does: events are
/// published strictly in sequence order, one at a time, and acknowledged
/// once per contiguous run; it returns how many were published and
/// acknowledged.
pub async fn produce_once(
    http: &reqwest::Client,
    skilj_base_url: &str,
    jetstream: &Jetstream,
    bounded_context: &str,
    mapping: &OutboundMapping,
    retry_policy: &skilj_retry::RetryPolicy,
    retry_state: &mut Option<OutboundRetryState>,
) -> Result<usize, BridgeError> {
    let target = skilj_bridge::OutboundTarget {
        credential: &mapping.credential,
        event_type: &mapping.event_type,
        partition: mapping.partition,
        key_tag_key: mapping.key_tag_key.as_deref(),
    };
    let mut sink = JetstreamSink {
        jetstream,
        bounded_context,
        mapping,
    };
    skilj_bridge::produce_once(
        http,
        skilj_base_url,
        &target,
        &mut sink,
        retry_policy,
        retry_state,
    )
    .await
}

/// Runs [`produce_once`] forever, one mapping at a time in the order
/// given, sleeping `poll_interval` between cycles that served nothing -
/// the identical shape `skilj_kafka::run_outbound`/`skilj_amqp::run_outbound`
/// already have. `retry_policy` applies to every mapping alike - see
/// [`produce_once`]'s own doc comment and this module's own "Dead-letter/
/// parking" section for what it governs.
pub async fn run_outbound(
    skilj_base_url: &str,
    jetstream: &Jetstream,
    bounded_context: &str,
    mappings: &[OutboundMapping],
    poll_interval: std::time::Duration,
    retry_policy: &skilj_retry::RetryPolicy,
) -> ! {
    run_outbound_until(
        skilj_base_url,
        jetstream,
        bounded_context,
        mappings,
        poll_interval,
        retry_policy,
        std::future::pending(),
    )
    .await;
    unreachable!("run_outbound_until only returns once `stop` resolves, and `pending()` never does")
}

/// [`run_outbound`] until `stop` resolves (docs/architecture.md §129):
/// the cycle in progress - an event being published and acknowledged -
/// completes, then this returns. Aborting the task instead can land
/// between publishing and acknowledging; `Nats-Msg-Id` dedupes a republish
/// only within the stream's duplicate window. `stop` is raced only against
/// the idle sleep between cycles and checked after each cycle.
pub async fn run_outbound_until(
    skilj_base_url: &str,
    jetstream: &Jetstream,
    bounded_context: &str,
    mappings: &[OutboundMapping],
    poll_interval: std::time::Duration,
    retry_policy: &skilj_retry::RetryPolicy,
    stop: impl std::future::Future<Output = ()>,
) {
    let mut stop = std::pin::pin!(stop);
    let http = http_client();
    let mut retry_states: Vec<Option<OutboundRetryState>> = vec![None; mappings.len()];
    loop {
        let mut served_any = false;
        for (mapping, retry_state) in mappings.iter().zip(retry_states.iter_mut()) {
            match produce_once(
                &http,
                skilj_base_url,
                jetstream,
                bounded_context,
                mapping,
                retry_policy,
                retry_state,
            )
            .await
            {
                Ok(served) => served_any |= served > 0,
                Err(e) => {
                    tracing::error!(
                        event_type = %mapping.event_type,
                        destination = %mapping.destination,
                        "poll cycle failed, retrying after poll_interval: {e}"
                    );
                }
            }
        }
        let idle = if served_any {
            std::time::Duration::ZERO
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

// --- inbound: NATS JetStream -> skilj ---

/// The subset of a consumed JetStream message's own metadata this
/// bridge actually uses for redelivery safety. Unlike `skilj_amqp::InboundMessageMeta`,
/// `stream`/`stream_sequence` are never optional here - every message a
/// [`PullConsumer`] ever delivers carries real values for both
/// (`Message::info`, confirmed against the real `Info` struct). Only
/// `message_id` (from the sender-optional `Nats-Msg-Id` header) mirrors
/// AMQP's own "may or may not be populated" story.
#[derive(Debug, Clone)]
pub struct InboundMessageMeta {
    pub stream: String,
    pub stream_sequence: u64,
    pub message_id: Option<String>,
    /// `CORRELATION_ID_HEADER`/`CAUSATION_ID_HEADER`'s own values
    /// (issue #18) - both sender-optional, the same
    /// "may or may not be populated" story `message_id` above already
    /// has.
    pub correlation_id: Option<String>,
    pub causation_id: Option<String>,
}

impl InboundMessageMeta {
    /// Reads a real consumed message's own metadata - the one place
    /// `Message::info()` is called, so [`dispatch_inbound_message`]
    /// itself can be tested against a plain struct without needing a
    /// real JetStream delivery. `pub` (unlike the equivalent internal
    /// step in `skilj_kafka`/`skilj_amqp`, which build their own
    /// `InboundMessageMeta`-shaped values inline in `run_inbound`)
    /// because a real JetStream `Message` needs this crate's own
    /// `Message::info()` call to read - a caller with a real delivery
    /// in hand (a test, or code driving `dispatch_inbound_message`
    /// outside `run_inbound`'s own loop) has no other way to build one.
    pub fn from_message(message: &JetstreamMessage) -> Result<Self, BridgeError> {
        let info = message.info().map_err(BridgeError::MessageInfo)?;
        let message_id = message
            .headers
            .as_ref()
            .and_then(|h| h.get("Nats-Msg-Id"))
            .map(|v| v.to_string());
        let correlation_id = message
            .headers
            .as_ref()
            .and_then(|h| h.get(CORRELATION_ID_HEADER))
            .map(|v| v.to_string());
        let causation_id = message
            .headers
            .as_ref()
            .and_then(|h| h.get(CAUSATION_ID_HEADER))
            .map(|v| v.to_string());
        Ok(InboundMessageMeta {
            stream: info.stream.to_string(),
            stream_sequence: info.stream_sequence,
            message_id,
            correlation_id,
            causation_id,
        })
    }
}

/// Whether this bridge knows `action` - false for a variant a newer
/// `skilj-bridge` added (docs/architecture.md §219).
fn action_supported(action: &InboundAction) -> bool {
    matches!(
        action,
        InboundAction::Record { .. } | InboundAction::Trigger { .. }
    )
}

/// The exact `ExternalEventRequest`/`CommandTriggerRequest` body
/// [`dispatch_inbound_message`] sends for `mapping`/`payload_json`/`meta` -
/// factored out so [`report_parked_delivery`] can store the identical
/// body a `retryParkedDelivery` redrive later needs, without either
/// duplicating this shape or sending a live HTTP request just to build
/// it - the identical role `skilj_kafka::inbound_request_body`/
/// `skilj_amqp::inbound_request_body` already play.
fn inbound_request_body(
    mapping: &InboundMapping,
    meta: &InboundMessageMeta,
    payload_json: &serde_json::Value,
) -> serde_json::Value {
    match &mapping.action {
        InboundAction::Record { .. } => {
            // No `dedupe` cursor: its watermark would drop the messages
            // JetStream redelivers after later ones (docs/architecture.md
            // §175). Deduplicated by `inbound_idempotency_key` instead.
            serde_json::json!({
                "payload": payload_json,
                "sourceContent": "nats-jetstream",
                "correlationId": meta.correlation_id,
                "causationId": meta.causation_id,
            })
        }
        InboundAction::Trigger { .. } => serde_json::json!({
            "payload": payload_json,
            "correlationId": meta.correlation_id,
            "causationId": meta.causation_id,
        }),
        // Not reached: an action this bridge predates halts the consumer
        // before anything is parked (docs/architecture.md §219).
        _ => serde_json::Value::Null,
    }
}

/// The `Idempotency-Key` an inbound request carries. `Record`:
/// `"{stream}:{stream_sequence}"`, which names exactly one message and is
/// always there - per message, because JetStream redelivers an
/// unacknowledged message after `ack_wait`, after newer ones, and §39's
/// per-stream watermark would drop it as already seen (docs/architecture.md
/// §175). `Trigger`: the message's own Nats-Msg-Id, when the sender set
/// one - `None` otherwise. Shared by [`dispatch_inbound_message`] (as the header) and
/// [`report_parked_delivery`] (so `retryParkedDelivery` redrives under
/// the same key, deduping against the original attempt if it committed
/// after all).
fn inbound_idempotency_key(mapping: &InboundMapping, meta: &InboundMessageMeta) -> Option<String> {
    match mapping.action {
        InboundAction::Record { .. } => Some(format!("{}:{}", meta.stream, meta.stream_sequence)),
        InboundAction::Trigger { .. } => meta.message_id.clone(),
        _ => None,
    }
}

/// Dispatches one JetStream message to skilj - the one place
/// [`InboundAction`] is interpreted, the identical shape
/// `skilj_kafka::dispatch_inbound_message`/`skilj_amqp::dispatch_inbound_message`
/// already have. Exposed separately from [`run_inbound`] so it can be
/// tested directly against a plain [`InboundMessageMeta`] and raw
/// payload bytes, without needing a real JetStream delivery.
pub async fn dispatch_inbound_message(
    http: &reqwest::Client,
    skilj_base_url: &str,
    mapping: &InboundMapping,
    meta: &InboundMessageMeta,
    payload: &[u8],
) -> Result<(), BridgeError> {
    // An action this bridge predates is refused, not guessed at: the
    // caller halts the consumer (docs/architecture.md §219). Checked before
    // the payload is parsed, so a malformed message on such a mapping
    // halts too rather than being parked with a body nobody could build.
    if !action_supported(&mapping.action) {
        return Err(BridgeError::Unsupported {
            what: "InboundAction",
        });
    }
    let payload_json: serde_json::Value = serde_json::from_slice(payload)?;
    let body = inbound_request_body(mapping, meta, &payload_json);

    skilj_bridge::post_inbound(
        http,
        skilj_base_url,
        mapping,
        &body,
        inbound_idempotency_key(mapping, meta).as_deref(),
    )
    .await?;
    // A `Trigger` rejection is reported as a `200 { accepted: false, ... }`
    // per §5.4/§7.3, not an HTTP error - not inspected here, the
    // identical reasoning every other bridge in this workspace already
    // documents: the message was successfully delivered and decided
    // upon, which is all this bridge ever promises.
    Ok(())
}

/// issue #21 - reports a message [`run_inbound`] gave up
/// retrying to skilj's own `POST /v1/parked-deliveries`, using the same
/// credential `mapping` already carries (that route resolves the
/// bounded context from the presented token itself, the identical
/// capability-based design this bridge's every other call already
/// relies on) - the identical role `skilj_kafka::report_parked_delivery`/
/// `skilj_amqp::report_parked_delivery` already play. `identifier` is
/// `"{stream}:{stream_sequence}"` - always available (unlike
/// `Nats-Msg-Id`, sender-optional), the same value
/// [`inbound_idempotency_key`] sends for a `Record` action. `request` is
/// [`inbound_request_body`]'s own output, the exact body that kept
/// failing, stored verbatim so a later `retryParkedDelivery` redrives
/// the identical request.
#[allow(
    clippy::too_many_arguments,
    reason = "the HTTP client, skilj URL and mapping, plus the message's own fields"
)]
async fn report_parked_delivery(
    http: &reqwest::Client,
    skilj_base_url: &str,
    mapping: &InboundMapping,
    identifier: &str,
    request: &serde_json::Value,
    idempotency_key: Option<&str>,
    error: &str,
    attempt_count: u32,
    first_failed_at: Timestamp,
) -> Result<(), BridgeError> {
    Ok(skilj_bridge::report_parked_delivery(
        http,
        skilj_base_url,
        mapping,
        "nats-inbound",
        identifier,
        request,
        idempotency_key,
        error,
        attempt_count,
        first_failed_at,
    )
    .await?)
}

/// Runs forever: for every message this `consumer` pulls, dispatches it
/// via [`dispatch_inbound_message`], acking (`Message::ack`) only once
/// that call succeeds - the identical "commit/ack only after skilj
/// confirms" shape `skilj_kafka::run_inbound`/`skilj_amqp::run_inbound`
/// already have.
///
/// issue #21: a dispatch failure is retried, *for this one
/// message*, with backoff up to `retry_policy` - not by relying on
/// JetStream's own redelivery, which only replays after this consumer's
/// own ack-wait timeout elapses, not on the very next pulled message in
/// the same session. Once `retry_policy` exhausts, the message is
/// reported to skilj via `report_parked_delivery` and acked anyway -
/// without that, a poison message would keep being redelivered by
/// JetStream forever, on every ack-wait timeout. If the *report* itself
/// fails with a permanent park refusal (`is_permanent_park_refusal`), the
/// unparkable message is logged via `skilj_bridge::record_unparkable_message`
/// and acked past so it does not redeliver forever; otherwise
/// (credential/auth, `5xx`, transport errors) the message is deliberately
/// left unacked (a real gap - better
/// a loud, visible redelivery loop than a silently unreported poison
/// message).
///
/// `http` should be bounded by a timeout - [`http_client`] is - or one
/// request stuck on a dead connection stalls this loop forever (§82).
pub async fn run_inbound(
    consumer: &PullConsumer,
    http: &reqwest::Client,
    skilj_base_url: &str,
    mapping: &InboundMapping,
    retry_policy: &skilj_retry::RetryPolicy,
) -> ! {
    run_inbound_until(
        consumer,
        http,
        skilj_base_url,
        mapping,
        retry_policy,
        std::future::pending(),
    )
    .await;
    unreachable!("run_inbound_until only returns once `stop` resolves, and `pending()` never does")
}

/// [`run_inbound`] until `stop` resolves (docs/architecture.md §129).
/// `stop` is raced against the wait for the next message (and for the
/// subscription itself) and against the backoff between a failing
/// message's retries - never against a dispatch, report or ack in flight.
/// A message it stops during is left unacknowledged, and JetStream
/// redelivers it after `ack_wait`, where skilj's own dedupe and
/// `Idempotency-Key` make it harmless. Not negatively acknowledged: the
/// stopped loop's own pull request stays registered with the server until
/// it expires, and a NAK's immediate redelivery went into it - a dead
/// inbox - so it came back after `ack_wait` all the same.
pub async fn run_inbound_until(
    consumer: &PullConsumer,
    http: &reqwest::Client,
    skilj_base_url: &str,
    mapping: &InboundMapping,
    retry_policy: &skilj_retry::RetryPolicy,
    stop: impl std::future::Future<Output = ()>,
) {
    run_inbound_until_with(
        consumer,
        http,
        skilj_base_url,
        mapping,
        retry_policy,
        InboundBatching::default(),
        stop,
    )
    .await
}

/// [`run_inbound_until`] with its batching chosen (docs/architecture.md
/// §227). Messages already pulled go to skilj together, up to
/// `batching.max_items` a call, in stream order; with `batching.linger`,
/// the loop waits that long after a message for more to join it. How many
/// are ready at once also depends on the consumer's own pull batch. Each
/// done message is acknowledged; the first one a batch didn't get done is
/// retried and finally parked on its own, as before batching, and the
/// rest are batched again after it. [`run_inbound`] and
/// [`run_inbound_until`] use [`InboundBatching::default`];
/// [`InboundBatching::off`] sends one message a call.
pub async fn run_inbound_until_with(
    consumer: &PullConsumer,
    http: &reqwest::Client,
    skilj_base_url: &str,
    mapping: &InboundMapping,
    retry_policy: &skilj_retry::RetryPolicy,
    batching: InboundBatching,
    stop: impl std::future::Future<Output = ()>,
) {
    let mut stop = std::pin::pin!(stop);
    let batcher = skilj_bridge::InboundBatcher::new(batching);
    // docs/architecture.md §100: how often a message being retried is
    // re-claimed - half the consumer's own `ack_wait`, so JetStream never
    // sees it go unacknowledged long enough to redeliver it underneath us.
    let claim_heartbeat =
        (consumer.cached_info().config.ack_wait / 2).max(std::time::Duration::from_millis(100));
    if !action_supported(&mapping.action) {
        tracing::error!(
            "this consumer's InboundAction is one this build predates - not consuming \
             until the bridge is updated (docs/architecture.md §219)"
        );
        stop.await;
        return;
    }
    loop {
        let subscribed = tokio::select! {
            biased;
            () = &mut stop => return,
            subscribed = consumer.messages() => subscribed,
        };
        let mut messages = match subscribed {
            Ok(messages) => messages,
            Err(e) => {
                tracing::error!("subscribing to JetStream messages failed, retrying: {e}");
                tokio::select! {
                    biased;
                    () = &mut stop => return,
                    () = tokio::time::sleep(std::time::Duration::from_secs(1)) => {}
                }
                continue;
            }
        };
        let mut ended = false;
        while !ended {
            let next = tokio::select! {
                biased;
                () = &mut stop => return,
                next = messages.try_next() => next,
            };
            let Ok(Some(message)) = next else {
                break;
            };
            let mut pending = VecDeque::new();
            push_with_meta(&mut pending, message);
            // More that are ready, or arrive within the linger, up to a
            // batch.
            let deadline = tokio::time::Instant::now() + batcher.linger();
            while pending.len() < batcher.max_items() {
                let next = if batcher.linger().is_zero() {
                    match messages.try_next().now_or_never() {
                        Some(next) => next,
                        None => break,
                    }
                } else {
                    match tokio::time::timeout_at(deadline, messages.try_next()).await {
                        Ok(next) => next,
                        Err(_) => break,
                    }
                };
                match next {
                    Ok(Some(message)) => push_with_meta(&mut pending, message),
                    _ => {
                        ended = true;
                        break;
                    }
                }
            }

            while !pending.is_empty() {
                let built: Vec<serde_json::Value> = pending
                    .iter()
                    .map_while(|(message, meta)| batch_body(mapping, meta, message))
                    .collect();
                let keys: Vec<Option<String>> = pending
                    .iter()
                    .take(built.len())
                    .map(|(_, meta)| inbound_idempotency_key(mapping, meta))
                    .collect();
                let items: Vec<skilj_bridge::InboundItem<'_>> = built
                    .iter()
                    .zip(&keys)
                    .map(|(body, key)| skilj_bridge::InboundItem {
                        body,
                        idempotency_key: key.as_deref(),
                    })
                    .collect();
                let done = skilj_bridge::post_inbound_batch(
                    http,
                    skilj_base_url,
                    mapping,
                    &batcher,
                    &items,
                )
                .await;
                for (message, _) in pending.drain(..done) {
                    if let Err(e) = message.ack().await {
                        tracing::error!("acking a JetStream message failed: {e}");
                    }
                }
                let Some((message, meta)) = pending.pop_front() else {
                    break;
                };
                match handle_one(
                    http,
                    skilj_base_url,
                    mapping,
                    retry_policy,
                    &message,
                    &meta,
                    claim_heartbeat,
                    stop.as_mut(),
                )
                .await
                {
                    One::Handled => {}
                    One::Stopped => return,
                    One::Halt => {
                        drop(messages);
                        halt_holding_claim(&message, claim_heartbeat, stop.as_mut()).await;
                        return;
                    }
                }
            }
        }
    }
}

/// `message` with its metadata onto `pending` - or, when its metadata
/// can't be read, logged and skipped, as before batching.
fn push_with_meta(
    pending: &mut VecDeque<(JetstreamMessage, InboundMessageMeta)>,
    message: JetstreamMessage,
) {
    match InboundMessageMeta::from_message(&message) {
        Ok(meta) => pending.push_back((message, meta)),
        Err(e) => tracing::error!("reading a JetStream message's own metadata failed: {e}"),
    }
}

/// The batch body of `message` (docs/architecture.md §227) - `None` for a
/// payload that isn't JSON, which only the single-message path handles
/// (it is parked).
fn batch_body(
    mapping: &InboundMapping,
    meta: &InboundMessageMeta,
    message: &JetstreamMessage,
) -> Option<serde_json::Value> {
    let payload_json: serde_json::Value = serde_json::from_slice(&message.payload).ok()?;
    Some(inbound_request_body(mapping, meta, &payload_json))
}

/// How [`handle_one`] ended.
enum One {
    /// Dispatched, or parked and reported, and acknowledged - or left
    /// unacknowledged for redelivery when the report failed.
    Handled,
    /// Asked to stop while waiting to retry.
    Stopped,
    /// A value this build predates: the caller halts holding the claim.
    Halt,
}

/// One message on its own: dispatched, retried per `retry_policy` and
/// finally parked - everything [`run_inbound`] does for a message a batch
/// didn't get done.
#[allow(
    clippy::too_many_arguments,
    reason = "the HTTP client, skilj URL and mapping, plus the message's own fields"
)]
async fn handle_one<S: std::future::Future<Output = ()>>(
    http: &reqwest::Client,
    skilj_base_url: &str,
    mapping: &InboundMapping,
    retry_policy: &skilj_retry::RetryPolicy,
    message: &JetstreamMessage,
    meta: &InboundMessageMeta,
    claim_heartbeat: std::time::Duration,
    mut stop: std::pin::Pin<&mut S>,
) -> One {
    let mut retry = skilj_retry::MessageRetry::default();
    let payload: &[u8] = &message.payload;
    // The message with its blobs uploaded (docs/architecture.md §239), kept
    // across retries and parked as such.
    let mut offloaded: Option<Vec<u8>> = None;
    loop {
        let attempt: Result<(), BridgeError> = async {
            if offloaded.is_none() {
                offloaded =
                    skilj_bridge::offload_blob_fields(http, skilj_base_url, mapping, payload)
                        .await?;
            }
            dispatch_inbound_message(
                http,
                skilj_base_url,
                mapping,
                meta,
                offloaded.as_deref().unwrap_or(payload),
            )
            .await
        }
        .await;
        let e = match attempt {
            Ok(()) => {
                if let Err(e) = message.ack().await {
                    tracing::error!("acking a JetStream message failed: {e}");
                }
                return One::Handled;
            }
            Err(e) => e,
        };
        if e.is_too_large() {
            skilj_bridge::record_oversized_message(
                "nats",
                &format!("{}:{}", meta.stream, meta.stream_sequence),
                &e.to_string(),
            );
            if let Err(e) = message.ack().await {
                tracing::error!("acking a JetStream message failed: {e}");
            }
            return One::Handled;
        }
        if let BridgeError::Unsupported { what } = &e {
            tracing::error!(
                stream = meta.stream,
                stream_sequence = meta.stream_sequence,
                what,
                "message has a value this build predates - halting this \
                 consumer with the message claimed until the bridge is \
                 updated (docs/architecture.md §219)"
            );
            return One::Halt;
        }
        let backoff = match retry.on_failure(
            retry_policy,
            Timestamp::now(),
            |at| {
                std::time::Duration::try_from(Timestamp::now().duration_since(at))
                    .unwrap_or_default()
            },
            // docs/architecture.md §161: no attempt spent, never parked.
            e.another_instance_can_do_it(),
            // Not JSON: no retry can change that (§144).
            e.is_permanent(),
        ) {
            skilj_retry::RetryDecision::Park {
                attempt,
                first_failed_at: failed_at,
            } => {
                tracing::error!(
                    stream = meta.stream,
                    stream_sequence = meta.stream_sequence,
                    attempt,
                    error = %e,
                    "dispatch failed repeatedly - parking and acking so this \
                     message doesn't get redelivered forever"
                );
                let payload_json = parked_payload(offloaded.as_deref().unwrap_or(payload));
                let body = inbound_request_body(mapping, meta, &payload_json);
                let identifier = format!("{}:{}", meta.stream, meta.stream_sequence);
                let idempotency_key = inbound_idempotency_key(mapping, meta);
                if let Err(report_err) = report_parked_delivery(
                    http,
                    skilj_base_url,
                    mapping,
                    &identifier,
                    &body,
                    idempotency_key.as_deref(),
                    &e.to_string(),
                    attempt,
                    failed_at,
                )
                .await
                {
                    if report_err.is_permanent_park_refusal() {
                        skilj_bridge::record_unparkable_message(
                            "nats",
                            &identifier,
                            &report_err.to_string(),
                        );
                        if let Err(ack_err) = message.ack().await {
                            tracing::error!("acking a JetStream message failed: {ack_err}");
                        }
                        return One::Handled;
                    }
                    tracing::error!(
                        stream = meta.stream,
                        stream_sequence = meta.stream_sequence,
                        "reporting this parked delivery failed - not acking, \
                         will redeliver: {report_err}"
                    );
                    return One::Handled;
                }
                if let Err(ack_err) = message.ack().await {
                    tracing::error!("acking a JetStream message failed: {ack_err}");
                }
                return One::Handled;
            }
            skilj_retry::RetryDecision::Wait(backoff) => backoff,
            _ => {
                tracing::error!(
                    stream = meta.stream,
                    stream_sequence = meta.stream_sequence,
                    error = %e,
                    "retry decision this build predates - halting this consumer \
                     with the message claimed until the bridge is updated \
                     (docs/architecture.md §219)"
                );
                return One::Halt;
            }
        };
        tracing::warn!(
            stream = meta.stream,
            stream_sequence = meta.stream_sequence,
            attempt = retry.attempt(),
            error = %e,
            "dispatch failed - retrying after backoff"
        );
        // Stopping here leaves the message unacknowledged: JetStream
        // redelivers it after `ack_wait`, as after a crash
        // (docs/architecture.md §129).
        tokio::select! {
            biased;
            () = stop.as_mut() => return One::Stopped,
            () = wait_keeping_claim(message, backoff, claim_heartbeat) => {}
        }
    }
}

/// Halts [`run_inbound_until`] on a value this build predates until
/// `stop` resolves (docs/architecture.md §219), keeping `message` claimed
/// with an in-progress ack every `heartbeat` - left unacknowledged,
/// JetStream would redeliver it every `ack_wait`, and a consumer with
/// `max_deliver` set would discard it once that ran out. The caller drops
/// its message stream first, so no further messages are pulled; the ones
/// it had already pulled come back after `ack_wait`, once, for another
/// consumer. On `stop` the message is left unacknowledged, as after a
/// crash (§129).
async fn halt_holding_claim(
    message: &JetstreamMessage,
    heartbeat: std::time::Duration,
    stop: std::pin::Pin<&mut impl std::future::Future<Output = ()>>,
) {
    let hold = async {
        loop {
            if let Err(e) = message
                .ack_with(async_nats::jetstream::AckKind::Progress)
                .await
            {
                tracing::warn!("sending an in-progress ack for a JetStream message failed: {e}");
            }
            tokio::time::sleep(heartbeat).await;
        }
    };
    tokio::select! {
        biased;
        () = stop => {}
        () = hold => {}
    }
}

/// Computes the deadline for [`wait_keeping_claim`], capping `total` with
/// [`skilj_retry::cap_wait`] so extreme retry delays cannot overflow
/// `tokio::time::Instant`.
fn claim_wait_deadline(
    now: tokio::time::Instant,
    total: std::time::Duration,
) -> tokio::time::Instant {
    now + skilj_retry::cap_wait(total)
}

/// Sleeps `total` while keeping `message` claimed: an in-progress ack
/// (`AckKind::Progress`) now and every `heartbeat` after, each of which
/// restarts the consumer's `ack_wait`. Without it, retrying one message for
/// longer than `ack_wait` had JetStream redeliver it meanwhile, and every
/// redelivered copy was dispatched again once the original finished
/// (docs/architecture.md §100). A failed progress ack is only logged: the
/// worst case is that redelivery, which skilj's own dedupe then absorbs.
async fn wait_keeping_claim(
    message: &JetstreamMessage,
    total: std::time::Duration,
    heartbeat: std::time::Duration,
) {
    let deadline = claim_wait_deadline(tokio::time::Instant::now(), total);
    loop {
        if let Err(e) = message
            .ack_with(async_nats::jetstream::AckKind::Progress)
            .await
        {
            tracing::warn!("sending an in-progress ack for a JetStream message failed: {e}");
        }
        let now = tokio::time::Instant::now();
        if now >= deadline {
            return;
        }
        tokio::time::sleep(heartbeat.min(deadline - now)).await;
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn bridge_error_classifies_permanent_park_refusals() {
        let err = BridgeError::SkiljStatus {
            status: reqwest::StatusCode::FORBIDDEN,
            body: r#"{"code":"rest_trigger_not_allowed"}"#.to_string(),
        };
        assert!(err.is_permanent_park_refusal());
        let retryable = BridgeError::SkiljStatus {
            status: reqwest::StatusCode::FORBIDDEN,
            body: r#"{"code":"wrong_token_variant"}"#.to_string(),
        };
        assert!(!retryable.is_permanent_park_refusal());
    }

    #[tokio::test]
    async fn claim_wait_deadline_caps_duration_max() {
        let now = tokio::time::Instant::now();
        let thirty_years = std::time::Duration::from_secs(30 * 365 * 24 * 60 * 60);
        assert_eq!(
            claim_wait_deadline(now, std::time::Duration::MAX),
            now + thirty_years
        );
        assert_eq!(
            claim_wait_deadline(now, std::time::Duration::from_secs(5)),
            now + std::time::Duration::from_secs(5)
        );
    }
}
