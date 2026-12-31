//! A bridge between skilj's own event stream and Kafka -
//! [docs/architecture.md §40](../../docs/architecture.md#skilj-kafka-bridge), `skilj-temporal`'s ([§34](../../docs/architecture.md#skilj-temporal-plan)) direct sibling.
//! Wire-protocol client only, on both sides: this crate speaks skilj's
//! REST surface and `rdkafka`'s own client - zero dependency on any
//! other skilj crate, the same "independently usable, wire protocol
//! only" posture `skilj-tui`/`skilj-temporal` already have.
//!
//! Two independent directions, each driven by its own mapping list -
//! unlike `skilj-temporal`, which only ever reacts to skilj's own
//! events, a message broker genuinely needs both:
//!
//! - **Outbound** (`OutboundMapping`/[`produce_once`]/[`run_outbound`]):
//!   a skilj `EventType` -> a Kafka topic, via `GET
//!   /v1/events/consume`/`POST /v1/events/consume/ack` - the identical
//!   delivery mechanism `skilj_temporal::poll_once`/`run` already
//!   establish for Temporal.
//! - **Inbound** (`InboundMapping`/[`dispatch_inbound_message`]/[`run_inbound`]):
//!   a Kafka topic -> skilj, either `POST /v1/events/external`
//!   ([`InboundAction::Record`]) or `POST /v1/commands/trigger`
//!   ([`InboundAction::Trigger`]) - a per-mapping choice, mirroring
//!   `skilj_temporal::MappingAction`'s own signal-vs-start split.
//!
//! # Correlation (outbound)
//!
//! Kafka's own analogue of `skilj-temporal`'s workflow id is the
//! *message key* - it drives partition assignment, so events sharing a
//! key land in the same partition and keep their relative order there.
//! Derived from one of the event's own DCB tags, the same "derived from
//! a tag, not a fresh concept" register `correlation_workflow_id`
//! already uses - see [`correlation_key`].
//!
//! # Redelivery safety (inbound)
//!
//! Both [`InboundAction`] variants derive their own redelivery-safety
//! key from the message's own stable identity - `"{topic}:{partition}"`
//! as the partition key, the message's own `offset` as the sequence -
//! exactly the shape [docs/architecture.md §39](../../docs/architecture.md#external-message-dedup-create-external-event)'s `dedupe` mechanism and
//! `submitCommand`'s own `Idempotency-Key` ([§21](../../docs/architecture.md#optional-idempotency-key-submission)) were each built to
//! take, not a new mechanism invented here. [`InboundAction::Record`]
//! sends `dedupe` on `POST /v1/events/external`; [`InboundAction::Trigger`]
//! sends `Idempotency-Key` on `POST /v1/commands/trigger`. The Kafka
//! offset itself is only committed after skilj confirms the call
//! succeeded ([`run_inbound`]), so a redelivery (a consumer crash before
//! its own commit lands) calls skilj again rather than silently
//! skipping the message - safe specifically *because* the skilj-side
//! mechanisms above make that redelivered call a no-op, not a
//! duplicate.
//!
//! # Dead-letter/parking (issue #21)
//!
//! Both directions apply a [`skilj_retry::RetryPolicy`], but to different
//! ends - see docs/architecture.md's parked-deliveries section for the
//! full design, only summarised here:
//!
//! - **Inbound**: a message that keeps failing to dispatch is retried
//!   with backoff, *for that one message*, before anything behind it in
//!   its partition is dispatched ([`run_inbound`]) - not tracked via Kafka's own
//!   redelivery, which doesn't apply within one running session anyway
//!   (an uncommitted offset only replays after a restart/rebalance, not
//!   on the next `recv()` in the same session). Once the policy exhausts,
//!   the message is reported to skilj's own `POST /v1/parked-deliveries`
//!   (`report_parked_delivery`) and the offset is committed anyway -
//!   without that, a poison message would block this mapping's own
//!   durable commit point forever, redelivering an ever-growing backlog
//!   on every future restart. If `POST /v1/parked-deliveries` answers with a
//!   permanent park refusal (archived context, disabled opt-in, owner-scope
//!   mismatch, invalid/oversized park request), the message is logged, counted
//!   via `skilj_bridge::record_unparkable_message`, and committed past rather
//!   than stalling the partition forever; credential/auth (`401`,
//!   `token_not_active`, `wrong_token_variant`), `5xx`, and transport errors
//!   stay uncommitted and retry.
//! - **Outbound**: an event that keeps failing to produce is retried with
//!   backoff across [`produce_once`] calls (state threaded through
//!   [`OutboundRetryState`]), same as inbound - but the default policy is
//!   [`skilj_retry::RetryPolicy::unbounded`], not bounded: a Kafka outage
//!   should self-heal once the broker is back, not give up. If a caller
//!   configures a bounded policy anyway, exhausting it skips that one
//!   event (acknowledges it to skilj without ever producing it) and moves
//!   on, logged loudly - no parked-delivery record, since there is
//!   nothing wrong with the *message*, only (temporarily) with reaching
//!   the broker.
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
//! call. A partition's messages that wait behind the call in flight form its
//! next batch; once [`INBOUND_PARTITION_BUFFER`] wait, fetching it pauses,
//! so that bounds a batch too.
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
//! # Inbound concurrency
//!
//! [`run_inbound`] has one call to skilj in flight *per partition* - one
//! message, or a batch of them (see *Inbound batching*) - in offset order,
//! and the partitions it is assigned concurrently (docs/architecture.md
//! §174). Kafka only orders messages within a
//! partition, and that is all the `dedupe` watermark and `decide()` rely
//! on, so this is as much concurrency as stays safe. A message that keeps
//! failing holds up its own partition only.
//!
//! Concurrency never weakens DCB consistency: a bounded context has one
//! sequence and one lock, and every `decide()` runs under it against all
//! committed events with its tags. What it changes is the *order* in
//! which messages from different partitions reach skilj, and with DCB
//! the order can change the outcome ("cancel order 1" decided before
//! "place order 1" is rejected - consistently, but differently). Kafka
//! never promised an order across partitions, and a sequential consumer
//! interleaves them however librdkafka hands them over, so this was
//! already true; concurrency makes it happen more often. So:
//!
//! **Messages whose relative order matters must share a Kafka key** -
//! typically the value of the DCB consistency tag they're about (the
//! order id), so they land in one partition. A command that spans two
//! entities (a transfer from A to B) sees A-keyed and B-keyed messages
//! in no guaranteed order whatever the key; DCB keeps the outcome
//! consistent, and arrival order decides which it is.
//!
//! One instance has at most as many requests in flight as it has
//! assigned partitions. To scale out further, run more instances in the
//! same consumer group - each partition goes to one of them, so up to one
//! instance per partition does useful work.
//!
//! # Producer configuration
//!
//! [`produce_once`] produces strictly one event at a time, in sequence
//! order, and acknowledges once per contiguous run of handled events -
//! never past one that hasn't been produced. The read cursor is a single
//! position that refuses to move backwards, so acknowledging a later
//! event before an earlier one is produced could pass it, and nothing
//! would ever fetch it again. With one record in flight per mapping,
//! per-key order in Kafka holds without any producer setting.
//!
//! What the caller's own `ClientConfig` still decides
//! (docs/architecture.md §192, measured in docs/performance.md):
//!
//! - **`linger.ms=0`.** librdkafka waits `linger.ms` (default 5) for
//!   more records before sending a batch. With one record in flight there
//!   is never a second one to wait for, so every event pays the full
//!   wait: about 165 events/s per mapping at the default against about
//!   2,000 at 0, against a local broker.
//! - `enable.idempotence=true` stops the *producer's own* internal
//!   retries from writing a record twice. It does not deduplicate a
//!   record this crate sends again because its acknowledgement to skilj
//!   failed - delivery to Kafka is at-least-once either way.
//! - `compression.type`: every batch holds one record, so each payload is
//!   compressed on its own; whether that pays depends on the payload
//!   size. `lz4`, `snappy` and `gzip` work with this crate's build of
//!   librdkafka. `zstd` needs this crate's `zstd` feature, which is off
//!   by default: without it, creating the producer fails with
//!   "libzstd not available at build time".
//! - `security.protocol`: `SSL`, `SASL_SSL` (most managed Kafka services)
//!   and `SCRAM-SHA-*` work with the default `ssl-vendored` feature, which
//!   builds OpenSSL from source (a C compiler, perl and make) and links it
//!   statically, so a `FROM scratch` image still works. With
//!   `default-features = false` they fail when the client is created;
//!   add `ssl` to link the system OpenSSL instead. Kerberos (`GSSAPI`)
//!   needs `gssapi`, which links the system libsasl2 (`libsasl2-dev` on
//!   Debian, `cyrus-sasl-devel` on RHEL).
//!
//! ```rust,no_run
//! use rdkafka::producer::FutureProducer;
//! use rdkafka::ClientConfig;
//!
//! let producer: FutureProducer = ClientConfig::new()
//!     .set("bootstrap.servers", "localhost:9092")
//!     .set("linger.ms", "0")
//!     .set("enable.idempotence", "true")
//!     .set("compression.type", "lz4")
//!     .create()
//!     .expect("producer creation failed");
//! ```

use futures_util::stream::{FuturesUnordered, StreamExt};
use jiff::Timestamp;
use rdkafka::consumer::{CommitMode, Consumer, StreamConsumer};
use rdkafka::message::{Header, Headers, OwnedHeaders, OwnedMessage};
use rdkafka::producer::{FutureProducer, FutureRecord};
use rdkafka::{Message, Offset, TopicPartitionList};
use std::collections::{HashMap, VecDeque};
use std::time::Duration;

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

/// Header names for the two issue #18 ids this bridge carries
/// across the Kafka boundary, both directions. Kafka's own message
/// headers are fully custom (no native correlation/causation concept the
/// way AMQP has `correlation-id`), so both get a `Skilj-`-prefixed
/// header rather than reusing [`correlation_key`]'s own Kafka message
/// *key* - that's an unrelated, pre-existing concept (a DCB-tag-derived
/// partition-routing key), not a business-transaction id, and the two
/// must not be conflated.
const CORRELATION_ID_HEADER: &str = "Skilj-Correlation-Id";
const CAUSATION_ID_HEADER: &str = "Skilj-Causation-Id";

// --- outbound: skilj event -> Kafka ---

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
    #[error("producing to Kafka: {0}")]
    Produce(#[from] rdkafka::error::KafkaError),
    /// `OutboundMapping::event_type` doesn't match what the
    /// `EventReadToken` given as its own `credential` actually serves -
    /// almost certainly a copy-paste misconfiguration, the identical
    /// check `skilj_temporal::poll_once` already makes.
    #[error(
        "OutboundMapping declares event_type \"{declared}\", but its own credential is scoped \
         to \"{actual}\" - wrong token for this mapping"
    )]
    EventTypeMismatch { declared: String, actual: String },
    /// A Kafka message's own payload wasn't valid JSON - unrecoverable
    /// the same way `skilj_temporal`'s own `NoCorrelationTag` is: no
    /// amount of retrying produces valid JSON out of bytes that aren't.
    /// [`run_inbound`] parks it on the first failure, raw content kept,
    /// and commits past it - it doesn't retry (docs/architecture.md §144).
    #[error("Kafka message payload is not valid JSON: {0}")]
    MalformedPayload(#[from] serde_json::Error),
    /// A `skilj_bridge::SkiljError` this bridge predates - a newer
    /// `skilj-bridge` than it was released with (docs/architecture.md
    /// §219). Retried like any other failure.
    #[error(transparent)]
    OtherSkilj(skilj_bridge::SkiljError),
    /// A mapping's `InboundAction` this bridge predates - a newer
    /// `skilj-bridge` than it was released with (docs/architecture.md
    /// §219). Neither retried nor parked: the message's partition halts,
    /// uncommitted, until the process restarts on an updated build.
    #[error("{what} has a value this bridge does not support; update all skilj crates to the same version")]
    Unsupported { what: &'static str },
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

/// Kafka's own half of [`skilj_bridge::outbound_cycle`]: produces one
/// event to the mapping's topic, keyed by its [`correlation_key`].
struct KafkaSink<'a> {
    producer: &'a FutureProducer,
    mapping: &'a OutboundMapping,
}

impl skilj_bridge::OutboundSink for KafkaSink<'_> {
    type Error = BridgeError;

    fn broker_name(&self) -> &'static str {
        "Kafka"
    }

    async fn deliver(&mut self, event: &ConsumedEvent) -> Result<(), BridgeError> {
        let key = correlation_key(self.mapping.key_tag_key.as_deref(), &event.tags);
        let payload = event.payload.to_string();
        let mut record = FutureRecord::to(&self.mapping.destination).payload(&payload);
        if let Some(k) = key.as_deref() {
            record = record.key(k);
        }
        // issue #18 - forwards the event's own correlation_id/
        // causation_id (always present on correlation_id, per the spec's
        // own CorrelationIdIsAlwaysRecorded invariant; causation_id absent
        // for a root event) as headers, distinct from `key` above.
        let mut headers = OwnedHeaders::new();
        if let Some(id) = &event.metadata.correlation_id {
            headers = headers.insert(Header {
                key: CORRELATION_ID_HEADER,
                value: Some(id),
            });
        }
        if let Some(id) = &event.metadata.causation_id {
            headers = headers.insert(Header {
                key: CAUSATION_ID_HEADER,
                value: Some(id),
            });
        }
        if headers.count() > 0 {
            record = record.headers(headers);
        }
        self.producer
            .send(record, Duration::from_secs(10))
            .await
            .map_err(|(e, _)| e)?;
        Ok(())
    }
}

/// One fetch-produce-ack cycle for a single [`OutboundMapping`] -
/// [`run_outbound`] is just this in a loop. Exposed separately so it can
/// be driven directly in tests without needing to interrupt a running
/// loop, the same shape `skilj_temporal::poll_once` already has. See
/// [`skilj_bridge::outbound_cycle`] for what a cycle does: events are
/// produced strictly in sequence order, one at a time, and acknowledged
/// once per contiguous run; it returns how many were produced and
/// acknowledged. An event is acknowledged only after Kafka accepted it,
/// so a crash in between produces it again next cycle - and that second
/// produce does land on Kafka: `enable.idempotence` only covers the
/// producer's own internal retries (see this crate's own "Producer
/// configuration" section), so Kafka consumers must tolerate duplicates.
pub async fn produce_once(
    http: &reqwest::Client,
    skilj_base_url: &str,
    producer: &FutureProducer,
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
    let mut sink = KafkaSink { producer, mapping };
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
/// the identical shape `skilj_temporal::run` already has, including why
/// a real deployment runs one [`OutboundMapping`] per task
/// (`tokio::spawn`) rather than calling this with more than one mapping
/// serially. `retry_policy` applies to every mapping alike - see
/// [`produce_once`]'s own doc comment and this crate's own "Dead-letter/
/// parking" section for what it governs.
///
/// See this crate's own "Producer configuration" section for which
/// `producer` settings matter.
pub async fn run_outbound(
    skilj_base_url: &str,
    producer: &FutureProducer,
    mappings: &[OutboundMapping],
    poll_interval: Duration,
    retry_policy: &skilj_retry::RetryPolicy,
) -> ! {
    run_outbound_until(
        skilj_base_url,
        producer,
        mappings,
        poll_interval,
        retry_policy,
        std::future::pending(),
    )
    .await;
    unreachable!("run_outbound_until only returns once `stop` resolves, and `pending()` never does")
}

/// [`run_outbound`] until `stop` resolves (docs/architecture.md §129):
/// the cycle in progress - an event being produced and acknowledged -
/// completes, then this returns. Aborting the task instead can land
/// between producing and acknowledging, and the event is produced again
/// on the next start: a duplicate for the topic's consumers. `stop` is
/// raced only against the idle sleep between cycles and checked after
/// each cycle.
pub async fn run_outbound_until(
    skilj_base_url: &str,
    producer: &FutureProducer,
    mappings: &[OutboundMapping],
    poll_interval: Duration,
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
                producer,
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

// --- inbound: Kafka -> skilj ---

/// Reads a header's value as UTF-8 text - `None` for a missing header, a
/// header present with no value (Kafka allows this), or one whose bytes
/// aren't valid UTF-8. [`run_inbound`]'s own extraction step for
/// `CORRELATION_ID_HEADER`/`CAUSATION_ID_HEADER`, kept as a free
/// function rather than inlined so [`dispatch_inbound_message`] itself
/// stays header-type-agnostic (see its own doc comment on why it takes
/// plain `Option<&str>` rather than a whole headers object). Public so
/// integration tests can assert on a real produced message's own headers
/// without reimplementing this lookup.
pub fn header_str<'a, H: Headers>(headers: Option<&'a H>, key: &str) -> Option<&'a str> {
    let headers = headers?;
    headers
        .iter()
        .find(|h| h.key == key)
        .and_then(|h| h.value)
        .and_then(|v| std::str::from_utf8(v).ok())
}

/// Whether this bridge knows `action` - false for a variant a newer
/// `skilj-bridge` added (docs/architecture.md §219).
fn action_supported(action: &InboundAction) -> bool {
    matches!(
        action,
        InboundAction::Record { .. } | InboundAction::Trigger { .. }
    )
}

/// Dispatches one Kafka message to skilj - the one place [`InboundAction`]
/// is interpreted. Exposed separately from [`run_inbound`] so it can be
/// tested directly against raw `(topic, partition, offset, payload)`
/// values, without needing a real `rdkafka` message object at all - the
/// same "pure fields in, one HTTP call out" shape [`produce_once`]'s own
/// per-event body has. `correlation_id`/`causation_id` (issue
/// #18) are plain `Option<&str>` for the identical reason - `run_inbound`
/// extracts them from the real message's own headers via [`header_str`]
/// before calling.
///
/// `"{topic}:{partition}"` is this message's own redelivery-safety
/// partition key, `offset` its own sequence - Kafka's guarantee of
/// strictly increasing, in-order delivery within one partition is
/// exactly what both [docs/architecture.md §39](../../docs/architecture.md#external-message-dedup-create-external-event)'s `dedupe` watermark and
/// `submitCommand`'s own idempotency key rely on, the same property
/// `skilj_temporal`'s own `"{run_id}:{activity_id}"` convention ([§34](../../docs/architecture.md#skilj-temporal-plan)
/// phase 1) already leans on one level further out.
/// The exact `ExternalEventRequest`/`CommandTriggerRequest` body
/// [`dispatch_inbound_message`] sends for `mapping`/`payload_json` -
/// factored out so [`report_parked_delivery`] can store the identical
/// body a `retryParkedDelivery` redrive later needs, without either
/// duplicating this shape or sending a live HTTP request just to build
/// it.
fn inbound_request_body(
    mapping: &InboundMapping,
    payload_json: &serde_json::Value,
    partition_key: &str,
    offset: i64,
    correlation_id: Option<&str>,
    causation_id: Option<&str>,
) -> serde_json::Value {
    match &mapping.action {
        InboundAction::Record { .. } => serde_json::json!({
            "payload": payload_json,
            "sourceContent": format!("kafka:{partition_key}:{offset}"),
            "dedupe": { "partitionKey": partition_key, "sequence": offset },
            "correlationId": correlation_id,
            "causationId": causation_id,
        }),
        InboundAction::Trigger { .. } => serde_json::json!({
            "payload": payload_json,
            "correlationId": correlation_id,
            "causationId": causation_id,
        }),
        // Not reached: an action this bridge predates halts its partition
        // before anything is parked (docs/architecture.md §219).
        _ => serde_json::Value::Null,
    }
}

/// The `Idempotency-Key` a `Trigger` mapping's request carries for the
/// message at `partition_key`/`offset` - `None` for `Record`, which
/// dedupes via its body's own `dedupe` cursor instead. Shared by
/// [`dispatch_inbound_message`] (as the header) and
/// [`report_parked_delivery`] (so `retryParkedDelivery` redrives under
/// the same key, deduping against the original attempt if it committed
/// after all).
fn inbound_idempotency_key(
    mapping: &InboundMapping,
    partition_key: &str,
    offset: i64,
) -> Option<String> {
    match mapping.action {
        InboundAction::Record { .. } => None,
        InboundAction::Trigger { .. } => Some(format!("{partition_key}:{offset}")),
        _ => None,
    }
}

#[allow(
    clippy::too_many_arguments,
    reason = "the HTTP client, skilj URL and mapping, plus the message's own fields"
)]
pub async fn dispatch_inbound_message(
    http: &reqwest::Client,
    skilj_base_url: &str,
    mapping: &InboundMapping,
    topic: &str,
    partition: i32,
    offset: i64,
    payload: &[u8],
    correlation_id: Option<&str>,
    causation_id: Option<&str>,
) -> Result<(), BridgeError> {
    // An action this bridge predates is refused, not guessed at: the
    // caller halts its partition (docs/architecture.md §219). Checked before
    // the payload is parsed, so a malformed message on such a mapping
    // halts too rather than being parked with a body nobody could build.
    if !action_supported(&mapping.action) {
        return Err(BridgeError::Unsupported {
            what: "InboundAction",
        });
    }
    let payload_json: serde_json::Value = serde_json::from_slice(payload)?;
    let partition_key = format!("{topic}:{partition}");
    let body = inbound_request_body(
        mapping,
        &payload_json,
        &partition_key,
        offset,
        correlation_id,
        causation_id,
    );

    skilj_bridge::post_inbound(
        http,
        skilj_base_url,
        mapping,
        &body,
        inbound_idempotency_key(mapping, &partition_key, offset).as_deref(),
    )
    .await?;
    // A `Trigger` rejection is reported as a `200 { accepted: false, ... }`
    // per §5.4/§7.3, not an HTTP error - deliberately not inspected
    // here: the message itself was successfully delivered and decided
    // upon, which is all this bridge ever promises, so the offset still
    // commits (`run_inbound`) either way. A business rejection is not
    // this bridge's own concern to retry.
    Ok(())
}

/// issue #21 - reports a message [`run_inbound`] gave up
/// retrying to skilj's own `POST /v1/parked-deliveries`, using the same
/// credential `mapping` already carries (that route resolves the
/// bounded context from the presented token itself, the identical
/// capability-based design this bridge's every other call already
/// relies on). `identifier` is `"{topic}:{partition}:{offset}"` -
/// `request` is [`inbound_request_body`]'s own output, the exact body
/// that kept failing, and `idempotency_key` the header it was sent with
/// ([`inbound_idempotency_key`]), both stored so a later
/// `retryParkedDelivery` redrives the identical request.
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
        "kafka-inbound",
        identifier,
        request,
        idempotency_key,
        error,
        attempt_count,
        first_failed_at,
    )
    .await?)
}

/// How many received messages one partition may have waiting behind the
/// one in flight before [`run_inbound`] pauses fetching it
/// (docs/architecture.md §174). Fetching resumes once its queue is down
/// to half of this.
pub const INBOUND_PARTITION_BUFFER: usize = 64;

/// What [`handle_inbound_message`] ended with.
enum Handled {
    /// Dispatched, or parked and reported - commit its offset.
    Commit,
    /// Asked to stop before either happened - leave it uncommitted.
    Stopped,
}

/// One partition's state in [`run_inbound_until`]: whether a message of
/// it is in flight, whether it is paused (backpressure or exhausted at
/// `i64::MAX`), whether it reached the terminal `i64::MAX` offset, the
/// messages received behind the in-flight batch, and the offset the next
/// new message must be at least.
struct PartitionQueue<'m> {
    busy: bool,
    paused: bool,
    exhausted: bool,
    queue: VecDeque<(OwnedMessage, &'m InboundMapping)>,
    next_offset: i64,
}

/// Returns the next Kafka offset to commit (`offset + 1`), or `None` when
/// `offset` is `i64::MAX` and cannot advance without overflowing.
fn checked_commit_offset(topic: &str, partition: i32, offset: i64) -> Option<Offset> {
    match offset.checked_add(1) {
        Some(next) => Some(Offset::Offset(next)),
        None => {
            tracing::error!(
                topic,
                partition,
                offset,
                "Kafka offset cannot advance past i64::MAX - skipping commit"
            );
            None
        }
    }
}

/// Advances `next_offset` past `msg_offset` when it is new and representable.
/// Returns `false` for duplicate offsets (`< *next_offset`) or at `i64::MAX`,
/// leaving `*next_offset` unchanged.
fn advance_next_offset(
    next_offset: &mut i64,
    topic: &str,
    partition: i32,
    msg_offset: i64,
) -> bool {
    if msg_offset < *next_offset {
        tracing::debug!(
            topic,
            partition,
            offset = msg_offset,
            "message already received - skipping"
        );
        return false;
    }
    let Some(next) = msg_offset.checked_add(1) else {
        tracing::error!(
            topic,
            partition,
            offset = msg_offset,
            "Kafka offset reached i64::MAX - skipping message and exhausting partition"
        );
        return false;
    };
    *next_offset = next;
    true
}

/// Outcome of recording a received message's offset in a partition queue.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum PartitionOffsetOutcome {
    /// Message is new and representable; enqueue or dispatch it.
    Accept,
    /// Message is skipped (already received or partition already exhausted).
    Skip,
    /// Message offset is `i64::MAX`; skip it, mark the partition exhausted,
    /// and pause fetching on that partition while already-queued `< i64::MAX`
    /// messages drain and other partitions continue running.
    ExhaustAndPause,
}

fn record_partition_offset(
    state: &mut PartitionQueue<'_>,
    topic: &str,
    partition: i32,
    msg_offset: i64,
) -> PartitionOffsetOutcome {
    if state.exhausted {
        return PartitionOffsetOutcome::Skip;
    }
    if advance_next_offset(&mut state.next_offset, topic, partition, msg_offset) {
        return PartitionOffsetOutcome::Accept;
    }
    if msg_offset == i64::MAX {
        state.exhausted = true;
        state.paused = true;
        return PartitionOffsetOutcome::ExhaustAndPause;
    }
    PartitionOffsetOutcome::Skip
}

/// Returns `true` when a paused partition should resume fetching after
/// draining to or below half the buffer. Exhausted partitions never resume.
fn should_resume_partition(state: &PartitionQueue<'_>) -> bool {
    state.paused && !state.exhausted && state.queue.len() <= INBOUND_PARTITION_BUFFER / 2
}

/// The next messages of a partition, up to `max`, in order, with their
/// mapping - one partition is one topic, so one mapping. `None` when none
/// are waiting.
fn take_batch<'m>(
    state: &mut PartitionQueue<'m>,
    max: usize,
) -> Option<(Vec<OwnedMessage>, &'m InboundMapping)> {
    let count = state.queue.len().min(max.max(1));
    let mut msgs = Vec::with_capacity(count);
    let mut mapping = None;
    for (msg, m) in state.queue.drain(..count) {
        msgs.push(msg);
        mapping = Some(m);
    }
    mapping.map(|mapping| (msgs, mapping))
}

fn partition_list(topic: &str, partition: i32) -> TopicPartitionList {
    let mut list = TopicPartitionList::new();
    list.add_partition(topic, partition);
    list
}

/// Commits `msg`'s offset - the next offset to read, like
/// `commit_message` does.
fn commit(consumer: &StreamConsumer, msg: &OwnedMessage) {
    let Some(next) = checked_commit_offset(msg.topic(), msg.partition(), msg.offset()) else {
        return;
    };
    let mut list = TopicPartitionList::new();
    if let Err(e) = list.add_partition_offset(msg.topic(), msg.partition(), next) {
        tracing::error!("committing a Kafka offset failed: {e}");
        return;
    }
    if let Err(e) = consumer.commit(&list, CommitMode::Async) {
        tracing::error!("committing a Kafka offset failed: {e}");
    }
}

/// Returns the last message in the leading contiguous `Handled::Commit`
/// prefix of `handled`, stopping at the first `Handled::Stopped`.
/// Returns `None` when `handled` is empty or starts with `Handled::Stopped`.
fn highest_contiguous_commit(handled: &[(OwnedMessage, Handled)]) -> Option<&OwnedMessage> {
    handled
        .iter()
        .take_while(|(_, outcome)| matches!(outcome, Handled::Commit))
        .map(|(msg, _)| msg)
        .last()
}

/// Commits at most one offset for a completed batch returned by
/// [`handle_inbound_messages`]: the highest contiguous `Handled::Commit`
/// message from the start of the batch, never past a `Handled::Stopped`.
fn commit_handled(consumer: &StreamConsumer, handled: &[(OwnedMessage, Handled)]) {
    if let Some(msg) = highest_contiguous_commit(handled) {
        commit(consumer, msg);
    }
}

/// Resolves once `stop` has been set - [`run_inbound_until`]'s signal to
/// a message's retry backoff that the loop is stopping.
async fn stopping(mut stop: tokio::sync::watch::Receiver<bool>) {
    let _ = stop.wait_for(|stopping| *stopping).await;
}

/// The batch body and `Idempotency-Key` of `msg` (docs/architecture.md
/// §227) - `None` for a message only the single-message path can handle:
/// an action this build predates (it halts) or a payload that isn't JSON
/// (it is parked).
fn batch_item(
    mapping: &InboundMapping,
    msg: &OwnedMessage,
) -> Option<(serde_json::Value, Option<String>)> {
    if !action_supported(&mapping.action) {
        return None;
    }
    let payload_json: serde_json::Value =
        serde_json::from_slice(msg.payload().unwrap_or_default()).ok()?;
    let partition_key = format!("{}:{}", msg.topic(), msg.partition());
    let headers = msg.headers();
    let body = inbound_request_body(
        mapping,
        &payload_json,
        &partition_key,
        msg.offset(),
        header_str(headers, CORRELATION_ID_HEADER),
        header_str(headers, CAUSATION_ID_HEADER),
    );
    Some((
        body,
        inbound_idempotency_key(mapping, &partition_key, msg.offset()),
    ))
}

/// Dispatches consecutive messages of one partition, in offset order -
/// everything [`run_inbound`] does for them before their offsets are
/// committed. As many as possible go to skilj together
/// ([`skilj_bridge::post_inbound_batch`], docs/architecture.md §227); the
/// first that the batch didn't get done goes through
/// [`dispatch_with_retry`] alone, retried and finally parked as before,
/// and the rest are batched again after it. Returns the messages it
/// handled, in order, so the caller can commit the highest contiguous
/// `Handled::Commit` offset once for the batch; once one is `Stopped`,
/// the rest are left out, uncommitted.
async fn handle_inbound_messages(
    http: &reqwest::Client,
    skilj_base_url: &str,
    mapping: &InboundMapping,
    retry_policy: &skilj_retry::RetryPolicy,
    batcher: &skilj_bridge::InboundBatcher,
    msgs: Vec<OwnedMessage>,
    stop: tokio::sync::watch::Receiver<bool>,
) -> Vec<(OwnedMessage, Handled)> {
    let mut handled = Vec::with_capacity(msgs.len());
    let mut rest: VecDeque<OwnedMessage> = msgs.into();
    while !rest.is_empty() {
        let built: Vec<(serde_json::Value, Option<String>)> = rest
            .iter()
            .map_while(|msg| batch_item(mapping, msg))
            .collect();
        let items: Vec<skilj_bridge::InboundItem<'_>> = built
            .iter()
            .map(|(body, key)| skilj_bridge::InboundItem {
                body,
                idempotency_key: key.as_deref(),
            })
            .collect();
        let done =
            skilj_bridge::post_inbound_batch(http, skilj_base_url, mapping, batcher, &items).await;
        handled.extend(rest.drain(..done).map(|msg| (msg, Handled::Commit)));
        let Some(msg) = rest.pop_front() else {
            break;
        };
        let outcome = dispatch_with_retry(
            http,
            skilj_base_url,
            mapping,
            retry_policy,
            &msg,
            stop.clone(),
        )
        .await;
        let stopped = matches!(outcome, Handled::Stopped);
        handled.push((msg, outcome));
        if stopped {
            break;
        }
    }
    handled
}

async fn dispatch_with_retry(
    http: &reqwest::Client,
    skilj_base_url: &str,
    mapping: &InboundMapping,
    retry_policy: &skilj_retry::RetryPolicy,
    msg: &OwnedMessage,
    stop: tokio::sync::watch::Receiver<bool>,
) -> Handled {
    let topic = msg.topic();
    let partition = msg.partition();
    let offset = msg.offset();
    // `run_inbound_until` only queues messages with a payload.
    let payload = msg.payload().unwrap_or_default();
    let headers = msg.headers();
    let correlation_id = header_str(headers, CORRELATION_ID_HEADER);
    let causation_id = header_str(headers, CAUSATION_ID_HEADER);

    let mut retry = skilj_retry::MessageRetry::default();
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
                topic,
                partition,
                offset,
                offloaded.as_deref().unwrap_or(payload),
                correlation_id,
                causation_id,
            )
            .await
        }
        .await;
        let e = match attempt {
            Ok(()) => return Handled::Commit,
            Err(e) => e,
        };
        if e.is_too_large() {
            skilj_bridge::record_oversized_message(
                "kafka",
                &format!("{topic}:{partition}:{offset}"),
                &e.to_string(),
            );
            return Handled::Commit;
        }
        if let BridgeError::Unsupported { what } = &e {
            tracing::error!(
                topic,
                partition,
                offset,
                what,
                "message has a value this build predates - halting this partition \
                 uncommitted until the bridge is updated (docs/architecture.md §219)"
            );
            stopping(stop.clone()).await;
            return Handled::Stopped;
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
                    topic,
                    partition,
                    offset,
                    attempt,
                    error = %e,
                    "dispatch failed repeatedly - parking and committing so \
                     this message doesn't block progress forever"
                );
                let payload_json = parked_payload(offloaded.as_deref().unwrap_or(payload));
                let partition_key = format!("{topic}:{partition}");
                let body = inbound_request_body(
                    mapping,
                    &payload_json,
                    &partition_key,
                    offset,
                    correlation_id,
                    causation_id,
                );
                let identifier = format!("{partition_key}:{offset}");
                let idempotency_key = inbound_idempotency_key(mapping, &partition_key, offset);
                // docs/architecture.md §97: Kafka offsets are cumulative -
                // committing any later message in this partition would
                // commit past this one too. So until it is reported, this
                // partition doesn't move on: moving on would lose it,
                // neither processed nor parked.
                let mut report_attempt: u32 = 0;
                while let Err(report_err) = report_parked_delivery(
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
                            "kafka",
                            &identifier,
                            &report_err.to_string(),
                        );
                        return Handled::Commit;
                    }
                    report_attempt = report_attempt.saturating_add(1);
                    tracing::error!(
                        topic,
                        partition,
                        offset,
                        report_attempt,
                        "reporting this parked delivery failed - retrying; \
                         this partition waits until it succeeds: {report_err}"
                    );
                    tokio::select! {
                        biased;
                        () = stopping(stop.clone()) => return Handled::Stopped,
                        () = tokio::time::sleep(retry_policy.next_backoff(report_attempt)) => {}
                    }
                }
                return Handled::Commit;
            }
            skilj_retry::RetryDecision::Wait(backoff) => backoff,
            _ => {
                tracing::error!(
                    topic,
                    partition,
                    offset,
                    error = %e,
                    "retry decision this build predates - halting this partition \
                     uncommitted until the bridge is updated (docs/architecture.md §219)"
                );
                stopping(stop.clone()).await;
                return Handled::Stopped;
            }
        };
        tracing::warn!(
            topic,
            partition,
            offset,
            attempt = retry.attempt(),
            error = %e,
            "dispatch failed - retrying after backoff"
        );
        tokio::select! {
            biased;
            () = stopping(stop.clone()) => return Handled::Stopped,
            () = tokio::time::sleep(backoff) => {}
        }
    }
}

/// Runs forever: for every message this `consumer` receives (already
/// subscribed to whatever topics its own caller configured), looks up
/// the [`InboundMapping`] for that message's own topic and dispatches it
/// via [`dispatch_inbound_message`], committing the highest contiguous
/// handled offset once per completed batch (`CommitMode::Async` - the
/// caller's own `ClientConfig` must set `enable.auto.commit = false` for
/// this to be the only thing that ever advances it).
///
/// Messages of one partition are dispatched in offset order, one call in
/// flight - one message, or the ones that waited behind the previous
/// call, as a batch (docs/architecture.md §227); different partitions
/// are dispatched concurrently (docs/architecture.md §174, issue #60). So
/// this instance has as many requests to skilj in flight as it has
/// assigned partitions with work. Messages received for a partition
/// while one of its messages is in flight wait in a queue; once
/// [`INBOUND_PARTITION_BUFFER`] are waiting, fetching that partition is
/// paused until half of them are done. See the crate docs' *Inbound
/// concurrency* section for what this means for the order messages reach
/// skilj in.
///
/// issue #21: a dispatch failure is retried, *for this one
/// message*, with backoff up to `retry_policy` - not by relying on
/// Kafka's own redelivery, which doesn't apply within one running
/// session (an uncommitted offset only replays after a restart/
/// rebalance). Its partition waits meanwhile; the others carry on. Once
/// `retry_policy` exhausts, the message is reported to skilj via
/// `report_parked_delivery` and the offset is committed anyway - without
/// that, a poison message would block its partition's durable commit
/// point forever, redelivering an ever-growing backlog on every future
/// restart. If the *report* itself fails, it is retried (with
/// `retry_policy`'s backoff, logged each time) until it succeeds, and
/// nothing after this message in its partition is dispatched meanwhile:
/// offsets are cumulative, so committing any later message would commit
/// past this one and lose it (docs/architecture.md §97). If the report
/// fails with a permanent park refusal (`is_permanent_park_refusal`), the
/// unparkable message is logged via `skilj_bridge::record_unparkable_message`
/// and committed past so the partition does not wedge indefinitely, while
/// credential/auth, `5xx`, and transport errors still keep retrying.
/// An unmapped topic or an empty payload is logged and skipped - not
/// silently swallowed, but also not something retrying could ever fix.
/// Neither is committed here: an unmapped topic's messages stay
/// uncommitted (they are redelivered once a mapping exists), while an
/// empty payload's offset is committed past by the next message in its
/// partition, as offsets are cumulative.
///
/// `http` should be bounded by a timeout - [`http_client`] is - or one
/// request stuck on a dead connection stalls its partition forever (§82).
pub async fn run_inbound(
    consumer: &StreamConsumer,
    http: &reqwest::Client,
    skilj_base_url: &str,
    mappings: &HashMap<String, InboundMapping>,
    retry_policy: &skilj_retry::RetryPolicy,
) -> ! {
    run_inbound_until(
        consumer,
        http,
        skilj_base_url,
        mappings,
        retry_policy,
        std::future::pending(),
    )
    .await;
    unreachable!("run_inbound_until only returns once `stop` resolves, and `pending()` never does")
}

/// [`run_inbound`] until `stop` resolves (docs/architecture.md §129).
/// Once it does, nothing new is received or started; the dispatches and
/// park reports in flight finish and are committed, while a message
/// waiting out a retry backoff is abandoned. Messages left uncommitted
/// come back on the next start, where skilj's own dedupe and
/// `Idempotency-Key` make the redelivery harmless.
pub async fn run_inbound_until(
    consumer: &StreamConsumer,
    http: &reqwest::Client,
    skilj_base_url: &str,
    mappings: &HashMap<String, InboundMapping>,
    retry_policy: &skilj_retry::RetryPolicy,
    stop: impl std::future::Future<Output = ()>,
) {
    run_inbound_until_with(
        consumer,
        http,
        skilj_base_url,
        mappings,
        retry_policy,
        InboundBatching::default(),
        stop,
    )
    .await
}

/// [`run_inbound_until`] with its batching chosen (docs/architecture.md
/// §227). A partition's messages that wait behind the ones in flight go
/// to skilj together, up to `batching.max_items` a call, still in offset
/// order and still one call in flight per partition; with
/// `batching.linger`, a partition that was idle waits that long after a
/// message arrives for more to join it. [`run_inbound`] and
/// [`run_inbound_until`] use [`InboundBatching::default`];
/// [`InboundBatching::off`] sends one message a call, as before batching.
/// Once a partition's batch finishes (including while draining in-flight
/// work after `stop` resolves), the loop commits at most once - the
/// highest contiguous handled offset from the start of the batch, never
/// past a message left uncommitted because `stop` resolved.
pub async fn run_inbound_until_with(
    consumer: &StreamConsumer,
    http: &reqwest::Client,
    skilj_base_url: &str,
    mappings: &HashMap<String, InboundMapping>,
    retry_policy: &skilj_retry::RetryPolicy,
    batching: InboundBatching,
    stop: impl std::future::Future<Output = ()>,
) {
    let mut stop = std::pin::pin!(stop);
    let batcher = skilj_bridge::InboundBatcher::new(batching);
    // Said once up front rather than first on a message: each partition
    // of such a topic halts on its first message, while the other topics
    // carry on (docs/architecture.md §219).
    for (topic, mapping) in mappings {
        if !action_supported(&mapping.action) {
            tracing::error!(
                topic,
                "this topic's InboundAction is one this build predates - each of its \
                 partitions halts, uncommitted, until the bridge is updated \
                 (docs/architecture.md §219)"
            );
        }
    }
    let (stopping_tx, stopping_rx) = tokio::sync::watch::channel(false);
    let start = |msgs: Vec<OwnedMessage>, mapping| {
        handle_inbound_messages(
            http,
            skilj_base_url,
            mapping,
            retry_policy,
            &batcher,
            msgs,
            stopping_rx.clone(),
        )
    };
    let mut partitions: HashMap<(String, i32), PartitionQueue<'_>> = HashMap::new();
    let mut in_flight = FuturesUnordered::new();
    // Idle partitions waiting out `batching.linger` before they start.
    let mut lingering = FuturesUnordered::new();
    loop {
        tokio::select! {
            biased;
            () = &mut stop => break,
            Some(handled) = in_flight.next() => {
                let handled: Vec<(OwnedMessage, Handled)> = handled;
                let Some(key) = handled
                    .first()
                    .map(|(msg, _)| (msg.topic().to_string(), msg.partition()))
                else {
                    continue;
                };
                commit_handled(consumer, &handled);
                let Some(state) = partitions.get_mut(&key) else {
                    continue;
                };
                match take_batch(state, batcher.max_items()) {
                    Some((next, mapping)) => in_flight.push(start(next, mapping)),
                    None => state.busy = false,
                }
                if should_resume_partition(state) {
                    state.paused = false;
                    if let Err(e) = consumer.resume(&partition_list(&key.0, key.1)) {
                        // Most likely revoked meanwhile; a new assignment
                        // starts unpaused.
                        tracing::debug!(topic = key.0, partition = key.1, "resuming failed: {e}");
                    }
                }
            }
            Some(key) = lingering.next() => {
                let Some(state) = partitions.get_mut(&key) else {
                    continue;
                };
                match take_batch(state, batcher.max_items()) {
                    Some((msgs, mapping)) => in_flight.push(start(msgs, mapping)),
                    None => state.busy = false,
                }
            }
            received = consumer.recv() => {
                let msg = match received {
                    Ok(msg) => msg,
                    Err(e) => {
                        tracing::error!("Kafka consumer error: {e}");
                        continue;
                    }
                };
                let topic = msg.topic();
                let Some(mapping) = mappings.get(topic) else {
                    tracing::warn!(
                        topic,
                        "message on an unmapped topic - skipping, not committing"
                    );
                    continue;
                };
                if msg.payload().is_none() {
                    tracing::warn!(
                        topic,
                        partition = msg.partition(),
                        offset = msg.offset(),
                        "message has no payload - skipping, not committing"
                    );
                    continue;
                }
                let state = partitions
                    .entry((topic.to_string(), msg.partition()))
                    .or_insert_with(|| PartitionQueue {
                        busy: false,
                        paused: false,
                        exhausted: false,
                        queue: VecDeque::new(),
                        next_offset: i64::MIN,
                    });
                // A rebalance that hands this partition back can fetch
                // again from the last committed offset - messages already
                // queued or handled here. Dispatching them again would be
                // harmless (skilj dedupes them) but out of order.
                // At i64::MAX, no representable next offset exists, so mark
                // the partition exhausted and pause fetching while queued
                // messages below i64::MAX finish draining.
                match record_partition_offset(state, topic, msg.partition(), msg.offset()) {
                    PartitionOffsetOutcome::Accept => {}
                    PartitionOffsetOutcome::Skip => continue,
                    PartitionOffsetOutcome::ExhaustAndPause => {
                        if let Err(e) = consumer.pause(&partition_list(topic, msg.partition())) {
                            tracing::warn!(
                                topic,
                                partition = msg.partition(),
                                "pausing an exhausted partition failed: {e}"
                            );
                        }
                        continue;
                    }
                }
                let partition = msg.partition();
                let msg = msg.detach();
                if !state.busy {
                    state.busy = true;
                    if batcher.linger().is_zero() || batcher.max_items() <= 1 {
                        in_flight.push(start(vec![msg], mapping));
                    } else {
                        state.queue.push_back((msg, mapping));
                        let key = (topic.to_string(), partition);
                        let linger = batcher.linger();
                        lingering.push(async move {
                            tokio::time::sleep(linger).await;
                            key
                        });
                    }
                    continue;
                }
                state.queue.push_back((msg, mapping));
                if state.queue.len() >= INBOUND_PARTITION_BUFFER {
                    state.paused = true;
                    if let Err(e) = consumer.pause(&partition_list(topic, partition)) {
                        tracing::warn!(topic, "pausing a partition failed: {e}");
                    }
                }
            }
        }
    }
    let _ = stopping_tx.send(true);
    while let Some(handled) = in_flight.next().await {
        commit_handled(consumer, &handled);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn bridge_error_classifies_permanent_park_refusals() {
        let err = BridgeError::SkiljStatus {
            status: reqwest::StatusCode::CONFLICT,
            body: r#"{"code":"bounded_context_archived"}"#.to_string(),
        };
        assert!(err.is_permanent_park_refusal());
        let wrapped = BridgeError::from(skilj_bridge::SkiljError::SkiljStatus {
            status: reqwest::StatusCode::FORBIDDEN,
            body: r#"{"code":"grant_scope_mismatch"}"#.to_string(),
        });
        assert!(wrapped.is_permanent_park_refusal());
        let retryable = BridgeError::SkiljStatus {
            status: reqwest::StatusCode::FORBIDDEN,
            body: r#"{"code":"token_not_active"}"#.to_string(),
        };
        assert!(!retryable.is_permanent_park_refusal());
        assert!(!BridgeError::SkiljStatus {
            status: reqwest::StatusCode::UNAUTHORIZED,
            body: r#"{"code":"unrecognised_credential"}"#.to_string(),
        }
        .is_permanent_park_refusal());
    }

    fn dummy_message(offset: i64) -> OwnedMessage {
        OwnedMessage::new(
            None,
            None,
            "orders".to_string(),
            rdkafka::Timestamp::NotAvailable,
            0,
            offset,
            None,
        )
    }

    #[test]
    fn highest_contiguous_commit_handles_empty_leading_stopped_mixed_and_all_commit() {
        assert!(highest_contiguous_commit(&[]).is_none());

        let leading_stopped = vec![(dummy_message(0), Handled::Stopped)];
        assert!(highest_contiguous_commit(&leading_stopped).is_none());

        let stopped_then_commit = vec![
            (dummy_message(0), Handled::Stopped),
            (dummy_message(1), Handled::Commit),
        ];
        assert!(highest_contiguous_commit(&stopped_then_commit).is_none());

        let prefix_then_stopped = vec![
            (dummy_message(0), Handled::Commit),
            (dummy_message(1), Handled::Commit),
            (dummy_message(2), Handled::Stopped),
        ];
        assert_eq!(
            highest_contiguous_commit(&prefix_then_stopped).map(Message::offset),
            Some(1)
        );

        let gap_stopped = vec![
            (dummy_message(0), Handled::Commit),
            (dummy_message(1), Handled::Stopped),
            (dummy_message(2), Handled::Commit),
        ];
        assert_eq!(
            highest_contiguous_commit(&gap_stopped).map(Message::offset),
            Some(0)
        );

        let all_commit = vec![
            (dummy_message(0), Handled::Commit),
            (dummy_message(1), Handled::Commit),
            (dummy_message(2), Handled::Commit),
        ];
        assert_eq!(
            highest_contiguous_commit(&all_commit).map(Message::offset),
            Some(2)
        );
    }

    #[test]
    fn checked_commit_offset_rejects_i64_max() {
        assert_eq!(checked_commit_offset("orders", 0, i64::MAX), None);
        assert_eq!(
            checked_commit_offset("orders", 0, i64::MAX - 1),
            Some(Offset::Offset(i64::MAX))
        );
    }

    #[test]
    fn advance_next_offset_rejects_i64_max() {
        let mut next = i64::MAX - 1;
        assert!(!advance_next_offset(&mut next, "orders", 0, i64::MAX - 2));
        assert_eq!(next, i64::MAX - 1);
        assert!(advance_next_offset(&mut next, "orders", 0, i64::MAX - 1));
        assert_eq!(next, i64::MAX);
        assert!(!advance_next_offset(&mut next, "orders", 0, i64::MAX));
        assert_eq!(next, i64::MAX);

        // Exercise the terminal partition lifecycle: already-queued `< i64::MAX`
        // messages drain and commit, exhaustion pauses the partition, buffered
        // post-exhaustion deliveries are skipped, and draining never resumes it.
        let mapping = InboundMapping {
            credential: "tok.sec".to_string(),
            action: skilj_bridge::InboundAction::Record {
                event_type: "OrderPlaced".to_string(),
            },
            blobs: None,
        };
        let mut state = PartitionQueue {
            busy: true,
            paused: false,
            exhausted: false,
            queue: VecDeque::new(),
            next_offset: i64::MAX - 1,
        };
        assert_eq!(
            record_partition_offset(&mut state, "orders", 0, i64::MAX - 1),
            PartitionOffsetOutcome::Accept
        );
        state
            .queue
            .push_back((dummy_message(i64::MAX - 1), &mapping));
        assert_eq!(
            record_partition_offset(&mut state, "orders", 0, i64::MAX),
            PartitionOffsetOutcome::ExhaustAndPause
        );
        assert!(state.exhausted);
        assert!(state.paused);
        assert_eq!(state.next_offset, i64::MAX);
        // Any buffered post-exhaustion delivery is skipped silently.
        assert_eq!(
            record_partition_offset(&mut state, "orders", 0, i64::MAX),
            PartitionOffsetOutcome::Skip
        );
        // Already-queued message below i64::MAX still drains for commit.
        let (drained, _) = take_batch(&mut state, 1).expect("queued message drains");
        assert_eq!(drained.len(), 1);
        assert_eq!(drained[0].offset(), i64::MAX - 1);
        assert_eq!(
            checked_commit_offset("orders", 0, drained[0].offset()),
            Some(Offset::Offset(i64::MAX))
        );
        assert!(state.queue.is_empty());
        // Exhausted partitions must never resume fetching even when empty.
        assert!(!should_resume_partition(&state));

        // Healthy paused partitions still resume once drained below threshold.
        let healthy = PartitionQueue {
            busy: true,
            paused: true,
            exhausted: false,
            queue: VecDeque::new(),
            next_offset: 10,
        };
        assert!(should_resume_partition(&healthy));
    }
}
