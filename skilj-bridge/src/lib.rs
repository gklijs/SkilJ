//! The skilj side of a message-broker bridge, shared by `skilj-kafka`,
//! `skilj-amqp` and `skilj-nats` (docs/architecture.md §165): consuming
//! and acknowledging a mapped event type's events (`GET
//! /v1/events/consume`, `POST /v1/events/consume/ack`), recording or
//! triggering from an inbound message (`POST /v1/events/external`, `POST
//! /v1/commands/trigger`), reporting a message that kept failing (`POST
//! /v1/parked-deliveries`), and which instance of a partitioned mapping
//! owns an event. Each bridge keeps only its broker-specific half and
//! re-exports the types its own public API names, so their APIs are
//! unchanged.
//!
//! **Stability:** an internal crate, published only because `skilj-kafka`,
//! `skilj-amqp`, `skilj-nats` and `skilj-temporal` depend on it. A patch
//! release never breaks it (those crates' published versions build
//! against it), but its API exists for them and may change in any minor
//! release without migration notes; depend on a bridge instead (README.md,
//! "Status and stability").
//!
//! Speaks skilj's wire protocol only - no dependency on `skilj-core` -
//! the same posture every bridge crate has.

// Every public item is documented; CI fails on a gap (`-D warnings`).
#![warn(missing_docs)]

use jiff::Timestamp;
use serde::Deserialize;

/// How long one HTTP request to skilj may take, end to end, before it
/// fails and the loop's own retry handling takes over. Without a bound, a
/// request stuck on a half-open connection (a network partition, a
/// stalled proxy) stalled the loop forever with nothing logged
/// (docs/architecture.md §82). Retrying after a timeout is safe: inbound
/// requests carry an idempotency key or dedupe cursor, and an outbound
/// consume's checkout lease covers one that was served but never answered.
pub const HTTP_REQUEST_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(30);

/// The `reqwest::Client` the bridges' loops use: bounded by
/// [`HTTP_REQUEST_TIMEOUT`] and a 10-second connect timeout. Pass it to
/// `run_inbound` too, unless the caller's own client is bounded already.
pub fn http_client() -> reqwest::Client {
    http_client_with_timeout(HTTP_REQUEST_TIMEOUT)
}

/// [`http_client`] with a request timeout of `timeout` instead.
pub fn http_client_with_timeout(timeout: std::time::Duration) -> reqwest::Client {
    reqwest::Client::builder()
        .timeout(timeout)
        .connect_timeout(std::time::Duration::from_secs(10).min(timeout))
        .build()
        .expect("a client with only timeouts configured always builds")
}

/// One event served by skilj's own `GET /v1/events/consume` - the subset
/// of `EventDto`'s wire shape (`skilj-rest/src/routes/mod.rs`) the bridges
/// need.
#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ConsumedEvent {
    /// The event's position in its bounded context's history.
    pub sequence: i64,
    /// The event type's name.
    pub event_type: String,
    /// The event's payload, as skilj serves it to this token.
    pub payload: serde_json::Value,
    /// The event's consistency tags.
    pub tags: Vec<Tag>,
    /// Defaults to no ids when a response leaves it out.
    #[serde(default)]
    pub metadata: ConsumedEventMetadata,
}

/// The subset of `EventDto.metadata`'s wire shape the bridges need - the
/// two issue #18 ids, forwarded onto an outbound message.
#[derive(Debug, Default, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ConsumedEventMetadata {
    /// The correlation id the event was written with, if any.
    pub correlation_id: Option<String>,
    /// The causation id the event was written with, if any.
    pub causation_id: Option<String>,
}

/// One of a [`ConsumedEvent`]'s consistency tags.
#[derive(Debug, Deserialize)]
pub struct Tag {
    /// The tag's key.
    pub key: String,
    /// The tag's value; `None` when the payload field it maps from was
    /// absent at write time.
    pub value: Option<String>,
}

/// `GET /v1/events/consume`'s response.
#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ConsumeResponse {
    /// The events served, in sequence order.
    pub events: Vec<ConsumedEvent>,
    /// The `EventReadToken`'s own scoped event type, echoed back on every
    /// response - [`consume`] checks it against the mapping's.
    pub event_type_name: String,
    /// The database epoch these events were read in (docs/architecture.md
    /// §176), sent back with their acknowledgement. `None` from a server
    /// that predates it.
    #[serde(default)]
    pub epoch: Option<String>,
}

/// The value of the tag named `key_tag_key` among `tags` - an outbound
/// message's key, group id or correlation header. `None` when
/// `key_tag_key` is `None`, or when the named tag is absent entirely or
/// present with a `null` value (the payload field it was mapped from was
/// itself absent at write time). Never an error: an unkeyed message is
/// still a valid message, the broker just gets to place it.
pub fn correlation_key(key_tag_key: Option<&str>, tags: &[Tag]) -> Option<String> {
    let key_tag_key = key_tag_key?;
    tags.iter().find(|t| t.key == key_tag_key)?.value.clone()
}

/// A failed call to skilj. Each bridge converts it into its own
/// `BridgeError`'s `Skilj`/`SkiljStatus`/`EventTypeMismatch` variants, and
/// a variant it predates into `OtherSkilj` (docs/architecture.md §219).
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum SkiljError {
    /// The request didn't get an answer: connecting, sending, a timeout,
    /// or a body that didn't decode.
    #[error("calling skilj's own REST surface: {0}")]
    Http(#[from] reqwest::Error),
    /// skilj answered with a status other than success.
    #[error("skilj returned {status}: {body}")]
    SkiljStatus {
        /// The HTTP status skilj answered with.
        status: reqwest::StatusCode,
        /// The response body, which carries skilj's error `code`.
        body: String,
    },
    /// A mapping's declared event type doesn't match what the
    /// `EventReadToken` given as its credential actually serves - almost
    /// certainly a copy-paste misconfiguration.
    #[error(
        "OutboundMapping declares event_type \"{declared}\", but its own credential is scoped \
         to \"{actual}\" - wrong token for this mapping"
    )]
    EventTypeMismatch {
        /// The event type the mapping declares.
        declared: String,
        /// The event type the token actually serves.
        actual: String,
    },
}

impl SkiljError {
    /// Whether skilj refused a position because the database's epoch
    /// changed since it was read - a failover or restore
    /// (`epoch_changed`, docs/architecture.md §176). Not a failure to retry
    /// or give up on: the consumed batch is stale, and the next consume
    /// reads from the read cursor as the new history has it.
    pub fn is_epoch_changed(&self) -> bool {
        match self {
            SkiljError::SkiljStatus { status, body } => {
                *status == reqwest::StatusCode::CONFLICT
                    && error_code(body).as_deref() == Some("epoch_changed")
            }
            _ => false,
        }
    }

    /// Whether skilj permanently refused a `POST /v1/parked-deliveries` call
    /// ([`permanent_park_refusal`]): retrying the park call will never succeed.
    pub fn is_permanent_park_refusal(&self) -> bool {
        match self {
            SkiljError::SkiljStatus { status, body } => permanent_park_refusal(*status, body),
            _ => false,
        }
    }
}

/// Classification shared by every bridge's own error type, so `skilj_bridge`
/// can decide "another instance can do it" / "permanent failure" without
/// knowing the broker-specific variants. Each bridge crate implements this
/// for its own `BridgeError` enum.
pub trait BridgeError: std::error::Error + Send + Sync + 'static {
    /// Whether skilj refused this with one of
    /// [`skilj_retry::ANOTHER_INSTANCE_CODES`]:
    /// the instance that took the request can't process it, so another one
    /// can - retried after [`skilj_retry::ANOTHER_INSTANCE_RETRY_DELAY`]
    /// without spending an attempt, and never parked (docs/architecture.md §161).
    fn another_instance_can_do_it(&self) -> bool;

    /// Whether no retry can change the outcome (e.g. a payload that isn't
    /// JSON) - such failures are parked at once.
    fn is_permanent(&self) -> bool;

    /// Whether skilj refused the message as too large
    /// ([`too_large_refusal`]): not retried and not parked.
    fn is_too_large(&self) -> bool;

    /// Whether `POST /v1/parked-deliveries` permanently refused this message
    /// ([`permanent_park_refusal`]): logged loudly and moved past instead of
    /// retried indefinitely.
    fn is_permanent_park_refusal(&self) -> bool {
        false
    }
}

/// Whether a skilj error response `body` carries one of
/// [`skilj_retry::ANOTHER_INSTANCE_CODES`]: the instance that took the
/// request can't process it, another one can - retried after
/// [`skilj_retry::ANOTHER_INSTANCE_RETRY_DELAY`] without spending an
/// attempt, and never parked (docs/architecture.md §161).
pub fn another_instance_refusal(body: &str) -> bool {
    error_code(body).is_some_and(|code| skilj_retry::another_instance_can_do_it(&code))
}

/// The `code` of a skilj error response `body`, when it is skilj's JSON
/// error shape.
fn error_code(body: &str) -> Option<String> {
    serde_json::from_str::<serde_json::Value>(body)
        .ok()?
        .get("code")?
        .as_str()
        .map(str::to_string)
}

/// `Err(SkiljStatus)` for a non-success response, with its body.
async fn require_success(response: reqwest::Response) -> Result<reqwest::Response, SkiljError> {
    if response.status().is_success() {
        return Ok(response);
    }
    let status = response.status();
    let body = response.text().await.unwrap_or_default();
    Err(SkiljError::SkiljStatus { status, body })
}

/// One manual-ack page of events for `credential` (`GET
/// /v1/events/consume?mode=manual`), checked to be of `event_type` - the
/// type the mapping declares.
pub async fn consume(
    http: &reqwest::Client,
    skilj_base_url: &str,
    credential: &str,
    event_type: &str,
) -> Result<ConsumeResponse, SkiljError> {
    let response = http
        .get(format!("{skilj_base_url}/v1/events/consume?mode=manual"))
        .bearer_auth(credential)
        .send()
        .await?;
    let consumed: ConsumeResponse = require_success(response).await?.json().await?;
    if consumed.event_type_name != event_type {
        return Err(SkiljError::EventTypeMismatch {
            declared: event_type.to_string(),
            actual: consumed.event_type_name,
        });
    }
    Ok(consumed)
}

/// Acknowledges `sequence` for `credential`'s read cursor (`POST
/// /v1/events/consume/ack`), with the `epoch` of the consume response that
/// served it (docs/architecture.md §176).
pub async fn ack(
    http: &reqwest::Client,
    skilj_base_url: &str,
    credential: &str,
    sequence: i64,
    epoch: Option<&str>,
) -> Result<(), SkiljError> {
    let response = http
        .post(format!("{skilj_base_url}/v1/events/consume/ack"))
        .bearer_auth(credential)
        .json(&serde_json::json!({ "sequence": sequence, "epoch": epoch }))
        .send()
        .await?;
    require_success(response).await?;
    Ok(())
}

/// One broker address's (topic, queue, subject) own mapping to a skilj
/// action - the inbound half.
pub struct InboundMapping {
    /// A credential scoped to whichever `action` needs it -
    /// `ExternalEventToken` for `Record`, `CommandToken` for `Trigger`.
    pub credential: String,
    /// What the address's messages become in skilj.
    pub action: InboundAction,
    /// The message's fields to store as blobs (docs/architecture.md §239),
    /// `None` for none. Everything else stays in the payload, and a payload
    /// still over the limit is refused like any other.
    pub blobs: Option<InboundBlobs>,
}

/// Which of a mapping's message fields become blobs.
pub struct InboundBlobs {
    /// The bounded context they are uploaded to: the mapping's type's.
    pub bounded_context: String,
    /// The fields. The type must declare each as a blob field.
    pub fields: Vec<InboundBlobField>,
}

/// One message field stored as a blob. Its value is always uploaded,
/// whatever its size, so the stored field has one shape: a `BlobRef`.
pub struct InboundBlobField {
    /// The field, dotted for a nested one. A list has each element uploaded.
    pub field: String,
    /// The media type its bytes are stored under.
    pub media_type: String,
    /// `(subject_key, subject_field)` for a blob encrypted under a
    /// subject's key, as the type's `BlobField` declares it: `subject_field`
    /// names the message field holding the subject's identifier.
    pub subject: Option<(String, String)>,
}

/// Bytes of one value: a string as its UTF-8, anything else as its JSON.
fn blob_bytes(value: &serde_json::Value) -> Vec<u8> {
    match value {
        serde_json::Value::String(text) => text.clone().into_bytes(),
        other => other.to_string().into_bytes(),
    }
}

/// The value at dotted `path`, for reading the subject.
fn value_at<'a>(root: &'a serde_json::Value, path: &str) -> Option<&'a serde_json::Value> {
    path.split('.')
        .try_fold(root, |value, part| value.get(part))
}

/// Uploads one value and answers its reference as a JSON value.
async fn upload_blob(
    http: &reqwest::Client,
    skilj_base_url: &str,
    mapping: &InboundMapping,
    bounded_context: &str,
    field: &InboundBlobField,
    subject_value: Option<&str>,
    value: &serde_json::Value,
) -> Result<serde_json::Value, SkiljError> {
    let mut request = http
        .post(format!("{skilj_base_url}/v1/blobs/{bounded_context}"))
        .bearer_auth(&mapping.credential)
        .header(reqwest::header::CONTENT_TYPE, field.media_type.as_str())
        .body(blob_bytes(value));
    if let (Some((subject_key, _)), Some(subject_value)) = (&field.subject, subject_value) {
        request = request.query(&[
            ("subjectKey", subject_key.as_str()),
            ("subjectValue", subject_value),
        ]);
    }
    let response = require_success(request.send().await?).await?;
    Ok(response.json().await?)
}

/// `payload` with every field of `mapping.blobs` uploaded and replaced by
/// its reference, or `None` when there is nothing to replace: no such
/// fields, or a message that isn't JSON, which goes on to be refused as
/// that. A bridge keeps what this answers across retries, so a retry
/// doesn't upload again, and parks it, because `retryParkedDelivery`
/// replays the stored request without the bridge.
pub async fn offload_blob_fields(
    http: &reqwest::Client,
    skilj_base_url: &str,
    mapping: &InboundMapping,
    payload: &[u8],
) -> Result<Option<Vec<u8>>, SkiljError> {
    let Some(blobs) = &mapping.blobs else {
        return Ok(None);
    };
    let Ok(mut message) = serde_json::from_slice::<serde_json::Value>(payload) else {
        return Ok(None);
    };
    let mut replaced = false;
    for field in &blobs.fields {
        let subject_value = field.subject.as_ref().and_then(|(_, subject_field)| {
            value_at(&message, subject_field).map(|value| match value {
                serde_json::Value::String(text) => text.clone(),
                other => other.to_string(),
            })
        });
        let mut parts = field.field.split('.').peekable();
        let mut target = Some(&mut message);
        while let Some(part) = parts.next() {
            target = target.and_then(|value| value.get_mut(part));
            if parts.peek().is_none() {
                break;
            }
        }
        let Some(target) = target.filter(|value| !value.is_null()) else {
            continue;
        };
        if let serde_json::Value::Array(items) = target {
            for item in items.iter_mut() {
                *item = upload_blob(
                    http,
                    skilj_base_url,
                    mapping,
                    &blobs.bounded_context,
                    field,
                    subject_value.as_deref(),
                    item,
                )
                .await?;
            }
        } else {
            *target = upload_blob(
                http,
                skilj_base_url,
                mapping,
                &blobs.bounded_context,
                field,
                subject_value.as_deref(),
                target,
            )
            .await?;
        }
        replaced = true;
    }
    if !replaced {
        return Ok(None);
    }
    Ok(Some(serde_json::to_vec(&message).unwrap_or_default()))
}

/// Whether a skilj error response `body` says this message can't ever be
/// stored: too large for a payload or a blob. Such a message isn't parked:
/// parking exists to retry what may yet succeed, and storing it there would
/// only move what the limit keeps out. The bridge calls
/// [`record_oversized_message`] and moves past it.
pub fn too_large_refusal(body: &str) -> bool {
    error_code(body).is_some_and(|code| code == "payload_too_large" || code == "blob_too_large")
}

/// Whether a skilj error response from `POST /v1/parked-deliveries` is a
/// permanent refusal that retrying can never fix: `400`, `413`, `409
/// bounded_context_archived`, or `403` with `external_creation_not_allowed`,
/// `rest_trigger_not_allowed`, or `grant_scope_mismatch`.
///
/// Credential/auth failures (`401`, `403 token_not_active`, `403
/// wrong_token_variant`), `5xx`, and transport errors stay retryable so a
/// revoked or misconfigured credential is not silently turned into message loss.
pub fn permanent_park_refusal(status: reqwest::StatusCode, body: &str) -> bool {
    status == reqwest::StatusCode::BAD_REQUEST
        || status == reqwest::StatusCode::PAYLOAD_TOO_LARGE
        || (status == reqwest::StatusCode::CONFLICT
            && error_code(body).as_deref() == Some("bounded_context_archived"))
        || (status == reqwest::StatusCode::FORBIDDEN
            && matches!(
                error_code(body).as_deref(),
                Some(
                    "external_creation_not_allowed"
                        | "rest_trigger_not_allowed"
                        | "grant_scope_mismatch"
                )
            ))
}

/// Logs and counts a message refused as too large that the bridge is moving
/// past. Its identifier is what finds it again in the broker.
pub fn record_oversized_message(source: &str, identifier: &str, error: &str) {
    static COUNTER: std::sync::LazyLock<opentelemetry::metrics::Counter<u64>> =
        std::sync::LazyLock::new(|| {
            opentelemetry::global::meter("skilj-bridge")
                .u64_counter("skilj.bridge.oversized_messages")
                .with_description("Inbound messages refused as too large and moved past")
                .build()
        });
    COUNTER.add(
        1,
        &[opentelemetry::KeyValue::new("source", source.to_string())],
    );
    tracing::warn!(
        source,
        identifier,
        error,
        "a message is too large to store - moving past it, not parking it \
         (docs/architecture.md §238): resend it from the broker if the limit is raised"
    );
}

/// Logs and counts an inbound message whose `POST /v1/parked-deliveries` call
/// was permanently refused and that the bridge is moving past. Its identifier
/// is what finds it again in the broker.
pub fn record_unparkable_message(source: &str, identifier: &str, error: &str) {
    static COUNTER: std::sync::LazyLock<opentelemetry::metrics::Counter<u64>> =
        std::sync::LazyLock::new(|| {
            opentelemetry::global::meter("skilj-bridge")
                .u64_counter("skilj.bridge.unparkable_messages")
                .with_description(
                    "Inbound messages permanently refused by parked-delivery reporting and moved past",
                )
                .build()
        });
    COUNTER.add(
        1,
        &[opentelemetry::KeyValue::new("source", source.to_string())],
    );
    tracing::error!(
        source,
        identifier,
        error,
        "parked-delivery report was permanently refused - moving past message without storing it"
    );
}

/// Which skilj call a mapped address's messages become. Neither variant's
/// own `event_type`/`command_type` field is sent on the wire - each token
/// is already scoped to exactly one type - they exist so a mapping list
/// reads clearly.
#[non_exhaustive]
pub enum InboundAction {
    /// `POST /v1/events/external` - record the message verbatim as a
    /// fact. Redelivery-safe via the `dedupe` mechanism
    /// (docs/architecture.md §39) where the broker supplies an ordered
    /// sequence.
    Record {
        /// The event type the `ExternalEventToken` is scoped to.
        event_type: String,
    },
    /// `POST /v1/commands/trigger` - decide on the message via a real
    /// `decide()`. Redelivery-safe via `Idempotency-Key` (§21),
    /// `client_id`-scoped (§37) so a mapping's inbound traffic can never
    /// collide with an unrelated caller's.
    Trigger {
        /// The command type the `CommandToken` is scoped to.
        command_type: String,
    },
}

impl InboundAction {
    /// The `kind` `POST /v1/parked-deliveries` expects - see
    /// `skilj-rest::routes::ParkedDeliveryKindRequest`'s own identical
    /// two variants.
    pub fn parked_delivery_kind(&self) -> &'static str {
        match self {
            InboundAction::Record { .. } => "external_event",
            InboundAction::Trigger { .. } => "command_trigger",
        }
    }
}

/// One skilj `EventType`'s own mapping to a broker destination - the
/// outbound half, shared by `skilj-kafka` (topic), `skilj-amqp` (address)
/// and `skilj-nats` (subject). Each broker crate re-exports this type so
/// their public APIs are unchanged.
#[derive(Debug, Clone)]
pub struct OutboundMapping {
    /// The `EventType::NAME` this mapping applies to.
    pub event_type: String,
    /// An `EventReadToken` credential (`"{id}.{secret}"`) scoped to this
    /// event type.
    pub credential: String,
    /// The broker destination: a Kafka topic, an AMQP address, or a NATS
    /// subject.
    pub destination: String,
    /// Which of this event type's own tag keys supplies the partitioning
    /// / correlation input - `None` sends no key at all. See
    /// [`correlation_key`].
    pub key_tag_key: Option<String>,
    /// `Some((partition_index, partition_count))` splits this mapping's
    /// own outbound work across `partition_count` independent bridge
    /// instances (docs/architecture.md §54). `None` (the default) means
    /// unpartitioned: this mapping alone handles every event.
    pub partition: Option<(u32, u32)>,
}

/// The most characters skilj accepts in an `Idempotency-Key`
/// (`skilj_core::event_store::MAX_IDEMPOTENCY_KEY_CHARS`, mirrored: this
/// crate speaks the wire protocol only).
const MAX_IDEMPOTENCY_KEY_CHARS: usize = 255;

/// The prefix skilj's own internally derived idempotency keys start with
/// (cross-context routes, deadlines, parked redrives); skilj refuses a
/// caller's key bearing one of them.
const RESERVED_IDEMPOTENCY_KEY_PREFIX: &str = "skilj-";

/// `key` as an inbound request sends it: unchanged, unless skilj would
/// refuse it - longer than 255 characters, or in skilj's own `skilj-`
/// namespace - in which case `bridge-sha256:` and the SHA-256 of `key` in
/// hex. Still one fixed string per message, so redeliveries are still
/// deduplicated. Before, such a key was refused on ingestion and on the
/// parked-delivery report alike, so its message was redelivered forever
/// (docs/architecture.md §195).
pub fn wire_idempotency_key(key: &str) -> std::borrow::Cow<'_, str> {
    use sha2::Digest;
    if key.chars().count() <= MAX_IDEMPOTENCY_KEY_CHARS
        && !key.starts_with(RESERVED_IDEMPOTENCY_KEY_PREFIX)
    {
        return std::borrow::Cow::Borrowed(key);
    }
    let digest = sha2::Sha256::digest(key.as_bytes());
    let hex: String = digest.iter().map(|byte| format!("{byte:02x}")).collect();
    std::borrow::Cow::Owned(format!("bridge-sha256:{hex}"))
}

/// Sends an inbound message's request `body` for `mapping` - `POST
/// /v1/events/external` for `Record`, `POST /v1/commands/trigger` for
/// `Trigger`, either with `idempotency_key` as its `Idempotency-Key`
/// header (an external event's per-message key, docs/architecture.md
/// §175), through [`wire_idempotency_key`]. A `Trigger` rejection is a `200 { accepted: false, ... }`, not
/// an error: the message was delivered and decided upon, which is all a
/// bridge promises.
pub async fn post_inbound(
    http: &reqwest::Client,
    skilj_base_url: &str,
    mapping: &InboundMapping,
    body: &serde_json::Value,
    idempotency_key: Option<&str>,
) -> Result<(), SkiljError> {
    let request = match &mapping.action {
        InboundAction::Record { .. } => http.post(format!("{skilj_base_url}/v1/events/external")),
        InboundAction::Trigger { .. } => http.post(format!("{skilj_base_url}/v1/commands/trigger")),
    };
    let request = match idempotency_key {
        Some(key) => request.header("Idempotency-Key", wire_idempotency_key(key).as_ref()),
        None => request,
    };
    let response = request
        .bearer_auth(&mapping.credential)
        .json(body)
        .send()
        .await?;
    require_success(response).await?;
    Ok(())
}

/// How a bridge's inbound loop combines messages into batch calls (`POST
/// /v1/events/external/batch`, `POST /v1/commands/trigger/batch`,
/// docs/architecture.md §227). Messages that are already received go to
/// skilj together, up to `max_items` a call, decided in the order
/// received. A lone message still goes through the single route, as
/// before batching, so a quiet source pays nothing extra.
#[derive(Debug, Clone, Copy)]
pub struct InboundBatching {
    /// The most messages one call carries. Keep it at or below skilj's
    /// `max_items_per_batch` (100 by default); a bridge that is refused
    /// with `batch_too_large` halves it until skilj takes the call. `1`
    /// turns batching off.
    pub max_items: usize,
    /// How long to wait for more messages once one has arrived, before
    /// sending a batch that isn't full. Zero, the default, sends what has
    /// already arrived: no added latency, and batches grow by themselves
    /// when messages arrive faster than skilj answers.
    pub linger: std::time::Duration,
}

impl Default for InboundBatching {
    fn default() -> Self {
        InboundBatching {
            max_items: 100,
            linger: std::time::Duration::ZERO,
        }
    }
}

impl InboundBatching {
    /// One message per call, the single routes only - every bridge's
    /// behaviour before batching.
    pub fn off() -> Self {
        InboundBatching {
            max_items: 1,
            ..Self::default()
        }
    }
}

/// An inbound loop's batching as it runs: [`InboundBatching`], with the
/// batch size halved after a `batch_too_large` refusal, and batching off
/// for good once skilj turns out not to have the batch routes (an older
/// skilj answers 404).
#[derive(Debug)]
pub struct InboundBatcher {
    linger: std::time::Duration,
    max_items: std::sync::atomic::AtomicUsize,
}

impl InboundBatcher {
    /// Starts at `batching`'s batch size, at least one message.
    pub fn new(batching: InboundBatching) -> Self {
        InboundBatcher {
            linger: batching.linger,
            max_items: std::sync::atomic::AtomicUsize::new(batching.max_items.max(1)),
        }
    }

    /// The most messages to gather for one call now; `1` when batching
    /// is off.
    pub fn max_items(&self) -> usize {
        self.max_items.load(std::sync::atomic::Ordering::Relaxed)
    }

    /// See [`InboundBatching::linger`].
    pub fn linger(&self) -> std::time::Duration {
        self.linger
    }

    fn shrink(&self, to: usize) {
        self.max_items
            .fetch_min(to.max(1), std::sync::atomic::Ordering::Relaxed);
    }
}

/// One message of a batch: the body [`post_inbound`] would send for it
/// alone, and the `Idempotency-Key` it would carry.
pub struct InboundItem<'a> {
    /// The request body for this message alone.
    pub body: &'a serde_json::Value,
    /// The `Idempotency-Key` this message carries, if its action uses one.
    pub idempotency_key: Option<&'a str>,
}

/// Sends `items` - consecutive messages of one partition or stream, in
/// order - to skilj in batch calls with `stopAtFirstFailure`, and returns
/// how many of them, from the first, are done: recorded or triggered (a
/// rejection is done, as with [`post_inbound`]), or recognised as
/// redeliveries. Nothing after the first message that isn't done was
/// processed, so the caller hands that message to its single-message
/// retry and park handling and then sends the rest again, in order - a
/// dedupe watermark and a partition's order hold as with one message at a
/// time (docs/architecture.md §227).
///
/// Never an error: a failed call - a timeout, skilj unreachable, a 5xx -
/// answers how many were done before it, and the single-message path
/// that follows retries and, in the end, reports, as it always has. A
/// call that was processed but whose answer was lost is harmless: the
/// messages are sent again under the same dedupe cursor or key. Fewer than
/// two items are left to that path at once.
pub async fn post_inbound_batch(
    http: &reqwest::Client,
    skilj_base_url: &str,
    mapping: &InboundMapping,
    batcher: &InboundBatcher,
    items: &[InboundItem<'_>],
) -> usize {
    // Each message uploads its blobs first and keeps them across retries,
    // which is the one-at-a-time path.
    if mapping.blobs.is_some() {
        return 0;
    }
    let (url, list) = match &mapping.action {
        InboundAction::Record { .. } => ("/v1/events/external/batch", "events"),
        InboundAction::Trigger { .. } => ("/v1/commands/trigger/batch", "commands"),
    };
    let mut done = 0;
    while items.len() - done > 1 && batcher.max_items() > 1 {
        let chunk = &items[done..items.len().min(done + batcher.max_items())];
        let bodies: Vec<serde_json::Value> = chunk
            .iter()
            .map(|item| {
                let mut body = item.body.clone();
                if let (Some(key), Some(object)) = (item.idempotency_key, body.as_object_mut()) {
                    object.insert(
                        "idempotencyKey".to_string(),
                        serde_json::Value::String(wire_idempotency_key(key).into_owned()),
                    );
                }
                body
            })
            .collect();
        let sent = http
            .post(format!("{skilj_base_url}{url}"))
            .bearer_auth(&mapping.credential)
            .json(&serde_json::json!({ list: bodies, "stopAtFirstFailure": true }))
            .send()
            .await;
        let answer = match sent {
            Ok(response) => match require_success(response).await {
                Ok(response) => response
                    .json::<serde_json::Value>()
                    .await
                    .map_err(SkiljError::from),
                Err(e) => Err(e),
            },
            Err(e) => Err(SkiljError::from(e)),
        };
        let answer = match answer {
            Ok(answer) => answer,
            Err(SkiljError::SkiljStatus { status, body })
                if status == reqwest::StatusCode::NOT_FOUND
                    || status == reqwest::StatusCode::METHOD_NOT_ALLOWED =>
            {
                tracing::warn!(
                    url,
                    "skilj has no batch route - sending one message at a time from now on \
                     ({status}: {body})"
                );
                batcher.shrink(1);
                return done;
            }
            Err(SkiljError::SkiljStatus { status, body })
                if error_code(&body).as_deref() == Some("batch_too_large") =>
            {
                let to = chunk.len() / 2;
                tracing::warn!(
                    url,
                    to,
                    "skilj refused a batch of {} as too large ({status}) - sending at most {to} \
                     a call; raise skilj's max_items_per_batch or lower this bridge's \
                     InboundBatching::max_items",
                    chunk.len()
                );
                batcher.shrink(to);
                continue;
            }
            Err(e) => {
                tracing::debug!(
                    url,
                    "a batch call failed - going on one message at a time: {e}"
                );
                return done;
            }
        };
        let outcomes = answer["outcomes"]
            .as_array()
            .map(Vec::as_slice)
            .unwrap_or_default();
        let processed = outcomes
            .iter()
            .take(chunk.len())
            .take_while(|outcome| outcome.get("error").is_none())
            .count();
        done += processed;
        if processed < chunk.len() {
            return done;
        }
    }
    done
}

/// issue #21 - reports a message a bridge's `run_inbound` gave
/// up retrying to skilj's own `POST /v1/parked-deliveries`, with the
/// credential `mapping` already carries (that route resolves the bounded
/// context from the presented token). `source` names the bridge
/// (`"kafka-inbound"`, ...), `identifier` the message within it.
/// `request` is the exact body that kept failing and `idempotency_key`
/// the key it was sent with (through [`wire_idempotency_key`], as
/// [`post_inbound`] sends it), both stored so a later
/// `retryParkedDelivery` redrives the identical request.
///
/// Returns `Ok(())` on `201 Created` or `204 No Content` (subject already
/// forgotten). Permanent park refusals (`is_permanent_park_refusal`) should
/// be logged with [`record_unparkable_message`] and moved past rather than
/// retried indefinitely.
#[allow(
    clippy::too_many_arguments,
    reason = "the HTTP client, skilj URL and mapping, plus the message's own fields"
)]
pub async fn report_parked_delivery(
    http: &reqwest::Client,
    skilj_base_url: &str,
    mapping: &InboundMapping,
    source: &str,
    identifier: &str,
    request: &serde_json::Value,
    idempotency_key: Option<&str>,
    error: &str,
    attempt_count: u32,
    first_failed_at: Timestamp,
) -> Result<(), SkiljError> {
    let response = http
        .post(format!("{skilj_base_url}/v1/parked-deliveries"))
        .bearer_auth(&mapping.credential)
        .json(&serde_json::json!({
            "source": source,
            "kind": mapping.action.parked_delivery_kind(),
            "identifier": identifier,
            "error": error,
            "attemptCount": attempt_count,
            "firstFailedAt": first_failed_at.to_string(),
            "request": request,
            "idempotencyKey": idempotency_key.map(wire_idempotency_key),
        }))
        .send()
        .await?;
    require_success(response).await?;
    Ok(())
}

/// The `payload` a parked delivery's stored request carries: the message
/// as JSON, or - when it isn't JSON at all - its raw content as a JSON
/// string, so an operator can see what arrived rather than a `null`
/// (docs/architecture.md §144). A retry of such a row sends that string,
/// which no event or command schema accepts, so it stays parked until
/// discarded.
pub fn parked_payload(payload: &[u8]) -> serde_json::Value {
    serde_json::from_slice(payload).unwrap_or_else(|_| {
        serde_json::Value::String(String::from_utf8_lossy(payload).into_owned())
    })
}

/// `skilj_core::db::partition_for_key`'s own hand-written 64-bit FNV-1a,
/// vendored rather than pulled in via a `skilj-core` dependency. Not
/// `std::collections::hash_map::DefaultHasher`, which is explicitly not
/// guaranteed stable across Rust versions/std/build flags - unsuitable
/// for a scheme that must agree across every bridge instance in a fleet,
/// possibly running slightly different builds mid rolling-deploy.
pub fn partition_for_key(key: &str, partition_count: u32) -> u32 {
    const FNV_OFFSET_BASIS: u64 = 0xcbf29ce484222325;
    const FNV_PRIME: u64 = 0x100000001b3;
    let mut hash = FNV_OFFSET_BASIS;
    for byte in key.as_bytes() {
        hash ^= u64::from(*byte);
        hash = hash.wrapping_mul(FNV_PRIME);
    }
    (hash % u64::from(partition_count.max(1))) as u32
}

/// Whether a mapping with `partition` (`(partition_index,
/// partition_count)`, or `None` when unpartitioned) is responsible for an
/// event whose [`correlation_key`] output is `key` - always for an
/// unpartitioned mapping, by [`partition_for_key`] otherwise.
pub fn owns_partition(partition: Option<(u32, u32)>, key: Option<&str>) -> bool {
    match partition {
        None => true,
        Some((partition_index, partition_count)) => {
            partition_for_key(key.unwrap_or(""), partition_count) == partition_index
        }
    }
}

/// issue #21 - the backoff state one outbound mapping's own
/// blocked head-of-line event carries across [`outbound_cycle`] calls,
/// threaded in by each bridge's own `run_outbound` (one instance per
/// mapping). Only the head can ever be blocked: a cycle never attempts an
/// event *behind* one still in backoff, the identical invariant
/// `skilj_core::db`'s own `cross_context_route_cursors` retry columns rely
/// on for the same reason.
#[derive(Debug, Clone, Copy)]
pub struct OutboundRetryState {
    /// Which event this state belongs to - cleared once an
    /// acknowledgement covers it, so a stale state left over from an old,
    /// now-passed event is never mistaken for the current head's.
    sequence: i64,
    attempt: u32,
    first_failed_at: Timestamp,
    next_attempt_at: Timestamp,
}

/// The broker-specific half of one outbound mapping: hands one event to
/// the broker. Each bridge implements it over its own client (a Kafka
/// producer, an AMQP sender, a JetStream context); [`outbound_cycle`]
/// owns everything on the skilj side.
pub trait OutboundSink {
    /// The bridge's own error type, which a failed skilj call converts
    /// into.
    type Error: std::fmt::Display + From<SkiljError>;

    /// What a log line calls the broker ("Kafka", "AMQP", "JetStream").
    fn broker_name(&self) -> &'static str;

    /// Delivers `event`, resolving only once the broker has accepted it.
    fn deliver(
        &mut self,
        event: &ConsumedEvent,
    ) -> impl std::future::Future<Output = Result<(), Self::Error>> + Send;
}

/// One outbound mapping, as [`outbound_cycle`] needs it.
pub struct OutboundTarget<'a> {
    /// The mapping's own `EventReadToken` credential.
    pub credential: &'a str,
    /// The event type the mapping declares - checked against what
    /// `consume` returns, and used in log lines.
    pub event_type: &'a str,
    /// `(partition_index, partition_count)` for a partitioned mapping.
    pub partition: Option<(u32, u32)>,
    /// The tag key whose value is an event's [`correlation_key`], which
    /// decides partition ownership.
    pub key_tag_key: Option<&'a str>,
}

/// Events delivered (or passed over) since the last acknowledgement,
/// not yet acknowledged themselves.
struct UnackedRun {
    /// The first of them - what the next `consume` returns first if the
    /// acknowledgement fails.
    head: i64,
    /// The last of them - what one acknowledgement covers.
    last: i64,
    /// How many were actually delivered, rather than passed over as
    /// another partition's or skipped.
    delivered: usize,
}

/// What [`record_failure`] decided.
enum FailureOutcome {
    /// The retry policy is exhausted - give up on this event.
    GiveUp,
    /// Retry later; the cycle stops here.
    Backoff,
}

/// One fetch-deliver-acknowledge cycle for one outbound mapping - each
/// bridge's own `produce_once` is this with its own [`OutboundSink`].
/// Returns how many events this cycle delivered *and* acknowledged (0
/// when the mapping's read cursor is caught up, or when its head event is
/// still in backoff). An event this instance doesn't own (§54) or gave up
/// on (issue #21) is acknowledged but not counted, so a caller
/// checking "did this cycle make real progress" isn't misled.
///
/// Events are handled strictly in sequence order, one delivery at a time,
/// so per-key order holds at the broker. Acknowledgements are not sent
/// per event: the read cursor is a single position that never moves
/// backwards (§75), so acknowledging the last event of a contiguous run of
/// handled ones covers the whole run in one call (issue #40). A
/// run is acknowledged before a failed event is dealt with and at the end
/// of the page - never past an event that hasn't been delivered, which
/// would move the cursor beyond it and lose it (§169).
///
/// A failure stops the cycle there and records backoff in
/// `retry_state`; nothing behind it is attempted until it succeeds,
/// because skipping ahead would acknowledge past it. A failed delivery is
/// charged to that event. A failed acknowledgement is charged to the
/// run's first event, the one the next `consume` returns first, and that
/// whole run is delivered again - at-least-once, as every bridge already
/// documents. When `retry_policy` is exhausted the event is acknowledged
/// without being delivered, logged loudly.
pub async fn outbound_cycle<S: OutboundSink>(
    http: &reqwest::Client,
    skilj_base_url: &str,
    target: &OutboundTarget<'_>,
    sink: &mut S,
    retry_policy: &skilj_retry::RetryPolicy,
    retry_state: &mut Option<OutboundRetryState>,
) -> Result<usize, S::Error> {
    if let Some(state) = retry_state {
        if Timestamp::now() < state.next_attempt_at {
            return Ok(0);
        }
    }

    let consumed = consume(http, skilj_base_url, target.credential, target.event_type).await?;

    let mut served = 0;
    let mut run: Option<UnackedRun> = None;
    for event in &consumed.events {
        let key = correlation_key(target.key_tag_key, &event.tags);
        let delivered = if owns_partition(target.partition, key.as_deref()) {
            match sink.deliver(event).await {
                Ok(()) => true,
                Err(e) => {
                    // Everything before this event is done - acknowledge
                    // it first, so a retry starts here and not earlier.
                    if !flush_run(
                        http,
                        skilj_base_url,
                        target,
                        sink.broker_name(),
                        consumed.epoch.as_deref(),
                        run.take(),
                        retry_policy,
                        retry_state,
                        &mut served,
                    )
                    .await?
                    {
                        return Ok(served);
                    }
                    match record_failure(
                        target,
                        sink.broker_name(),
                        event.sequence,
                        &e,
                        retry_policy,
                        retry_state,
                    ) {
                        FailureOutcome::Backoff => return Ok(served),
                        FailureOutcome::GiveUp => false,
                    }
                }
            }
        } else {
            false
        };
        let run = run.get_or_insert(UnackedRun {
            head: event.sequence,
            last: event.sequence,
            delivered: 0,
        });
        run.last = event.sequence;
        if delivered {
            run.delivered += 1;
        }
    }
    flush_run(
        http,
        skilj_base_url,
        target,
        sink.broker_name(),
        consumed.epoch.as_deref(),
        run,
        retry_policy,
        retry_state,
        &mut served,
    )
    .await?;
    Ok(served)
}

/// One fetch-deliver-ack cycle for a single outbound mapping - each
/// bridge's broker-specific `produce_once` is just this with its own
/// [`OutboundSink`]. See [`outbound_cycle`] for what a cycle does.
pub async fn produce_once<S: OutboundSink>(
    http: &reqwest::Client,
    skilj_base_url: &str,
    target: &OutboundTarget<'_>,
    sink: &mut S,
    retry_policy: &skilj_retry::RetryPolicy,
    retry_state: &mut Option<OutboundRetryState>,
) -> Result<usize, S::Error> {
    outbound_cycle(
        http,
        skilj_base_url,
        target,
        sink,
        retry_policy,
        retry_state,
    )
    .await
}

/// Runs [`produce_once`] forever, one mapping at a time in the order
/// given, sleeping `poll_interval` between cycles that served nothing -
/// the identical shape every bridge's `run_outbound` already has. `stop`
/// is raced only against the idle sleep between cycles and checked after
/// each cycle.
///
/// `make_sink` builds the broker-specific [`OutboundSink`] for a mapping
/// (e.g. a Kafka producer, an AMQP sender, a JetStream context).
pub async fn run_outbound_until<S, F>(
    skilj_base_url: &str,
    mappings: &[OutboundMapping],
    poll_interval: std::time::Duration,
    retry_policy: &skilj_retry::RetryPolicy,
    stop: impl std::future::Future<Output = ()>,
    mut make_sink: F,
) where
    S: OutboundSink,
    F: FnMut(&OutboundMapping) -> S,
{
    let mut stop = std::pin::pin!(stop);
    let http = http_client();
    let mut retry_states: Vec<Option<OutboundRetryState>> = vec![None; mappings.len()];
    loop {
        let mut served_any = false;
        for (mapping, retry_state) in mappings.iter().zip(retry_states.iter_mut()) {
            let mut sink = make_sink(mapping);
            let target = OutboundTarget {
                credential: &mapping.credential,
                event_type: &mapping.event_type,
                partition: mapping.partition,
                key_tag_key: mapping.key_tag_key.as_deref(),
            };
            match produce_once(
                &http,
                skilj_base_url,
                &target,
                &mut sink,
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

/// [`run_outbound_until`] that never returns - `stop` is
/// `std::future::pending()`. Each bridge's public `run_outbound` is just
/// this wrapper.
pub async fn run_outbound<S, F>(
    skilj_base_url: &str,
    mappings: &[OutboundMapping],
    poll_interval: std::time::Duration,
    retry_policy: &skilj_retry::RetryPolicy,
    make_sink: F,
) -> !
where
    S: OutboundSink,
    F: FnMut(&OutboundMapping) -> S,
{
    run_outbound_until(
        skilj_base_url,
        mappings,
        poll_interval,
        retry_policy,
        std::future::pending(),
        make_sink,
    )
    .await;
    unreachable!("run_outbound_until only returns once `stop` resolves, and `pending()` never does")
}

/// Acknowledges `run`, if there is one. `Ok(true)` when the cycle may
/// carry on, `Ok(false)` when the acknowledgement failed and is now in
/// backoff. An exhausted retry policy gives up the way a failed delivery
/// does - by acknowledging anyway - so a failure of that last attempt is
/// returned as the cycle's error.
#[allow(
    clippy::too_many_arguments,
    reason = "the HTTP client, skilj URL and mapping, plus the message's own fields"
)]
async fn flush_run<E: std::fmt::Display + From<SkiljError>>(
    http: &reqwest::Client,
    skilj_base_url: &str,
    target: &OutboundTarget<'_>,
    broker_name: &str,
    epoch: Option<&str>,
    run: Option<UnackedRun>,
    retry_policy: &skilj_retry::RetryPolicy,
    retry_state: &mut Option<OutboundRetryState>,
    served: &mut usize,
) -> Result<bool, E> {
    let Some(run) = run else {
        return Ok(true);
    };
    match ack(http, skilj_base_url, target.credential, run.last, epoch).await {
        Ok(()) => {
            *served += run.delivered;
            if retry_state.is_some_and(|s| s.sequence <= run.last) {
                *retry_state = None;
            }
            Ok(true)
        }
        // docs/architecture.md §176: the batch was read before a failover
        // or restore. Nothing to retry or give up on - acknowledging it
        // would be refused again. The cycle ends unacknowledged, and the
        // next consume serves from the read cursor as the new history has
        // it: at-least-once still, nothing skipped there. What this run
        // already delivered may name events the new history lost.
        Err(e) if e.is_epoch_changed() => {
            tracing::error!(
                event_type = %target.event_type,
                broker = broker_name,
                first_sequence = run.head,
                last_sequence = run.last,
                error = %e,
                "the database's epoch changed (a failover or restore) since these events were \
                 consumed - not acknowledging them; consuming again from the new history. \
                 Events already delivered to the broker from this batch may no longer exist, \
                 and their sequences may be reused"
            );
            *retry_state = None;
            Ok(false)
        }
        Err(e) => {
            match record_failure(target, broker_name, run.head, &e, retry_policy, retry_state) {
                FailureOutcome::Backoff => Ok(false),
                FailureOutcome::GiveUp => {
                    ack(http, skilj_base_url, target.credential, run.last, epoch).await?;
                    Ok(true)
                }
            }
        }
    }
}

/// Charges one failure to `sequence`'s retry state and decides whether to
/// retry it later or give up on it now.
fn record_failure(
    target: &OutboundTarget<'_>,
    broker_name: &str,
    sequence: i64,
    error: &dyn std::fmt::Display,
    retry_policy: &skilj_retry::RetryPolicy,
    retry_state: &mut Option<OutboundRetryState>,
) -> FailureOutcome {
    let now = Timestamp::now();
    let state = match retry_state {
        Some(state) if state.sequence == sequence => {
            state.attempt += 1;
            state
        }
        _ => retry_state.insert(OutboundRetryState {
            sequence,
            attempt: 1,
            first_failed_at: now,
            next_attempt_at: now,
        }),
    };
    let attempt = state.attempt;
    let elapsed = std::time::Duration::try_from(now.duration_since(state.first_failed_at))
        .unwrap_or_default();
    if retry_policy.is_exhausted(attempt, elapsed) {
        tracing::error!(
            event_type = %target.event_type,
            sequence,
            attempt,
            error = %error,
            "giving up on this event after repeated failures - acknowledging past it \
             (it may never have reached {broker_name}) so the stream isn't blocked forever"
        );
        *retry_state = None;
        return FailureOutcome::GiveUp;
    }
    tracing::warn!(
        event_type = %target.event_type,
        sequence,
        attempt,
        error = %error,
        "delivering to {broker_name} or acknowledging to skilj failed - will retry with backoff"
    );
    state.next_attempt_at = retry_policy.next_attempt_at(now, attempt);
    FailureOutcome::Backoff
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A server that accepts the connection and never answers must fail
    /// the request within the timeout, not hang the loop (§82).
    #[tokio::test]
    async fn a_stalled_skilj_fails_the_request_instead_of_hanging() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move {
            let mut held = Vec::new();
            loop {
                let (socket, _) = listener.accept().await.unwrap();
                held.push(socket);
            }
        });
        let client = http_client_with_timeout(std::time::Duration::from_millis(200));
        let result = tokio::time::timeout(
            std::time::Duration::from_secs(5),
            client
                .get(format!("http://{addr}/v1/events/consume"))
                .send(),
        )
        .await
        .expect("the request hung past its own timeout");
        assert!(result.unwrap_err().is_timeout());
    }

    /// docs/architecture.md §161: only skilj's "another instance can"
    /// codes are retried without spending an attempt.
    #[test]
    fn another_instance_refusals_are_recognised_by_their_code() {
        assert!(another_instance_refusal(
            r#"{"code":"sync_projection_not_declared","message":"x"}"#
        ));
        assert!(another_instance_refusal(
            r#"{"code":"no_decider_registered","message":"x"}"#
        ));
        assert!(!another_instance_refusal(
            r#"{"code":"database_error","message":"x"}"#
        ));
        assert!(!another_instance_refusal("Bad Gateway"));
    }

    /// docs/architecture.md §195: a key skilj accepts goes out as it is;
    /// one it would refuse goes out as a fixed hash skilj accepts.
    #[test]
    fn only_a_key_skilj_would_refuse_is_hashed() {
        for key in ["orders:42", &"x".repeat(255), "skiljx-1"] {
            assert_eq!(wire_idempotency_key(key), key);
        }
        let long = "é".repeat(256);
        for key in [
            long.as_str(),
            "skilj-deadline:1",
            "skilj-cross-context-route:r:1",
        ] {
            let sent = wire_idempotency_key(key);
            assert!(sent.starts_with("bridge-sha256:"), "{sent}");
            assert_eq!(sent.len(), "bridge-sha256:".len() + 64);
            assert_eq!(sent, wire_idempotency_key(key), "deterministic");
        }
        assert_ne!(
            wire_idempotency_key(&"a".repeat(300)),
            wire_idempotency_key(&"b".repeat(300))
        );
    }

    #[test]
    fn partition_for_key_is_deterministic_across_calls() {
        assert_eq!(partition_for_key("o-1", 4), partition_for_key("o-1", 4));
        assert_eq!(partition_for_key("", 4), partition_for_key("", 4));
    }

    #[test]
    fn owns_partition_is_always_true_when_unpartitioned() {
        for key in [None, Some("o-1"), Some("o-2"), Some("")] {
            assert!(owns_partition(None, key));
        }
    }

    /// Every key must be owned by exactly one partition index - not zero
    /// (a key silently dropped by every instance) and not more than one
    /// (a key double-published by two instances).
    #[test]
    fn owns_partition_assigns_every_key_to_exactly_one_partition() {
        let partition_count = 4;
        for i in 0..200 {
            let key = format!("order-{i}");
            let owners = (0..partition_count)
                .filter(|index| owns_partition(Some((*index, partition_count)), Some(&key)))
                .count();
            assert_eq!(owners, 1, "{key}");
        }
    }

    /// A tag helper shared by the bridge crates' own tests.
    fn tag(key: &str, value: &str) -> Tag {
        Tag {
            key: key.to_string(),
            value: Some(value.to_string()),
        }
    }

    /// docs/architecture.md §161: `correlation_key` returns `None` when no
    /// key tag key is configured.
    #[test]
    fn correlation_key_is_none_when_no_key_tag_key_is_configured() {
        let tags = vec![tag("order", "o-1")];
        assert_eq!(correlation_key(None, &tags), None);
    }

    /// docs/architecture.md §161: `correlation_key` finds the matching tag.
    #[test]
    fn correlation_key_finds_the_matching_tag() {
        let tags = vec![tag("company", "acme"), tag("order", "o-1")];
        assert_eq!(
            correlation_key(Some("order"), &tags),
            Some("o-1".to_string())
        );
    }

    /// docs/architecture.md §161: `correlation_key` returns `None` when the
    /// tag key is entirely absent.
    #[test]
    fn correlation_key_is_none_when_the_tag_key_is_entirely_absent() {
        let tags = vec![tag("company", "acme")];
        assert_eq!(correlation_key(Some("order"), &tags), None);
    }

    /// docs/architecture.md §161: `correlation_key` returns `None` when the
    /// tag is present but its value is null.
    #[test]
    fn correlation_key_is_none_when_the_tag_is_present_but_its_value_is_null() {
        let tags = vec![Tag {
            key: "order".to_string(),
            value: None,
        }];
        assert_eq!(correlation_key(Some("order"), &tags), None);
    }

    /// A minimal error type implementing [`BridgeError`] for testing the
    /// trait contract itself.
    #[derive(Debug, thiserror::Error)]
    enum TestBridgeError {
        #[error("skijl status: {status}: {body}")]
        SkiljStatus { status: u16, body: String },
        #[error("broker failure: {0}")]
        Broker(String),
    }

    impl BridgeError for TestBridgeError {
        fn another_instance_can_do_it(&self) -> bool {
            matches!(self, TestBridgeError::SkiljStatus { body, .. } if another_instance_refusal(body))
        }

        fn is_permanent(&self) -> bool {
            matches!(self, TestBridgeError::Broker(_))
        }

        fn is_too_large(&self) -> bool {
            matches!(self, TestBridgeError::SkiljStatus { body, .. } if too_large_refusal(body))
        }
    }

    /// docs/architecture.md §161: only skilj's "another instance can"
    /// codes are retried without spending an attempt, through the shared
    /// [`BridgeError`] trait.
    #[test]
    fn bridge_error_another_instance_can_do_it() {
        let status = |status: u16, body: &str| TestBridgeError::SkiljStatus {
            status,
            body: body.to_string(),
        };
        assert!(status(
            503,
            r#"{"code":"sync_projection_not_declared","message":"x"}"#
        )
        .another_instance_can_do_it());
        assert!(
            status(500, r#"{"code":"no_decider_registered","message":"x"}"#)
                .another_instance_can_do_it()
        );
        assert!(
            !status(503, r#"{"code":"database_error","message":"x"}"#).another_instance_can_do_it()
        );
        assert!(!TestBridgeError::Broker("boom".into()).another_instance_can_do_it());
    }

    #[test]
    fn permanent_park_refusals_classify_statuses_and_codes() {
        use reqwest::StatusCode;

        for (status, body) in [
            (
                StatusCode::BAD_REQUEST,
                r#"{"code":"invalid_parked_delivery_request"}"#,
            ),
            (
                StatusCode::PAYLOAD_TOO_LARGE,
                r#"{"code":"payload_too_large"}"#,
            ),
            (
                StatusCode::CONFLICT,
                r#"{"code":"bounded_context_archived"}"#,
            ),
            (
                StatusCode::FORBIDDEN,
                r#"{"code":"external_creation_not_allowed"}"#,
            ),
            (
                StatusCode::FORBIDDEN,
                r#"{"code":"rest_trigger_not_allowed"}"#,
            ),
            (StatusCode::FORBIDDEN, r#"{"code":"grant_scope_mismatch"}"#),
        ] {
            assert!(
                permanent_park_refusal(status, body),
                "expected permanent park refusal for {status} {body}"
            );
            assert!(
                SkiljError::SkiljStatus {
                    status,
                    body: body.to_string()
                }
                .is_permanent_park_refusal(),
                "expected SkiljError::is_permanent_park_refusal for {status} {body}"
            );
        }

        for (status, body) in [
            (
                StatusCode::UNAUTHORIZED,
                r#"{"code":"unrecognised_credential"}"#,
            ),
            (StatusCode::FORBIDDEN, r#"{"code":"token_not_active"}"#),
            (StatusCode::FORBIDDEN, r#"{"code":"wrong_token_variant"}"#),
            (StatusCode::CONFLICT, r#"{"code":"epoch_changed"}"#),
            (
                StatusCode::INTERNAL_SERVER_ERROR,
                r#"{"code":"database_error"}"#,
            ),
            (StatusCode::SERVICE_UNAVAILABLE, "Service Unavailable"),
        ] {
            assert!(
                !permanent_park_refusal(status, body),
                "expected retryable park failure for {status} {body}"
            );
            assert!(
                !SkiljError::SkiljStatus {
                    status,
                    body: body.to_string()
                }
                .is_permanent_park_refusal(),
                "expected retryable SkiljError for {status} {body}"
            );
        }

        assert!(!SkiljError::EventTypeMismatch {
            declared: "A".into(),
            actual: "B".into(),
        }
        .is_permanent_park_refusal());
    }

    #[tokio::test]
    async fn report_parked_delivery_treats_204_no_content_as_success() {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move {
            let (mut socket, _) = listener.accept().await.unwrap();
            let mut buf = [0_u8; 4096];
            let _ = socket.read(&mut buf).await;
            let _ = socket
                .write_all(
                    b"HTTP/1.1 204 No Content\r\nContent-Length: 0\r\nConnection: close\r\n\r\n",
                )
                .await;
        });
        let http = http_client();
        let mapping = InboundMapping {
            credential: "tok.sec".to_string(),
            action: InboundAction::Record {
                event_type: "OrderPlaced".to_string(),
            },
            blobs: None,
        };
        report_parked_delivery(
            &http,
            &format!("http://{addr}"),
            &mapping,
            "kafka-inbound",
            "orders:0:1",
            &serde_json::json!({ "payload": { "id": "1" }, "sourceContent": "raw" }),
            None,
            "err",
            1,
            Timestamp::now(),
        )
        .await
        .expect("204 No Content must succeed in report_parked_delivery");
        record_unparkable_message("test", "orders:0:1", "409 bounded_context_archived");
    }
}
