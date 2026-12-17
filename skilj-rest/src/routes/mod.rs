//! Capability-based routes, not type-or-context-in-path - the presented
//! `AccessToken` alone determines what's being read or written. See
//! docs/architecture.md §7.2 for the full route table. All six routes
//! are wired here:
//!
//! - `POST /v1/events/external`    - ExternalEventIngestion
//! - `POST /v1/events/direct`      - DirectEventCreation
//! - `GET  /v1/events`             - EventFetch::FetchEvents (client-tracked)
//! - `GET  /v1/events/consume`     - EventFetch::ConsumeEvents (server-tracked)
//! - `POST /v1/events/consume/ack` - EventFetch::AcknowledgeEvents (manual_ack only)
//! - `POST /v1/commands/trigger`   - CommandTrigger
//! - `POST /v1/parked-deliveries`  - ParkedDeliveryReport (issue
//!   #21) - a message-broker bridge's own "I gave up retrying this
//!   inbound delivery" report, authenticated with the same
//!   `ExternalEventToken`/`CommandToken` credential the bridge already
//!   uses for the delivery itself (`kind` in the body says which),
//!   rather than a new credential kind of its own.
//!
//! `CommandTrigger` needs an `Arc<dyn CommandDispatcher>` - `router()`'s
//! second parameter - to actually reach a bounded context's typed
//! `decide()`; see `CommandDispatcher`'s own doc comment
//! (`skilj-core::plugin`) and docs/architecture.md §1.7/[§8](../../../docs/architecture.md#open-for-a-future-pass) item 4 for why
//! that's a trait `skilj-core` owns rather than something this crate
//! reaches into `skilj` (the facade crate that actually builds one) for
//! directly - keeps `skilj-rest` usable standalone, per §3.1. `router()`'s
//! third parameter, `Arc<dyn ProjectionDispatcher>`, is the identical
//! reasoning applied to `project()` ([§8](../../../docs/architecture.md#open-for-a-future-pass) item 6) - every route that writes
//! an event calls `db::insert_event_and_update_sync_projections` rather
//! than the plain `insert_event`, threading this through.
//!
//! Presenting the wrong token variant at a route is a 403, not a 404 -
//! the route exists, the credential just doesn't authorize that action
//! (see `crate::error::RestError::WrongTokenVariant`).

use crate::auth::BearerCredential;
use crate::error::{ItemErrorBody, RestError};
use axum::extract::{FromRequestParts, Request, State};
use axum::http::request::Parts;
use axum::http::{HeaderMap, StatusCode};
use axum::middleware::{self, Next};
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post};
use axum::{Json, Router};
use opentelemetry::global;
use opentelemetry::metrics::Histogram;
use opentelemetry::KeyValue;
use opentelemetry_http::HeaderExtractor;
use std::sync::LazyLock;
use tracing::Instrument;
use tracing_opentelemetry::OpenTelemetrySpanExt;
// `axum::extract::Query` doesn't support a repeated `filter=`/`filter=`
// query param deserializing into `Vec<String>` (`serde_urlencoded`, which
// it's built on, has no sequence support for query strings) - found via
// this pass's own real end-to-end REST test, not assumed. This used to be
// solved with `axum_extra::extract::Query` (built on `serde_html_form`),
// which does; the small extractor below replaces that dependency, parsing
// only the shapes these routes actually carry.
use jiff::Timestamp;
use serde::{Deserialize, Serialize};
use skilj_core::access_control::{
    CommandToken, DirectCreationToken, EventReadStartPosition, EventReadToken, ExternalEventToken,
    TokenStatus,
};
use skilj_core::command_batcher::CommandBatcher;
use skilj_core::db::{self, AccessTokenKind, Pool};
use skilj_core::encryption::KeyService;
use skilj_core::event_cache::EventCache;
use skilj_core::event_store::{self, AckMode, Event, EventBroadcaster};
use skilj_core::plugin::{CommandDispatcher, ProjectionDispatcher, SnapshotDispatcher};
use skilj_core::shared::{hash_secret, secret_matches, Filter, FilterOperator};
use std::sync::Arc;

/// See `skilj-core::db`'s own `meter()`/`LazyLock` doc comment for the
/// `global::meter()` snapshot-binding caveat this is subject to too -
/// only ever touched from inside `trace_request` below, strictly after a
/// real consuming app's `init_telemetry` has already run.
static REQUEST_DURATION: LazyLock<Histogram<f64>> = LazyLock::new(|| {
    opentelemetry::global::meter("skilj-rest")
        .f64_histogram("http.server.request.duration")
        .with_unit("s")
        .with_description("Duration of HTTP requests served by skilj-rest.")
        .build()
});

#[derive(Clone)]
struct AppState {
    pool: Pool,
    dispatcher: Arc<dyn CommandDispatcher>,
    projection_dispatcher: Arc<dyn ProjectionDispatcher>,
    snapshot_dispatcher: Arc<dyn SnapshotDispatcher>,
    key_service: Option<KeyService>,
    event_broadcaster: EventBroadcaster,
    event_cache: EventCache,
    /// `ConsumeEvents`' own `manual_ack` claim lease - see
    /// `skilj::SkiljBuilder::read_cursor_checkout_lease`'s own doc
    /// comment (issue #25, docs/architecture.md §53).
    read_cursor_checkout_lease: jiff::SignedDuration,
    /// `config.max_events_per_read` - the most events one `GET
    /// /v1/events` or `GET /v1/events/consume` serves. See
    /// `skilj::SkiljBuilder::max_events_per_read`.
    max_events_per_read: usize,
    /// issue #32 (round two) - `post_commands_trigger`'s own
    /// real, externally-triggered submission volume is exactly what
    /// `CommandBatcher` exists to coalesce; see its own module doc
    /// comment.
    command_batcher: CommandBatcher,
}

/// One request-level span per REST call, its parent set from an incoming
/// W3C `traceparent`/`tracestate` header pair if present - so a trace
/// that starts in an upstream caller continues through this request
/// rather than restarting here. A safe no-op when the consuming
/// application never registers a real propagator (`opentelemetry::global`'s
/// default is a no-op propagator) - this crate never registers one
/// itself; only the consuming application does (see docs/architecture.md's
/// tracing section for the crate boundary this keeps).
///
/// Deliberately hand-rolled rather than `tower_http::trace::TraceLayer`:
/// `OpenTelemetrySpanExt::set_parent` only works *before* a span is ever
/// entered (it errors with `AlreadyStarted` afterwards, per its own doc
/// comment), and `TraceLayer` creates *and enters* its own span
/// internally with no hook to set the parent first - the two don't
/// compose safely. Here, the span is built and its parent set before
/// `.instrument()` ever polls (thus enters) it for the first time.
pub(crate) async fn trace_request(request: Request, next: Next) -> Response {
    let parent_cx = global::get_text_map_propagator(|propagator| {
        propagator.extract(&HeaderExtractor(request.headers()))
    });
    // Captured as owned values before `request` moves into `next.run(...)`
    // below - `http.route` uses axum's `MatchedPath` template (omitted on
    // unmatched 404s) so parameterized routes like
    // `/v1/blobs/{bounded_context}/{id}` stay low-cardinality.
    let method = request.method().to_string();
    let route = request
        .extensions()
        .get::<axum::extract::MatchedPath>()
        .map(|matched| matched.as_str().to_owned());
    let span = tracing::info_span!(
        "request",
        method = %request.method(),
        path = %request.uri().path(),
        status = tracing::field::Empty,
        // `tracing-opentelemetry`'s own well-known field name
        // (`SPAN_STATUS_DESCRIPTION_FIELD`) - recording it is what sets
        // this span's OTel status to `Error` with this description, via
        // `on_record`'s `SpanAttributeVisitor`. Verified against a real
        // `SdkTracerProvider` in `tests/tracing_middleware.rs` - not
        // `OpenTelemetrySpanExt::set_status` directly (which should also
        // work, but this field-based route is what the crate itself
        // documents for a status set well after span creation, and is
        // the one actually exercised by that test).
        otel.status_description = tracing::field::Empty,
    );
    // `Err` here just means no `tracing-opentelemetry` layer is installed
    // in this process (the common case for `skilj-rest` used standalone,
    // or `skilj-demo` run without `OTEL_EXPORTER_OTLP_ENDPOINT` set) -
    // nothing to propagate into, so nothing to do.
    let _ = span.set_parent(parent_cx);

    async move {
        let start = std::time::Instant::now();
        let response = next.run(request).await;
        let status = response.status();
        let span = tracing::Span::current();
        span.record("status", status.as_u16());
        // A 4xx is an expected, well-modelled outcome here - business
        // rejections render as 200 (§5.4/§7.5), auth/validation failures
        // as 4xx, so a 5xx is the one status class that's always a
        // genuine, unexpected server-side failure. Marked on the span
        // (so a collector's "show me errored traces" query finds it) and
        // logged at `error!` (so it's both console-visible regardless of
        // an operator's `RUST_LOG` filter for lower levels, and exported
        // as an error-severity OTel log record via the same bridge every
        // other `tracing` event already goes through).
        if status.is_server_error() {
            span.record("otel.status_description", status.to_string());
            tracing::error!(
                status = status.as_u16(),
                "request failed with a server error"
            );
        }
        let has_route = route.is_some();
        let attrs = [
            KeyValue::new("http.request.method", method),
            KeyValue::new("http.response.status_code", status.as_u16() as i64),
            KeyValue::new("http.route", route.unwrap_or_default()),
        ];
        REQUEST_DURATION.record(
            start.elapsed().as_secs_f64(),
            if has_route { &attrs } else { &attrs[..2] },
        );
        response
    }
    .instrument(span)
    .await
}

/// The REST surface's `axum` router, every route under `/v1`. Usually
/// built for you by `skilj::Skilj::rest_router`.
#[allow(
    clippy::too_many_arguments,
    reason = "one parameter per service and setting the routes share"
)]
pub fn router(
    pool: Pool,
    dispatcher: Arc<dyn CommandDispatcher>,
    projection_dispatcher: Arc<dyn ProjectionDispatcher>,
    snapshot_dispatcher: Arc<dyn SnapshotDispatcher>,
    key_service: Option<KeyService>,
    event_broadcaster: EventBroadcaster,
    event_cache: EventCache,
    read_cursor_checkout_lease: jiff::SignedDuration,
    max_events_per_read: usize,
    command_batcher: CommandBatcher,
) -> Router {
    Router::new()
        .route("/v1/events/external", post(post_events_external))
        .route(
            "/v1/events/external/batch",
            post(post_events_external_batch),
        )
        .route("/v1/events/direct", post(post_events_direct))
        .route("/v1/events", get(get_events))
        .route("/v1/events/tags", get(get_used_tags))
        .route("/v1/events/consume", get(get_events_consume))
        .route("/v1/events/consume/ack", post(post_events_consume_ack))
        .route("/v1/commands/trigger", post(post_commands_trigger))
        .route(
            "/v1/commands/trigger/batch",
            post(post_commands_trigger_batch),
        )
        .route("/v1/commands/dry-run", post(post_commands_dry_run))
        .route("/v1/parked-deliveries", post(post_parked_deliveries))
        .layer(middleware::from_fn(trace_request))
        .with_state(AppState {
            pool,
            dispatcher,
            projection_dispatcher,
            snapshot_dispatcher,
            key_service,
            event_broadcaster,
            event_cache,
            read_cursor_checkout_lease,
            max_events_per_read: max_events_per_read.max(1),
            command_batcher,
        })
}

// --- token resolution: BearerCredential -> the concrete AccessToken variant a route needs ---
//
// One generic `resolve_token::<T>` replaces what were four near-identical
// functions (one per `AccessToken` variant) differing only in which
// `AccessTokenKind`/`db::get_*_token` getter/struct type they closed
// over - real duplication, but a plain-Rust-generics fit, not a macro
// one: `TokenLookup` names the one axis each variant actually differs on.
//
// Each call tells three outcomes apart: no AccessToken has this id at
// all, one does but of a different AccessTokenKind (403 - wrong variant),
// or one does, the kind matches, but the presented secret doesn't
// (folded into the same "unrecognised credential" 401 as "no such id" -
// see RestError::UnrecognisedCredential's own doc comment for why that
// pair doesn't get told apart on the wire). Everything else about
// whether this token is actually allowed to do what the route is asking
// (opted in, right bounded context) is left to the skilj-core rule the
// handler calls next. Whether it is active is checked here, once for every
// route, and again by those rules.
//
// `token.secret()` as loaded from `T::get` is `hash_secret`'s output (see
// AccessToken.secret), never the plaintext - so the presented half of the
// credential is hashed here too before `secret_matches` ever compares the
// two, always comparing hash against hash.

/// One `AccessToken` variant's own `AccessTokenKind` tag, `db::get_*_token`
/// getter, and `secret` accessor - the whole of what `resolve_token`
/// needs to be generic over.
trait TokenLookup: Sized {
    const KIND: AccessTokenKind;

    async fn get(pool: &Pool, id: &str) -> skilj_core::error::Result<Option<Self>>;

    fn secret(&self) -> &str;

    fn status(&self) -> TokenStatus;
}

impl TokenLookup for ExternalEventToken {
    const KIND: AccessTokenKind = AccessTokenKind::ExternalEvent;

    async fn get(pool: &Pool, id: &str) -> skilj_core::error::Result<Option<Self>> {
        db::get_external_event_token(pool, id).await
    }

    fn secret(&self) -> &str {
        &self.secret
    }

    fn status(&self) -> TokenStatus {
        self.status
    }
}

impl TokenLookup for DirectCreationToken {
    const KIND: AccessTokenKind = AccessTokenKind::DirectCreation;

    async fn get(pool: &Pool, id: &str) -> skilj_core::error::Result<Option<Self>> {
        db::get_direct_creation_token(pool, id).await
    }

    fn secret(&self) -> &str {
        &self.secret
    }

    fn status(&self) -> TokenStatus {
        self.status
    }
}

impl TokenLookup for EventReadToken {
    const KIND: AccessTokenKind = AccessTokenKind::EventRead;

    async fn get(pool: &Pool, id: &str) -> skilj_core::error::Result<Option<Self>> {
        db::get_event_read_token(pool, id).await
    }

    fn secret(&self) -> &str {
        &self.secret
    }

    fn status(&self) -> TokenStatus {
        self.status
    }
}

impl TokenLookup for CommandToken {
    const KIND: AccessTokenKind = AccessTokenKind::Command;

    async fn get(pool: &Pool, id: &str) -> skilj_core::error::Result<Option<Self>> {
        db::get_command_token(pool, id).await
    }

    fn secret(&self) -> &str {
        &self.secret
    }

    fn status(&self) -> TokenStatus {
        self.status
    }
}

async fn resolve_token<T: TokenLookup>(
    state: &AppState,
    credential: &BearerCredential,
) -> Result<T, RestError> {
    // The token of the kind this route needs, in one lookup - `T::get` is
    // `None` for any other kind as well as for no token at all. Only then
    // is the kind looked up, to tell 401 from 403; it used to be looked up
    // first on every request, reading the token row twice
    // (docs/architecture.md §128).
    let hashed_secret = hash_secret(&credential.secret);
    if let Some(token) = T::get(&state.pool, &credential.id).await? {
        if !secret_matches(&hashed_secret, token.secret()) {
            return Err(RestError::UnrecognisedCredential);
        }
        // Refused here, for every route, rather than left to each handler
        // to reach a rule that checks it (the rules check again).
        skilj_core::access_control::require_active(token.status())?;
        return Ok(token);
    }
    // 403 only for the whole credential of another kind: judged on the id
    // alone, anyone holding just an id learned the token exists and what
    // it's for (docs/architecture.md §142).
    match db::access_token_kind_for_credential(&state.pool, &credential.id, &hashed_secret).await? {
        // No such token, or not this secret - or, `Some(T::KIND)`, one
        // that vanished between
        // the two reads with a concurrent `DeleteBoundedContext`: from the
        // caller's point of view, a token that's gone looks exactly like
        // one that was never recognised, not a 500.
        None => Err(RestError::UnrecognisedCredential),
        Some(kind) if kind == T::KIND => Err(RestError::UnrecognisedCredential),
        Some(_) => Err(RestError::WrongTokenVariant),
    }
}

// --- wire DTOs - §7.3's request/response bodies ---

#[derive(Serialize)]
struct SequenceResponse {
    sequence: i64,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct ExternalEventRequest {
    payload: serde_json::Value,
    source_content: String,
    source_context: Option<String>,
    // docs/architecture.md §39, specs/skilj.allium's own rule
    // CreateExternalEvent - both-or-neither by construction, not by a
    // runtime check: `DedupeRequest`'s own two fields are non-optional,
    // so a request supplying exactly one of them fails ordinary JSON
    // deserialization (a 400, the same as any other malformed body)
    // before this handler ever sees it - see db::DedupeCursor's own doc
    // comment for the full reasoning.
    dedupe: Option<DedupeRequest>,
    // issue #18 - an adapter's own attachment point for an
    // upstream trace id (a message-broker bridge forwarding the id its
    // own broker already carried). `correlation_id` omitted means
    // generated server-side, never that the mechanism is skipped -
    // unlike `dedupe`/`idempotency_key`, every stored record ends up
    // with one regardless. Neither field takes any part in the dedupe
    // mechanism above - a redelivery with a fresh correlation_id is
    // still the same redelivery.
    correlation_id: Option<String>,
    causation_id: Option<String>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct DedupeRequest {
    partition_key: String,
    sequence: i64,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct ExternalEventResponse {
    // For a `redelivered` response, the event the message already became
    // when it was recognised by its `Idempotency-Key`, and `None` when by
    // the `dedupe` watermark, which can't say (docs/architecture.md §175).
    sequence: Option<i64>,
    redelivered: bool,
}

/// `POST /v1/events/external/batch` (docs/architecture.md §227): the
/// events to create, in the order they must be created in.
#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct ExternalEventBatchRequest {
    events: Vec<ExternalEventBatchRequestItem>,
    /// See `CommandTriggerBatchRequest::stop_at_first_failure`. A bridge
    /// whose dedupe is a watermark needs it: an event recorded after a
    /// failed one would move the watermark past it (§227).
    #[serde(default)]
    stop_at_first_failure: bool,
}

/// One event of a batch: an `ExternalEventRequest` plus the
/// `Idempotency-Key` a single request sends as a header. As there, a
/// `dedupe` cursor wins and the key is ignored (§195).
#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct ExternalEventBatchRequestItem {
    payload: serde_json::Value,
    source_content: String,
    source_context: Option<String>,
    dedupe: Option<DedupeRequest>,
    idempotency_key: Option<String>,
    correlation_id: Option<String>,
    causation_id: Option<String>,
}

/// One answer per event, in the order given.
#[derive(Serialize)]
struct ExternalEventBatchResponse {
    outcomes: Vec<BatchItemOutcome<ExternalEventResponse>>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct DirectEventRequest {
    payload: serde_json::Value,
    // See `ExternalEventRequest`'s own identical pair (issue #18).
    correlation_id: Option<String>,
    causation_id: Option<String>,
}

#[derive(Serialize)]
struct TagDto {
    key: String,
    value: Option<String>,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct MetadataDto {
    r#type: String,
    version: i64,
    client_id: String,
    #[serde(serialize_with = "skilj_core::wire_time::serialize")]
    created_at: jiff::Timestamp,
    // issue #18. `correlation_id` is `None` only for a record
    // written before this field existed - see `Metadata`'s own doc
    // comment.
    #[serde(skip_serializing_if = "Option::is_none")]
    correlation_id: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    causation_id: Option<String>,
}

/// `payload` is re-parsed as native JSON (not left as the stored string)
/// so a client sees `{"amount": 5}`, not `"{\"amount\": 5}"` - the same
/// "deliberately coarse on the wire contract" per-event shape
/// `event_store::query_events`'s own doc comment describes, made
/// concrete here for REST's own response body.
#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct EventDto {
    sequence: i64,
    event_type: String,
    payload: serde_json::Value,
    tags: Vec<TagDto>,
    metadata: MetadataDto,
}

impl From<&Event> for EventDto {
    fn from(e: &Event) -> Self {
        EventDto {
            sequence: e.sequence,
            event_type: e.event_type.name.clone(),
            payload: serde_json::from_str(&e.payload)
                .unwrap_or_else(|_| serde_json::Value::String(e.payload.clone())),
            tags: e
                .tags
                .iter()
                .map(|t| TagDto {
                    key: t.key.clone(),
                    value: t.value.clone(),
                })
                .collect(),
            metadata: MetadataDto {
                r#type: e.metadata.r#type.clone(),
                version: e.metadata.version,
                client_id: e.metadata.client_id.clone(),
                created_at: e.metadata.created_at,
                correlation_id: e.metadata.correlation_id.clone(),
                causation_id: e.metadata.causation_id.clone(),
            },
        }
    }
}

/// `event_type_*` - drift audit finding #8 (2026-08-20, see project
/// memory `skilj-drift-audit-2026-08-20`): `surface EventFetch`'s own
/// `exposes: event_type.name/schema/schema_version` had no REST route
/// returning `schema`/`schema_version` at all, only the bare name
/// (`EventDto.event_type`, per delivered event). Top-level here, not
/// repeated per event: `TokenScopedToEventType` already means every
/// event in one response shares the same `EventType`, since a token is
/// scoped to exactly one - the schema can't vary within a response, so
/// naming it once matches that invariant instead of fighting it.
#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct EventsResponse {
    events: Vec<EventDto>,
    /// `"{sequence}@{epoch}"` - see [`events_cursor`].
    next_cursor: Option<String>,
    // docs/architecture.md §176: the database epoch `next_cursor` was
    // read in, also inside the cursor since §195 - for a client that keeps
    // the two apart, or acknowledges with it.
    epoch: String,
    event_type_name: String,
    event_type_schema: String,
    event_type_schema_version: i64,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct ConsumeResponse {
    events: Vec<EventDto>,
    // docs/architecture.md §176: the database epoch these events were
    // read in - sent back as `epoch` with their acknowledgement.
    epoch: String,
    event_type_name: String,
    event_type_schema: String,
    event_type_schema_version: i64,
}

/// Query-string extractor for these routes - like `axum::extract::Query`,
/// but repeating a key (`?filter=a&filter=b`) collects into a `Vec`
/// instead of erroring, which is the `filter` wire shape §7.3 uses.
struct Query<T>(T);

impl<S, T> FromRequestParts<S> for Query<T>
where
    S: Send + Sync,
    T: FromQueryString,
{
    type Rejection = RestError;

    async fn from_request_parts(parts: &mut Parts, _state: &S) -> Result<Self, Self::Rejection> {
        Ok(Query(T::from_query_string(parts.uri.query().unwrap_or(""))))
    }
}

/// One of these routes' query strings, parsed from the raw request target.
trait FromQueryString: Sized {
    fn from_query_string(raw: &str) -> Self;
}

/// The query string's `key=value` pairs, in order, percent-decoded. An
/// unknown key is ignored (as the previous serde-based extractor did); a
/// repeated key is preserved for the caller to collect or keep the last
/// of.
fn query_pairs(raw: &str) -> Vec<(String, String)> {
    raw.split('&')
        .filter(|pair| !pair.is_empty())
        .map(|pair| match pair.split_once('=') {
            Some((key, value)) => (decode_query_component(key), decode_query_component(value)),
            None => (decode_query_component(pair), String::new()),
        })
        .collect()
}

/// One `application/x-www-form-urlencoded` component: `+` is a space and
/// `%XX` is a byte (an invalid `%` sequence is left literal), matching
/// what the previous extractor's own decoder did.
fn decode_query_component(raw: &str) -> String {
    let bytes = raw.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut i = 0;
    while i < bytes.len() {
        match bytes[i] {
            b'+' => {
                out.push(b' ');
                i += 1;
            }
            b'%' if i + 2 < bytes.len() => {
                let hex = |byte: u8| (byte as char).to_digit(16);
                match (hex(bytes[i + 1]), hex(bytes[i + 2])) {
                    (Some(hi), Some(lo)) => {
                        out.push((hi * 16 + lo) as u8);
                        i += 3;
                    }
                    _ => {
                        out.push(b'%');
                        i += 1;
                    }
                }
            }
            byte => {
                out.push(byte);
                i += 1;
            }
        }
    }
    String::from_utf8_lossy(&out).into_owned()
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct EventsQuery {
    #[serde(default)]
    filter: Vec<String>,
    // A `nextCursor` this route returned, `"{sequence}@{epoch}"`, or a bare
    // sequence - see [`parse_after`].
    after: Option<String>,
    // docs/architecture.md §176: the `epoch` the response carrying `after`
    // as its `nextCursor` came with. Since §195 the cursor carries it too.
    epoch: Option<String>,
    // issue #18 - "show me everything in this transaction",
    // the REST-side counterpart to `queryEvents`'s own `correlationId`
    // GraphQL argument.
    correlation_id: Option<String>,
    // docs/architecture.md §237: "as known at this sequence", inclusive.
    up_to_sequence: Option<String>,
}

impl FromQueryString for EventsQuery {
    fn from_query_string(raw: &str) -> Self {
        let mut query = EventsQuery {
            filter: Vec::new(),
            after: None,
            epoch: None,
            correlation_id: None,
            up_to_sequence: None,
        };
        for (key, value) in query_pairs(raw) {
            match key.as_str() {
                "filter" => query.filter.push(value),
                "after" => query.after = Some(value),
                "epoch" => query.epoch = Some(value),
                "correlationId" => query.correlation_id = Some(value),
                "upToSequence" => query.up_to_sequence = Some(value),
                _ => {}
            }
        }
        query
    }
}

/// `GET /v1/events`' `nextCursor`: the position and the database epoch it
/// was read in, `"{sequence}@{epoch}"` (docs/architecture.md §195). A
/// client that passes it back as `after` has its position checked against
/// the epoch without sending `epoch` itself - before, only one that did
/// was protected from a failover.
fn events_cursor(sequence: i64, epoch: &db::Epoch) -> String {
    format!("{sequence}@{epoch}")
}

/// `after` as [`events_cursor`] writes it, or a bare sequence as before
/// §195 (a checkpoint kept from an older response, or one a client
/// counted itself), which carries no epoch.
fn parse_after(raw: &str) -> Result<(i64, Option<&str>), RestError> {
    let (sequence, epoch) = match raw.split_once('@') {
        Some((sequence, epoch)) => (sequence, Some(epoch)),
        None => (raw, None),
    };
    let sequence = sequence.parse::<i64>().map_err(|_| {
        RestError::InvalidRequest(format!(
            "after {raw:?} is not a cursor - pass a nextCursor this route returned, or a sequence"
        ))
    })?;
    if epoch.is_some_and(str::is_empty) {
        return Err(RestError::InvalidRequest(format!(
            "after {raw:?} names no epoch after its '@'"
        )));
    }
    Ok((sequence, epoch))
}

#[derive(Deserialize)]
struct ConsumeQuery {
    mode: Option<String>,
    #[serde(default)]
    filter: Vec<String>,
}

impl FromQueryString for ConsumeQuery {
    fn from_query_string(raw: &str) -> Self {
        let mut query = ConsumeQuery {
            mode: None,
            filter: Vec::new(),
        };
        for (key, value) in query_pairs(raw) {
            match key.as_str() {
                "mode" => query.mode = Some(value),
                "filter" => query.filter.push(value),
                _ => {}
            }
        }
        query
    }
}

/// §7.3's `filter=field:op:value` wire shape, repeatable
/// (`?filter=a:equals:1&filter=b:contains:x`) - `value` may itself
/// contain `:`, so only the first two colons are structural
/// (`splitn(3, ':')`). Operator tokens match `FilterOperator`'s own
/// `#[serde(rename_all = "snake_case")]` spelling exactly, the same
/// tokens the spec text itself uses. Malformed syntax or an unrecognised
/// operator is this crate's own routing-layer rejection
/// (`RestError::InvalidRequest`) - a real schema/operator mismatch (the
/// field doesn't exist, or `greater_than` on a string) is deliberately
/// *not* caught here; it flows through to `valid_filters` and surfaces
/// as the normal `Core(EventStoreError::InvalidFilter)` → 400 path.
fn parse_filter_param(raw: &str) -> Result<Filter, RestError> {
    let mut parts = raw.splitn(3, ':');
    let (Some(field), Some(op), Some(value)) = (parts.next(), parts.next(), parts.next()) else {
        return Err(RestError::InvalidRequest(format!(
            "malformed filter {raw:?} - expected field:op:value"
        )));
    };
    let operator = match op {
        "equals" => FilterOperator::Equals,
        "contains" => FilterOperator::Contains,
        "is_like" => FilterOperator::IsLike,
        "greater_than" => FilterOperator::GreaterThan,
        "less_than" => FilterOperator::LessThan,
        "near" => FilterOperator::Near,
        "similar_color" => FilterOperator::SimilarColor,
        "in_subnet" => FilterOperator::InSubnet,
        "in" => FilterOperator::In,
        other => {
            return Err(RestError::InvalidRequest(format!(
                "unknown filter operator {other:?} - expected one of equals, contains, \
                 is_like, greater_than, less_than, near, similar_color, in_subnet, in"
            )))
        }
    };
    Ok(Filter {
        field: field.to_string(),
        operator,
        value: value.to_string(),
    })
}

fn parse_filter_params(raw: &[String]) -> Result<Vec<Filter>, RestError> {
    raw.iter().map(|s| parse_filter_param(s)).collect()
}

#[derive(Deserialize)]
struct AckRequest {
    sequence: i64,
    // docs/architecture.md §176: the `epoch` the consume response that
    // served `sequence` came with.
    epoch: Option<String>,
}

#[derive(Serialize)]
struct EmptyResponse {}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct CommandTriggerRequest {
    payload: serde_json::Value,
    // See `ExternalEventRequest`'s own identical pair (issue
    // #18) - unlike that surface, a plain command trigger has no
    // upstream event of its own to attach a `causation_id` from, but a
    // bridge fronting this route may still know one (an upstream
    // broker's own message id), so it's accepted here too rather than
    // special-cased away.
    correlation_id: Option<String>,
    causation_id: Option<String>,
}

/// `POST /v1/commands/trigger/batch` (docs/architecture.md §227): the
/// commands to trigger, in the order they must be decided in.
#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct CommandTriggerBatchRequest {
    commands: Vec<CommandTriggerBatchItem>,
    /// Answer every command after the first that fails `not_processed`
    /// (409), without processing it - for a caller that relies on its
    /// commands' order, a broker bridge (docs/architecture.md §227).
    #[serde(default)]
    stop_at_first_failure: bool,
}

/// One command of a batch: a `CommandTriggerRequest` plus the
/// `Idempotency-Key` that a single trigger sends as a header, since one
/// header can't key several commands.
#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct CommandTriggerBatchItem {
    payload: serde_json::Value,
    idempotency_key: Option<String>,
    correlation_id: Option<String>,
    causation_id: Option<String>,
}

/// One answer per command, in the order given.
#[derive(Serialize)]
struct CommandTriggerBatchResponse {
    outcomes: Vec<BatchItemOutcome<CommandTriggerResponse>>,
}

/// An item of a batch answer: what the same request alone would have been
/// answered with - its success body, or `{"error": {...}}` with the
/// status, code and message of its error.
#[derive(Serialize)]
#[serde(untagged)]
enum BatchItemOutcome<T> {
    Done(T),
    Failed { error: ItemErrorBody },
}

impl<T> From<Result<T, RestError>> for BatchItemOutcome<T> {
    fn from(result: Result<T, RestError>) -> Self {
        match result {
            Ok(done) => BatchItemOutcome::Done(done),
            Err(e) => BatchItemOutcome::Failed {
                error: e.into_item_error(),
            },
        }
    }
}

#[derive(Deserialize)]
struct CommandDryRunRequest {
    payload: serde_json::Value,
}

/// `rule DryRunTriggerCommand`'s answer: what a trigger with this token
/// would decide right now, and nothing it would show beyond that - no
/// would-be events, no matching events (`DryRunRevealsOnlyTheOutcome`).
#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct CommandDryRunResponse {
    accepted: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    rejection_reason: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    rejection_kind: Option<String>,
}

/// §7.3's `-> 200 { accepted: true, triggeredEventSequences: [...] }` /
/// `-> 200 { accepted: false, rejectionReason: ..., rejectionKind: ... }`
/// pair as one struct, matching §5.4/§7.3: a rejection is a legitimate
/// outcome, not an HTTP-level error, so this always renders as `200` -
/// `accepted` is what a client branches on, not the status code.
#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct CommandTriggerResponse {
    accepted: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    triggered_event_sequences: Option<Vec<i64>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    rejection_reason: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    rejection_kind: Option<String>,
    // issue #12: `true` only when an `Idempotency-Key` header
    // was given and it matched a prior `Accepted` outcome -
    // `triggered_event_sequences` is that prior outcome's, not a fresh
    // decision. Always `false` when no header was given, matching
    // today's behaviour exactly.
    deduplicated: bool,
    // issue #18: echoes back the correlation_id the resulting
    // Command actually ended up with - the caller's own, if it supplied
    // one, or the one skilj generated on its behalf otherwise. `None`
    // for a rejection (`process_command` never runs, so nothing was ever
    // stored to have one) and for a deduplicated outcome (a cached prior
    // answer carries only `triggered_event_sequences` - the original
    // Command itself isn't re-fetched to answer this).
    #[serde(skip_serializing_if = "Option::is_none")]
    correlation_id: Option<String>,
    // issue #98: `true` when the command type requires approval.
    // Nothing was decided or stored as a command; `proposal_id` names the
    // pending `CommandProposal` an admin approves over GraphQL.
    #[serde(skip_serializing_if = "std::ops::Not::not")]
    pending_approval: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    proposal_id: Option<String>,
}

/// issue #21 - which credential kind (and therefore which
/// original REST route) this parked delivery came from. Deliberately
/// not `CrossContextRoute` here - that kind is only ever written by
/// `db::catch_up_cross_context_route` directly (same process, real DB
/// access, no REST hop needed), never reported over the wire by an
/// external bridge.
#[derive(Deserialize)]
#[serde(rename_all = "snake_case")]
enum ParkedDeliveryKindRequest {
    ExternalEvent,
    CommandTrigger,
}

/// A message-broker bridge's own "I gave up retrying this inbound
/// delivery" report - see docs/architecture.md's parked-deliveries
/// section. `request` is the exact original `ExternalEventRequest`/
/// `CommandTriggerRequest` body the bridge already tried to submit
/// (verbatim, whichever shape `kind` says), stored as-is so
/// `retryParkedDelivery` can redrive it later without the bridge's own
/// involvement.
#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct ParkedDeliveryRequest {
    /// The bridge's own name for itself (e.g. `"kafka-inbound"`,
    /// `"amqp-inbound"`, `"nats-inbound"`) - purely informational, not
    /// validated against any fixed set, since this crate has no notion
    /// of which bridges exist.
    source: String,
    kind: ParkedDeliveryKindRequest,
    /// The broker-native identifier for this message (e.g.
    /// `"{topic}:{partition}:{offset}"` for Kafka) - an operator's own
    /// way of finding the original message in the broker's own tooling,
    /// not used by skilj itself for anything.
    identifier: String,
    error: String,
    attempt_count: i32,
    first_failed_at: jiff::Timestamp,
    request: serde_json::Value,
    /// The `Idempotency-Key` header the original `POST
    /// /v1/commands/trigger` or `POST /v1/events/external` carried, which
    /// isn't part of `request` (the body). Stored with it so
    /// `retryParkedDelivery` redrives under the same key - which dedupes
    /// against the original attempt if that attempt committed after all (a
    /// lost response, say) - rather than landing it a second time.
    idempotency_key: Option<String>,
}

#[derive(Serialize)]
struct ParkedDeliveryResponse {
    id: String,
}

// --- handlers ---

async fn post_events_external(
    State(state): State<AppState>,
    credential: BearerCredential,
    headers: HeaderMap,
    Json(body): Json<ExternalEventRequest>,
) -> Result<impl IntoResponse, RestError> {
    let token = resolve_token::<ExternalEventToken>(&state, &credential).await?;
    // docs/architecture.md §175: the per-message alternative to `dedupe`,
    // for a source that redelivers out of order. Same header, same limits
    // as on `POST /v1/commands/trigger`. A body `dedupe` cursor wins and the
    // header is ignored, as before §175: gateways and HTTP clients add an
    // `Idempotency-Key` to every POST, and refusing those broke producers
    // that send a cursor (§195).
    let idempotency_key = headers.get("Idempotency-Key").and_then(|v| v.to_str().ok());
    let dedupe = match (&body.dedupe, idempotency_key) {
        (Some(d), key) => {
            if key.is_some() {
                tracing::debug!(
                    "ignoring the Idempotency-Key header of an external event with a dedupe cursor"
                );
            }
            Some(db::ExternalEventDedupe::Watermark(db::DedupeCursor {
                partition_key: &d.partition_key,
                sequence: d.sequence,
            }))
        }
        (None, Some(key)) => {
            event_store::reject_reserved_idempotency_key(Some(key))?;
            Some(db::ExternalEventDedupe::Key(key))
        }
        (None, None) => None,
    };
    let payload = serde_json::to_string(&body.payload)
        .expect("serde_json::Value serialization is infallible");

    // `next_sequence`'s own lock, `create_external_event`'s pure
    // construction, and the insert all happen inside one transaction
    // now - see `db::create_and_insert_external_event`'s own doc
    // comment for why a rejection here no longer burns a sequence
    // number the way it used to.
    let outcome = db::create_and_insert_external_event(
        &state.pool,
        state.projection_dispatcher.as_ref(),
        &state.event_broadcaster,
        &state.event_cache,
        &token,
        payload,
        body.source_content,
        body.source_context,
        body.correlation_id,
        body.causation_id,
        dedupe,
        Timestamp::now(),
        state.key_service.as_ref(),
        &state.dispatcher.blind_index(),
    )
    .await?;

    // A redelivery is still a 201: see `external_event_response`.
    Ok((StatusCode::CREATED, Json(external_event_response(outcome)?)))
}

/// `rule CreateExternalEventBatch` (docs/architecture.md §227): up to
/// `max_items_per_batch` external events through one token, created (or
/// recognised as redeliveries) in the order given, each answered as
/// `POST /v1/events/external` would answer it alone. Not a transaction: an
/// event that is refused doesn't stop the ones after it. A request over
/// the limit is refused whole. Answered `200`, not the single route's
/// `201`, since items may have failed.
///
/// Each event's `Idempotency-Key` travels in its item; a request-level
/// header is ignored, as on `POST /v1/commands/trigger/batch`.
async fn post_events_external_batch(
    State(state): State<AppState>,
    credential: BearerCredential,
    Json(body): Json<ExternalEventBatchRequest>,
) -> Result<impl IntoResponse, RestError> {
    let max = state.command_batcher.max_items_per_batch();
    if body.events.len() > max {
        return Err(RestError::BatchTooLarge {
            max,
            items: body.events.len(),
        });
    }
    let token = resolve_token::<ExternalEventToken>(&state, &credential).await?;

    let stop_at_first_failure = body.stop_at_first_failure;
    let mut outcomes: Vec<Option<Result<ExternalEventResponse, RestError>>> = Vec::new();
    let mut items = Vec::new();
    for event in body.events {
        if stop_at_first_failure && outcomes.iter().any(|o| matches!(o, Some(Err(_)))) {
            outcomes.push(Some(Err(skilj_core::error::Error::NotProcessed.into())));
            continue;
        }
        let dedupe = match (event.dedupe, event.idempotency_key) {
            (Some(d), _) => Some(db::ExternalEventBatchDedupe::Watermark {
                partition_key: d.partition_key,
                sequence: d.sequence,
            }),
            (None, Some(key)) => match event_store::reject_reserved_idempotency_key(Some(&key)) {
                Ok(()) => Some(db::ExternalEventBatchDedupe::Key(key)),
                Err(e) => {
                    outcomes.push(Some(Err(e.into())));
                    continue;
                }
            },
            (None, None) => None,
        };
        items.push(db::ExternalEventBatchItem {
            payload: serde_json::to_string(&event.payload)
                .expect("serde_json::Value serialization is infallible"),
            source_content: event.source_content,
            source_context: event.source_context,
            correlation_id: event.correlation_id,
            causation_id: event.causation_id,
            dedupe,
        });
        outcomes.push(None);
    }

    let mut created = db::create_and_insert_external_events(
        &state.pool,
        state.projection_dispatcher.as_ref(),
        &state.event_broadcaster,
        &state.event_cache,
        &token,
        items,
        state.key_service.as_ref(),
        &state.dispatcher.blind_index(),
        stop_at_first_failure,
    )
    .await
    .into_iter();
    let outcomes = outcomes
        .into_iter()
        .map(|outcome| {
            outcome
                .unwrap_or_else(|| {
                    created
                        .next()
                        .expect("one outcome per item")
                        .map_err(RestError::from)
                        .and_then(external_event_response)
                })
                .into()
        })
        .collect();
    Ok(Json(ExternalEventBatchResponse { outcomes }))
}

/// What `POST /v1/events/external` answers for one event's outcome. A
/// redelivery is still a success - the submission was accepted, exactly as
/// specs/skilj.allium's own ARedeliveryProducesNoEventAndNoOutcome
/// guarantee describes; it's just that nothing was created. A key hit
/// names the event the message became; a watermark hit can't.
fn external_event_response(
    outcome: db::CreateExternalEventOutcome,
) -> Result<ExternalEventResponse, RestError> {
    let (sequence, redelivered) = match outcome {
        db::CreateExternalEventOutcome::Created(event) => (Some(event.sequence), false),
        db::CreateExternalEventOutcome::Redelivered { sequence } => (sequence, true),
        _ => {
            return Err(skilj_core::error::Error::Unsupported {
                what: "CreateExternalEventOutcome",
            }
            .into())
        }
    };
    Ok(ExternalEventResponse {
        sequence,
        redelivered,
    })
}

async fn post_events_direct(
    State(state): State<AppState>,
    credential: BearerCredential,
    Json(body): Json<DirectEventRequest>,
) -> Result<impl IntoResponse, RestError> {
    let token = resolve_token::<DirectCreationToken>(&state, &credential).await?;
    let payload = serde_json::to_string(&body.payload)
        .expect("serde_json::Value serialization is infallible");

    // See `post_events_external`'s own comment -
    // `db::create_and_insert_direct_event`'s identical fix.
    let event = db::create_and_insert_direct_event(
        &state.pool,
        state.projection_dispatcher.as_ref(),
        &state.event_broadcaster,
        &state.event_cache,
        &token,
        payload,
        body.correlation_id,
        body.causation_id,
        Timestamp::now(),
        state.key_service.as_ref(),
        &state.dispatcher.blind_index(),
    )
    .await?;

    Ok((
        StatusCode::CREATED,
        Json(SequenceResponse {
            sequence: event.sequence,
        }),
    ))
}

#[derive(Default)]
struct UsedTagsQuery {
    key: Option<String>,
    prefix: String,
    limit: Option<String>,
}

impl FromQueryString for UsedTagsQuery {
    fn from_query_string(raw: &str) -> Self {
        let mut query = Self::default();
        for (key, value) in query_pairs(raw) {
            match key.as_str() {
                "key" => query.key = Some(value),
                "prefix" => query.prefix = value,
                "limit" => query.limit = Some(value),
                _ => {}
            }
        }
        query
    }
}

async fn get_used_tags(
    State(state): State<AppState>,
    credential: BearerCredential,
    Query(query): Query<UsedTagsQuery>,
) -> Result<impl IntoResponse, RestError> {
    let token = resolve_token::<EventReadToken>(&state, &credential).await?;
    event_store::check_fetch_events(&token, &[])?;
    let key = query
        .key
        .ok_or_else(|| RestError::InvalidRequest("key is required".into()))?;
    let limit = query
        .limit
        .as_deref()
        .map(str::parse::<usize>)
        .transpose()
        .map_err(|_| RestError::InvalidRequest("limit must be a non-negative integer".into()))?
        .unwrap_or(20)
        .min(state.max_events_per_read)
        .min(100);
    let tags = db::search_used_tags(
        &state.pool,
        &token.event_type.bounded_context.name,
        &key,
        &query.prefix,
        limit,
        Some(&token.event_type.name),
        token.scope.as_deref(),
    )
    .await?;
    Ok(Json(serde_json::json!({ "tags": tags })))
}

async fn get_events(
    State(state): State<AppState>,
    credential: BearerCredential,
    Query(query): Query<EventsQuery>,
) -> Result<impl IntoResponse, RestError> {
    let filters = parse_filter_params(&query.filter)?;
    let token = resolve_token::<EventReadToken>(&state, &credential).await?;
    // Refused before any event is loaded (docs/architecture.md §140).
    event_store::check_fetch_events(&token, &filters)?;
    // A cursor past the latest committed sequence isn't one this route
    // handed out - a checkpoint from before the bounded context was
    // deleted and recreated, say. Served, it would come back unchanged
    // as `nextCursor` and every event up to it would be skipped, silently
    // (docs/architecture.md §148).
    //
    // A cursor from another database epoch is refused whatever its value:
    // after a failover the log may end before it, or have reused it for
    // other events since (docs/architecture.md §176).
    let (after, cursor_epoch) = match query.after.as_deref().map(parse_after).transpose()? {
        Some((after, cursor_epoch)) => (Some(after), cursor_epoch),
        None => (None, None),
    };
    let (latest, epoch) =
        db::latest_sequence_and_epoch(&state.pool, &token.event_type.bounded_context.name).await?;
    db::require_epoch(query.epoch.as_deref(), &epoch)?;
    db::require_epoch(cursor_epoch, &epoch)?;
    if let Some(after) = after {
        let latest = latest.unwrap_or(-1);
        if after > latest {
            return Err(RestError::InvalidRequest(format!(
                "after {after} is past the latest committed sequence {latest} - pass a \
                 nextCursor this route returned, or omit it to read from the start"
            )));
        }
    }
    let up_to = query
        .up_to_sequence
        .as_deref()
        .map(|raw| {
            raw.parse::<i64>().map_err(|_| {
                RestError::InvalidRequest(format!("upToSequence {raw:?} is not a sequence"))
            })
        })
        .transpose()?;
    let selection = db::AuthorizedEventQuery::for_token(
        &token,
        &filters,
        after.unwrap_or(-1),
        up_to,
        query.correlation_id.as_deref(),
    )?;
    let page = db::collect_authorized_event_page(
        &state.pool,
        &selection,
        state.max_events_per_read,
        |chunk, remaining| {
            event_store::fetch_events_page(
                &token,
                chunk,
                &filters,
                after,
                query.correlation_id.as_deref(),
                remaining,
            )
        },
    )
    .await?;
    let matched = page.events;
    // A short page walked to the end of history, and nothing it passed
    // over matched - so the cursor moves past all of it, not just to the
    // last event served, and the next poll starts after what this one
    // already examined (docs/architecture.md §112). A full page stops at
    // its last event.
    let last_served = matched.last().map(|e| e.sequence);
    let next_position = if matched.len() < state.max_events_per_read {
        last_served.max(page.scanned_through)
    } else {
        last_served
    };
    let next_cursor = next_position
        .or(after)
        .map(|sequence| events_cursor(sequence, &epoch));
    // A failover during the read would hand out a cursor from the old
    // history under the new epoch.
    db::require_epoch(Some(epoch.as_str()), &db::current_epoch(&state.pool).await?)?;

    // `redact_private_fields` - unconditional, no `Role`/`access_mapping`
    // to condition it on (see that function's own doc comment, and
    // `EventFetch`'s `PrivateFieldsStayRedacted` guarantee): a private
    // field is stored in plaintext, so this REST track - which has no
    // path to decrypt a *sensitive* field either - must actively redact
    // one rather than rely on it already being ciphertext at rest.
    let matched: Vec<_> = matched
        .iter()
        .map(event_store::redact_private_fields)
        .collect();
    Ok(Json(EventsResponse {
        events: matched.iter().map(EventDto::from).collect(),
        next_cursor,
        epoch: epoch.to_string(),
        event_type_name: token.event_type.name.clone(),
        event_type_schema: token.event_type.schema.clone(),
        event_type_schema_version: token.event_type.schema_version,
    }))
}

async fn get_events_consume(
    State(state): State<AppState>,
    credential: BearerCredential,
    Query(query): Query<ConsumeQuery>,
) -> Result<impl IntoResponse, RestError> {
    let filters = parse_filter_params(&query.filter)?;
    let token = resolve_token::<EventReadToken>(&state, &credential).await?;
    let ack_mode = match query.mode.as_deref() {
        None => None,
        Some("auto") => Some(AckMode::AutoAdvance),
        Some("manual") => Some(AckMode::ManualAck),
        Some(_) => {
            return Err(RestError::InvalidRequest(
                "mode must be \"auto\" or \"manual\"".to_string(),
            ))
        }
    };

    // issue #25's investigation (docs/architecture.md §53): the
    // cursor is read and written in one transaction, guarded end to end by
    // `lock_read_cursor_for_consume`'s advisory lock, so a second concurrent
    // request for the same token blocks until the first commits rather than
    // both claiming from the same snapshot - see that function's own doc
    // comment for why a row lock alone wouldn't do (a token's very first
    // call has no row yet to lock).
    //
    // The events themselves are read *before* that transaction begins,
    // from where the cursor stood, and the cursor is checked again under
    // the lock (docs/architecture.md §116). Reading them inside it would
    // need a second pooled connection while holding the first, and every
    // other consume of the token waits on the lock holding a connection of
    // its own - so a pool's worth of consumers starved the holder until
    // the acquire timeout failed them all. If the cursor moved meanwhile
    // (another consume or ack committed), the read is redone from where it
    // now stands.
    let bounded_context_name = &token.event_type.bounded_context.name;
    // Read before the events, and checked again inside the cursor's
    // transaction below: a failover in between would otherwise move the
    // cursor on the new history over events read from the old one
    // (docs/architecture.md §176).
    let epoch = db::current_epoch(&state.pool).await?;
    let cursor = db::get_read_cursor(&state.pool, &token).await?;
    // Refused before any event is loaded, not after: a new `Latest`/
    // `AtTime` cursor's seed below walks the type's whole history
    // (docs/architecture.md §140). `consume_events_page` checks again
    // under the lock, against the cursor as it then stands.
    event_store::check_consume_events(&token, cursor.as_ref(), ack_mode, &filters)?;
    let mut expected = cursor.map(|cursor| cursor.sequence);
    let result = loop {
        // Where serving starts: the cursor, or for a new one its seed
        // (`initial_consume_position`) - which for `Latest`/`AtTime` is the
        // highest qualifying sequence in the whole history, found a chunk
        // at a time rather than by loading all of it.
        let position = match expected {
            Some(sequence) => sequence,
            None => match token.start_from {
                EventReadStartPosition::Latest | EventReadStartPosition::AtTime => {
                    let mut position = -1;
                    db::for_each_event_chunk(
                        &state.pool,
                        &state.event_cache,
                        bounded_context_name,
                        Some(&token.event_type.name),
                        -1,
                        state.max_events_per_read,
                        |chunk| {
                            position = position
                                .max(event_store::try_initial_consume_position(&token, chunk)?);
                            Ok(true)
                        },
                    )
                    .await?;
                    position
                }
                _ => event_store::try_initial_consume_position(&token, std::iter::empty())?,
            },
        };
        // The page after `position`: `fetch_events_page` applies exactly
        // the filters `ConsumeEvents` serves by (type, `filters`, owner
        // scope), and `consume_events_page` below re-applies them over this
        // already bounded set along with the lease and cursor logic.
        let selection =
            db::AuthorizedEventQuery::for_token(&token, &filters, position, None, None)?;
        let candidates = db::collect_authorized_event_page(
            &state.pool,
            &selection,
            state.max_events_per_read,
            |chunk, remaining| {
                event_store::fetch_events_page(
                    &token,
                    chunk,
                    &filters,
                    Some(position),
                    None,
                    remaining,
                )
            },
        )
        .await?;

        let mut tx = state
            .pool
            .begin()
            .await
            .map_err(skilj_core::error::Error::from)?;
        db::lock_read_cursor_for_consume(&mut tx, &token).await?;
        db::require_epoch(Some(epoch.as_str()), &db::current_epoch(&mut *tx).await?)?;
        let existing_cursor = db::get_read_cursor(&mut *tx, &token).await?;
        let current = existing_cursor.as_ref().map(|cursor| cursor.sequence);
        if current != expected {
            expected = current;
            continue; // `tx` rolls back on drop, releasing the lock
        }

        let result = event_store::consume_events_page(
            &token,
            existing_cursor.as_ref(),
            ack_mode,
            position,
            &candidates.events,
            candidates.scanned_through,
            &filters,
            Timestamp::now(),
            state.read_cursor_checkout_lease,
            state.max_events_per_read,
        )?;
        db::apply_cursor_update(&mut *tx, &token, &result.cursor_update).await?;
        skilj_core::db::commit(tx).await?;
        break result;
    };

    // See `get_events`' own identical comment above.
    let served: Vec<_> = result
        .served
        .iter()
        .map(event_store::redact_private_fields)
        .collect();
    Ok(Json(ConsumeResponse {
        events: served.iter().map(EventDto::from).collect(),
        epoch: epoch.to_string(),
        event_type_name: token.event_type.name.clone(),
        event_type_schema: token.event_type.schema.clone(),
        event_type_schema_version: token.event_type.schema_version,
    }))
}

async fn post_events_consume_ack(
    State(state): State<AppState>,
    credential: BearerCredential,
    Json(body): Json<AckRequest>,
) -> Result<impl IntoResponse, RestError> {
    let token = resolve_token::<EventReadToken>(&state, &credential).await?;
    // Same transaction-plus-per-token-lock shape as `get_events_consume`
    // (docs/architecture.md §53, §75): the check (`sequence >=
    // cursor.sequence`) and the write must see the same cursor. Unlocked,
    // two acks could both pass against the same old cursor and the lower
    // one land last - the cursor moving backwards - and an ack could
    // interleave with a consume's claim.
    let mut tx = state
        .pool
        .begin()
        .await
        .map_err(skilj_core::error::Error::from)?;
    db::lock_read_cursor_for_consume(&mut tx, &token).await?;
    // A sequence served in another epoch may name a different event now,
    // or none (docs/architecture.md §176).
    db::require_epoch(body.epoch.as_deref(), &db::current_epoch(&mut *tx).await?)?;
    let cursor = db::get_read_cursor(&mut *tx, &token).await?;

    let (sequence, updated_at) =
        event_store::acknowledge_events(&token, cursor.as_ref(), body.sequence, Timestamp::now())?;
    db::record_acknowledgement(&mut *tx, &token, sequence, updated_at).await?;
    skilj_core::db::commit(tx).await?;

    Ok(Json(EmptyResponse {}))
}

#[tracing::instrument(
    skip_all,
    fields(bounded_context = tracing::field::Empty, command_type = tracing::field::Empty)
)]
async fn post_commands_trigger(
    State(state): State<AppState>,
    credential: BearerCredential,
    headers: HeaderMap,
    Json(body): Json<CommandTriggerRequest>,
) -> Result<impl IntoResponse, RestError> {
    let token = resolve_token::<CommandToken>(&state, &credential).await?;
    let payload = serde_json::to_string(&body.payload)
        .expect("serde_json::Value serialization is infallible");
    // issue #12: optional, backward compatible - omitted (the
    // existing default for every caller) means skip the idempotency
    // mechanism entirely, not "generate a key anyway" - see
    // skilj_core::db::submit_command's own doc comment for why that's
    // the right realisation of "unchanged behaviour when absent". A
    // present but non-UTF-8 header value is treated the same as absent
    // rather than a hard error - this is a caller convenience, not a
    // load-bearing part of the request.
    let idempotency_key = headers
        .get("Idempotency-Key")
        .and_then(|v| v.to_str().ok())
        .map(str::to_string);
    let span = tracing::Span::current();
    span.record(
        "bounded_context",
        token.command_type.bounded_context.name.as_str(),
    );
    span.record("command_type", token.command_type.name.as_str());

    // The reserved key prefix (a security-review finding on
    // CrossContextRoute, docs/architecture.md §36),
    // `authorise_command_trigger` and the approval gate, in
    // `skilj_core::db::prepare_token_command`, which the agent tools
    // share (§263).
    let prepared = db::prepare_token_command(
        &state.pool,
        &token,
        payload,
        idempotency_key,
        body.correlation_id,
        body.causation_id,
        state.key_service.as_ref(),
        state.projection_dispatcher.payload_limits(),
        Timestamp::now(),
    )
    .await?;
    let item = match prepared {
        db::PreparedCommand::Queued(item) => item,
        db::PreparedCommand::Proposal(id) => return Ok(Json(proposal_response(id))),
        db::PreparedCommand::Deduplicated(triggered_event_sequences) => {
            return Ok(Json(trigger_response(
                db::SubmitCommandOutcome::Deduplicated {
                    triggered_event_sequences,
                },
            )?))
        }
        _ => {
            return Err(skilj_core::Error::Unsupported {
                what: "PreparedCommand",
            }
            .into())
        }
    };

    // The full "optimistic decide, then locked submit" sequence -
    // docs/architecture.md §19's own "Problem 1"/"Problem 2" fixes
    // (tag-indexed fetch, snapshot-context resolution), now shared with
    // `skilj-graphql`'s identical `submitCommand` resolver (and the
    // cross-context event router) via `skilj_core::db::
    // decide_and_submit_command` rather than each duplicating the dance.
    // Routed through `state.command_batcher` rather than calling that
    // function directly (issue #32, round two) - this route's
    // own real-world concurrent traffic is exactly what
    // `CommandBatcher` exists to coalesce into fewer bounded-context
    // lock acquisitions; see its own module doc comment.
    let outcome = state
        .command_batcher
        .decide_and_submit(
            &state.pool,
            &state.dispatcher,
            &state.projection_dispatcher,
            state.snapshot_dispatcher.as_ref(),
            &state.event_broadcaster,
            &state.event_cache,
            &item.command_type,
            &item.payload,
            &item.client_id,
            item.correlation_id.as_deref(),
            item.causation_id.as_deref(),
            state.key_service.as_ref(),
            Timestamp::now(),
            item.idempotency_key.as_deref(),
        )
        .await?;

    Ok(Json(trigger_response(outcome)?))
}

/// `rule TriggerCommandBatch` (docs/architecture.md §227): up to
/// `max_items_per_batch` commands of the token's one command type,
/// decided and committed in the order given, each answered as
/// `POST /v1/commands/trigger` would answer it alone. Not a transaction:
/// a command that is rejected or refused doesn't stop the ones after it.
/// A request over the limit is refused whole.
///
/// Each command's `Idempotency-Key` travels in its item. A request-level
/// `Idempotency-Key` header is ignored: gateways add one to every POST
/// (§195), and one key can't stand for several commands.
#[tracing::instrument(
    skip_all,
    fields(
        bounded_context = tracing::field::Empty,
        command_type = tracing::field::Empty,
        commands = tracing::field::Empty
    )
)]
async fn post_commands_trigger_batch(
    State(state): State<AppState>,
    credential: BearerCredential,
    Json(body): Json<CommandTriggerBatchRequest>,
) -> Result<impl IntoResponse, RestError> {
    let max = state.command_batcher.max_items_per_batch();
    if body.commands.len() > max {
        return Err(RestError::BatchTooLarge {
            max,
            items: body.commands.len(),
        });
    }
    let token = resolve_token::<CommandToken>(&state, &credential).await?;
    let command_type = &token.command_type;
    let bounded_context_name = command_type.bounded_context.name.clone();
    let span = tracing::Span::current();
    span.record("bounded_context", bounded_context_name.as_str());
    span.record("command_type", command_type.name.as_str());
    span.record("commands", body.commands.len());

    // A batch is scoped to one token and command type. Preserve per-item
    // authorisation, then look up eligible keys in a single snapshot.
    let stop = body.stop_at_first_failure;
    let items: Vec<_> = body
        .commands
        .into_iter()
        .map(|item| {
            let payload = serde_json::to_string(&item.payload)
                .expect("serde_json::Value serialization is infallible");
            let authorised =
                event_store::reject_reserved_idempotency_key(item.idempotency_key.as_deref())
                    .and_then(|()| {
                        event_store::authorise_command_trigger(
                            &token,
                            payload,
                            item.correlation_id,
                            item.causation_id,
                        )
                    });
            (authorised, item.idempotency_key)
        })
        .collect();
    let routing = if let Some(authorised) = items
        .iter()
        .find_map(|(authorised, _)| authorised.as_ref().ok())
    {
        let keys: Vec<_> = items
            .iter()
            .filter_map(|(authorised, key)| {
                authorised.as_ref().ok()?;
                key.as_deref().filter(|key| !key.contains('\0'))
            })
            .collect();
        Some(db::approval_routing(&state.pool, command_type, &authorised.client_id, &keys).await?)
    } else {
        None
    };

    let mut outcomes: Vec<Option<Result<CommandTriggerResponse, RestError>>> =
        Vec::with_capacity(items.len());
    let mut queued = Vec::new();
    let mut failed = false;
    for (authorised, key) in items {
        if stop && failed {
            outcomes.push(Some(Err(skilj_core::Error::NotProcessed.into())));
            continue;
        }
        let authorised = match authorised {
            Ok(authorised) => authorised,
            Err(err) => {
                outcomes.push(Some(Err(err.into())));
                failed = true;
                continue;
            }
        };
        let result = if key.as_deref().is_some_and(|key| key.contains('\0')) {
            // Preserve the isolated database error for this item without
            // putting its key in the shared text[] lookup.
            db::route_approval_submission(
                &state.pool,
                &authorised,
                key.as_deref(),
                state.key_service.as_ref(),
                state.projection_dispatcher.payload_limits(),
                Timestamp::now(),
            )
            .await
            .map_err(RestError::from)
            .and_then(approval_response)
        } else {
            let routing = routing
                .as_ref()
                .expect("valid items have an approval snapshot");
            if stop
                && routing.may_write_proposal(key.as_deref())
                && !queued.is_empty()
                && finish_trigger_batch(
                    &state,
                    &bounded_context_name,
                    &mut outcomes,
                    &mut queued,
                    stop,
                )
                .await
            {
                outcomes.push(Some(Err(skilj_core::Error::NotProcessed.into())));
                failed = true;
                continue;
            }
            db::route_approval_submission_with(
                &state.pool,
                &authorised,
                key.as_deref(),
                state.key_service.as_ref(),
                state.projection_dispatcher.payload_limits(),
                Timestamp::now(),
                routing,
            )
            .await
            .map_err(RestError::from)
            .and_then(approval_response)
        };
        match result {
            Ok(None) => {
                queued.push((
                    outcomes.len(),
                    skilj_core::command_batcher::CommandBatchItem {
                        command_type: authorised.command_type,
                        payload: authorised.payload,
                        client_id: authorised.client_id,
                        correlation_id: authorised.correlation_id,
                        causation_id: authorised.causation_id,
                        idempotency_key: key,
                    },
                ));
                outcomes.push(None);
            }
            Ok(Some(resolved)) => outcomes.push(Some(Ok(resolved))),
            Err(err) => {
                outcomes.push(Some(Err(err)));
                failed = true;
            }
        }
    }

    if !queued.is_empty() {
        finish_trigger_batch(
            &state,
            &bounded_context_name,
            &mut outcomes,
            &mut queued,
            stop,
        )
        .await;
    }
    let outcomes = outcomes
        .into_iter()
        .map(|outcome| outcome.expect("every batch item has an outcome").into())
        .collect();
    Ok(Json(CommandTriggerBatchResponse { outcomes }))
}

async fn finish_trigger_batch(
    state: &AppState,
    bounded_context: &str,
    outcomes: &mut [Option<Result<CommandTriggerResponse, RestError>>],
    queued: &mut Vec<(usize, skilj_core::command_batcher::CommandBatchItem)>,
    stop: bool,
) -> bool {
    let (positions, items): (Vec<_>, Vec<_>) = queued.drain(..).unzip();
    let (submitted, failure) = state
        .command_batcher
        .decide_and_submit_many_with_preparation_failure(
            &state.pool,
            &state.dispatcher,
            &state.projection_dispatcher,
            state.snapshot_dispatcher.as_ref(),
            &state.event_broadcaster,
            &state.event_cache,
            state.key_service.as_ref(),
            bounded_context,
            items,
            stop,
        )
        .await;
    if stop {
        if let Some(failed_index) = failure {
            // Results already computed after this position are reads. The
            // batcher will account separately for commands it prepared.
            for outcome in &mut outcomes[positions[failed_index] + 1..] {
                if matches!(outcome, Some(Ok(_))) {
                    *outcome = Some(Err(skilj_core::Error::NotProcessed.into()));
                }
            }
        }
    }
    for (index, result) in positions.into_iter().zip(submitted) {
        outcomes[index] = Some(result.map_err(RestError::from).and_then(trigger_response));
    }
    failure.is_some()
}

fn approval_response(
    approval: db::ApprovalSubmission,
) -> Result<Option<CommandTriggerResponse>, RestError> {
    use db::ApprovalSubmission;
    Ok(match approval {
        ApprovalSubmission::Ordinary => None,
        ApprovalSubmission::Deduplicated(triggered_event_sequences) => {
            Some(trigger_response(db::SubmitCommandOutcome::Deduplicated {
                triggered_event_sequences,
            })?)
        }
        ApprovalSubmission::Proposal(id) => Some(proposal_response(id)),
        _ => {
            return Err(skilj_core::Error::Unsupported {
                what: "ApprovalSubmission",
            }
            .into())
        }
    })
}

/// What `POST /v1/commands/trigger` answers for a command that became a
/// pending proposal.
fn proposal_response(id: String) -> CommandTriggerResponse {
    CommandTriggerResponse {
        accepted: false,
        triggered_event_sequences: None,
        rejection_reason: None,
        rejection_kind: None,
        deduplicated: false,
        correlation_id: None,
        pending_approval: true,
        proposal_id: Some(id),
    }
}

/// What `POST /v1/commands/trigger` answers for one command's outcome,
/// alone or as an item of a batch.
fn trigger_response(
    outcome: db::SubmitCommandOutcome,
) -> Result<CommandTriggerResponse, RestError> {
    Ok(match outcome {
        // §5.4/§7.3: a legitimate business outcome, not an HTTP error -
        // whether this was the first decision or a DCB-conflict retry
        // inside submit_command, a rejection renders identically either
        // way.
        // `matching_events` (issue #7's DCB conflict visualizer)
        // stays a `skilj-tui`/GraphQL-only debugging affordance - out of
        // scope for REST's narrower, machine-caller-facing wire shape
        // (§7.1) - so it's computed and immediately dropped here.
        db::SubmitCommandOutcome::Rejected { reason, kind, .. } => CommandTriggerResponse {
            accepted: false,
            triggered_event_sequences: None,
            rejection_reason: Some(reason),
            rejection_kind: Some(kind),
            deduplicated: false,
            correlation_id: None,
            pending_approval: false,
            proposal_id: None,
        },
        db::SubmitCommandOutcome::Accepted { command, events } => CommandTriggerResponse {
            accepted: true,
            triggered_event_sequences: Some(events.iter().map(|e| e.sequence).collect()),
            rejection_reason: None,
            rejection_kind: None,
            deduplicated: false,
            correlation_id: command.metadata.correlation_id,
            pending_approval: false,
            proposal_id: None,
        },
        // issue #12: a cached prior answer, not a fresh
        // decision.
        db::SubmitCommandOutcome::Deduplicated {
            triggered_event_sequences,
        } => CommandTriggerResponse {
            accepted: true,
            triggered_event_sequences: Some(triggered_event_sequences),
            rejection_reason: None,
            rejection_kind: None,
            deduplicated: true,
            correlation_id: None,
            pending_approval: false,
            proposal_id: None,
        },
        _ => {
            return Err(skilj_core::error::Error::Unsupported {
                what: "SubmitCommandOutcome",
            }
            .into())
        }
    })
}

/// `DryRunTriggerCommand` (issue #47): `post_commands_trigger`'s
/// authorisation and `decide()`, and nothing after - no command, no
/// event, no sequence, no encryption key, and no idempotency record, so
/// it takes no `Idempotency-Key` and no correlation ids. The answer is
/// only what a real trigger with this token would tell it: accepted, or
/// rejected with a reason and kind. A `CommandToken` carries no access
/// level, so the would-be events and the matching events stay on
/// GraphQL's admin-only `dryRunCommand`.
async fn post_commands_dry_run(
    State(state): State<AppState>,
    credential: BearerCredential,
    Json(body): Json<CommandDryRunRequest>,
) -> Result<impl IntoResponse, RestError> {
    let token = resolve_token::<CommandToken>(&state, &credential).await?;
    let payload = serde_json::to_string(&body.payload)
        .expect("serde_json::Value serialization is infallible");
    let authorised = event_store::authorise_command_trigger(&token, payload, None, None)?;
    let span = tracing::Span::current();
    span.record(
        "bounded_context",
        authorised.command_type.bounded_context.name.as_str(),
    );
    span.record("command_type", authorised.command_type.name.as_str());

    let dry_run = db::dry_run_command(
        &state.pool,
        state.dispatcher.as_ref(),
        state.snapshot_dispatcher.as_ref(),
        &state.event_cache,
        &authorised.command_type,
        &authorised.payload,
        &authorised.client_id,
        state.key_service.as_ref(),
        jiff::Timestamp::now(),
    )
    .await?;
    Ok(Json(match dry_run.decision {
        db::DryRunDecision::Accepted { .. } => CommandDryRunResponse {
            accepted: true,
            rejection_reason: None,
            rejection_kind: None,
        },
        db::DryRunDecision::Rejected { reason, kind } => CommandDryRunResponse {
            accepted: false,
            rejection_reason: Some(reason),
            rejection_kind: Some(kind),
        },
        _ => {
            return Err(skilj_core::error::Error::Unsupported {
                what: "DryRunDecision",
            }
            .into())
        }
    }))
}

/// `ParkedDeliveryReport` (issue #21) - authenticated with the
/// same `ExternalEventToken`/`CommandToken` credential the bridge
/// already presents for the delivery itself, `kind` saying which -
/// resolving it here (rather than accepting a bare `boundedContext`
/// argument) is this route's own instance of the capability-based
/// design this whole crate already follows (see this module's own
/// top-of-file doc comment): the *credential* says what's being
/// written and where, not a caller-supplied path/argument. The bounded
/// context a delivery is parked under, and which `access_token_id` a
/// later `retryParkedDelivery` re-resolves, both come from that same
/// token.
async fn post_parked_deliveries(
    State(state): State<AppState>,
    credential: BearerCredential,
    Json(body): Json<ParkedDeliveryRequest>,
) -> Result<Response, RestError> {
    // Nothing downstream re-checks the token's own status -
    // `insert_parked_delivery_holding_blobs` is a plain write, not a
    // skilj-core rule - so this route checks token status, opt-in flags,
    // active bounded context, request shape, and owner scope before touching
    // the database (including before any forgotten-subject lookup).
    let mut request = body.request;
    let (
        bounded_context_name,
        access_token_id,
        kind,
        sensitive_fields,
        blob_fields,
        redacted_source_content,
    ) = match body.kind {
        ParkedDeliveryKindRequest::ExternalEvent => {
            let token = resolve_token::<ExternalEventToken>(&state, &credential).await?;
            event_store::check_external_event_token_access(&token)?;
            let parsed =
                serde_json::from_value::<ExternalEventRequest>(request.clone()).map_err(|e| {
                    skilj_core::error::Error::from(
                        event_store::Error::InvalidParkedDeliveryRequest(e.to_string()),
                    )
                })?;
            let payload = parsed.payload.to_string();
            event_store::check_plain_owner_scope(
                &token.event_type.tag_mappings,
                token.event_type.owner_tag_key.as_deref(),
                token.scope.as_deref(),
                &payload,
            )?;
            let redacted =
                event_store::protect_source_content(&token.event_type, parsed.source_content);
            (
                token.event_type.bounded_context.name,
                token.id,
                db::ParkedDeliveryKind::ExternalEvent,
                token.event_type.sensitive_fields,
                token.event_type.blob_fields,
                Some(redacted),
            )
        }
        ParkedDeliveryKindRequest::CommandTrigger => {
            let token = resolve_token::<CommandToken>(&state, &credential).await?;
            event_store::check_command_token_access(&token)?;
            let parsed =
                serde_json::from_value::<CommandTriggerRequest>(request.clone()).map_err(|e| {
                    skilj_core::error::Error::from(
                        event_store::Error::InvalidParkedDeliveryRequest(e.to_string()),
                    )
                })?;
            let payload = parsed.payload.to_string();
            event_store::check_plain_owner_scope(
                &token.command_type.tag_mappings,
                token.command_type.owner_tag_key.as_deref(),
                token.scope.as_deref(),
                &payload,
            )?;
            (
                token.command_type.bounded_context.name,
                token.id,
                db::ParkedDeliveryKind::CommandTrigger,
                token.command_type.sensitive_fields,
                token.command_type.blob_fields,
                None,
            )
        }
    };

    if let Some(idempotency_key) = body.idempotency_key {
        event_store::reject_reserved_idempotency_key(Some(&idempotency_key))?;
        // docs/architecture.md §175: an external event's key and its
        // `dedupe` cursor exclude each other here as on the original request.
        if matches!(kind, db::ParkedDeliveryKind::ExternalEvent)
            && request.get("dedupe").is_some_and(|d| !d.is_null())
        {
            return Err(skilj_core::error::Error::from(
                event_store::Error::DedupeAndIdempotencyKey,
            )
            .into());
        }
        if let Some(obj) = request.as_object_mut() {
            obj.insert(
                "idempotencyKey".to_string(),
                serde_json::Value::String(idempotency_key),
            );
        }
    }
    if let Some(source_content) = redacted_source_content {
        if let Some(obj) = request.as_object_mut() {
            obj.insert(
                "sourceContent".to_string(),
                serde_json::Value::String(source_content),
            );
        }
    }

    // A retry replays this request here, without the bridge that uploaded
    // its blobs (docs/architecture.md §239).
    let delivery = db::insert_parked_delivery_holding_blobs(
        &state.pool,
        &bounded_context_name,
        &body.source,
        kind,
        &body.identifier,
        Some(&access_token_id),
        &sensitive_fields,
        &blob_fields,
        &request,
        &body.error,
        body.attempt_count,
        body.first_failed_at,
        Timestamp::now(),
    )
    .await?;

    match delivery {
        Some(delivery) => Ok((
            StatusCode::CREATED,
            Json(ParkedDeliveryResponse { id: delivery.id }),
        )
            .into_response()),
        None => Ok(StatusCode::NO_CONTENT.into_response()),
    }
}
