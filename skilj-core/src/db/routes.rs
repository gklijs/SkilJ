//! Persistence for routes rule groups.

use super::*;

/// Combined cursor and retry backoff state read from
/// `cross_context_route_cursors` in one query. `None` means no row exists
/// yet (this route has never had a catch-up tick run since registration),
/// distinct from a row holding `last_dispatched_sequence = -1` after a
/// `CrossContextRouteStartFrom::Latest` seed found no source events.
struct CrossContextRouteState {
    last_dispatched_sequence: i64,
    retry_attempt_count: i32,
    retry_first_failed_at: Option<Timestamp>,
    retry_next_attempt_at: Option<Timestamp>,
}

async fn get_cross_context_route_state(
    pool: &Pool,
    source_bounded_context: &str,
    route_name: &str,
) -> crate::error::Result<Option<CrossContextRouteState>> {
    let schema = schema_ident(source_bounded_context);
    let row: Option<(i64, i32, NullableTimestamp, NullableTimestamp)> =
        sqlx::query_as(sqlx::AssertSqlSafe(format!(
            "SELECT last_dispatched_sequence, retry_attempt_count, \
             retry_first_failed_at, retry_next_attempt_at \
             FROM {schema}.cross_context_route_cursors WHERE route_name = $1"
        )))
        .bind(route_name)
        .fetch_optional(pool)
        .await?;
    Ok(row.map(
        |(
            last_dispatched_sequence,
            retry_attempt_count,
            retry_first_failed_at,
            retry_next_attempt_at,
        )| CrossContextRouteState {
            last_dispatched_sequence,
            retry_attempt_count,
            retry_first_failed_at: retry_first_failed_at.into(),
            retry_next_attempt_at: retry_next_attempt_at.into(),
        },
    ))
}

/// Also unconditionally clears any retry backoff state (issue
/// #21) - every call site advances the cursor past an occurrence or
/// completed chunk that is now *done* one way or another (skipped,
/// rejected, accepted, or parked after retries were exhausted), so
/// whatever retry state applied to it is stale for the next occurrence.
/// See `catch_up_cross_context_route`'s own doc comment.
pub(super) async fn update_cross_context_route_cursor(
    pool: &Pool,
    source_bounded_context: &str,
    route_name: &str,
    sequence: i64,
    now: Timestamp,
) -> crate::error::Result<()> {
    let schema = schema_ident(source_bounded_context);
    sqlx::query(sqlx::AssertSqlSafe(format!(
        "INSERT INTO {schema}.cross_context_route_cursors \
         (route_name, last_dispatched_sequence, updated_at) VALUES ($1, $2, $3) \
         ON CONFLICT (route_name) DO UPDATE SET \
         last_dispatched_sequence = EXCLUDED.last_dispatched_sequence, \
         updated_at = EXCLUDED.updated_at, \
         retry_attempt_count = 0, \
         retry_first_failed_at = NULL, \
         retry_next_attempt_at = NULL"
    )))
    .bind(route_name)
    .bind(sequence)
    .bind(now.to_sqlx())
    .execute(pool)
    .await?;
    Ok(())
}

/// Persists one more failed attempt at the route's own blocked
/// head-of-line occurrence - `current_cursor` is `last_dispatched_sequence`'s
/// own current value (unchanged by this call; only present so the
/// `INSERT` branch of `ON CONFLICT` has a value to write for a route
/// whose very first-ever tick is already failing, before
/// `update_cross_context_route_cursor` has ever run for it). Doesn't
/// touch `updated_at` on conflict - that column tracks the cursor's own
/// last *advance*, not the last retry attempt.
#[allow(
    clippy::too_many_arguments,
    reason = "one parameter per value the statement or scan uses"
)]
pub(super) async fn record_cross_context_route_retry_failure(
    pool: &Pool,
    source_bounded_context: &str,
    route_name: &str,
    current_cursor: i64,
    attempt_count: i32,
    first_failed_at: Timestamp,
    next_attempt_at: Timestamp,
    now: Timestamp,
) -> crate::error::Result<()> {
    let schema = schema_ident(source_bounded_context);
    sqlx::query(sqlx::AssertSqlSafe(format!(
        "INSERT INTO {schema}.cross_context_route_cursors \
         (route_name, last_dispatched_sequence, updated_at, retry_attempt_count, \
          retry_first_failed_at, retry_next_attempt_at) \
         VALUES ($1, $2, $3, $4, $5, $6) \
         ON CONFLICT (route_name) DO UPDATE SET \
         retry_attempt_count = EXCLUDED.retry_attempt_count, \
         retry_first_failed_at = EXCLUDED.retry_first_failed_at, \
         retry_next_attempt_at = EXCLUDED.retry_next_attempt_at"
    )))
    .bind(route_name)
    .bind(current_cursor)
    .bind(now.to_sqlx())
    .bind(attempt_count)
    .bind(first_failed_at.to_sqlx())
    .bind(next_attempt_at.to_sqlx())
    .execute(pool)
    .await?;
    Ok(())
}

/// Holds a route back until `next_attempt_at` without touching its
/// attempt count or first failure (docs/architecture.md §161) - unlike
/// [`record_cross_context_route_retry_failure`].
pub(super) async fn defer_cross_context_route(
    pool: &Pool,
    source_bounded_context: &str,
    route_name: &str,
    current_cursor: i64,
    next_attempt_at: Timestamp,
) -> crate::error::Result<()> {
    let schema = schema_ident(source_bounded_context);
    sqlx::query(sqlx::AssertSqlSafe(format!(
        "INSERT INTO {schema}.cross_context_route_cursors \
         (route_name, last_dispatched_sequence, updated_at, retry_next_attempt_at) \
         VALUES ($1, $2, $3, $4) \
         ON CONFLICT (route_name) DO UPDATE SET \
         retry_next_attempt_at = EXCLUDED.retry_next_attempt_at"
    )))
    .bind(route_name)
    .bind(current_cursor)
    .bind(Timestamp::now().to_sqlx())
    .bind(next_attempt_at.to_sqlx())
    .execute(pool)
    .await?;
    Ok(())
}

/// issue #21 - which family of thing a [`ParkedDelivery`]
/// originally was, and therefore how `retryParkedDelivery` redrives it.
/// `target_bounded_context`/`target_command_type` are populated only for
/// `CrossContextRoute` and `Deadline`; `ExternalEvent`/
/// `CommandTrigger` populate `access_token_id` instead (see
/// `ParkedDelivery`'s own doc comment for the full column-by-kind story).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum ParkedDeliveryKind {
    CrossContextRoute,
    ExternalEvent,
    CommandTrigger,
    /// A deadline whose command kept failing (docs/architecture.md §115).
    Deadline,
}

impl ParkedDeliveryKind {
    pub(super) fn as_str(self) -> &'static str {
        match self {
            ParkedDeliveryKind::CrossContextRoute => "cross_context_route",
            ParkedDeliveryKind::ExternalEvent => "external_event",
            ParkedDeliveryKind::CommandTrigger => "command_trigger",
            ParkedDeliveryKind::Deadline => "deadline",
        }
    }
}

pub(super) fn parked_delivery_kind_from_str(s: &str) -> ParkedDeliveryKind {
    match s {
        "external_event" => ParkedDeliveryKind::ExternalEvent,
        "command_trigger" => ParkedDeliveryKind::CommandTrigger,
        "deadline" => ParkedDeliveryKind::Deadline,
        _ => ParkedDeliveryKind::CrossContextRoute,
    }
}

/// issue #21's own generic "parked delivery" record - see
/// `docs/architecture.md`'s parked-deliveries section for the full
/// design. `request_json` always carries enough to redrive a retry on
/// its own:
/// - `CrossContextRoute`: the `Target` command's own already-translated
///   JSON payload (`target_bounded_context`/`target_command_type` name
///   where to submit it - `access_token_id` is `None`).
/// - `ExternalEvent`/`CommandTrigger`: the bridge's own original
///   `ExternalEventRequest`/`CommandTriggerRequest` body, verbatim
///   (`target_bounded_context`/`target_command_type` are `None`;
///   `access_token_id` names which `ExternalEventToken`/`CommandToken`
///   to re-resolve and redrive through - the bridge's own credential,
///   never the token's secret, which is never stored here).
///
/// Lives in the same bounded-context schema the failing delivery itself
/// targeted - for `ExternalEvent`/`CommandTrigger`, that's
/// `access_token_id`'s own token's bounded context, resolved once at
/// ingestion time by `skilj-rest`'s `POST /v1/parked-deliveries` handler
/// (the same capability-based resolution every other REST route already
/// does), not a caller-supplied path/argument.
#[derive(Debug, Clone, PartialEq)]
pub struct ParkedDelivery {
    pub id: String,
    pub source: String,
    pub kind: ParkedDeliveryKind,
    pub identifier: String,
    pub access_token_id: Option<String>,
    pub target_bounded_context: Option<String>,
    pub target_command_type: Option<String>,
    pub request_json: serde_json::Value,
    pub error: String,
    pub attempt_count: i32,
    pub first_failed_at: Timestamp,
    pub last_failed_at: Timestamp,
}

#[derive(sqlx::FromRow)]
pub(super) struct ParkedDeliveryRow {
    pub(super) id: String,
    pub(super) source: String,
    pub(super) kind: String,
    pub(super) identifier: String,
    pub(super) access_token_id: Option<String>,
    pub(super) target_bounded_context: Option<String>,
    pub(super) target_command_type: Option<String>,
    pub(super) request_json: Json<serde_json::Value>,
    pub(super) error: String,
    pub(super) attempt_count: i32,
    #[sqlx(try_from = "jiff_sqlx::Timestamp")]
    pub(super) first_failed_at: Timestamp,
    #[sqlx(try_from = "jiff_sqlx::Timestamp")]
    pub(super) last_failed_at: Timestamp,
}

impl From<ParkedDeliveryRow> for ParkedDelivery {
    fn from(row: ParkedDeliveryRow) -> Self {
        ParkedDelivery {
            id: row.id,
            source: row.source,
            kind: parked_delivery_kind_from_str(&row.kind),
            identifier: row.identifier,
            access_token_id: row.access_token_id,
            target_bounded_context: row.target_bounded_context,
            target_command_type: row.target_command_type,
            request_json: row.request_json.0,
            error: row.error,
            attempt_count: row.attempt_count,
            first_failed_at: row.first_failed_at,
            last_failed_at: row.last_failed_at,
        }
    }
}

pub(super) const PARKED_DELIVERY_COLUMNS: &str = "id, source, kind, identifier, access_token_id, \
    target_bounded_context, target_command_type, request_json, error, attempt_count, \
    first_failed_at, last_failed_at";

/// issue #21 - `parked_deliveries`, one row per persistently-
/// failed delivery. A brand-new table, so (unlike
/// `cross_context_route_cursors`'s own retry columns above) no
/// already-provisioned bounded context needs a separate `ALTER TABLE`
/// patch - `CREATE TABLE IF NOT EXISTS`, called from both
/// `provision_bounded_context_schema` and every `build()`'s startup
/// loop, is the whole story, the same "brand-new table needs no
/// migration dance" register `ensure_external_message_cursors_table`'s
/// own doc comment already uses.
#[tracing::instrument(skip_all)]
pub async fn ensure_parked_deliveries_table<'e>(
    executor: impl sqlx::PgExecutor<'e>,
    bounded_context: &str,
) -> crate::error::Result<()> {
    let schema = schema_ident(bounded_context);
    let index = create_index_patch(
        &schema,
        "parked_deliveries_page_order",
        format!(
            "CREATE INDEX IF NOT EXISTS parked_deliveries_page_order \
             ON {schema}.parked_deliveries (first_failed_at DESC, id DESC)"
        ),
    );
    sqlx::raw_sql(sqlx::AssertSqlSafe(format!(
        "CREATE TABLE IF NOT EXISTS {schema}.parked_deliveries (
            id TEXT PRIMARY KEY,
            source TEXT NOT NULL,
            kind TEXT NOT NULL,
            identifier TEXT NOT NULL,
            access_token_id TEXT,
            target_bounded_context TEXT,
            target_command_type TEXT,
            request_json JSONB NOT NULL,
            error TEXT NOT NULL,
            attempt_count INT NOT NULL,
            first_failed_at TIMESTAMPTZ NOT NULL,
            last_failed_at TIMESTAMPTZ NOT NULL,
            tags JSONB NOT NULL DEFAULT '[]'::jsonb
        );
        {index}"
    )))
    .execute(executor)
    .await?;
    Ok(())
}

/// The index this module's first parked-delivery migration created -
/// `(source, kind, identifier)` alone. Replaced by
/// [`PARKED_DELIVERIES_OCCURRENCE_INDEX`]; kept only so
/// `migrate_parked_deliveries_dedup_and_unique_index` can drop it.
pub(super) const PARKED_DELIVERIES_LEGACY_DEDUP_INDEX: &str =
    "parked_deliveries_source_kind_identifier_key";

pub(super) const PARKED_DELIVERIES_OCCURRENCE_INDEX: &str = "parked_deliveries_occurrence_key";

/// The `UNIQUE` index `insert_parked_delivery`'s own `ON CONFLICT` infers
/// against - one row per `(source, kind, identifier)` *per access token*.
/// The token is part of the key because it's what `retryParkedDelivery`
/// redrives under: with it left out, a second bridge credential
/// reporting a (guessable) identifier another credential already parked
/// would upsert onto that row, swapping its own `request_json` in under
/// the first token's authority. `COALESCE` rather than `NULLS NOT
/// DISTINCT` (Postgres 15+ only) so `CrossContextRoute`'s own
/// always-`NULL` rows still dedupe against each other; a real token id is
/// never empty, so `''` can't collide with one.
pub(super) fn parked_deliveries_occurrence_index_ddl(schema: &str) -> String {
    format!(
        "CREATE UNIQUE INDEX IF NOT EXISTS {PARKED_DELIVERIES_OCCURRENCE_INDEX} \
         ON {schema}.parked_deliveries (source, kind, identifier, (COALESCE(access_token_id, '')))"
    )
}

/// issue #25 review (docs/architecture.md §56): belt-and-suspenders
/// for `catch_up_cross_context_route`'s own advisory-lock fix above -
/// a `UNIQUE` index identifying one real failed occurrence (see
/// `parked_deliveries_occurrence_index_ddl` for its exact key) so
/// `insert_parked_delivery`'s own `ON CONFLICT` can turn any remaining
/// duplicate-insert path, from this bug or a future one, into a harmless
/// upsert instead of a second row.
///
/// A live bounded context that already hit the race this fixes can have
/// real duplicate rows sitting in `parked_deliveries` already - creating
/// the index directly would fail outright against those, turning a
/// silent duplication bug into a hard startup error. So this runs as a
/// real migration, `migrate_idempotency_keys_client_id_scoping`'s own
/// shape: a dedicated transaction, a `pg_advisory_xact_lock` on the
/// schema name (serializing concurrent instances migrating the same
/// bounded context at startup), an idempotency check against
/// `pg_indexes` so an already-migrated schema is a cheap no-op, then the
/// actual work - here, deleting every duplicate but the newest
/// (`(last_failed_at, id)` descending; `id` only to break an exact tie,
/// never itself meaningful) before creating the index. A duplicate row
/// this deletes was never independently actionable - both were always
/// the identical occurrence records under `retryParkedDelivery`'s own
/// terms - so discarding all but one loses no real operator-facing
/// information, unlike `idempotency_keys`' own pre-migration rows.
///
/// A schema migrated under the earlier, narrower
/// `(source, kind, identifier)` index converges here too: that index is
/// strictly stricter, so its rows never violate the wider one, and it's
/// dropped once the wider one exists. A bounded context provisioned
/// after this existed already has the wider index from
/// `provision_bounded_context_schema` itself, and is a no-op here.
pub async fn migrate_parked_deliveries_dedup_and_unique_index(
    pool: &Pool,
    bounded_context: &str,
) -> crate::error::Result<()> {
    let schema = schema_ident(bounded_context);
    let raw_schema = format!("bc_{bounded_context}");

    let mut tx = pool.begin().await?;

    sqlx::query("SELECT pg_advisory_xact_lock(hashtext($1)::bigint)")
        .bind(&raw_schema)
        .execute(&mut *tx)
        .await?;

    let (has_current, has_legacy): (bool, bool) = sqlx::query_as(
        "SELECT \
            EXISTS (SELECT 1 FROM pg_indexes WHERE schemaname = $1 AND indexname = $2), \
            EXISTS (SELECT 1 FROM pg_indexes WHERE schemaname = $1 AND indexname = $3)",
    )
    .bind(&raw_schema)
    .bind(PARKED_DELIVERIES_OCCURRENCE_INDEX)
    .bind(PARKED_DELIVERIES_LEGACY_DEDUP_INDEX)
    .fetch_one(&mut *tx)
    .await?;

    if has_current && !has_legacy {
        crate::db::commit(tx).await?;
        return Ok(());
    }

    if !has_current {
        sqlx::query(sqlx::AssertSqlSafe(format!(
            "DELETE FROM {schema}.parked_deliveries a USING {schema}.parked_deliveries b \
             WHERE a.source = b.source AND a.kind = b.kind AND a.identifier = b.identifier \
             AND a.access_token_id IS NOT DISTINCT FROM b.access_token_id \
             AND (a.last_failed_at, a.id) < (b.last_failed_at, b.id)"
        )))
        .execute(&mut *tx)
        .await?;
        sqlx::query(sqlx::AssertSqlSafe(parked_deliveries_occurrence_index_ddl(
            &schema,
        )))
        .execute(&mut *tx)
        .await?;
    }
    sqlx::query(sqlx::AssertSqlSafe(format!(
        "DROP INDEX IF EXISTS {schema}.{PARKED_DELIVERIES_LEGACY_DEDUP_INDEX}"
    )))
    .execute(&mut *tx)
    .await?;

    crate::db::commit(tx).await?;
    Ok(())
}

/// `id` is generated here (`shared::generate_token_id`, the same opaque-
/// id generator every other synthetic identifier in this codebase
/// already uses - see its own doc comment) rather than left to the
/// caller, since nothing about a parked delivery's own identity needs to
/// be caller-chosen or caller-visible before this call returns it.
/// `ON CONFLICT` on `parked_deliveries_occurrence_index_ddl`'s key
/// (docs/architecture.md §56) turns a duplicate-occurrence insert into an
/// upsert that refreshes the failure details onto the existing row
/// rather than a second one -
/// `RETURNING` so the id/fields this returns always describe the row
/// that actually exists afterward, real either way (the fresh `id` this
/// generated, or the winning row's own from an earlier insert).
#[allow(
    clippy::too_many_arguments,
    reason = "one parameter per value the statement or scan uses"
)]
pub async fn insert_parked_delivery<'e>(
    executor: impl sqlx::PgExecutor<'e>,
    bounded_context: &str,
    source: &str,
    kind: ParkedDeliveryKind,
    identifier: &str,
    access_token_id: Option<&str>,
    target_bounded_context: Option<&str>,
    target_command_type: Option<&str>,
    request_json: &serde_json::Value,
    error: &str,
    attempt_count: i32,
    first_failed_at: Timestamp,
    last_failed_at: Timestamp,
) -> crate::error::Result<ParkedDelivery> {
    let schema = schema_ident(bounded_context);
    let id = crate::shared::try_generate_token_id()?;
    let row: ParkedDeliveryRow = sqlx::query_as(sqlx::AssertSqlSafe(
        super::scoping_tags::insert_parked_delivery_sql(&schema),
    ))
    .bind(&id)
    .bind(source)
    .bind(kind.as_str())
    .bind(identifier)
    .bind(access_token_id)
    .bind(target_bounded_context)
    .bind(target_command_type)
    .bind(Json(request_json))
    .bind(error)
    .bind(attempt_count)
    .bind(first_failed_at.to_sqlx())
    .bind(last_failed_at.to_sqlx())
    .bind(bounded_context)
    .fetch_one(executor)
    .await?;
    Ok(row.into())
}

/// [`insert_parked_delivery`] for a request a retry will replay here, without
/// whoever uploaded its blobs (docs/architecture.md §239): atomically checks
/// whether any named subject was forgotten at or after `first_failed_at`
/// (locking `encryption_keys` `FOR SHARE` so concurrent `forgetSubject`
/// serializes with the insert), falling back on a protected type (declaring
/// `sensitive_fields` or subject-encrypted `blob_fields`) whose payload yields
/// no declared subject to matching scalar leaves of `request_json` against the
/// type's declared protected `subject_key`s (`FOR SHARE`), then verifies and
/// holds only valid declared blobs in `request_json["payload"]`, inserts the
/// row, and pins those verified blobs.
///
/// Returns `Ok(None)` without writing or pinning when a named or fallback
/// subject was forgotten at or after `first_failed_at`.
#[allow(
    clippy::too_many_arguments,
    reason = "one parameter per value the statement or scan uses"
)]
pub async fn insert_parked_delivery_holding_blobs(
    pool: &Pool,
    bounded_context: &str,
    source: &str,
    kind: ParkedDeliveryKind,
    identifier: &str,
    access_token_id: Option<&str>,
    sensitive_fields: &[SensitiveField],
    blob_fields: &[crate::blob::BlobField],
    request_json: &serde_json::Value,
    error: &str,
    attempt_count: i32,
    first_failed_at: Timestamp,
    last_failed_at: Timestamp,
) -> crate::error::Result<Option<ParkedDelivery>> {
    let payload_value = match kind {
        ParkedDeliveryKind::CrossContextRoute | ParkedDeliveryKind::Deadline => Some(request_json),
        ParkedDeliveryKind::ExternalEvent | ParkedDeliveryKind::CommandTrigger => {
            request_json.get("payload")
        }
    };
    let subject_keys = protected_subject_keys(sensitive_fields, blob_fields);
    let (subjects, claims) = match payload_value {
        Some(value) => (
            protected_subjects(sensitive_fields, blob_fields, value),
            claims_from_value(blob_fields, value),
        ),
        None => (Vec::new(), Vec::new()),
    };

    let mut tx = pool.begin().await?;
    let forgotten = if !subjects.is_empty() {
        lock_and_check_subjects_forgotten_since(&mut tx, bounded_context, subjects, first_failed_at)
            .await?
    } else if !subject_keys.is_empty() {
        mentioned_subject_forgotten_since(
            &mut tx,
            bounded_context,
            &subject_keys,
            request_json,
            first_failed_at,
        )
        .await?
    } else {
        false
    };
    if forgotten {
        tx.rollback().await?;
        return Ok(None);
    }
    let verified_ids =
        filter_and_hold_blobs_for_pin(&mut tx, bounded_context, &claims, last_failed_at).await?;
    let delivery = insert_parked_delivery(
        &mut *tx,
        bounded_context,
        source,
        kind,
        identifier,
        access_token_id,
        None,
        None,
        request_json,
        error,
        attempt_count,
        first_failed_at,
        last_failed_at,
    )
    .await?;
    pin_held_blobs(
        &mut tx,
        bounded_context,
        BlobPinHolder::ParkedDelivery,
        &delivery.id,
        &verified_ids,
    )
    .await?;
    crate::db::commit(tx).await?;
    Ok(Some(delivery))
}

/// Every parked delivery in `bounded_context`, in page order (see
/// [`list_parked_deliveries_page`]). Unbounded - for tests and internal
/// checks; `parkedDeliveries` pages.
pub async fn list_parked_deliveries(
    pool: &Pool,
    bounded_context: &str,
) -> crate::error::Result<Vec<ParkedDelivery>> {
    list_parked_deliveries_page(pool, bounded_context, None, i64::MAX).await
}

/// `AdminAccess`-gated `parkedDeliveries(boundedContext:, after:)`'s own
/// read (docs/architecture.md §86): at most `limit` rows, newest parked
/// first, strictly after `after` in that order. The order is
/// `(first_failed_at DESC, id DESC)`, not `last_failed_at`: a retry
/// that fails again updates `last_failed_at`, which would move the row
/// across a page boundary mid-listing and skip or repeat it, while
/// `first_failed_at` never changes for a row.
pub async fn list_parked_deliveries_page(
    pool: &Pool,
    bounded_context: &str,
    after: Option<&ParkedDeliveryCursor>,
    limit: i64,
) -> crate::error::Result<Vec<ParkedDelivery>> {
    let schema = schema_ident(bounded_context);
    let rows: Vec<ParkedDeliveryRow> = sqlx::query_as(sqlx::AssertSqlSafe(format!(
        "SELECT {PARKED_DELIVERY_COLUMNS} FROM {schema}.parked_deliveries \
         WHERE $1::timestamptz IS NULL OR (first_failed_at, id) < ($1, $2) \
         ORDER BY first_failed_at DESC, id DESC LIMIT $3"
    )))
    .bind(after.map(|c| c.first_failed_at).map(|t| t.to_sqlx()))
    .bind(after.map(|c| c.id.clone()))
    .bind(limit)
    .fetch_all(pool)
    .await?;
    Ok(rows.into_iter().map(ParkedDelivery::from).collect())
}

/// Scoped counterpart of [`list_parked_deliveries_page`]: when `scope` is
/// `None`, delegates to [`list_parked_deliveries_page`]; when `Some`, runs
/// the 8-arm rule-discriminated SQL query over persisted tags and live
/// in-schema `owner_tag_key`.
pub async fn list_parked_deliveries_page_scoped(
    pool: &Pool,
    bounded_context: &str,
    scope: Option<&str>,
    after: Option<&ParkedDeliveryCursor>,
    limit: i64,
) -> crate::error::Result<Vec<ParkedDelivery>> {
    let Some(scope) = scope else {
        return list_parked_deliveries_page(pool, bounded_context, after, limit).await;
    };
    if limit <= 0 {
        return Ok(Vec::new());
    }
    let schema = schema_ident(bounded_context);
    let sql = super::scoping_tags::parked_deliveries_scoped_sql(&schema, after.is_some());
    let mut query = sqlx::query_as::<_, ParkedDeliveryRow>(sqlx::AssertSqlSafe(sql))
        .bind(bounded_context)
        .bind(scope)
        .bind(limit);
    if let Some(cursor) = after {
        query = query
            .bind(cursor.first_failed_at.to_sqlx())
            .bind(&cursor.id);
    }
    let rows = query.fetch_all(pool).await?;
    Ok(rows.into_iter().map(ParkedDelivery::from).collect())
}

/// Checks persisted `parked_deliveries.tags` against live in-schema
/// `owner_tag_key` and payload presence for acting surfaces
/// (`retryParkedDelivery`, `discardParkedDelivery`).
pub async fn parked_delivery_in_scope(
    pool: &Pool,
    bounded_context: &str,
    delivery: &ParkedDelivery,
    access_mapping: &RoleAccessMapping,
) -> crate::error::Result<bool> {
    if access_mapping.scope.is_none() {
        return Ok(true);
    }
    if parked_delivery_payload(delivery).is_none() {
        return Ok(false);
    }
    super::scoping_tags::parked_delivery_in_scope_db(
        pool,
        bounded_context,
        &delivery.id,
        access_mapping.scope.as_deref(),
    )
    .await
}

/// A position in [`list_parked_deliveries_page`]'s order. It carries the
/// position itself rather than naming a row, so it stays valid when that
/// row is retried or discarded between pages.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ParkedDeliveryCursor {
    pub first_failed_at: Timestamp,
    pub id: String,
}

impl ParkedDeliveryCursor {
    pub fn of(delivery: &ParkedDelivery) -> Self {
        Self {
            first_failed_at: delivery.first_failed_at,
            id: delivery.id.clone(),
        }
    }

    /// `{microseconds since the epoch}:{id}` - opaque to clients.
    pub fn encode(&self) -> String {
        format!("{}:{}", self.first_failed_at.as_microsecond(), self.id)
    }

    pub fn decode(cursor: &str) -> Option<Self> {
        let (micros, id) = cursor.split_once(':')?;
        Some(Self {
            first_failed_at: Timestamp::from_microsecond(micros.parse().ok()?).ok()?,
            id: id.to_string(),
        })
    }
}

pub async fn get_parked_delivery(
    pool: &Pool,
    bounded_context: &str,
    id: &str,
) -> crate::error::Result<Option<ParkedDelivery>> {
    let schema = schema_ident(bounded_context);
    let row: Option<ParkedDeliveryRow> = sqlx::query_as(sqlx::AssertSqlSafe(format!(
        "SELECT {PARKED_DELIVERY_COLUMNS} FROM {schema}.parked_deliveries WHERE id = $1"
    )))
    .bind(id)
    .fetch_optional(pool)
    .await?;
    Ok(row.map(ParkedDelivery::from))
}

/// The `client_id` every `CrossContextRoute` submission runs under -
/// server-derived, never caller-suppliable (see
/// `RESERVED_IDEMPOTENCY_KEY_PREFIX`'s own doc comment).
pub const CROSS_CONTEXT_ROUTE_CLIENT_ID: &str = "cross-context-route";

/// A `CrossContextRoute`-kind parked row's `source` is this prefix plus
/// the route's name; its `identifier` is the source event's sequence.
pub(super) const CROSS_CONTEXT_ROUTE_PARKED_SOURCE_PREFIX: &str = "cross-context-route:";

/// The idempotency key one route's submission for one source event runs
/// under - shared by `catch_up_cross_context_route` and
/// [`parked_delivery_redrive_identity`], so a redrive of a parked
/// occurrence dedupes against the original attempt if that attempt did
/// commit after all.
pub(super) fn cross_context_route_idempotency_key(
    route_name: &str,
    source_sequence: &str,
) -> String {
    format!(
        "{}{route_name}:{source_sequence}",
        crate::event_store::RESERVED_IDEMPOTENCY_KEY_PREFIX
    )
}

/// The `(client_id, idempotency_key)` `retryParkedDelivery` redrives a
/// command-kind [`ParkedDelivery`] under, so that however many times it
/// is redriven (a retry whose submission committed but whose row delete
/// then failed, or one racing a lost lock) the command lands once:
///
/// - `CrossContextRoute`: the route's own client id and the exact key its
///   original attempt used. An attempt that failed on the caller's side
///   but committed anyway (a dropped connection after `COMMIT`) is then
///   a `Deduplicated` no-op on redrive, not a second command.
/// - `CommandTrigger`: the token's own client id (`caller_client_id`)
///   and `original_idempotency_key` - the `Idempotency-Key` the bridge's
///   original request carried, when it reported one - so an original
///   attempt that committed after all dedupes too. Without one, a key
///   reserved to this row (`RESERVED_PARKED_DELIVERY_IDEMPOTENCY_KEY_PREFIX`),
///   which only dedupes across redrives.
///
/// - `Deadline`: the deadline's own client id and reserved key, exactly
///   as `fire_due_deadlines` submitted it (docs/architecture.md §115).
///
/// `None` for `ExternalEvent`, which has no idempotency key - see
/// [`parked_delivery_redrive_dedupe_partition_key`] for its equivalent.
pub fn parked_delivery_redrive_identity(
    delivery: &ParkedDelivery,
    caller_client_id: &str,
    original_idempotency_key: Option<&str>,
) -> Option<(String, String)> {
    match delivery.kind {
        ParkedDeliveryKind::CrossContextRoute => {
            match delivery
                .source
                .strip_prefix(CROSS_CONTEXT_ROUTE_PARKED_SOURCE_PREFIX)
            {
                Some(route_name) => Some((
                    CROSS_CONTEXT_ROUTE_CLIENT_ID.to_string(),
                    cross_context_route_idempotency_key(route_name, &delivery.identifier),
                )),
                // Only `catch_up_cross_context_route` writes this kind,
                // always with that prefix; kept total rather than
                // panicking on a hand-edited row.
                None => Some((
                    CROSS_CONTEXT_ROUTE_CLIENT_ID.to_string(),
                    format!(
                        "{}{}",
                        crate::event_store::RESERVED_PARKED_DELIVERY_IDEMPOTENCY_KEY_PREFIX,
                        delivery.id
                    ),
                )),
            }
        }
        ParkedDeliveryKind::CommandTrigger => Some((
            caller_client_id.to_string(),
            match original_idempotency_key {
                Some(key) => key.to_string(),
                None => format!(
                    "{}{}",
                    crate::event_store::RESERVED_PARKED_DELIVERY_IDEMPOTENCY_KEY_PREFIX,
                    delivery.id
                ),
            },
        )),
        // The deadline's own reserved key: an attempt that failed on this
        // side but committed anyway dedupes, and so do repeated redrives.
        ParkedDeliveryKind::Deadline => Some((
            DEADLINE_CLIENT_ID.to_string(),
            format!(
                "{}{}",
                crate::event_store::RESERVED_DEADLINE_IDEMPOTENCY_KEY_PREFIX,
                delivery.identifier
            ),
        )),
        ParkedDeliveryKind::ExternalEvent => None,
    }
}

/// The `dedupe` partition every `ExternalEvent`-kind redrive uses,
/// always at sequence `1`: one partition per parked row, under the row's
/// own token (the watermark's `adapter_id`). The first redrive lands and
/// sets the watermark; any later redrive of the same row - one whose
/// event committed but whose row delete then failed - is `Redelivered`,
/// not a second event. The `ExternalEvent` counterpart of
/// [`parked_delivery_redrive_identity`]'s idempotency keys. Leaves one
/// `external_message_cursors` row per redrive, which is bounded by how
/// often operators retry parked deliveries.
///
/// Used even when the bridge's request carried a cursor of its own
/// (issue #58). By the time a parked message is retried, the
/// bridge has committed past it and kept recording that partition, so
/// the partition's watermark is usually beyond the parked sequence, and
/// redriving under the original cursor was deduped away - nothing
/// created, the row deleted as a success. The cost: an original attempt
/// that committed without the bridge hearing back, then got parked, is
/// created a second time on retry. The watermark keeps only the highest
/// sequence per partition, so that case can't be told apart from a
/// message later ones overtook (docs/architecture.md §173).
pub fn parked_delivery_redrive_dedupe_partition_key(delivery: &ParkedDelivery) -> String {
    format!(
        "{}{}",
        crate::event_store::RESERVED_PARKED_DELIVERY_IDEMPOTENCY_KEY_PREFIX,
        delivery.id
    )
}

/// `retryParkedDelivery`'s serialization: a lock-only transaction holding
/// a `pg_try_advisory_xact_lock` on this one parked row, the same
/// lock-only-transaction shape `catch_up_cross_context_route` uses per
/// route (docs/architecture.md §56). The caller re-reads the row *after*
/// this returns and keeps the transaction alive until its redrive and the
/// row's delete (or failure record) are done; dropping or committing it
/// releases the lock. Without it, two retries of one row both read it,
/// both redrive, and the delivery lands twice.
///
/// `None` when another retry of the same row holds the lock. Non-blocking
/// on purpose: a waiter would pin a pooled connection while the holder
/// still needs connections for its own redrive, and for an operator
/// action "already being retried" is a better answer than a queue.
pub async fn try_lock_parked_delivery_for_retry(
    pool: &Pool,
    bounded_context: &str,
    id: &str,
) -> crate::error::Result<Option<Transaction<'static, Postgres>>> {
    let mut lock_tx = pool.begin().await?;
    let acquired: bool =
        sqlx::query_scalar("SELECT pg_try_advisory_xact_lock(hashtext($1)::bigint)")
            .bind(format!("parked_delivery:{bounded_context}:{id}"))
            .fetch_one(&mut *lock_tx)
            .await?;
    Ok(acquired.then_some(lock_tx))
}

/// `retryParkedDelivery`'s own failed-again path - the row stays parked,
/// but its own `error`/`attempt_count`/`last_failed_at` reflect this
/// latest attempt rather than only the original one, so an operator
/// looking at the list sees it was actually retried, not just left
/// alone.
pub async fn record_parked_delivery_retry_failure(
    pool: &Pool,
    bounded_context: &str,
    id: &str,
    error: &str,
    now: Timestamp,
) -> crate::error::Result<()> {
    let schema = schema_ident(bounded_context);
    sqlx::query(sqlx::AssertSqlSafe(format!(
        "UPDATE {schema}.parked_deliveries \
         SET error = $1, attempt_count = attempt_count + 1, last_failed_at = $2 \
         WHERE id = $3"
    )))
    .bind(error)
    .bind(now.to_sqlx())
    .bind(id)
    .execute(pool)
    .await?;
    Ok(())
}

/// `forgetSubject`'s parked-delivery half (docs/architecture.md §91):
/// deletes every parked delivery in `bounded_context` whose request
/// references `(subject_key, subject_value)`, returning how many went. A
/// parked `request_json` is the plaintext request as it was submitted -
/// never encrypted - so destroying the subject's key leaves it readable to
/// any admin, and `retryParkedDelivery` would re-create the subject's data
/// under a fresh key. Called *before* the key is destroyed: if this failed
/// afterwards, `forgetSubject` couldn't be retried (the key is no longer
/// active) and the rows would stay.
///
/// A row references the subject when the payload its redrive would submit
/// names it through the target type's own sensitive fields - exactly the
/// subjects encryption would key it under (`sensitive_field_subjects`).
/// A row whose target type can't be resolved (its token or bounded
/// context gone) or whose request isn't the redrive's shape can't be
/// redriven anyway; it is deleted if the subject value appears anywhere in
/// its request, erring toward erasure.
pub async fn delete_parked_deliveries_for_subject(
    pool: &Pool,
    bounded_context: &str,
    subject_key: &str,
    subject_value: &str,
) -> crate::error::Result<u64> {
    let mut deleted = 0;
    let mut after: Option<ParkedDeliveryCursor> = None;
    let mut rules_cache = ParkedPayloadRulesCache::default();
    loop {
        let page = list_parked_deliveries_page(pool, bounded_context, after.as_ref(), 1000).await?;
        let Some(last) = page.last() else {
            return Ok(deleted);
        };
        after = Some(ParkedDeliveryCursor::of(last));
        for delivery in &page {
            if parked_delivery_references_subject(
                pool,
                &mut rules_cache,
                delivery,
                subject_key,
                subject_value,
            )
            .await?
                && delete_parked_delivery(pool, bounded_context, &delivery.id)
                    .await?
                    .is_some()
            {
                deleted += 1;
            }
        }
    }
}

fn unredacted_source_content_mentions(delivery: &ParkedDelivery, subject_value: &str) -> bool {
    if delivery.kind != ParkedDeliveryKind::ExternalEvent {
        return false;
    }
    let Some(source_content) = delivery.request_json.get("sourceContent") else {
        return false;
    };
    if source_content.as_str() == Some("[redacted]") {
        return false;
    }
    if json_mentions(source_content, subject_value) {
        return true;
    }
    if let Some(raw) = source_content.as_str() {
        if let Ok(parsed) = serde_json::from_str::<serde_json::Value>(raw) {
            if json_mentions(&parsed, subject_value) {
                return true;
            }
        }
    }
    false
}

pub(super) async fn parked_delivery_references_subject(
    pool: &Pool,
    rules_cache: &mut ParkedPayloadRulesCache,
    delivery: &ParkedDelivery,
    subject_key: &str,
    subject_value: &str,
) -> crate::error::Result<bool> {
    let rules = rules_cache.get(pool, delivery).await?;
    if rules
        .as_ref()
        .is_none_or(ParkedPayloadRules::protects_source_content)
        && unredacted_source_content_mentions(delivery, subject_value)
    {
        return Ok(true);
    }
    Ok(match (rules, parked_delivery_payload(delivery)) {
        (Some(rules), Some(payload)) => {
            let has_protected_fields = !rules.sensitive_fields.is_empty()
                || crate::blob::has_subject_encrypted_blob(&rules.blob_fields);
            if !payload.is_object() {
                return Ok(
                    has_protected_fields && json_mentions(&delivery.request_json, subject_value)
                );
            }
            let subjects = protected_subjects(&rules.sensitive_fields, &rules.blob_fields, payload);
            if subjects
                .iter()
                .any(|(key, value)| key == subject_key && value == subject_value)
            {
                true
            } else if subjects.is_empty() && has_protected_fields {
                json_mentions(&delivery.request_json, subject_value)
            } else {
                false
            }
        }
        _ => json_mentions(&delivery.request_json, subject_value),
    })
}

/// What governs a parked delivery's payload: the declarations of the type
/// its redrive would submit it as - the target `CommandType` of a route
/// or deadline, the token's `EventType` for an external event, the
/// token's `CommandType` for a trigger.
#[derive(Debug, Clone)]
pub struct ParkedPayloadRules {
    pub sensitive_fields: Vec<SensitiveField>,
    pub private_fields: Vec<PrivateField>,
    pub blob_fields: Vec<crate::blob::BlobField>,
    pub tag_mappings: Vec<TagMapping>,
    pub owner_tag_key: Option<String>,
}

impl ParkedPayloadRules {
    /// Whether an external event's raw `sourceContent` may leak protected
    /// fields and must be redacted.
    pub fn protects_source_content(&self) -> bool {
        crate::shared::protects_source_content(
            &self.sensitive_fields,
            &self.private_fields,
            &self.blob_fields,
        )
    }
}

/// [`ParkedPayloadRules`] for `delivery`, or `None` when its type can't be
/// resolved any more (its token, bounded context or type is gone) - such
/// a row can't be redriven either.
pub async fn parked_delivery_payload_rules(
    pool: &Pool,
    delivery: &ParkedDelivery,
) -> crate::error::Result<Option<ParkedPayloadRules>> {
    let from_command = |ct: CommandType| ParkedPayloadRules {
        sensitive_fields: ct.sensitive_fields,
        private_fields: ct.private_fields,
        blob_fields: ct.blob_fields,
        tag_mappings: ct.tag_mappings,
        owner_tag_key: ct.owner_tag_key,
    };
    Ok(match delivery.kind {
        ParkedDeliveryKind::CrossContextRoute | ParkedDeliveryKind::Deadline => match (
            &delivery.target_bounded_context,
            &delivery.target_command_type,
        ) {
            (Some(bc), Some(name)) => get_command_type(pool, bc, name).await?.map(from_command),
            _ => None,
        },
        ParkedDeliveryKind::ExternalEvent => match &delivery.access_token_id {
            Some(id) => get_external_event_token(pool, id).await?.map(|token| {
                let et = token.event_type;
                ParkedPayloadRules {
                    sensitive_fields: et.sensitive_fields,
                    private_fields: et.private_fields,
                    blob_fields: et.blob_fields,
                    tag_mappings: et.tag_mappings,
                    owner_tag_key: et.owner_tag_key,
                }
            }),
            None => None,
        },
        ParkedDeliveryKind::CommandTrigger => match &delivery.access_token_id {
            Some(id) => get_command_token(pool, id)
                .await?
                .map(|token| from_command(token.command_type)),
            None => None,
        },
    })
}

/// [`parked_delivery_payload_rules`], memoized for the length of one
/// scan (docs/architecture.md §153). The rules depend only on what a row
/// targets - its route's or deadline's command type, or its bridge's
/// token - and the rows one bridge or route parks share that, so a scan
/// over thousands of rows needs a handful of lookups rather than a few
/// queries per row. `parkedDeliveries` filling a page for a scoped grant,
/// and `forgetSubject` sweeping every row, both walk arbitrarily many.
#[derive(Default)]
pub struct ParkedPayloadRulesCache {
    pub(super) rules: std::collections::HashMap<String, Option<ParkedPayloadRules>>,
}

impl ParkedPayloadRulesCache {
    pub async fn get(
        &mut self,
        pool: &Pool,
        delivery: &ParkedDelivery,
    ) -> crate::error::Result<Option<ParkedPayloadRules>> {
        let key = match delivery.kind {
            ParkedDeliveryKind::CrossContextRoute | ParkedDeliveryKind::Deadline => format!(
                "type:{:?}:{:?}",
                delivery.target_bounded_context, delivery.target_command_type
            ),
            ParkedDeliveryKind::ExternalEvent => {
                format!("event-token:{:?}", delivery.access_token_id)
            }
            ParkedDeliveryKind::CommandTrigger => {
                format!("command-token:{:?}", delivery.access_token_id)
            }
        };
        if let Some(rules) = self.rules.get(&key) {
            return Ok(rules.clone());
        }
        let rules = parked_delivery_payload_rules(pool, delivery).await?;
        self.rules.insert(key, rules.clone());
        Ok(rules)
    }
}

/// The payload inside a parked delivery's request: the request itself for
/// a route or deadline, its `payload` field for an external event or a
/// trigger.
pub fn parked_delivery_payload(delivery: &ParkedDelivery) -> Option<&serde_json::Value> {
    match delivery.kind {
        ParkedDeliveryKind::CrossContextRoute | ParkedDeliveryKind::Deadline => {
            Some(&delivery.request_json)
        }
        ParkedDeliveryKind::ExternalEvent | ParkedDeliveryKind::CommandTrigger => {
            delivery.request_json.get("payload")
        }
    }
}

/// In-memory owner-scope helper for `ParkedDelivery`
/// (docs/architecture.md §119). Retained for public semver compatibility;
/// superseded on live GraphQL listing and acting paths by the authoritative SQL
/// queries in [`list_parked_deliveries_page_scoped`] and
/// [`parked_delivery_in_scope`] (docs/architecture.md §275), which evaluate
/// persisted `parked_deliveries.tags` / `parked_delivery_tags` joined against
/// the live in-schema owning rule.
///
/// Always `true` for an unscoped grant; for a scoped one, only when the
/// payload's owner - its owner tag, derived as a stored record's would be - is
/// the grant's scope. A type declaring no owner tag is unowned and visible, as
/// its events are to `queryEvents`. A row whose type can't be resolved
/// (`rules` is `None`) or whose payload is missing fails closed.
pub fn parked_delivery_visible_to(
    delivery: &ParkedDelivery,
    rules: Option<&ParkedPayloadRules>,
    access_mapping: &RoleAccessMapping,
) -> bool {
    if access_mapping.scope.is_none() {
        return true;
    }
    let (Some(rules), Some(payload)) = (rules, parked_delivery_payload(delivery)) else {
        return false;
    };
    let payload =
        serde_json::to_string(payload).expect("serde_json::Value serialization is infallible");
    crate::event_store::tag_owner_scope_satisfied(
        &crate::event_store::derive_plain_tags(&rules.tag_mappings, &payload),
        rules.owner_tag_key.as_deref(),
        access_mapping.scope.as_deref(),
    )
}

/// `delivery` as `access_mapping` is shown it (docs/architecture.md
/// §119). The stored request is never encrypted - the write it carries
/// failed - so its protected leaves are masked here instead: a sensitive
/// field is `null` unless `sensitive_field_is_granted` for its subject,
/// and a private field is always `null`, since a parked request has no
/// author Role to be entitled to it (REST's fail-closed
/// `redact_private_fields` treatment). With its type unresolvable, the
/// whole payload is `null`: nothing says which leaves are protected. The
/// stored row itself is untouched; a redrive submits it in full.
pub fn render_parked_delivery(
    delivery: &ParkedDelivery,
    rules: Option<&ParkedPayloadRules>,
    access_mapping: &RoleAccessMapping,
) -> ParkedDelivery {
    let mut rendered = delivery.clone();
    let protects_source = rules.is_none_or(ParkedPayloadRules::protects_source_content);
    if !rendered.request_json.is_object() {
        if protects_source {
            rendered.request_json = serde_json::Value::Null;
        }
        return rendered;
    }
    if rendered.kind == ParkedDeliveryKind::ExternalEvent && protects_source {
        if let Some(obj) = rendered.request_json.as_object_mut() {
            if let Some(source_content) = obj.get_mut("sourceContent") {
                *source_content = serde_json::Value::String("[redacted]".to_string());
            }
        }
    }
    let payload = match rendered.kind {
        ParkedDeliveryKind::CrossContextRoute | ParkedDeliveryKind::Deadline => {
            Some(&mut rendered.request_json)
        }
        ParkedDeliveryKind::ExternalEvent | ParkedDeliveryKind::CommandTrigger => {
            rendered.request_json.get_mut("payload")
        }
    };
    let Some(payload) = payload else {
        return rendered;
    };
    let Some(rules) = rules else {
        *payload = serde_json::Value::Null;
        return rendered;
    };
    if !payload.is_object() {
        if rules.protects_source_content() {
            *payload = serde_json::Value::Null;
        }
        return rendered;
    }
    let original = payload.clone();
    for sf in &rules.sensitive_fields {
        let Some(leaf) = crate::event_store::payload_field_value_mut(payload, &sf.field) else {
            *payload = serde_json::Value::Null;
            return rendered;
        };
        let subject = crate::event_store::payload_field_value(&original, &sf.subject_field)
            .and_then(crate::payload_json::json_scalar_to_string);
        let granted = subject.is_some_and(|subject| {
            crate::event_store::sensitive_field_is_granted(
                access_mapping,
                &sf.subject_key,
                &subject,
            )
        });
        if !granted {
            *leaf = serde_json::Value::Null;
        }
    }
    for pf in &rules.private_fields {
        let Some(leaf) = crate::event_store::payload_field_value_mut(payload, &pf.field) else {
            *payload = serde_json::Value::Null;
            return rendered;
        };
        *leaf = serde_json::Value::Null;
    }
    rendered
}

/// `forgetSubject`'s deadline half (docs/architecture.md §132): every
/// still-`pending` deadline targeting `bounded_context` whose payload
/// names the subject is resolved as `forgotten`, its payload cleared. A
/// deadline stores its target command's payload in plaintext until it
/// fires - outside any key's reach - and firing after the subject was
/// forgotten would submit that data again under a fresh key. Deadlines
/// live with their schedule's source bounded context, not their target,
/// so every bounded context's `deadlines` table is walked, a page at a
/// time. A row names the subject when its payload does through the
/// target command type's sensitive fields (`sensitive_field_subjects`),
/// or - when that type is gone, or the payload doesn't parse - when the
/// subject value appears anywhere in it, erring toward erasure as
/// [`delete_parked_deliveries_for_subject`] does. A row already `firing`
/// is past stopping and left alone; its payload is cleared when it
/// resolves. The resolved row stays, as a trace that a deadline was
/// forgotten rather than fired or cancelled. A row resolved (fired,
/// cancelled, parked) before resolution cleared its payload still holds
/// it, and has it cleared here too, keeping its status
/// (docs/architecture.md §162). Returns how many pending deadlines were
/// resolved as `forgotten`.
pub async fn forget_subject_in_deadlines(
    pool: &Pool,
    bounded_context: &str,
    subject_key: &str,
    subject_value: &str,
    now: Timestamp,
) -> crate::error::Result<u64> {
    let mut forgotten = 0;
    let mut sensitive_fields = std::collections::HashMap::new();
    for holder in list_bounded_contexts(pool).await? {
        match forget_subject_in_holder_deadlines(
            pool,
            &holder.name,
            bounded_context,
            subject_key,
            subject_value,
            now,
            &mut sensitive_fields,
        )
        .await
        {
            Ok(n) => forgotten += n,
            // docs/architecture.md §157: deleted since the listing - its
            // deadlines went with it.
            Err(_) if get_bounded_context(pool, &holder.name).await?.is_none() => {}
            Err(err) => return Err(err),
        }
    }
    Ok(forgotten)
}

/// [`forget_subject_in_deadlines`] for the deadlines one bounded context,
/// `holder`, stores.
pub(super) async fn forget_subject_in_holder_deadlines(
    pool: &Pool,
    holder: &str,
    bounded_context: &str,
    subject_key: &str,
    subject_value: &str,
    now: Timestamp,
    sensitive_fields: &mut std::collections::HashMap<String, Option<Vec<SensitiveField>>>,
) -> crate::error::Result<u64> {
    const PAGE: i64 = 1000;
    let schema = schema_ident(holder);
    let mut forgotten = 0;
    let mut after = String::new();
    loop {
        // Pending rows, and resolved ones still holding a payload - a row
        // resolved before resolution cleared it (docs/architecture.md §162).
        let rows: Vec<(String, String, String, String)> =
            sqlx::query_as(sqlx::AssertSqlSafe(format!(
                "SELECT id, target_command_type, payload, status FROM {schema}.deadlines \
                 WHERE target_bounded_context = $1 AND id > $2 \
                 AND (status = 'pending' OR (status <> 'firing' AND payload <> '{{}}')) \
                 ORDER BY id LIMIT $3"
            )))
            .bind(bounded_context)
            .bind(&after)
            .bind(PAGE)
            .fetch_all(pool)
            .await?;
        let Some((last_id, _, _, _)) = rows.last() else {
            break;
        };
        after = last_id.clone();
        for (id, command_type, payload, status) in &rows {
            if !sensitive_fields.contains_key(command_type) {
                let fields = get_command_type(pool, bounded_context, command_type)
                    .await?
                    .map(|ct| ct.sensitive_fields);
                sensitive_fields.insert(command_type.clone(), fields);
            }
            let parsed = serde_json::from_str::<serde_json::Value>(payload).ok();
            let names_subject = match (&sensitive_fields[command_type], &parsed) {
                (Some(fields), Some(_)) => {
                    crate::event_store::try_sensitive_field_subjects(fields, payload)?
                        .iter()
                        .any(|(key, value)| key == subject_key && value == subject_value)
                }
                (_, Some(json)) => json_mentions(json, subject_value),
                (_, None) => payload.contains(subject_value),
            };
            if names_subject && status == "pending" {
                forgotten += sqlx::query(sqlx::AssertSqlSafe(format!(
                    "UPDATE {schema}.deadlines \
                     SET status = 'forgotten', payload = '{{}}', resolved_at = $1 \
                     WHERE id = $2 AND status = 'pending'"
                )))
                .bind(now.to_sqlx())
                .bind(id)
                .execute(pool)
                .await?
                .rows_affected();
            } else if names_subject {
                sqlx::query(sqlx::AssertSqlSafe(format!(
                    "UPDATE {schema}.deadlines SET payload = '{{}}' \
                     WHERE id = $1 AND status NOT IN ('pending', 'firing')"
                )))
                .bind(id)
                .execute(pool)
                .await?;
            }
        }
        if (rows.len() as i64) < PAGE {
            break;
        }
    }
    Ok(forgotten)
}

/// Whether `value` appears as a string leaf, or a number/bool rendered as
/// a string, anywhere in `json`.
pub(super) fn json_mentions(json: &serde_json::Value, value: &str) -> bool {
    match json {
        serde_json::Value::String(s) => s == value,
        serde_json::Value::Number(n) => crate::payload_json::json_number_to_string(n) == value,
        serde_json::Value::Bool(b) => b.to_string() == value,
        serde_json::Value::Array(items) => items.iter().any(|v| json_mentions(v, value)),
        serde_json::Value::Object(fields) => fields.values().any(|v| json_mentions(v, value)),
        serde_json::Value::Null => false,
    }
}

/// Collects every distinct leaf scalar from `json` (`String`, `Number`, and
/// `Bool`, matching [`json_mentions`] semantics and ignoring `Null`) using an
/// explicit stack so deeply nested JSON cannot overflow the call stack.
pub(super) fn collect_json_mentions(json: &serde_json::Value) -> Vec<String> {
    let mut mentions = std::collections::BTreeSet::new();
    let mut stack = vec![json];
    while let Some(value) = stack.pop() {
        match value {
            serde_json::Value::String(s) => {
                mentions.insert(s.clone());
            }
            serde_json::Value::Number(n) => {
                mentions.insert(crate::payload_json::json_number_to_string(n));
            }
            serde_json::Value::Bool(b) => {
                mentions.insert(b.to_string());
            }
            serde_json::Value::Array(items) => {
                stack.extend(items);
            }
            serde_json::Value::Object(fields) => {
                stack.extend(fields.values());
            }
            serde_json::Value::Null => {}
        }
    }
    mentions.into_iter().collect()
}

/// `discardParkedDelivery`'s own write, and `retryParkedDelivery`'s own
/// success path (a delivery that finally landed is no longer "stuck",
/// so it leaves this table the same way a resolved
/// `discardProjectionRebuild` row does - no separate `resolved`/
/// `discarded` status to track, `delete_projection_rebuild`'s own
/// register). Returns the row as it was immediately before deletion, the
/// same "hand back what's gone" treatment `discard_projection_rebuild`'s
/// own doc comment gives for the identical reason: the caller (a GraphQL
/// mutation) still needs to render it in its response.
pub async fn delete_parked_delivery(
    pool: &Pool,
    bounded_context: &str,
    id: &str,
) -> crate::error::Result<Option<ParkedDelivery>> {
    let existing = get_parked_delivery(pool, bounded_context, id).await?;
    if existing.is_none() {
        return Ok(None);
    }
    let schema = schema_ident(bounded_context);
    sqlx::query(sqlx::AssertSqlSafe(format!(
        "DELETE FROM {schema}.parked_deliveries WHERE id = $1"
    )))
    .bind(id)
    .execute(pool)
    .await?;
    Ok(existing)
}

/// Pooled connection holding a session-level advisory lock outside any
/// transaction (docs/architecture.md §250). Unless explicitly unlocked or
/// known not to hold the lock, dropping it detaches and closes the
/// connection so a locked session never returns to the pool.
struct RouteAdvisoryLock(Option<sqlx::pool::PoolConnection<Postgres>>);

impl RouteAdvisoryLock {
    async fn try_acquire(pool: &Pool, lock_key: &str) -> crate::error::Result<Option<Self>> {
        let mut lock = Self(Some(pool.acquire().await?));
        let held: bool = match lock.0.as_deref_mut() {
            Some(conn) => {
                sqlx::query_scalar("SELECT pg_try_advisory_lock(hashtext($1)::bigint)")
                    .bind(lock_key)
                    .fetch_one(conn)
                    .await?
            }
            None => false,
        };
        if !held {
            lock.give_back();
            return Ok(None);
        }
        Ok(Some(lock))
    }

    fn give_back(mut self) {
        drop(self.0.take());
    }

    async fn release(mut self, lock_key: &str) {
        let Some(conn) = self.0.as_deref_mut() else {
            return;
        };
        let released: Result<bool, sqlx::Error> =
            sqlx::query_scalar("SELECT pg_advisory_unlock(hashtext($1)::bigint)")
                .bind(lock_key)
                .fetch_one(conn)
                .await;
        if matches!(released, Ok(true)) {
            self.give_back();
        }
    }
}

impl Drop for RouteAdvisoryLock {
    fn drop(&mut self) {
        if let Some(conn) = self.0.take() {
            drop(conn.detach());
        }
    }
}

struct RouteTickContext<'a> {
    pool: &'a Pool,
    route: &'a crate::plugin::CrossContextRouteInfo,
    command_dispatcher: &'a dyn crate::plugin::CommandDispatcher,
    projection_dispatcher: &'a dyn crate::plugin::ProjectionDispatcher,
    snapshot_dispatcher: &'a dyn crate::plugin::SnapshotDispatcher,
    broadcaster: &'a crate::event_store::EventBroadcaster,
    event_cache: &'a crate::event_cache::EventCache,
    key_service: Option<&'a KeyService>,
    retry_policy: &'a skilj_retry::RetryPolicy,
}

struct RouteCursorProgress {
    cursor: i64,
    retry_attempt: i32,
    retry_first_failed_at: Option<Timestamp>,
    retry_next_attempt_at: Option<Timestamp>,
}

impl RouteCursorProgress {
    async fn advance_to(
        &mut self,
        ctx: &RouteTickContext<'_>,
        sequence: i64,
        now: Timestamp,
    ) -> crate::error::Result<()> {
        if sequence <= self.cursor {
            return Ok(());
        }
        update_cross_context_route_cursor(
            ctx.pool,
            ctx.route.source_bounded_context,
            ctx.route.name,
            sequence,
            now,
        )
        .await?;
        self.cursor = sequence;
        self.retry_attempt = 0;
        self.retry_first_failed_at = None;
        self.retry_next_attempt_at = None;
        Ok(())
    }

    async fn flush_if_advanced(
        &mut self,
        ctx: &RouteTickContext<'_>,
        last_done_seq: Option<i64>,
    ) -> crate::error::Result<()> {
        if let Some(done) = last_done_seq.filter(|&seq| seq > self.cursor) {
            self.advance_to(ctx, done, Timestamp::now()).await?;
        }
        Ok(())
    }
}

struct RouteDispatchItem {
    sequence: i64,
    payload: String,
    correlation_id: Option<String>,
    causation_id: String,
    idempotency_key: String,
}

enum RouteChunkEntry {
    Skipped(i64),
    Dispatch(RouteDispatchItem),
}

impl RouteChunkEntry {
    fn sequence(&self) -> i64 {
        match self {
            Self::Skipped(seq) => *seq,
            Self::Dispatch(item) => item.sequence,
        }
    }
}

enum FailureAction {
    StopTick,
    ParkedAndContinue,
}

enum ChunkOutcome {
    Advance(usize),
    StopTick,
    PolicyAdded,
}

enum RouteBatchCommit {
    Committed(Vec<BatchedCommandResult>),
    PolicyAdded,
}

/// One catch-up tick for one registered [`crate::plugin::CrossContextRoute`] -
/// called in a loop, on a timer, by the single shared background task
/// `SkiljBuilder::build()` spawns (docs/architecture.md's own write-up
/// of this pass), the same "one shared task, not one per route" register
/// `catch_up_bounded_context`/`catch_up_snapshots` already use.
///
/// An unlocked pre-check reads `cross_context_route_cursors` in one query
/// and returns immediately without taking an advisory lock or issuing
/// target queries when the route has an existing row that is in backoff,
/// deferred, or has no pending source events. Active ticks serialize per
/// `(source_bounded_context, route.name)` with a non-blocking session
/// advisory lock (`pg_try_advisory_lock`) held outside any transaction on
/// a detach-on-drop connection (docs/architecture.md §250, §282),
/// returning `Ok(())` immediately if another caller already holds it.
///
/// Fetches up to `MAX_EVENTS_PER_CATCH_UP_TICK` `Source` occurrences from
/// the route's cursor (reusing the pre-check's prefetched page when the
/// cursor did not move under the lock), resolves the target `CommandType`
/// lazily at most once per tick, checks `approval_routing` once per chunk,
/// and commits ordinary target commands in-task in chunks of up to
/// `DEFAULT_MAX_ITEMS_PER_BATCH` via `begin_command_batch_leader_tx`,
/// `commit_command_batch_with`, and `publish_appended_batch`, coalescing
/// `cross_context_route_cursors` writes to once per completed chunk. A
/// failing or deferred head forces chunk size 1 on retry so subsequent
/// occurrences are not over-prepared.
///
/// Each chunk checks `approval_routing` once using all dispatchable
/// items' idempotency keys. Ordinary chunks preserve any open proposals
/// left by a prior policy removal, sample `Timestamp::now()` per prepared
/// item, and inside the `sequence FOR UPDATE` leader transaction acquire
/// `pg_advisory_xact_lock_shared` keyed by `(target_bounded_context,
/// command_type)` before rechecking `command_approval_policies` in a
/// separate statement (so a fresh `READ COMMITTED` snapshot sees any
/// policy committed by `set_command_approval_policy`'s exclusive
/// `pg_advisory_xact_lock`, diverting the chunk to proposals instead of
/// submitting directly). Because the advisory lock is keyed per
/// `(bounded_context, command_type)` rather than `{schema}.sequence`,
/// policy writes never contend with non-route `CommandBatcher` callers or
/// unrelated command types, and wait only on an already-in-flight chunk
/// commit (up to `DEFAULT_MAX_ITEMS_PER_BATCH`, 100 items) on that exact
/// command type (`leader_tx`'s 30-second
/// `idle_in_transaction_session_timeout` bounds only idle-in-transaction
/// pauses, not active statement execution or lock waits).
///
/// **First-ever tick, `CrossContextRoute::START_FROM != Beginning`**:
/// when no cursor row exists and the route asks to start anywhere other
/// than `Beginning`, this tick seeds the cursor row without dispatching:
/// `Latest` uses the highest sequence of `Source`, `AtSequence(n)` writes
/// `n`, and `AtTime(unix_secs)` uses the highest sequence at or before
/// that timestamp.
///
/// **Retries, deferral, and parking (issue #21, docs/architecture.md §56,
/// §161, §282)**: failures are retried with backoff per `retry_policy`
/// and parked as [`ParkedDelivery`] rows once exhausted;
/// `another_instance_can_do_it` errors defer without spending an attempt.
/// Mid-chunk preparation failures commit their leading prefix and stop
/// (or park) at the failing item; under-lock failures retry
/// `back_to_the_read` errors once, flush only the contiguous completed
/// prefix, and let idempotency keys deduplicate any committed tail on the
/// next tick.
#[allow(
    clippy::too_many_arguments,
    reason = "takes the engine's shared services (the pool, dispatchers and the like) as separate borrows, beside the call's own inputs"
)]
#[tracing::instrument(skip_all, fields(route = %route.name))]
pub async fn catch_up_cross_context_route(
    pool: &Pool,
    route: &crate::plugin::CrossContextRouteInfo,
    route_dispatcher: &dyn crate::plugin::CrossContextRouteDispatcher,
    command_dispatcher: &dyn crate::plugin::CommandDispatcher,
    projection_dispatcher: &dyn crate::plugin::ProjectionDispatcher,
    snapshot_dispatcher: &dyn crate::plugin::SnapshotDispatcher,
    broadcaster: &crate::event_store::EventBroadcaster,
    event_cache: &crate::event_cache::EventCache,
    key_service: Option<&KeyService>,
    retry_policy: &skilj_retry::RetryPolicy,
) -> crate::error::Result<()> {
    let pre_state =
        get_cross_context_route_state(pool, route.source_bounded_context, route.name).await?;
    let prefetched = match pre_state {
        Some(state) => {
            if state
                .retry_next_attempt_at
                .is_some_and(|next| Timestamp::now() < next)
            {
                return Ok(());
            }
            let events = list_events_cached_limited(
                pool,
                event_cache,
                route.source_bounded_context,
                route.source_event_type,
                state.last_dispatched_sequence,
                MAX_EVENTS_PER_CATCH_UP_TICK,
            )
            .await?;
            if events.is_empty() {
                return Ok(());
            }
            Some((state.last_dispatched_sequence, events))
        }
        None => None,
    };

    let lock_key = format!(
        "cross_context_route:{}:{}",
        route.source_bounded_context, route.name
    );
    let Some(lock) = RouteAdvisoryLock::try_acquire(pool, &lock_key).await? else {
        return Ok(());
    };
    let ctx = RouteTickContext {
        pool,
        route,
        command_dispatcher,
        projection_dispatcher,
        snapshot_dispatcher,
        broadcaster,
        event_cache,
        key_service,
        retry_policy,
    };
    let result = catch_up_cross_context_route_locked(&ctx, route_dispatcher, prefetched).await;
    lock.release(&lock_key).await;
    result
}

async fn seed_cross_context_route_cursor(ctx: &RouteTickContext<'_>) -> crate::error::Result<()> {
    let seed = match ctx.route.start_from {
        crate::plugin::CrossContextRouteStartFrom::Beginning => {
            unreachable!("caller checks start_from != Beginning")
        }
        crate::plugin::CrossContextRouteStartFrom::Latest => {
            highest_sequence_of_type(
                ctx.pool,
                ctx.route.source_bounded_context,
                ctx.route.source_event_type,
                None,
            )
            .await?
        }
        crate::plugin::CrossContextRouteStartFrom::AtSequence(n) => n,
        crate::plugin::CrossContextRouteStartFrom::AtTime(unix_secs) => {
            let threshold = Timestamp::new(unix_secs, 0).unwrap_or(Timestamp::now());
            highest_sequence_of_type(
                ctx.pool,
                ctx.route.source_bounded_context,
                ctx.route.source_event_type,
                Some(threshold),
            )
            .await?
        }
    };
    update_cross_context_route_cursor(
        ctx.pool,
        ctx.route.source_bounded_context,
        ctx.route.name,
        seed,
        Timestamp::now(),
    )
    .await
}

async fn catch_up_cross_context_route_locked(
    ctx: &RouteTickContext<'_>,
    route_dispatcher: &dyn crate::plugin::CrossContextRouteDispatcher,
    prefetched: Option<(i64, Vec<Event>)>,
) -> crate::error::Result<()> {
    let locked_state =
        get_cross_context_route_state(ctx.pool, ctx.route.source_bounded_context, ctx.route.name)
            .await?;
    if locked_state.is_none()
        && ctx.route.start_from != crate::plugin::CrossContextRouteStartFrom::Beginning
    {
        return seed_cross_context_route_cursor(ctx).await;
    }

    let mut progress = match locked_state {
        Some(state) => RouteCursorProgress {
            cursor: state.last_dispatched_sequence,
            retry_attempt: state.retry_attempt_count,
            retry_first_failed_at: state.retry_first_failed_at,
            retry_next_attempt_at: state.retry_next_attempt_at,
        },
        None => RouteCursorProgress {
            cursor: -1,
            retry_attempt: 0,
            retry_first_failed_at: None,
            retry_next_attempt_at: None,
        },
    };
    if progress
        .retry_next_attempt_at
        .is_some_and(|next| Timestamp::now() < next)
    {
        return Ok(());
    }

    let events = match prefetched {
        Some((seq, events)) if seq == progress.cursor => events,
        _ => {
            list_events_cached_limited(
                ctx.pool,
                ctx.event_cache,
                ctx.route.source_bounded_context,
                ctx.route.source_event_type,
                progress.cursor,
                MAX_EVENTS_PER_CATCH_UP_TICK,
            )
            .await?
        }
    };
    if events.is_empty() {
        return Ok(());
    }

    let mut target_command_type: Option<CommandType> = None;
    let mut remaining = events.as_slice();
    while !remaining.is_empty() {
        let chunk_size = if progress.retry_attempt > 0 || progress.retry_next_attempt_at.is_some() {
            1
        } else {
            crate::command_batcher::DEFAULT_MAX_ITEMS_PER_BATCH
        };
        let take = chunk_size.min(remaining.len());
        let Some((chunk, rest)) = remaining.split_at_checked(take) else {
            break;
        };
        let entries = translate_route_chunk(ctx.route, route_dispatcher, chunk);
        let has_dispatch = entries
            .iter()
            .any(|entry| matches!(entry, RouteChunkEntry::Dispatch(_)));
        if !has_dispatch {
            if let Some(last_seq) = entries.last().map(RouteChunkEntry::sequence) {
                progress.advance_to(ctx, last_seq, Timestamp::now()).await?;
            }
            remaining = rest;
            continue;
        }
        let command_type = match target_command_type.as_ref() {
            Some(ct) => ct,
            None => match get_command_type(
                ctx.pool,
                ctx.route.target_bounded_context,
                ctx.route.target_command_type,
            )
            .await?
            {
                Some(ct) => target_command_type.insert(ct),
                None => {
                    warn_unregistered_target_type(ctx.route, &entries);
                    let tail = translate_route_chunk(ctx.route, route_dispatcher, rest);
                    warn_unregistered_target_type(ctx.route, &tail);
                    if let Some(last_seq) = events.last().map(|e| e.sequence) {
                        progress.advance_to(ctx, last_seq, Timestamp::now()).await?;
                    }
                    return Ok(());
                }
            },
        };
        let key_refs: Vec<&str> = entries
            .iter()
            .filter_map(|entry| match entry {
                RouteChunkEntry::Dispatch(item) => Some(item.idempotency_key.as_str()),
                RouteChunkEntry::Skipped(_) => None,
            })
            .collect();
        let outcome =
            dispatch_route_chunk(ctx, &mut progress, command_type, &entries, &key_refs, chunk)
                .await?;
        match outcome {
            ChunkOutcome::StopTick => return Ok(()),
            ChunkOutcome::Advance(consumed) => {
                remaining = match remaining.split_at_checked(consumed) {
                    Some((_, next)) => next,
                    None => rest,
                };
            }
            ChunkOutcome::PolicyAdded => return Err(routing_changed_too_often()),
        }
    }
    Ok(())
}

async fn dispatch_route_chunk(
    ctx: &RouteTickContext<'_>,
    progress: &mut RouteCursorProgress,
    command_type: &CommandType,
    entries: &[RouteChunkEntry],
    key_refs: &[&str],
    chunk: &[Event],
) -> crate::error::Result<ChunkOutcome> {
    for _ in 0..APPROVAL_ROUTING_ATTEMPTS {
        let routing = approval_routing(
            ctx.pool,
            command_type,
            CROSS_CONTEXT_ROUTE_CLIENT_ID,
            key_refs,
        )
        .await?;
        let outcome = if routing.has_policy() {
            process_approval_route_chunk(ctx, progress, command_type, &routing, entries, chunk)
                .await?
        } else {
            process_ordinary_route_chunk(ctx, progress, command_type, &routing, entries, chunk)
                .await?
        };
        if !matches!(outcome, ChunkOutcome::PolicyAdded) {
            return Ok(outcome);
        }
    }
    Err(routing_changed_too_often())
}

fn translate_route_chunk(
    route: &crate::plugin::CrossContextRouteInfo,
    route_dispatcher: &dyn crate::plugin::CrossContextRouteDispatcher,
    chunk: &[Event],
) -> Vec<RouteChunkEntry> {
    chunk
        .iter()
        .map(
            |event| match route_dispatcher.route(route.name, &event.payload) {
                None => {
                    tracing::warn!(
                        sequence = event.sequence,
                        "cross-context route not found in its own dispatcher - skipping"
                    );
                    RouteChunkEntry::Skipped(event.sequence)
                }
                Some(Err(e)) => {
                    tracing::warn!(
                        sequence = event.sequence,
                        error = %e,
                        "cross-context route: source payload did not deserialize - skipping"
                    );
                    RouteChunkEntry::Skipped(event.sequence)
                }
                Some(Ok(None)) => RouteChunkEntry::Skipped(event.sequence),
                Some(Ok(Some(payload))) => RouteChunkEntry::Dispatch(RouteDispatchItem {
                    sequence: event.sequence,
                    payload,
                    correlation_id: event.metadata.correlation_id.clone(),
                    causation_id: crate::event_store::event_causation_id(event),
                    idempotency_key: cross_context_route_idempotency_key(
                        route.name,
                        &event.sequence.to_string(),
                    ),
                }),
            },
        )
        .collect()
}

fn warn_unregistered_target_type(
    route: &crate::plugin::CrossContextRouteInfo,
    entries: &[RouteChunkEntry],
) {
    for entry in entries {
        if let RouteChunkEntry::Dispatch(item) = entry {
            tracing::warn!(
                sequence = item.sequence,
                target_bounded_context = route.target_bounded_context,
                target_command_type = route.target_command_type,
                "cross-context route's own target CommandType isn't registered - \
                 skipping this occurrence, cursor still advances"
            );
        }
    }
}

fn warn_if_deduplicated(sequence: i64, outcome: &SubmitCommandOutcome) {
    if matches!(outcome, SubmitCommandOutcome::Deduplicated { .. }) {
        tracing::warn!(
            sequence,
            "cross-context route's own idempotency key was already present - \
             expected after a crash/restart between a prior submission and its \
             cursor advance; unexpected otherwise, since the key space is reserved"
        );
    }
}

fn consumed_through_sequence(chunk: &[Event], sequence: i64) -> usize {
    chunk
        .iter()
        .position(|event| event.sequence == sequence)
        .map_or(chunk.len(), |idx| idx + 1)
}

async fn process_approval_route_chunk(
    ctx: &RouteTickContext<'_>,
    progress: &mut RouteCursorProgress,
    command_type: &CommandType,
    routing: &ApprovalRouting,
    entries: &[RouteChunkEntry],
    chunk: &[Event],
) -> crate::error::Result<ChunkOutcome> {
    let mut last_done_seq = None;
    for entry in entries {
        match entry {
            RouteChunkEntry::Skipped(seq) => last_done_seq = Some(*seq),
            RouteChunkEntry::Dispatch(item) => {
                let authorised = crate::event_store::CommandAuthorised {
                    command_type: command_type.clone(),
                    payload: item.payload.clone(),
                    client_id: CROSS_CONTEXT_ROUTE_CLIENT_ID.to_string(),
                    correlation_id: item.correlation_id.clone(),
                    causation_id: Some(item.causation_id.clone()),
                };
                let approval = route_approval_submission_with(
                    ctx.pool,
                    &authorised,
                    Some(&item.idempotency_key),
                    ctx.key_service,
                    crate::payload_limits::PayloadLimits::default(),
                    Timestamp::now(),
                    routing,
                )
                .await;
                let res = match approval {
                    Ok(ApprovalSubmission::Proposal(_) | ApprovalSubmission::Deduplicated(_)) => {
                        Ok(())
                    }
                    Ok(ApprovalSubmission::Ordinary) => decide_and_submit_command(
                        ctx.pool,
                        ctx.command_dispatcher,
                        ctx.projection_dispatcher,
                        ctx.snapshot_dispatcher,
                        ctx.broadcaster,
                        ctx.event_cache,
                        command_type,
                        &item.payload,
                        CROSS_CONTEXT_ROUTE_CLIENT_ID,
                        item.correlation_id.as_deref(),
                        Some(&item.causation_id),
                        ctx.key_service,
                        Timestamp::now(),
                        Some(&item.idempotency_key),
                        None,
                    )
                    .await
                    .map(|outcome| warn_if_deduplicated(item.sequence, &outcome)),
                    Err(err) => Err(err),
                };
                match res {
                    Ok(()) => last_done_seq = Some(item.sequence),
                    Err(err) => {
                        progress.flush_if_advanced(ctx, last_done_seq).await?;
                        match handle_route_command_failure(ctx, progress, item, err).await? {
                            FailureAction::StopTick => return Ok(ChunkOutcome::StopTick),
                            FailureAction::ParkedAndContinue => last_done_seq = Some(item.sequence),
                        }
                    }
                }
            }
        }
    }
    progress.flush_if_advanced(ctx, last_done_seq).await?;
    Ok(ChunkOutcome::Advance(chunk.len()))
}

async fn prepare_route_command(
    ctx: &RouteTickContext<'_>,
    command_type: &CommandType,
    item: &RouteDispatchItem,
) -> crate::error::Result<PreparedBatchCommand> {
    let now = Timestamp::now();
    let resolved = resolve_command_submission(
        ctx.pool,
        ctx.command_dispatcher,
        ctx.snapshot_dispatcher,
        ctx.event_cache,
        command_type,
        &item.payload,
        &crate::plugin::DecisionContext::at(now),
    )
    .await?;
    let (event_types_by_name, keys, generation) = warm_up_event_types_and_encryption_keys(
        ctx.pool,
        &command_type.bounded_context.name,
        command_type,
        &item.payload,
        &resolved.decision,
        ctx.key_service,
    )
    .await?;
    Ok(PreparedBatchCommand {
        command: BatchedCommand {
            command_type: command_type.clone(),
            payload: item.payload.clone(),
            client_id: CROSS_CONTEXT_ROUTE_CLIENT_ID.to_string(),
            correlation_id: item.correlation_id.clone(),
            causation_id: Some(item.causation_id.clone()),
            bounded_context_events: resolved.bounded_context_events,
            covered_through: Some(resolved.covered_through),
            consistency_tags: resolved.consistency_tags,
            matching_events: resolved.matching_events,
            initial_decision: resolved.decision,
            now,
            snapshot: resolved
                .snapshot_context
                .map(|snapshot| OwnedSnapshotContext {
                    state_json: snapshot.state_json,
                    as_of_sequence: snapshot.as_of_sequence,
                }),
            snapshot_states: resolved.snapshot_states,
            idempotency_key: Some(item.idempotency_key.clone()),
            event_types_by_name,
            resolved: keys,
            generation,
        },
        consistency_query: Some(resolved.consistency_query),
    })
}

async fn commit_route_batch(
    ctx: &RouteTickContext<'_>,
    command_type: &CommandType,
    batch: Vec<PreparedBatchCommand>,
) -> crate::error::Result<RouteBatchCommit> {
    let mut leader_tx = begin_command_batch_leader_tx(
        ctx.pool,
        ctx.route.target_bounded_context,
        Some(std::time::Duration::from_secs(30)),
    )
    .await?;
    sqlx::query(
        "SELECT pg_advisory_xact_lock_shared(\
             hashtext('skilj_command_approval_policy:' || $1), \
             hashtext($2)\
         )",
    )
    .bind(ctx.route.target_bounded_context)
    .bind(&command_type.name)
    .execute(&mut *leader_tx.tx)
    .await?;
    let schema = schema_ident(ctx.route.target_bounded_context);
    let (policy_exists,): (bool,) = sqlx::query_as(sqlx::AssertSqlSafe(format!(
        "SELECT EXISTS (SELECT 1 FROM {schema}.command_approval_policies \
         WHERE command_type_name = $1)"
    )))
    .bind(&command_type.name)
    .fetch_one(&mut *leader_tx.tx)
    .await?;
    if policy_exists {
        leader_tx.tx.rollback().await?;
        return Ok(RouteBatchCommit::PolicyAdded);
    }
    let results = commit_command_batch_with(
        leader_tx,
        ctx.command_dispatcher,
        ctx.projection_dispatcher,
        ctx.key_service,
        batch,
        Some((ctx.pool, ctx.broadcaster)),
        None,
    )
    .await?;
    Ok(RouteBatchCommit::Committed(results))
}

async fn process_ordinary_route_chunk(
    ctx: &RouteTickContext<'_>,
    progress: &mut RouteCursorProgress,
    command_type: &CommandType,
    routing: &ApprovalRouting,
    entries: &[RouteChunkEntry],
    chunk: &[Event],
) -> crate::error::Result<ChunkOutcome> {
    let mut ordinary_entries: Vec<Option<&RouteDispatchItem>> = Vec::with_capacity(entries.len());
    let mut entry_seqs: Vec<i64> = Vec::with_capacity(entries.len());
    let mut dispatch_items: Vec<&RouteDispatchItem> = Vec::new();
    for entry in entries {
        entry_seqs.push(entry.sequence());
        match entry {
            RouteChunkEntry::Skipped(_) => ordinary_entries.push(None),
            RouteChunkEntry::Dispatch(item) => {
                let authorised = crate::event_store::CommandAuthorised {
                    command_type: command_type.clone(),
                    payload: item.payload.clone(),
                    client_id: CROSS_CONTEXT_ROUTE_CLIENT_ID.to_string(),
                    correlation_id: item.correlation_id.clone(),
                    causation_id: Some(item.causation_id.clone()),
                };
                match route_approval_submission_with(
                    ctx.pool,
                    &authorised,
                    Some(&item.idempotency_key),
                    ctx.key_service,
                    crate::payload_limits::PayloadLimits::default(),
                    Timestamp::now(),
                    routing,
                )
                .await?
                {
                    ApprovalSubmission::Ordinary => {
                        ordinary_entries.push(Some(item));
                        dispatch_items.push(item);
                    }
                    ApprovalSubmission::Proposal(_) | ApprovalSubmission::Deduplicated(_) => {
                        ordinary_entries.push(None);
                    }
                }
            }
        }
    }

    let prepared = match dispatch_items.as_slice() {
        [] => Vec::new(),
        [only] => vec![prepare_route_command(ctx, command_type, only).await],
        _ => {
            use futures_util::StreamExt;
            let futs: Vec<_> = dispatch_items
                .into_iter()
                .map(|item| prepare_route_command(ctx, command_type, item))
                .collect();
            futures_util::stream::iter(futs)
                .buffered(crate::command_batcher::PREPARE_CONCURRENCY)
                .collect()
                .await
        }
    };

    let mut batch = Vec::new();
    let mut prefix_entries: Vec<(i64, Option<&RouteDispatchItem>)> = Vec::new();
    let mut failed_prep = None;
    let mut prepared_iter = prepared.into_iter();
    for (seq, maybe_item) in entry_seqs.into_iter().zip(ordinary_entries) {
        match maybe_item {
            None => prefix_entries.push((seq, None)),
            Some(item) => match prepared_iter.next() {
                Some(Ok(cmd)) => {
                    batch.push(cmd);
                    prefix_entries.push((seq, Some(item)));
                }
                Some(Err(err)) => {
                    failed_prep = Some((item, err));
                    break;
                }
                None => break,
            },
        }
    }

    let first_dispatch = prefix_entries.iter().find_map(|(_, item)| *item);
    let last_done_seq = if let Some(first_dispatch) = first_dispatch {
        let leading_seq = prefix_entries
            .iter()
            .take_while(|(_, item)| item.is_none())
            .last()
            .map(|(seq, _)| *seq);
        match commit_route_batch(ctx, command_type, batch).await {
            Ok(RouteBatchCommit::PolicyAdded) => return Ok(ChunkOutcome::PolicyAdded),
            Ok(RouteBatchCommit::Committed(results)) => {
                publish_appended_batch(ctx.broadcaster, ctx.event_cache, results.iter().flatten())
                    .await;
                let Some(done) =
                    walk_batch_results(ctx, progress, command_type, prefix_entries, results)
                        .await?
                else {
                    return Ok(ChunkOutcome::StopTick);
                };
                done
            }
            Err(err) => {
                progress.flush_if_advanced(ctx, leading_seq).await?;
                let _action =
                    handle_route_command_failure(ctx, progress, first_dispatch, err).await?;
                return Ok(ChunkOutcome::StopTick);
            }
        }
    } else {
        prefix_entries.last().map(|(seq, _)| *seq)
    };

    if let Some((item, err)) = failed_prep {
        progress.flush_if_advanced(ctx, last_done_seq).await?;
        return match handle_route_command_failure(ctx, progress, item, err).await? {
            FailureAction::StopTick => Ok(ChunkOutcome::StopTick),
            FailureAction::ParkedAndContinue => Ok(ChunkOutcome::Advance(
                consumed_through_sequence(chunk, item.sequence),
            )),
        };
    }

    progress.flush_if_advanced(ctx, last_done_seq).await?;
    Ok(ChunkOutcome::Advance(chunk.len()))
}

async fn walk_batch_results(
    ctx: &RouteTickContext<'_>,
    progress: &mut RouteCursorProgress,
    command_type: &CommandType,
    prefix_entries: Vec<(i64, Option<&RouteDispatchItem>)>,
    results: Vec<BatchedCommandResult>,
) -> crate::error::Result<Option<Option<i64>>> {
    let mut last_done_seq = None;
    let mut results_iter = results.into_iter();
    for (seq, maybe_item) in prefix_entries {
        match maybe_item {
            None => last_done_seq = Some(seq),
            Some(item) => {
                let outcome = match results_iter.next() {
                    Some(Ok(outcome)) => Ok(outcome),
                    Some(Err(err)) if back_to_the_read(&err) => {
                        decide_and_submit_command_once(
                            ctx.pool,
                            ctx.command_dispatcher,
                            ctx.projection_dispatcher,
                            ctx.snapshot_dispatcher,
                            ctx.broadcaster,
                            ctx.event_cache,
                            command_type,
                            &item.payload,
                            CROSS_CONTEXT_ROUTE_CLIENT_ID,
                            item.correlation_id.as_deref(),
                            Some(&item.causation_id),
                            ctx.key_service,
                            Timestamp::now(),
                            Some(&item.idempotency_key),
                            None,
                        )
                        .await
                    }
                    Some(Err(err)) => Err(err),
                    None => break,
                };
                match outcome {
                    Ok(outcome) => {
                        warn_if_deduplicated(item.sequence, &outcome);
                        last_done_seq = Some(item.sequence);
                    }
                    Err(err) => {
                        progress.flush_if_advanced(ctx, last_done_seq).await?;
                        match handle_route_command_failure(ctx, progress, item, err).await? {
                            FailureAction::StopTick => return Ok(None),
                            FailureAction::ParkedAndContinue => last_done_seq = Some(item.sequence),
                        }
                    }
                }
            }
        }
    }
    Ok(Some(last_done_seq))
}

async fn handle_route_command_failure(
    ctx: &RouteTickContext<'_>,
    progress: &mut RouteCursorProgress,
    item: &RouteDispatchItem,
    e: crate::error::Error,
) -> crate::error::Result<FailureAction> {
    if e.another_instance_can_do_it() {
        // docs/architecture.md §161: no attempt spent, never parked -
        // the route waits for an instance that can.
        let next_attempt_at = Timestamp::now()
            + jiff::SignedDuration::try_from(ANOTHER_INSTANCE_RETRY_DELAY)
                .expect("a ten-second delay fits a jiff::SignedDuration");
        tracing::warn!(
            sequence = item.sequence,
            error = %e,
            next_attempt_at = %next_attempt_at,
            "cross-context route: this instance can't submit the target \
             command, another can - retrying later; route blocked until then"
        );
        defer_cross_context_route(
            ctx.pool,
            ctx.route.source_bounded_context,
            ctx.route.name,
            progress.cursor,
            next_attempt_at,
        )
        .await?;
        return Ok(FailureAction::StopTick);
    }

    progress.retry_attempt += 1;
    let first_failed_at = progress
        .retry_first_failed_at
        .unwrap_or_else(Timestamp::now);
    let now = Timestamp::now();
    let elapsed =
        std::time::Duration::try_from(now.duration_since(first_failed_at)).unwrap_or_default();
    if ctx
        .retry_policy
        .is_exhausted(progress.retry_attempt as u32, elapsed)
    {
        tracing::error!(
            sequence = item.sequence,
            error = %e,
            attempt = progress.retry_attempt,
            "cross-context route: target command submission failed \
             repeatedly - parking and skipping this occurrence"
        );
        let request_json = serde_json::from_str(&item.payload)
            .unwrap_or_else(|_| serde_json::Value::String(item.payload.clone()));
        insert_parked_delivery(
            ctx.pool,
            ctx.route.target_bounded_context,
            &format!(
                "{CROSS_CONTEXT_ROUTE_PARKED_SOURCE_PREFIX}{}",
                ctx.route.name
            ),
            ParkedDeliveryKind::CrossContextRoute,
            &item.sequence.to_string(),
            None,
            Some(ctx.route.target_bounded_context),
            Some(ctx.route.target_command_type),
            &request_json,
            &e.to_string(),
            progress.retry_attempt,
            first_failed_at,
            now,
        )
        .await?;
        progress.advance_to(ctx, item.sequence, now).await?;
        return Ok(FailureAction::ParkedAndContinue);
    }

    let next_attempt_at = ctx
        .retry_policy
        .next_attempt_at(now, progress.retry_attempt as u32);
    tracing::warn!(
        sequence = item.sequence,
        error = %e,
        attempt = progress.retry_attempt,
        next_attempt_at = %next_attempt_at,
        "cross-context route: target command submission failed - will \
         retry with backoff; route blocked until then"
    );
    record_cross_context_route_retry_failure(
        ctx.pool,
        ctx.route.source_bounded_context,
        ctx.route.name,
        progress.cursor,
        progress.retry_attempt,
        first_failed_at,
        next_attempt_at,
        now,
    )
    .await?;
    Ok(FailureAction::StopTick)
}

#[cfg(test)]
mod tests {
    use super::{collect_json_mentions, json_mentions};

    #[test]
    fn collect_json_mentions_matches_json_mentions_and_deduplicates() {
        let value = serde_json::json!({
            "user": "u-1",
            "dup": "u-1",
            "num": 42,
            "neg": -7,
            "flag": true,
            "flag_str": "true",
            "empty": null,
            "nested": [
                { "inner": "leaf-a", "count": 42 },
                ["leaf-b", false, null]
            ]
        });
        let collected = collect_json_mentions(&value);
        assert_eq!(
            collected,
            vec!["-7", "42", "false", "leaf-a", "leaf-b", "true", "u-1"]
        );
        for candidate in &collected {
            assert!(json_mentions(&value, candidate), "{candidate}");
        }
        assert!(!json_mentions(&value, "null"));
        assert!(!json_mentions(&value, "user"));
        assert!(!json_mentions(&value, "missing"));

        assert!(collect_json_mentions(&serde_json::Value::Null).is_empty());
        assert_eq!(
            collect_json_mentions(&serde_json::json!("bare-scalar")),
            vec!["bare-scalar"]
        );
        assert_eq!(collect_json_mentions(&serde_json::json!(99)), vec!["99"]);
    }
}
