//! External-event dedupe helpers, single external-event creation, and the
//! optimistic set-write path for external-event batches
//! (docs/architecture.md §227, §277).

use super::*;
use std::collections::{HashMap, HashSet};

/// `highest_dedupe_sequence(adapter, dedupe_partition_key)` from
/// specs/skilj.allium's own `rule CreateExternalEvent` - a black box in
/// the same register as `next_sequence`/`recorded_acceptance`: durable
/// state this library owns, whose storage shape the spec doesn't reach
/// into. `None` when nothing has been recorded yet for this
/// `(adapter_id, partition_key)` pair - the spec's own "or when the
/// partition key is null" clause is handled by the caller never calling
/// this at all when `dedupe` is `None`, not by this function.
///
/// Must be called after the bounded context's own `sequence` row lock is
/// already held (`next_sequence`, inside `create_and_insert_external_event`'s
/// own transaction) - the identical "no lock of its own, rides on the
/// one already held" register `lookup_idempotency_key` already uses, for
/// the same reason: every write into this bounded context is already
/// serialised by that lock, so a plain, unlocked `SELECT` here is
/// race-free.
pub(super) async fn highest_dedupe_sequence<'e>(
    executor: impl sqlx::PgExecutor<'e>,
    schema: &str,
    adapter_id: &str,
    partition_key: &str,
) -> crate::error::Result<Option<i64>> {
    let row: Option<(i64,)> = sqlx::query_as(sqlx::AssertSqlSafe(format!(
        "SELECT last_sequence FROM {schema}.external_message_cursors \
         WHERE adapter_id = $1 AND partition_key = $2"
    )))
    .bind(adapter_id)
    .bind(partition_key)
    .fetch_optional(executor)
    .await?;
    Ok(row.map(|(seq,)| seq))
}

/// `recorded_external_event(adapter, idempotency_key)` from
/// specs/skilj.allium's own `rule CreateExternalEvent`: the sequence of
/// the event this adapter created for `key`, or `None`. Same locking
/// story as `highest_dedupe_sequence`: called with the bounded context's
/// `sequence` row lock already held, so a plain `SELECT` is race-free.
pub(super) async fn recorded_external_event<'e>(
    executor: impl sqlx::PgExecutor<'e>,
    schema: &str,
    adapter_id: &str,
    key: &str,
) -> crate::error::Result<Option<i64>> {
    let row: Option<(i64,)> = sqlx::query_as(sqlx::AssertSqlSafe(format!(
        "SELECT event_sequence FROM {schema}.external_message_keys \
         WHERE adapter_id = $1 AND message_key = $2"
    )))
    .bind(adapter_id)
    .bind(key)
    .fetch_optional(executor)
    .await?;
    Ok(row.map(|(seq,)| seq))
}

/// Records `key` against the event it created, in the event's own
/// transaction. A plain insert, like `insert_idempotency_key`: the
/// sequence lock rules out a concurrent duplicate getting this far.
pub(super) async fn record_external_message_key<'e>(
    executor: impl sqlx::PgExecutor<'e>,
    schema: &str,
    adapter_id: &str,
    key: &str,
    event_sequence: i64,
    now: Timestamp,
) -> crate::error::Result<()> {
    sqlx::query(sqlx::AssertSqlSafe(format!(
        "INSERT INTO {schema}.external_message_keys \
         (adapter_id, message_key, event_sequence, created_at) VALUES ($1, $2, $3, $4)"
    )))
    .bind(adapter_id)
    .bind(key)
    .bind(event_sequence)
    .bind(now.to_sqlx())
    .execute(executor)
    .await?;
    Ok(())
}

/// Records `sequence` as the new watermark for `(adapter_id,
/// partition_key)`, inside the same transaction as the `Event` it
/// stands for - a watermark advances exactly when the event it
/// represents is durable, never before and never without it (see
/// `create_and_insert_external_event`'s own doc comment). `ON CONFLICT
/// ... DO UPDATE`, not a plain insert the way `insert_idempotency_key`
/// is - unlike that table, a given `(adapter_id, partition_key)` pair is
/// expected to be written many times over its life, once per message
/// from a real partition, not once ever.
pub(super) async fn advance_dedupe_watermark<'e>(
    executor: impl sqlx::PgExecutor<'e>,
    schema: &str,
    adapter_id: &str,
    partition_key: &str,
    sequence: i64,
    now: Timestamp,
) -> crate::error::Result<()> {
    sqlx::query(sqlx::AssertSqlSafe(format!(
        "INSERT INTO {schema}.external_message_cursors \
         (adapter_id, partition_key, last_sequence, updated_at) \
         VALUES ($1, $2, $3, $4) \
         ON CONFLICT (adapter_id, partition_key) \
         DO UPDATE SET last_sequence = EXCLUDED.last_sequence, updated_at = EXCLUDED.updated_at"
    )))
    .bind(adapter_id)
    .bind(partition_key)
    .bind(sequence)
    .bind(now.to_sqlx())
    .execute(executor)
    .await?;
    Ok(())
}

async fn fetch_dedupe_cursors<'e>(
    executor: impl sqlx::PgExecutor<'e>,
    schema: &str,
    adapter_id: &str,
    partition_keys: &[&str],
) -> crate::error::Result<HashMap<String, i64>> {
    if partition_keys.is_empty() {
        return Ok(HashMap::new());
    }
    let rows: Vec<(String, i64)> = sqlx::query_as(sqlx::AssertSqlSafe(format!(
        "SELECT partition_key, last_sequence FROM {schema}.external_message_cursors \
         WHERE adapter_id = $1 AND partition_key = ANY($2)"
    )))
    .bind(adapter_id)
    .bind(partition_keys)
    .fetch_all(executor)
    .await?;
    Ok(rows.into_iter().collect())
}

async fn fetch_external_message_keys<'e>(
    executor: impl sqlx::PgExecutor<'e>,
    schema: &str,
    adapter_id: &str,
    message_keys: &[&str],
) -> crate::error::Result<HashMap<String, i64>> {
    if message_keys.is_empty() {
        return Ok(HashMap::new());
    }
    let rows: Vec<(String, i64)> = sqlx::query_as(sqlx::AssertSqlSafe(format!(
        "SELECT message_key, event_sequence FROM {schema}.external_message_keys \
         WHERE adapter_id = $1 AND message_key = ANY($2)"
    )))
    .bind(adapter_id)
    .bind(message_keys)
    .fetch_all(executor)
    .await?;
    Ok(rows.into_iter().collect())
}

fn resolve_key_from(
    resolved: &HashMap<(String, String), (EncryptionKey, i64, DataKey)>,
    subject_key: &str,
    subject_value: &str,
) -> (EncryptionKey, DataKey) {
    let (key, _, data_key) = resolved
        .get(&(subject_key.to_string(), subject_value.to_string()))
        .expect(
            "resolve_encryption_keys pre-resolved every subject sensitive_field_subjects named",
        );
    (key.clone(), data_key.clone())
}

fn is_lock_not_available(err: &crate::error::Error) -> bool {
    matches!(
        err,
        crate::error::Error::Database(e)
            if e.as_database_error()
                .is_some_and(|de| de.code().as_deref() == Some("55P03"))
    )
}

#[allow(
    clippy::too_many_arguments,
    reason = "delegates from create_and_insert_external_event with the same shared services and inputs"
)]
pub(super) async fn create_and_insert_external_event_impl(
    pool: &Pool,
    projection_dispatcher: &dyn crate::plugin::ProjectionDispatcher,
    broadcaster: &crate::event_store::EventBroadcaster,
    event_cache: &crate::event_cache::EventCache,
    adapter: &ExternalEventToken,
    payload: String,
    source_content: String,
    source_context: Option<String>,
    correlation_id: Option<String>,
    causation_id: Option<String>,
    dedupe: Option<ExternalEventDedupe<'_>>,
    now: Timestamp,
    key_service: Option<&KeyService>,
    blind: &crate::blind::BlindIndex,
) -> crate::error::Result<CreateExternalEventOutcome> {
    // Every `requires` first, as the spec orders them: before any key is
    // provisioned, the sequence lock taken, or a redelivery recognised
    // (docs/architecture.md §141).
    crate::event_store::check_create_external_event(
        adapter,
        &payload,
        correlation_id.as_deref(),
        causation_id.as_deref(),
        blind,
    )?;
    let bounded_context_name = adapter.event_type.bounded_context.name.clone();
    let schema = schema_ident(&bounded_context_name);

    let mut resolved = HashMap::new();
    let mut generation = None;
    resolve_encryption_keys_in(
        pool,
        &bounded_context_name,
        &mut generation,
        &adapter.event_type.sensitive_fields,
        &payload,
        key_service,
        &mut resolved,
    )
    .await?;

    let mut tx = pool.begin().await?;
    // The keys resolved above are of the bounded context's lifetime they
    // were read in: refused, before the lock, if it was deleted since
    // (docs/architecture.md §230).
    if let Some(generation) = &generation {
        lock_expected_generation(&mut tx, &bounded_context_name, generation).await?;
    }
    let (next_seq, limits) = next_sequence_with_limits(&mut *tx, &bounded_context_name).await?;
    let payload_limits = limits.apply(projection_dispatcher.payload_limits());
    // docs/architecture.md §209: tags are derived below, under the lock a
    // rotation holds - of the generation stored now.
    refresh_blind_generations(&mut tx, &bounded_context_name, blind).await?;

    // On a hit: implicit rollback - nothing else was written, the same
    // "a hit is a cached prior answer, not a new decision, tx is simply
    // dropped" treatment `submit_command`'s own idempotency-key check
    // already uses.
    match &dedupe {
        Some(ExternalEventDedupe::Watermark(cursor)) => {
            let watermark =
                highest_dedupe_sequence(&mut *tx, &schema, &adapter.id, cursor.partition_key)
                    .await?;
            if watermark.is_some_and(|w| cursor.sequence <= w) {
                return Ok(CreateExternalEventOutcome::Redelivered { sequence: None });
            }
        }
        Some(ExternalEventDedupe::Key(key)) => {
            if let Some(sequence) =
                recorded_external_event(&mut *tx, &schema, &adapter.id, key).await?
            {
                return Ok(CreateExternalEventOutcome::Redelivered {
                    sequence: Some(sequence),
                });
            }
        }
        None => {}
    }

    let event = crate::event_store::create_external_event(
        adapter,
        payload,
        source_content,
        source_context,
        correlation_id,
        causation_id,
        next_seq,
        now,
        |subject_key, subject_value| resolve_key_from(&resolved, subject_key, subject_value),
        blind,
    )?;
    // As stored, after encryption (docs/architecture.md §238). A
    // redelivery above was answered before this: it was stored once.
    payload_limits.check_event(&event)?;
    let blob_claims = event_blob_claims(&event)?;
    check_blob_claims(&mut tx, &bounded_context_name, &blob_claims).await?;
    let encryption_key_ids = encryption_key_ids(&event.encryption_keys, &resolved);
    // Fetched only now - after `next_sequence` above already took this
    // bounded context's own lock - see `insert_event_and_update_sync_projections_in_tx`'s
    // own doc comment on why that ordering, not "as early as possible", is
    // what keeps this read race-free against `promote_projection_rebuild`.
    let sync_projections = sync_projection_names(&mut tx, &bounded_context_name).await?;
    insert_event_and_update_sync_projections_in_tx(
        &mut tx,
        &event,
        None,
        projection_dispatcher,
        &encryption_key_ids,
        &sync_projections,
    )
    .await?;
    record_blob_claims(&mut tx, &bounded_context_name, &blob_claims, None, now).await?;
    match &dedupe {
        Some(ExternalEventDedupe::Watermark(cursor)) => {
            advance_dedupe_watermark(
                &mut *tx,
                &schema,
                &adapter.id,
                cursor.partition_key,
                cursor.sequence,
                now,
            )
            .await?;
        }
        Some(ExternalEventDedupe::Key(key)) => {
            record_external_message_key(&mut *tx, &schema, &adapter.id, key, event.sequence, now)
                .await?;
        }
        None => {}
    }
    commit_and_notify(tx, &[&event], broadcaster.instance_id()).await?;
    broadcaster.publish(&event);
    record_event_appended(&event);
    event_cache.append(&event).await;

    Ok(CreateExternalEventOutcome::Created(Box::new(event)))
}

enum Pass1Item {
    DbRedelivered {
        sequence: Option<i64>,
    },
    Prepared {
        event: Box<Event>,
        blob_claims: Vec<BlobClaim>,
        now: Timestamp,
    },
    Error(crate::error::Error),
}

struct PlannedExternalEvent {
    outcome_index: usize,
    event: Box<Event>,
    blob_claims: Vec<BlobClaim>,
    encryption_key_ids: Vec<i64>,
}

/// Optimistic set-write path for external-event batches with at least two
/// active items (docs/architecture.md §227, §277). Borrows `items` so the
/// caller can fall back to the per-item savepoint loop if a DB or
/// sync-projection write fails.
#[allow(
    clippy::too_many_arguments,
    reason = "takes the engine's shared services and locked batch context as separate borrows"
)]
async fn create_and_insert_external_events_as_set(
    tx: &mut Transaction<'_, Postgres>,
    savepoint: &mut AsSetSavepoint,
    schema: &str,
    projection_dispatcher: &dyn crate::plugin::ProjectionDispatcher,
    adapter: &ExternalEventToken,
    items: &[ExternalEventBatchItem],
    results: &[Option<crate::error::Result<CreateExternalEventOutcome>>],
    locked_highest: i64,
    resolved: &HashMap<(String, String), (EncryptionKey, i64, DataKey)>,
    sync_projections: &[String],
    blind: &crate::blind::BlindIndex,
    payload_limits: &crate::payload_limits::PayloadLimits,
    stop_at_first_failure: bool,
) -> crate::error::Result<Vec<crate::error::Result<CreateExternalEventOutcome>>> {
    let bounded_context_name = &adapter.event_type.bounded_context.name;
    let active_indices: Vec<usize> = results
        .iter()
        .enumerate()
        .filter_map(|(idx, res)| res.is_none().then_some(idx))
        .collect();

    // Pre-fetch distinct partition cursors and message keys for active items.
    let mut partition_keys: Vec<&str> = Vec::new();
    let mut message_keys: Vec<&str> = Vec::new();
    for &idx in &active_indices {
        if let Some(item) = items.get(idx) {
            match &item.dedupe {
                Some(ExternalEventBatchDedupe::Watermark { partition_key, .. }) => {
                    partition_keys.push(partition_key.as_str());
                }
                Some(ExternalEventBatchDedupe::Key(key)) => {
                    message_keys.push(key.as_str());
                }
                None => {}
            }
        }
    }
    partition_keys.sort_unstable();
    partition_keys.dedup();
    message_keys.sort_unstable();
    message_keys.dedup();

    let mut watermarks =
        fetch_dedupe_cursors(&mut **tx, schema, &adapter.id, &partition_keys).await?;
    let mut recorded_keys =
        fetch_external_message_keys(&mut **tx, schema, &adapter.id, &message_keys).await?;

    // Pass 1: build events for active items not already redelivered in DB,
    // retaining dedupe metadata on errors so Pass 2 preserves intra-batch
    // dedupe priority and `stop_at_first_failure` ordering.
    let mut pass1: Vec<(usize, Pass1Item)> = Vec::with_capacity(active_indices.len());
    for &idx in &active_indices {
        let Some(item) = items.get(idx) else {
            continue;
        };
        let db_hit = match &item.dedupe {
            Some(ExternalEventBatchDedupe::Watermark {
                partition_key,
                sequence,
            }) => watermarks
                .get(partition_key)
                .is_some_and(|w| *sequence <= *w)
                .then_some(None),
            Some(ExternalEventBatchDedupe::Key(key)) => recorded_keys.get(key).copied().map(Some),
            None => None,
        };
        if let Some(sequence) = db_hit {
            pass1.push((idx, Pass1Item::DbRedelivered { sequence }));
            continue;
        }
        let now = Timestamp::now();
        let prepared = crate::event_store::create_external_event(
            adapter,
            item.payload.clone(),
            item.source_content.clone(),
            item.source_context.clone(),
            item.correlation_id.clone(),
            item.causation_id.clone(),
            0,
            now,
            |subject_key, subject_value| resolve_key_from(resolved, subject_key, subject_value),
            blind,
        )
        .and_then(|event| {
            payload_limits.check_event(&event)?;
            let blob_claims = event_blob_claims(&event)?;
            Ok((event, blob_claims))
        });
        match prepared {
            Ok((event, blob_claims)) => {
                pass1.push((
                    idx,
                    Pass1Item::Prepared {
                        event: Box::new(event),
                        blob_claims,
                        now,
                    },
                ));
            }
            Err(err) => {
                pass1.push((idx, Pass1Item::Error(err)));
            }
        }
    }

    // Pass 2a: collect candidate blob IDs only for items that survive DB and
    // tentative intra-batch dedupe and `stop_at_first_failure` (OP-4, OP-5).
    let any_blob_claims = pass1.iter().any(|(_, entry)| {
        matches!(
            entry,
            Pass1Item::Prepared { blob_claims, .. } if !blob_claims.is_empty()
        )
    });
    let mut fetched_blob_ids: HashSet<String> = HashSet::new();
    let mut stored_blobs: HashMap<String, BlobRecord> = HashMap::new();
    if any_blob_claims {
        let mut tentative_watermarks = watermarks.clone();
        let mut tentative_keys = recorded_keys.clone();
        let mut tentative_failed = false;
        let mut candidate_blob_ids: Vec<String> = Vec::new();
        for (idx, entry) in &pass1 {
            if stop_at_first_failure && tentative_failed {
                break;
            }
            let dedupe = items.get(*idx).and_then(|item| item.dedupe.as_ref());
            let is_redelivery = match dedupe {
                Some(ExternalEventBatchDedupe::Watermark {
                    partition_key,
                    sequence,
                }) => tentative_watermarks
                    .get(partition_key)
                    .is_some_and(|w| *sequence <= *w),
                Some(ExternalEventBatchDedupe::Key(key)) => tentative_keys.contains_key(key),
                None => false,
            };
            if is_redelivery {
                continue;
            }
            match entry {
                Pass1Item::DbRedelivered { .. } => continue,
                Pass1Item::Error(_) => {
                    tentative_failed = true;
                }
                Pass1Item::Prepared { blob_claims, .. } => {
                    for claim in blob_claims {
                        candidate_blob_ids.push(claim.reference.id.clone());
                    }
                    match dedupe {
                        Some(ExternalEventBatchDedupe::Watermark {
                            partition_key,
                            sequence,
                        }) => {
                            tentative_watermarks.insert(partition_key.clone(), *sequence);
                        }
                        Some(ExternalEventBatchDedupe::Key(key)) => {
                            tentative_keys.insert(key.clone(), 0);
                        }
                        None => {}
                    }
                }
            }
        }
        candidate_blob_ids.sort_unstable();
        candidate_blob_ids.dedup();
        if !candidate_blob_ids.is_empty() {
            savepoint.write(tx, None).await?;
            let id_refs: Vec<&str> = candidate_blob_ids.iter().map(String::as_str).collect();
            if stop_at_first_failure {
                // Avoid blocking on a later `NotProcessed` item's locked blob
                // (OP-4) while keeping deterministic `ORDER BY id` locking on
                // uncontended batches. On contention (`55P03`), roll back the
                // sub-savepoint so Pass 2b locks only surviving items in order.
                let mut nowait_sp = tx.begin().await?;
                match fetch_blob_records(
                    &mut nowait_sp,
                    bounded_context_name,
                    &id_refs,
                    BlobLockMode::ShareNoWait,
                )
                .await
                {
                    Ok(rows) => {
                        release_savepoint(nowait_sp).await?;
                        stored_blobs = rows;
                        fetched_blob_ids.extend(candidate_blob_ids);
                    }
                    Err(err) if is_lock_not_available(&err) => {
                        nowait_sp.rollback().await?;
                    }
                    Err(err) => {
                        nowait_sp.rollback().await?;
                        return Err(err);
                    }
                }
            } else {
                stored_blobs =
                    fetch_blob_records(tx, bounded_context_name, &id_refs, BlobLockMode::Share)
                        .await?;
                fetched_blob_ids.extend(candidate_blob_ids);
            }
        }
    }

    // Pass 2b: apply `stop_at_first_failure` BEFORE dedupe (OP-5), enforce
    // intra-batch dedupe before Pass-1/blob errors, validate blobs, and assign
    // gapless sequence numbers only to accepted items.
    let mut outcomes: Vec<Option<crate::error::Result<CreateExternalEventOutcome>>> =
        Vec::with_capacity(pass1.len());
    let mut to_create: Vec<PlannedExternalEvent> = Vec::new();
    let mut cursors_to_upsert: HashMap<&str, (i64, Timestamp)> = HashMap::new();
    let mut keys_to_insert: Vec<(&str, i64, Timestamp)> = Vec::new();
    let mut next_seq = locked_highest;
    let mut failed = false;

    for (idx, entry) in pass1 {
        if failed && stop_at_first_failure {
            outcomes.push(Some(Err(crate::error::Error::NotProcessed)));
            continue;
        }
        let dedupe = items.get(idx).and_then(|item| item.dedupe.as_ref());
        match dedupe {
            Some(ExternalEventBatchDedupe::Watermark {
                partition_key,
                sequence,
            }) if watermarks
                .get(partition_key)
                .is_some_and(|w| *sequence <= *w) =>
            {
                outcomes.push(Some(Ok(CreateExternalEventOutcome::Redelivered {
                    sequence: None,
                })));
                continue;
            }
            Some(ExternalEventBatchDedupe::Key(key)) => {
                if let Some(&sequence) = recorded_keys.get(key) {
                    outcomes.push(Some(Ok(CreateExternalEventOutcome::Redelivered {
                        sequence: Some(sequence),
                    })));
                    continue;
                }
            }
            _ => {}
        }
        match entry {
            Pass1Item::DbRedelivered { sequence } => {
                outcomes.push(Some(Ok(CreateExternalEventOutcome::Redelivered {
                    sequence,
                })));
            }
            Pass1Item::Error(err) => {
                failed = true;
                outcomes.push(Some(Err(err)));
            }
            Pass1Item::Prepared {
                mut event,
                mut blob_claims,
                now,
            } => {
                if !blob_claims.is_empty() {
                    let mut missing_ids: Vec<&str> = blob_claims
                        .iter()
                        .map(|c| c.reference.id.as_str())
                        .filter(|id| !fetched_blob_ids.contains(*id))
                        .collect();
                    if !missing_ids.is_empty() {
                        missing_ids.sort_unstable();
                        missing_ids.dedup();
                        savepoint.write(tx, None).await?;
                        let extra = fetch_blob_records(
                            tx,
                            bounded_context_name,
                            &missing_ids,
                            BlobLockMode::Share,
                        )
                        .await?;
                        stored_blobs.extend(extra);
                        for id in missing_ids {
                            fetched_blob_ids.insert(id.to_string());
                        }
                    }
                    let mut refused = None;
                    for claim in &blob_claims {
                        if let Some(reason) = claim_refusal(claim, &stored_blobs) {
                            refused = Some(crate::event_store::Error::BlobReferenceInvalid {
                                field: claim.field.clone(),
                                reason: reason.to_string(),
                            });
                            break;
                        }
                    }
                    if let Some(err) = refused {
                        failed = true;
                        outcomes.push(Some(Err(err.into())));
                        continue;
                    }
                }
                next_seq += 1;
                event.sequence = next_seq;
                for claim in &mut blob_claims {
                    claim.event_sequence = Some(next_seq);
                }
                let encryption_key_ids = encryption_key_ids(&event.encryption_keys, resolved);
                match dedupe {
                    Some(ExternalEventBatchDedupe::Watermark {
                        partition_key,
                        sequence,
                    }) => {
                        watermarks.insert(partition_key.clone(), *sequence);
                        cursors_to_upsert.insert(partition_key.as_str(), (*sequence, now));
                    }
                    Some(ExternalEventBatchDedupe::Key(key)) => {
                        recorded_keys.insert(key.clone(), next_seq);
                        keys_to_insert.push((key.as_str(), next_seq, now));
                    }
                    None => {}
                }
                let outcome_index = outcomes.len();
                outcomes.push(None);
                to_create.push(PlannedExternalEvent {
                    outcome_index,
                    event,
                    blob_claims,
                    encryption_key_ids,
                });
            }
        }
    }

    if !to_create.is_empty() {
        let created_count = to_create.len() as i64;
        savepoint
            .write(
                tx,
                Some(format!(
                    "UPDATE {schema}.sequence SET next_value = next_value + {created_count}"
                )),
            )
            .await?;

        let mut sequences = Vec::with_capacity(to_create.len());
        let mut event_type_names = Vec::with_capacity(to_create.len());
        let mut payloads = Vec::with_capacity(to_create.len());
        let mut metadata_types = Vec::with_capacity(to_create.len());
        let mut metadata_versions = Vec::with_capacity(to_create.len());
        let mut client_ids = Vec::with_capacity(to_create.len());
        let mut created_ats = Vec::with_capacity(to_create.len());
        let mut correlation_ids = Vec::with_capacity(to_create.len());
        let mut causation_ids = Vec::with_capacity(to_create.len());
        let mut tags_json = Vec::with_capacity(to_create.len());
        let mut source_contents = Vec::with_capacity(to_create.len());
        let mut source_contexts = Vec::with_capacity(to_create.len());
        for planned in &to_create {
            let e = planned.event.as_ref();
            sequences.push(e.sequence);
            event_type_names.push(e.event_type.name.as_str());
            payloads.push(e.payload.as_str());
            metadata_types.push(e.metadata.r#type.as_str());
            metadata_versions.push(e.metadata.version);
            client_ids.push(e.metadata.client_id.as_str());
            created_ats.push(e.metadata.created_at.to_sqlx());
            correlation_ids.push(e.metadata.correlation_id.as_deref());
            causation_ids.push(e.metadata.causation_id.as_deref());
            tags_json.push(
                serde_json::to_string(&e.tags).map_err(|err| {
                    crate::event_store::Error::PayloadDecodeFailed(err.to_string())
                })?,
            );
            match &e.origin {
                EventOrigin::ExternalTriggered {
                    source_content,
                    source_context,
                } => {
                    source_contents.push(Some(source_content.as_str()));
                    source_contexts.push(source_context.as_deref());
                }
                _ => {
                    return Err(crate::error::Error::Unsupported {
                        what: "EventOrigin",
                    });
                }
            }
        }
        sqlx::query(sqlx::AssertSqlSafe(format!(
            "INSERT INTO {schema}.events (sequence, event_type_name, payload, metadata_type, \
             metadata_version, metadata_client_id, metadata_created_at, metadata_correlation_id, \
             metadata_causation_id, tags, origin_kind, origin_source_content, \
             origin_source_context, origin_command_id) \
             SELECT sequence, event_type_name, payload, metadata_type, metadata_version, \
                    client_id, created_at, correlation_id, causation_id, tags::jsonb, \
                    'external_triggered', source_content, source_context, NULL \
             FROM unnest($1::bigint[], $2::text[], $3::text[], $4::text[], $5::bigint[], \
                         $6::text[], $7::timestamptz[], $8::text[], $9::text[], $10::text[], \
                         $11::text[], $12::text[]) \
                  AS u(sequence, event_type_name, payload, metadata_type, metadata_version, \
                       client_id, created_at, correlation_id, causation_id, tags, \
                       source_content, source_context)"
        )))
        .bind(&sequences)
        .bind(&event_type_names)
        .bind(&payloads)
        .bind(&metadata_types)
        .bind(&metadata_versions)
        .bind(&client_ids)
        .bind(&created_ats)
        .bind(&correlation_ids)
        .bind(&causation_ids)
        .bind(&tags_json)
        .bind(&source_contents)
        .bind(&source_contexts)
        .execute(&mut **tx)
        .await?;

        let (key_events, event_keys): (Vec<i64>, Vec<i64>) = to_create
            .iter()
            .flat_map(|planned| {
                let seq = planned.event.sequence;
                planned
                    .encryption_key_ids
                    .iter()
                    .map(move |key_id| (seq, *key_id))
            })
            .unzip();
        if !key_events.is_empty() {
            sqlx::query(sqlx::AssertSqlSafe(format!(
                "INSERT INTO {schema}.event_encryption_keys (event_sequence, encryption_key_id) \
                 SELECT * FROM unnest($1::bigint[], $2::bigint[])"
            )))
            .bind(&key_events)
            .bind(&event_keys)
            .execute(&mut **tx)
            .await?;
        }

        // OP-2: stamp each blob reference transition with the creating event's
        // own `metadata.created_at`.
        let stamped_claims: Vec<(&BlobClaim, Option<i64>, Timestamp)> = to_create
            .iter()
            .flat_map(|planned| {
                let ts = planned.event.metadata.created_at;
                planned
                    .blob_claims
                    .iter()
                    .map(move |claim| (claim, None, ts))
            })
            .collect();
        if !stamped_claims.is_empty() {
            record_blob_claims_with_timestamps(tx, bounded_context_name, &stamped_claims).await?;
        }

        if !cursors_to_upsert.is_empty() {
            let mut sorted_cursors: Vec<(&str, i64, Timestamp)> = cursors_to_upsert
                .into_iter()
                .map(|(pk, (seq, ts))| (pk, seq, ts))
                .collect();
            sorted_cursors.sort_unstable_by_key(|(pk, _, _)| *pk);
            let pks: Vec<&str> = sorted_cursors.iter().map(|(pk, _, _)| *pk).collect();
            let seqs: Vec<i64> = sorted_cursors.iter().map(|(_, seq, _)| *seq).collect();
            let updated_ats: Vec<jiff_sqlx::Timestamp> = sorted_cursors
                .iter()
                .map(|(_, _, ts)| ts.to_sqlx())
                .collect();
            sqlx::query(sqlx::AssertSqlSafe(format!(
                "INSERT INTO {schema}.external_message_cursors \
                 (adapter_id, partition_key, last_sequence, updated_at) \
                 SELECT $1, partition_key, last_sequence, updated_at \
                 FROM unnest($2::text[], $3::bigint[], $4::timestamptz[]) \
                      AS u(partition_key, last_sequence, updated_at) \
                 ON CONFLICT (adapter_id, partition_key) \
                 DO UPDATE SET last_sequence = EXCLUDED.last_sequence, \
                               updated_at = EXCLUDED.updated_at"
            )))
            .bind(&adapter.id)
            .bind(&pks)
            .bind(&seqs)
            .bind(&updated_ats)
            .execute(&mut **tx)
            .await?;
        }

        if !keys_to_insert.is_empty() {
            keys_to_insert.sort_unstable_by_key(|(key, _, _)| *key);
            let mkeys: Vec<&str> = keys_to_insert.iter().map(|(key, _, _)| *key).collect();
            let mseqs: Vec<i64> = keys_to_insert.iter().map(|(_, seq, _)| *seq).collect();
            let mcats: Vec<jiff_sqlx::Timestamp> = keys_to_insert
                .iter()
                .map(|(_, _, ts)| ts.to_sqlx())
                .collect();
            sqlx::query(sqlx::AssertSqlSafe(format!(
                "INSERT INTO {schema}.external_message_keys \
                 (adapter_id, message_key, event_sequence, created_at) \
                 SELECT $1, message_key, event_sequence, created_at \
                 FROM unnest($2::text[], $3::bigint[], $4::timestamptz[]) \
                      AS u(message_key, event_sequence, created_at)"
            )))
            .bind(&adapter.id)
            .bind(&mkeys)
            .bind(&mseqs)
            .bind(&mcats)
            .execute(&mut **tx)
            .await?;
        }

        if !sync_projections.is_empty() {
            let events: Vec<&Event> = to_create.iter().map(|p| p.event.as_ref()).collect();
            fold_events_into_sync_projections_in_tx(
                tx,
                bounded_context_name,
                &events,
                projection_dispatcher,
                sync_projections,
            )
            .await?;
        }
    }

    for planned in to_create {
        if let Some(slot) = outcomes.get_mut(planned.outcome_index) {
            *slot = Some(Ok(CreateExternalEventOutcome::Created(planned.event)));
        }
    }
    Ok(outcomes.into_iter().flatten().collect())
}

#[allow(
    clippy::too_many_arguments,
    reason = "delegates from create_and_insert_external_events with the same shared services and inputs"
)]
pub(super) async fn create_and_insert_external_events_impl(
    pool: &Pool,
    projection_dispatcher: &dyn crate::plugin::ProjectionDispatcher,
    broadcaster: &crate::event_store::EventBroadcaster,
    event_cache: &crate::event_cache::EventCache,
    adapter: &ExternalEventToken,
    items: Vec<ExternalEventBatchItem>,
    key_service: Option<&KeyService>,
    blind: &crate::blind::BlindIndex,
    stop_at_first_failure: bool,
) -> Vec<crate::error::Result<CreateExternalEventOutcome>> {
    let bounded_context_name = adapter.event_type.bounded_context.name.clone();
    let schema = schema_ident(&bounded_context_name);

    // Every `requires`, and every encryption key, before the lock - as
    // `create_and_insert_external_event` does for one (§141).
    let mut results: Vec<Option<crate::error::Result<CreateExternalEventOutcome>>> =
        Vec::with_capacity(items.len());
    let mut resolved = HashMap::new();
    let mut generation = None;
    let mut failed = false;
    for item in &items {
        if failed && stop_at_first_failure {
            results.push(Some(Err(crate::error::Error::NotProcessed)));
            continue;
        }
        let checked = crate::event_store::check_create_external_event(
            adapter,
            &item.payload,
            item.correlation_id.as_deref(),
            item.causation_id.as_deref(),
            blind,
        );
        let checked = match checked {
            Ok(_) => {
                resolve_encryption_keys_in(
                    pool,
                    &bounded_context_name,
                    &mut generation,
                    &adapter.event_type.sensitive_fields,
                    &item.payload,
                    key_service,
                    &mut resolved,
                )
                .await
            }
            Err(e) => Err(e),
        };
        failed |= checked.is_err();
        results.push(checked.err().map(Err));
    }
    let active_count = results.iter().filter(|r| r.is_none()).count();
    if active_count == 0 {
        return results.into_iter().flatten().collect();
    }

    let created = async {
        let mut tx = pool.begin().await?;
        // Every item's keys were resolved in one lifetime of the bounded
        // context; a context deleted since fails the batch, before the lock
        // (docs/architecture.md §230).
        if let Some(generation) = &generation {
            lock_expected_generation(&mut tx, &bounded_context_name, generation).await?;
        }
        let (locked_highest, limits) =
            lock_bounded_context_sequence_with_limits(&mut tx, &bounded_context_name).await?;
        let payload_limits = limits.apply(projection_dispatcher.payload_limits());
        // docs/architecture.md §209: tags are derived below, under the lock
        // a rotation holds - of the generation stored now.
        refresh_blind_generations(&mut tx, &bounded_context_name, blind).await?;
        // After the lock - see `create_and_insert_external_event`.
        let sync_projections = sync_projection_names(&mut tx, &bounded_context_name).await?;

        // OP-1: avoid cloning payloads and issuing bulk pre-fetches for a
        // single active item; move it straight through `insert_external_event_in_tx`
        // without an inner savepoint (commit only on `Created`).
        if active_count == 1 {
            let Some(item) = items
                .into_iter()
                .zip(&results)
                .find_map(|(item, res)| res.is_none().then_some(item))
            else {
                return Ok::<_, crate::error::Error>(Vec::new());
            };
            let now = Timestamp::now();
            let dedupe = item.dedupe.clone();
            let outcome = insert_external_event_in_tx(
                &mut tx,
                &schema,
                projection_dispatcher,
                adapter,
                item,
                dedupe.as_ref().map(ExternalEventBatchDedupe::as_dedupe),
                now,
                &resolved,
                &sync_projections,
                blind,
                &payload_limits,
            )
            .await;
            if let Ok(CreateExternalEventOutcome::Created(event)) = &outcome {
                commit_and_notify(tx, &[event.as_ref()], broadcaster.instance_id()).await?;
            }
            return Ok(vec![outcome]);
        }

        let mut savepoint = AsSetSavepoint::default();
        let set_result = create_and_insert_external_events_as_set(
            &mut tx,
            &mut savepoint,
            &schema,
            projection_dispatcher,
            adapter,
            &items,
            &results,
            locked_highest,
            &resolved,
            &sync_projections,
            blind,
            &payload_limits,
            stop_at_first_failure,
        )
        .await;
        let outcomes = match set_result {
            Ok(outcomes) => outcomes,
            Err(e) => {
                if savepoint.open {
                    sqlx::query(sqlx::AssertSqlSafe(format!(
                        "ROLLBACK TO SAVEPOINT {AS_SET_SAVEPOINT}"
                    )))
                    .execute(&mut *tx)
                    .await?;
                } else {
                    ensure_leader_tx_usable(&mut tx, &e).await?;
                }
                tracing::debug!(
                    bounded_context = %bounded_context_name,
                    batch_size = active_count,
                    error = %e,
                    "external event batch not written as a set - replaying it one item at a time"
                );
                let mut outcomes = Vec::with_capacity(active_count);
                let mut failed = false;
                for (item, result) in items.into_iter().zip(&results) {
                    if result.is_some() {
                        continue;
                    }
                    if failed && stop_at_first_failure {
                        outcomes.push(Err(crate::error::Error::NotProcessed));
                        continue;
                    }
                    // Each item its own time, as if sent alone.
                    let now = Timestamp::now();
                    let dedupe = item.dedupe.clone();
                    let mut item_savepoint = tx.begin().await?;
                    let outcome = insert_external_event_in_tx(
                        &mut item_savepoint,
                        &schema,
                        projection_dispatcher,
                        adapter,
                        item,
                        dedupe.as_ref().map(ExternalEventBatchDedupe::as_dedupe),
                        now,
                        &resolved,
                        &sync_projections,
                        blind,
                        &payload_limits,
                    )
                    .await;
                    match &outcome {
                        Ok(CreateExternalEventOutcome::Created(_)) => {
                            release_savepoint(item_savepoint).await?
                        }
                        // A redelivery wrote nothing; a failure is undone alone.
                        // Awaited, not left to `Drop`: the next item reuses the
                        // connection.
                        _ => item_savepoint.rollback().await?,
                    }
                    failed |= outcome.is_err();
                    outcomes.push(outcome);
                }
                outcomes
            }
        };
        let events: Vec<&Event> = outcomes
            .iter()
            .filter_map(|outcome| match outcome {
                Ok(CreateExternalEventOutcome::Created(event)) => Some(event.as_ref()),
                _ => None,
            })
            .collect();
        commit_and_notify(tx, &events, broadcaster.instance_id()).await?;
        Ok::<_, crate::error::Error>(outcomes)
    }
    .await;

    match created {
        Ok(outcomes) => {
            let events: Vec<&Event> = outcomes
                .iter()
                .filter_map(|outcome| match outcome {
                    Ok(CreateExternalEventOutcome::Created(event)) => Some(event.as_ref()),
                    _ => None,
                })
                .collect();
            for event in &events {
                broadcaster.publish(event);
                record_event_appended(event);
            }
            event_cache.append_batch(&events).await;
            let mut outcomes = outcomes.into_iter();
            results
                .into_iter()
                .map(|result| {
                    result.unwrap_or_else(|| outcomes.next().expect("one outcome per item"))
                })
                .collect()
        }
        // Nothing in the transaction committed: every item that reached
        // it gets the failure. `Error` isn't `Clone`.
        Err(e) => results
            .into_iter()
            .map(|result| result.unwrap_or_else(|| Err(crate::error::Error::batch_failed(&e))))
            .collect(),
    }
}

/// One item of [`create_and_insert_external_events`], on the batch's
/// transaction (a savepoint of it), which already holds the sequence lock:
/// the dedupe check, the sequence number, the event, its insert and sync
/// projections, and the watermark or key - what
/// `create_and_insert_external_event` does for one event under the lock.
#[allow(
    clippy::too_many_arguments,
    reason = "takes the engine's shared services (the pool, dispatchers and the like) as separate borrows, beside the call's own inputs"
)]
pub(super) async fn insert_external_event_in_tx(
    tx: &mut Transaction<'_, Postgres>,
    schema: &str,
    projection_dispatcher: &dyn crate::plugin::ProjectionDispatcher,
    adapter: &ExternalEventToken,
    item: ExternalEventBatchItem,
    dedupe: Option<ExternalEventDedupe<'_>>,
    now: Timestamp,
    resolved: &HashMap<(String, String), (EncryptionKey, i64, DataKey)>,
    sync_projections: &[String],
    blind: &crate::blind::BlindIndex,
    payload_limits: &crate::payload_limits::PayloadLimits,
) -> crate::error::Result<CreateExternalEventOutcome> {
    match &dedupe {
        Some(ExternalEventDedupe::Watermark(cursor)) => {
            let watermark =
                highest_dedupe_sequence(&mut **tx, schema, &adapter.id, cursor.partition_key)
                    .await?;
            if watermark.is_some_and(|w| cursor.sequence <= w) {
                return Ok(CreateExternalEventOutcome::Redelivered { sequence: None });
            }
        }
        Some(ExternalEventDedupe::Key(key)) => {
            if let Some(sequence) =
                recorded_external_event(&mut **tx, schema, &adapter.id, key).await?
            {
                return Ok(CreateExternalEventOutcome::Redelivered {
                    sequence: Some(sequence),
                });
            }
        }
        None => {}
    }

    let next_seq = next_sequence(&mut **tx, &adapter.event_type.bounded_context.name).await?;
    let event = crate::event_store::create_external_event(
        adapter,
        item.payload,
        item.source_content,
        item.source_context,
        item.correlation_id,
        item.causation_id,
        next_seq,
        now,
        |subject_key, subject_value| resolve_key_from(resolved, subject_key, subject_value),
        blind,
    )?;
    // Refused alone: the savepoint takes the sequence number back
    // (docs/architecture.md §238, §239).
    payload_limits.check_event(&event)?;
    let blob_claims = event_blob_claims(&event)?;
    let schema_name = &adapter.event_type.bounded_context.name;
    check_blob_claims(tx, schema_name, &blob_claims).await?;
    let encryption_key_ids = encryption_key_ids(&event.encryption_keys, resolved);
    insert_event_and_update_sync_projections_in_tx(
        tx,
        &event,
        None,
        projection_dispatcher,
        &encryption_key_ids,
        sync_projections,
    )
    .await?;
    record_blob_claims(tx, schema_name, &blob_claims, None, now).await?;
    match &dedupe {
        Some(ExternalEventDedupe::Watermark(cursor)) => {
            advance_dedupe_watermark(
                &mut **tx,
                schema,
                &adapter.id,
                cursor.partition_key,
                cursor.sequence,
                now,
            )
            .await?;
        }
        Some(ExternalEventDedupe::Key(key)) => {
            record_external_message_key(&mut **tx, schema, &adapter.id, key, event.sequence, now)
                .await?;
        }
        None => {}
    }
    Ok(CreateExternalEventOutcome::Created(Box::new(event)))
}
