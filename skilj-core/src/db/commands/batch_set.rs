//! Optimistic set-write path for command batches, intra-batch event indexing,
//! and batched sync-projection folding (docs/architecture.md §196, §276, §277).

use super::*;
use crate::event_store::Event;
use crate::shared::{QueryItem, Tag};
use std::collections::{HashMap, HashSet};

/// Where a batch's time under the lock went, for `commit_command_batch`'s
/// one timing line per batch (issue #32, round four).
#[derive(Default)]
pub(in crate::db) struct BatchPhaseTiming {
    /// Whether the batch was written as a set (docs/architecture.md §196)
    /// rather than one command at a time.
    pub(super) as_set: bool,
    pub(super) decide: std::time::Duration,
    pub(super) sequence: std::time::Duration,
    pub(super) persist: std::time::Duration,
}

/// The savepoint the set path writes under, so a failed write rolls back
/// to before it and the batch is replayed one command at a time.
pub(in crate::db) const AS_SET_SAVEPOINT: &str = "skilj_batch_as_set";

/// Fails the batch when a command's `Err` left the leader's transaction
/// aborted (`decide_command_in_tx`'s reads run on it directly, outside any
/// savepoint). An aborted transaction refuses every statement, so a
/// trivial one tells the two apart; it only runs on an error path, never
/// for a batch where every command decides cleanly.
///
/// Returning `Err` here matters because Postgres turns a `COMMIT` of an
/// aborted transaction into a `ROLLBACK` without an error, and sqlx's
/// `commit()` does not look at the reply: the batch would be reported
/// committed with nothing written.
pub(in crate::db) async fn ensure_leader_tx_usable(
    tx: &mut sqlx::PgConnection,
    cause: &crate::error::Error,
) -> crate::error::Result<()> {
    match sqlx::raw_sql("SELECT 1").execute(&mut *tx).await {
        Ok(_) => Ok(()),
        Err(probe) => {
            tracing::warn!(
                error = %cause,
                probe_error = %probe,
                "command batch: a command's failure aborted the shared transaction - failing the batch"
            );
            Err(crate::error::Error::batch_failed(cause))
        }
    }
}

/// Whether the set path has opened [`AS_SET_SAVEPOINT`] yet. It is opened
/// with the first write, in the same round trip, and never released:
/// `COMMIT` keeps what was written under it, and a batch that writes
/// nothing - every command rejected or deduplicated - never opens it
/// (docs/architecture.md §196).
#[derive(Default)]
pub(in crate::db) struct AsSetSavepoint {
    pub(in crate::db) open: bool,
}

impl AsSetSavepoint {
    /// `statement` - a plain statement with no parameters, or none - run in
    /// the same round trip as opening the savepoint, if it isn't open yet.
    pub(in crate::db) async fn write(
        &mut self,
        tx: &mut Transaction<'_, Postgres>,
        statement: Option<String>,
    ) -> crate::error::Result<()> {
        let sql = match (self.open, statement) {
            (true, None) => return Ok(()),
            (true, Some(statement)) => statement,
            (false, None) => format!("SAVEPOINT {AS_SET_SAVEPOINT}"),
            (false, Some(statement)) => format!("SAVEPOINT {AS_SET_SAVEPOINT}; {statement}"),
        };
        sqlx::raw_sql(sqlx::AssertSqlSafe(sql))
            .execute(&mut **tx)
            .await?;
        self.open = true;
        Ok(())
    }
}

/// One accepted command of a batch written as a set, built in memory
/// before anything is written (docs/architecture.md §196).
pub(in crate::db) struct PlannedCommand {
    /// Its position in the batch, where its result goes.
    pub(super) index: usize,
    pub(super) command: Command,
    pub(super) events: Vec<Event>,
    pub(super) command_key_ids: Vec<i64>,
    pub(super) event_key_ids: Vec<Vec<i64>>,
    pub(super) idempotency_key: Option<String>,
    pub(super) now: Timestamp,
    /// Its blob references, already checked (docs/architecture.md §239).
    pub(super) blob_claims: Vec<BlobClaim>,
}

/// Inverted index over events planned earlier in the same set-write batch,
/// pointing into `planned: &[PlannedCommand]` by `(planned_idx, event_idx)` so
/// later commands match deltas and stances without cloning events or scanning
/// unrelated tags in `O(B^2)` (docs/architecture.md §277).
#[derive(Default)]
pub(in crate::db) struct ExtraEventIndex {
    by_tag: HashMap<Tag, Vec<(usize, usize)>>,
    by_event_type: HashMap<String, Vec<(usize, usize)>>,
    by_sequence: HashMap<i64, (usize, usize)>,
}

impl ExtraEventIndex {
    pub(super) fn push(&mut self, planned_idx: usize, event_idx: usize, event: &Event) {
        let slot = (planned_idx, event_idx);
        self.by_sequence.insert(event.sequence, slot);
        self.by_event_type
            .entry(event.event_type.name.clone())
            .or_default()
            .push(slot);
        for tag in &event.tags {
            let list = self.by_tag.entry(tag.clone()).or_default();
            if list.last() != Some(&slot) {
                list.push(slot);
            }
        }
    }
}

/// Events produced by earlier commands in the same batch, either as an
/// indexed view into [`PlannedCommand`] entries or a plain slice for the
/// per-command fallback and single-command paths.
#[derive(Clone, Copy)]
pub(in crate::db) enum ExtraCommittedEvents<'a> {
    Empty,
    Slice(&'a [Event]),
    Indexed {
        planned: &'a [PlannedCommand],
        index: &'a ExtraEventIndex,
    },
}

impl<'a> ExtraCommittedEvents<'a> {
    pub(super) fn matching_after(&self, query: &[QueryItem], covered: i64) -> Vec<Event> {
        match self {
            ExtraCommittedEvents::Empty => Vec::new(),
            ExtraCommittedEvents::Slice(events) => events
                .iter()
                .filter(|e| e.sequence > covered && crate::event_store::query_matches(query, e))
                .cloned()
                .collect(),
            ExtraCommittedEvents::Indexed { planned, index } => {
                let mut slots: Vec<(usize, usize)> = Vec::new();
                for item in query {
                    if item.event_types.is_empty() && item.tags.is_empty() {
                        continue;
                    }
                    if !item.tags.is_empty() {
                        let Some(shortest) = item
                            .tags
                            .iter()
                            .map(|tag| index.by_tag.get(tag).map_or(&[][..], Vec::as_slice))
                            .min_by_key(|list| list.len())
                        else {
                            continue;
                        };
                        for &(pi, ei) in shortest {
                            if let Some(event) = planned.get(pi).and_then(|p| p.events.get(ei)) {
                                if event.sequence > covered && item.matches(event) {
                                    slots.push((pi, ei));
                                }
                            }
                        }
                    } else {
                        for event_type in &item.event_types {
                            if let Some(list) = index.by_event_type.get(event_type) {
                                for &(pi, ei) in list {
                                    if let Some(event) =
                                        planned.get(pi).and_then(|p| p.events.get(ei))
                                    {
                                        if event.sequence > covered && item.matches(event) {
                                            slots.push((pi, ei));
                                        }
                                    }
                                }
                            }
                        }
                    }
                }
                slots.sort_unstable();
                slots.dedup();
                let mut events: Vec<Event> = slots
                    .into_iter()
                    .filter_map(|(pi, ei)| planned.get(pi).and_then(|p| p.events.get(ei)).cloned())
                    .collect();
                events.sort_by_key(|e| e.sequence);
                events
            }
        }
    }

    pub(super) fn is_retracted(&self, position_tag: &str) -> bool {
        use crate::retraction::{RETRACTED_EVENT_TYPE, RETRACTS_TAG_KEY};
        match self {
            ExtraCommittedEvents::Empty => false,
            ExtraCommittedEvents::Slice(events) => events.iter().any(|event| {
                event.event_type.name == RETRACTED_EVENT_TYPE
                    && event.tags.iter().any(|tag| {
                        tag.key == RETRACTS_TAG_KEY && tag.value.as_deref() == Some(position_tag)
                    })
            }),
            ExtraCommittedEvents::Indexed { planned, index } => {
                let tag = Tag {
                    key: RETRACTS_TAG_KEY.to_string(),
                    value: Some(position_tag.to_string()),
                };
                index.by_tag.get(&tag).is_some_and(|slots| {
                    slots.iter().any(|&(pi, ei)| {
                        planned
                            .get(pi)
                            .and_then(|p| p.events.get(ei))
                            .is_some_and(|event| event.event_type.name == RETRACTED_EVENT_TYPE)
                    })
                })
            }
        }
    }

    pub(super) fn latest_doubt_is_open(&self, position_tag: &str) -> Option<bool> {
        use crate::retraction::{DOUBTED_EVENT_TYPE, DOUBTS_TAG_KEY};
        match self {
            ExtraCommittedEvents::Empty => None,
            ExtraCommittedEvents::Slice(events) => events
                .iter()
                .rev()
                .find(|event| {
                    event.tags.iter().any(|tag| {
                        tag.key == DOUBTS_TAG_KEY && tag.value.as_deref() == Some(position_tag)
                    })
                })
                .map(|event| event.event_type.name == DOUBTED_EVENT_TYPE),
            ExtraCommittedEvents::Indexed { planned, index } => {
                let tag = Tag {
                    key: DOUBTS_TAG_KEY.to_string(),
                    value: Some(position_tag.to_string()),
                };
                index
                    .by_tag
                    .get(&tag)
                    .and_then(|slots| slots.last())
                    .and_then(|&(pi, ei)| planned.get(pi).and_then(|p| p.events.get(ei)))
                    .map(|event| event.event_type.name == DOUBTED_EVENT_TYPE)
            }
        }
    }

    pub(super) fn find_by_sequence(&self, position: i64) -> Option<(String, Vec<Tag>)> {
        match self {
            ExtraCommittedEvents::Empty => None,
            ExtraCommittedEvents::Slice(events) => events
                .iter()
                .find(|event| event.sequence == position)
                .map(|event| (event.event_type.name.clone(), event.tags.clone())),
            ExtraCommittedEvents::Indexed { planned, index } => index
                .by_sequence
                .get(&position)
                .and_then(|&(pi, ei)| planned.get(pi).and_then(|p| p.events.get(ei)))
                .map(|event| (event.event_type.name.clone(), event.tags.clone())),
        }
    }
}

/// Whether `item`'s keys were resolved in another lifetime of the bounded
/// context than `generation`, the one the batch holds locked: a command
/// prepared before its bounded context was deleted and created again
/// under the same name (docs/architecture.md §230).
pub(super) fn stale_generation(item: &BatchedCommand, generation: &ContextGeneration) -> bool {
    item.generation
        .as_ref()
        .is_some_and(|prepared| prepared != generation)
}

fn resolve_key_ids(
    used: &[EncryptionKey],
    base: &HashMap<(String, String), (EncryptionKey, i64, DataKey)>,
    extra: &HashMap<(String, String), (EncryptionKey, i64, DataKey)>,
) -> crate::error::Result<Vec<i64>> {
    if extra.is_empty() {
        return Ok(encryption_key_ids(used, base));
    }
    used.iter()
        .map(|k| {
            let key = (k.subject_key.clone(), k.subject_value.clone());
            base.get(&key)
                .or_else(|| extra.get(&key))
                .map(|entry| entry.1)
                .ok_or_else(|| {
                    crate::event_store::Error::SensitiveHistoryUnavailable {
                        sequence: 0,
                        event_type: format!("{}:{}", key.0, key.1),
                    }
                    .into()
                })
        })
        .collect()
}

/// `commit_command_batch`'s set path (docs/architecture.md §196, §277):
/// pre-fetches stored `idempotency_keys` and candidate `blobs` (`FOR SHARE`),
/// refreshes blind-tag generations at most once under the held sequence lock,
/// decides every command in `batch` in order (indexing earlier planned events
/// in [`ExtraEventIndex`]), and writes every accepted command with a handful
/// of multi-row statements.
///
/// `Err` means the batch couldn't be written this way; the caller rolls
/// back the savepoint `tx` is and replays the batch one command at a time.
/// A command's own failure to decide is not that: it is that command's
/// result, as it would be in the per-command path.
#[allow(
    clippy::too_many_arguments,
    reason = "takes the engine's shared services (the pool, dispatchers and the like) as separate borrows, beside the call's own inputs"
)]
pub(super) async fn write_command_batch_as_set(
    tx: &mut Transaction<'_, Postgres>,
    savepoint: &mut AsSetSavepoint,
    dispatcher: &dyn crate::plugin::CommandDispatcher,
    projection_dispatcher: &dyn crate::plugin::ProjectionDispatcher,
    key_service: Option<&KeyService>,
    batch: &[PreparedBatchCommand],
    locked_highest: i64,
    sync_projections: &[String],
    generation: &ContextGeneration,
    slow: Option<&crate::slow_command::SlowCommandWarnings>,
    payload_limits: &crate::payload_limits::PayloadLimits,
) -> crate::error::Result<(Vec<BatchedCommandResult>, BatchPhaseTiming)> {
    let mut timing = BatchPhaseTiming {
        as_set: true,
        ..BatchPhaseTiming::default()
    };
    let mut results: Vec<Option<BatchedCommandResult>> = Vec::with_capacity(batch.len());
    let mut planned: Vec<PlannedCommand> = Vec::new();
    let mut extra_index = ExtraEventIndex::default();
    let mut highest_assigned = locked_highest;

    let decide_started = std::time::Instant::now();
    let Some(first) = batch.first() else {
        return Ok((Vec::new(), timing));
    };
    let bounded_context_name = &first.command.command_type.bounded_context.name;
    let schema = schema_ident(bounded_context_name);

    // Pre-fetch stored idempotency keys once for all non-stale commands.
    let idemp_triples: Vec<(&str, &str, &str)> = batch
        .iter()
        .filter(|entry| !stale_generation(&entry.command, generation))
        .filter_map(|entry| {
            let item = &entry.command;
            item.idempotency_key.as_deref().map(|key| {
                (
                    item.command_type.name.as_str(),
                    item.client_id.as_str(),
                    key,
                )
            })
        })
        .collect();
    let mut claimed: BatchIdempotencyKeys =
        match lookup_idempotency_keys(&mut **tx, &schema, &idemp_triples).await {
            Ok(map) => map,
            Err(e) => {
                ensure_leader_tx_usable(tx, &e).await?;
                return Err(e);
            }
        };

    let blind_index = dispatcher.blind_index();
    let declares_blind = blind_index.declares_any(bounded_context_name);
    // Parse each command's payload JSON at most once across blob claims,
    // blind rotation recheck, missing query derivation, encryption subjects,
    // and process_command_at_boundary_parsed.
    let mut parsed_payloads: Vec<Option<serde_json::Value>> = Vec::with_capacity(batch.len());

    // Pre-fetch candidate blob records `FOR SHARE` across all non-stale,
    // non-DB-deduplicated commands (0 queries when no command/event claims blobs).
    let mut candidate_blob_ids: Vec<String> = Vec::new();
    for entry in batch {
        let item = &entry.command;
        if stale_generation(item, generation) {
            parsed_payloads.push(None);
            continue;
        }
        if let Some(key) = item.idempotency_key.as_deref() {
            if claimed.contains_key(&(
                item.command_type.name.clone(),
                item.client_id.clone(),
                key.to_string(),
            )) {
                parsed_payloads.push(None);
                continue;
            }
        }
        let needs_parse = !item.command_type.blob_fields.is_empty()
            || declares_blind
            || !item.command_type.sensitive_fields.is_empty()
            || !item.command_type.tag_mappings.is_empty()
            || entry.consistency_query.is_none();
        let parsed = if needs_parse {
            serde_json::from_str::<serde_json::Value>(&item.payload).ok()
        } else {
            None
        };
        if !item.command_type.blob_fields.is_empty() {
            if let Some(parsed_ref) = parsed.as_ref() {
                for claim in claims_from_value(&item.command_type.blob_fields, parsed_ref) {
                    candidate_blob_ids.push(claim.reference.id);
                }
            }
        }
        parsed_payloads.push(parsed);
        if let crate::shared::CommandDecision::Accepted { events } = &item.initial_decision {
            for spec in events {
                if let Some(et) = item.event_types_by_name.get(&spec.event_type) {
                    if !et.blob_fields.is_empty() {
                        for claim in claims_from_value(&et.blob_fields, &spec.payload) {
                            candidate_blob_ids.push(claim.reference.id);
                        }
                    }
                }
            }
        }
    }
    candidate_blob_ids.sort_unstable();
    candidate_blob_ids.dedup();
    let mut fetched_blob_ids: HashSet<String> = HashSet::new();
    let mut stored_blobs: HashMap<String, BlobRecord> = HashMap::new();
    if !candidate_blob_ids.is_empty() {
        savepoint.write(tx, None).await?;
        let id_refs: Vec<&str> = candidate_blob_ids.iter().map(String::as_str).collect();
        stored_blobs =
            fetch_blob_records(tx, bounded_context_name, &id_refs, BlobLockMode::Share).await?;
        fetched_blob_ids.extend(candidate_blob_ids);
    }

    let batch_delta = match batch_recheck_delta(tx, dispatcher, batch, locked_highest).await {
        Ok(delta) => delta,
        Err(e) => {
            ensure_leader_tx_usable(tx, &e).await?;
            return Err(e);
        }
    };
    let mut blind_refreshed = false;

    for (index, entry) in batch.iter().enumerate() {
        let item = &entry.command;
        let parsed_payload = parsed_payloads.get(index).and_then(Option::as_ref);
        // Prepared for a bounded context deleted since: refused alone,
        // before it is decided or takes a sequence number.
        if stale_generation(item, generation) {
            results.push(Some(Err(crate::error::Error::row_not_found())));
            continue;
        }
        // Short-circuit DB-deduplicated and intra-batch deduplicated commands
        // before cloning `initial_decision` or `event_types_by_name`, or
        // refreshing blind generations.
        if let Some(key) = item.idempotency_key.as_deref() {
            if let Some(triggered_event_sequences) = claimed.get(&(
                item.command_type.name.clone(),
                item.client_id.clone(),
                key.to_string(),
            )) {
                results.push(Some(Ok(SubmitCommandOutcome::Deduplicated {
                    triggered_event_sequences: triggered_event_sequences.clone(),
                })));
                continue;
            }
        }
        if declares_blind && !blind_refreshed {
            if let Err(e) =
                refresh_blind_generations(&mut *tx, bounded_context_name, &blind_index).await
            {
                ensure_leader_tx_usable(tx, &e).await?;
                return Err(e);
            }
            blind_refreshed = true;
        }
        let context = crate::plugin::DecisionContext::at(item.now);
        let extra_events = ExtraCommittedEvents::Indexed {
            planned: &planned,
            index: &extra_index,
        };
        let decided = decide_command_in_tx(
            tx,
            dispatcher,
            &item.command_type,
            &item.payload,
            parsed_payload,
            entry.consistency_query.as_deref(),
            &item.client_id,
            &item.bounded_context_events,
            &item.consistency_tags,
            &item.matching_events,
            item.initial_decision.clone(),
            item.snapshot.as_ref().map(|s| SnapshotContext {
                state_json: &s.state_json,
                as_of_sequence: s.as_of_sequence,
            }),
            &item.snapshot_states,
            item.idempotency_key.as_deref(),
            locked_highest,
            extra_events,
            item.event_types_by_name.clone(),
            item.covered_through,
            Some(&claimed),
            Some(batch_delta.as_deref().unwrap_or(&[])),
            slow,
            &context,
            false,
        )
        .await;
        let AcceptedDecision {
            event_specs,
            consistency_boundary,
            consistency_query,
            event_types_by_name,
            blind,
            stance_tags,
        } = match decided {
            Ok(DecideOutcome::Terminal(outcome)) => {
                results.push(Some(Ok(outcome)));
                continue;
            }
            Ok(DecideOutcome::Accepted(decided)) => decided,
            Err(e) => {
                ensure_leader_tx_usable(tx, &e).await?;
                results.push(Some(Err(e)));
                continue;
            }
        };

        let mut extra_resolved: HashMap<(String, String), (EncryptionKey, i64, DataKey)> =
            HashMap::new();
        let needed_subjects = match missing_encryption_subjects(
            &item.command_type,
            &item.payload,
            parsed_payload,
            &event_specs,
            &event_types_by_name,
            &item.resolved,
        ) {
            Ok(subjects) => subjects,
            Err(error) => {
                results.push(Some(Err(error)));
                continue;
            }
        };
        if !needed_subjects.is_empty() {
            savepoint.write(tx, None).await?;
            provision_encryption_subjects(
                tx,
                &item.command_type,
                needed_subjects,
                &mut extra_resolved,
                Some(generation),
                key_service,
            )
            .await?;
        }

        let command_id = match crate::shared::try_generate_token_id() {
            Ok(id) => id,
            Err(error) => {
                results.push(Some(Err(error.into())));
                continue;
            }
        };
        let mut assigned = highest_assigned;
        let processed = crate::event_store::process_command_at_boundary_parsed(
            command_id,
            &item.command_type,
            &item.payload,
            parsed_payload,
            &item.client_id,
            item.correlation_id.as_deref(),
            item.causation_id.as_deref(),
            consistency_query,
            consistency_boundary,
            crate::shared::CommandDecision::Accepted {
                events: event_specs,
            },
            |name| event_types_by_name.get(name).cloned(),
            || {
                assigned += 1;
                assigned
            },
            item.now,
            |subject_key, subject_value| {
                let lookup_key = (subject_key.to_string(), subject_value.to_string());
                let (key, _, data_key) = item
                    .resolved
                    .get(&lookup_key)
                    .or_else(|| extra_resolved.get(&lookup_key))
                    .expect(
                        "provision_missing_encryption_keys resolved every subject \
                         sensitive_field_subjects named",
                    );
                (key.clone(), data_key.clone())
            },
            &blind,
        );
        let mut result = match processed {
            Ok(result) => result,
            Err(e) => {
                results.push(Some(Err(e)));
                continue;
            }
        };
        apply_stance_tags(&mut result.events, stance_tags);
        // Refused alone, before its sequence numbers are taken
        // (docs/architecture.md §238).
        if let Err(e) = payload_limits.check_command(&result.command, &result.events) {
            results.push(Some(Err(e)));
            continue;
        }
        // Checked against the pre-fetched `FOR SHARE` snapshot (fetching any
        // newly-introduced redispatch/unwarmed blob IDs on demand). Refused
        // alone before advancing `highest_assigned`, `claimed`, `extra_index`,
        // or `planned` (docs/architecture.md §239, §277).
        let blob_claims = match command_blob_claims(&result.command, &result.events) {
            Ok(claims) => claims,
            Err(e) => {
                results.push(Some(Err(e)));
                continue;
            }
        };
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
                    &item.command_type.bounded_context.name,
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
                results.push(Some(Err(err.into())));
                continue;
            }
        }
        highest_assigned = assigned;

        if let Some(key) = &item.idempotency_key {
            claimed.insert(
                (
                    item.command_type.name.clone(),
                    item.client_id.clone(),
                    key.clone(),
                ),
                result.events.iter().map(|e| e.sequence).collect(),
            );
        }
        let planned_idx = planned.len();
        for (event_idx, event) in result.events.iter().enumerate() {
            extra_index.push(planned_idx, event_idx, event);
        }
        results.push(None);
        let command_key_ids = resolve_key_ids(
            &result.command.encryption_keys,
            &item.resolved,
            &extra_resolved,
        )?;
        let event_key_ids = result
            .events
            .iter()
            .map(|event| resolve_key_ids(&event.encryption_keys, &item.resolved, &extra_resolved))
            .collect::<crate::error::Result<Vec<_>>>()?;
        planned.push(PlannedCommand {
            index,
            command_key_ids,
            event_key_ids,
            command: result.command,
            events: result.events,
            idempotency_key: item.idempotency_key.clone(),
            now: item.now,
            blob_claims,
        });
    }
    timing.decide = decide_started.elapsed();

    let persist_started = std::time::Instant::now();
    write_planned_commands(
        tx,
        savepoint,
        bounded_context_name,
        &planned,
        highest_assigned - locked_highest,
        projection_dispatcher,
        sync_projections,
    )
    .await?;
    timing.persist = persist_started.elapsed();

    for planned in planned {
        COMMANDS_PROCESSED.add(
            1,
            &[
                KeyValue::new(
                    "bounded_context",
                    planned.command.bounded_context.name.clone(),
                ),
                KeyValue::new("command_type", planned.command.command_type.name.clone()),
                KeyValue::new("outcome", "accepted"),
            ],
        );
        if let Some(slot) = results.get_mut(planned.index) {
            *slot = Some(Ok(SubmitCommandOutcome::Accepted {
                command: Box::new(planned.command),
                events: planned.events,
            }));
        }
    }
    Ok((
        results
            .into_iter()
            .map(|result| result.expect("every accepted command was written above"))
            .collect(),
        timing,
    ))
}

/// Writes every command `write_command_batch_as_set` planned: the
/// sequence, then one multi-row `INSERT` each for the commands, their
/// events, both encryption-key link tables and the idempotency keys,
/// then the sync projections, event by event in sequence order. A few
/// round trips per batch, where the per-command path makes several per
/// command (docs/architecture.md §196).
pub(super) async fn write_planned_commands(
    tx: &mut Transaction<'_, Postgres>,
    savepoint: &mut AsSetSavepoint,
    bounded_context: &str,
    planned: &[PlannedCommand],
    sequences_used: i64,
    projection_dispatcher: &dyn crate::plugin::ProjectionDispatcher,
    sync_projections: &[String],
) -> crate::error::Result<()> {
    if planned.is_empty() {
        return Ok(());
    }
    let schema = schema_ident(bounded_context);
    // The savepoint opens in the same round trip as the first write. A
    // plain statement for that, so `sequences_used` - a count this
    // function computed, never caller input - is inlined.
    savepoint
        .write(
            tx,
            (sequences_used > 0).then(|| {
                format!("UPDATE {schema}.sequence SET next_value = next_value + {sequences_used}")
            }),
        )
        .await?;

    let commands: Vec<&Command> = planned.iter().map(|p| &p.command).collect();
    let rows: Vec<(i64, String)> = sqlx::query_as(sqlx::AssertSqlSafe(format!(
        "INSERT INTO {schema}.commands ({COMMAND_COLUMNS}) \
         SELECT external_id, command_type_name, payload, metadata_type, metadata_version, \
                client_id, created_at, correlation_id, causation_id, consistency_tags::jsonb, \
                consistency_boundary, consistency_query::jsonb \
         FROM unnest($1::text[], $2::text[], $3::text[], $4::text[], $5::bigint[], $6::text[], \
                     $7::timestamptz[], $8::text[], $9::text[], $10::text[], $11::bigint[], \
                     $12::text[]) \
              AS u(external_id, command_type_name, payload, metadata_type, metadata_version, \
                   client_id, created_at, correlation_id, causation_id, consistency_tags, \
                   consistency_boundary, consistency_query) \
         RETURNING id, external_id"
    )))
    .bind(commands.iter().map(|c| c.id.as_str()).collect::<Vec<_>>())
    .bind(
        commands
            .iter()
            .map(|c| c.command_type.name.as_str())
            .collect::<Vec<_>>(),
    )
    .bind(
        commands
            .iter()
            .map(|c| c.payload.as_str())
            .collect::<Vec<_>>(),
    )
    .bind(
        commands
            .iter()
            .map(|c| c.metadata.r#type.as_str())
            .collect::<Vec<_>>(),
    )
    .bind(
        commands
            .iter()
            .map(|c| c.metadata.version)
            .collect::<Vec<_>>(),
    )
    .bind(
        commands
            .iter()
            .map(|c| c.metadata.client_id.as_str())
            .collect::<Vec<_>>(),
    )
    .bind(
        commands
            .iter()
            .map(|c| c.metadata.created_at)
            .map(ToSqlx::to_sqlx)
            .collect::<Vec<_>>(),
    )
    .bind(
        commands
            .iter()
            .map(|c| c.metadata.correlation_id.as_deref())
            .collect::<Vec<_>>(),
    )
    .bind(
        commands
            .iter()
            .map(|c| c.metadata.causation_id.as_deref())
            .collect::<Vec<_>>(),
    )
    .bind(
        commands
            .iter()
            .map(|c| {
                serde_json::to_string(&c.consistency_tags).expect("Tag serialisation is infallible")
            })
            .collect::<Vec<_>>(),
    )
    .bind(
        commands
            .iter()
            .map(|c| c.consistency_boundary)
            .collect::<Vec<_>>(),
    )
    .bind(
        commands
            .iter()
            .map(|c| {
                serde_json::to_string(&c.consistency_query)
                    .expect("QueryItem serialisation is infallible")
            })
            .collect::<Vec<_>>(),
    )
    .fetch_all(&mut **tx)
    .await?;
    let ids: HashMap<String, i64> = rows
        .into_iter()
        .map(|(id, external_id)| (external_id, id))
        .collect();
    let command_id = |command: &Command| {
        *ids.get(&command.id)
            .expect("every inserted command came back from RETURNING")
    };

    let events: Vec<(&Event, i64)> = planned
        .iter()
        .flat_map(|p| {
            let id = command_id(&p.command);
            p.events.iter().map(move |event| (event, id))
        })
        .collect();
    if !events.is_empty() {
        sqlx::query(sqlx::AssertSqlSafe(format!(
            "INSERT INTO {schema}.events (sequence, event_type_name, payload, metadata_type, \
             metadata_version, metadata_client_id, metadata_created_at, metadata_correlation_id, \
             metadata_causation_id, tags, origin_kind, origin_source_content, \
             origin_source_context, origin_command_id) \
             SELECT sequence, event_type_name, payload, metadata_type, metadata_version, \
                    client_id, created_at, correlation_id, causation_id, tags::jsonb, \
                    'command_triggered', NULL, NULL, command_id \
             FROM unnest($1::bigint[], $2::text[], $3::text[], $4::text[], $5::bigint[], \
                         $6::text[], $7::timestamptz[], $8::text[], $9::text[], $10::text[], \
                         $11::bigint[]) \
                  AS u(sequence, event_type_name, payload, metadata_type, metadata_version, \
                       client_id, created_at, correlation_id, causation_id, tags, command_id)"
        )))
        .bind(events.iter().map(|(e, _)| e.sequence).collect::<Vec<_>>())
        .bind(
            events
                .iter()
                .map(|(e, _)| e.event_type.name.as_str())
                .collect::<Vec<_>>(),
        )
        .bind(
            events
                .iter()
                .map(|(e, _)| e.payload.as_str())
                .collect::<Vec<_>>(),
        )
        .bind(
            events
                .iter()
                .map(|(e, _)| e.metadata.r#type.as_str())
                .collect::<Vec<_>>(),
        )
        .bind(
            events
                .iter()
                .map(|(e, _)| e.metadata.version)
                .collect::<Vec<_>>(),
        )
        .bind(
            events
                .iter()
                .map(|(e, _)| e.metadata.client_id.as_str())
                .collect::<Vec<_>>(),
        )
        .bind(
            events
                .iter()
                .map(|(e, _)| e.metadata.created_at.to_sqlx())
                .collect::<Vec<_>>(),
        )
        .bind(
            events
                .iter()
                .map(|(e, _)| e.metadata.correlation_id.as_deref())
                .collect::<Vec<_>>(),
        )
        .bind(
            events
                .iter()
                .map(|(e, _)| e.metadata.causation_id.as_deref())
                .collect::<Vec<_>>(),
        )
        .bind(
            events
                .iter()
                .map(|(e, _)| {
                    serde_json::to_string(&e.tags).expect("Tag serialisation is infallible")
                })
                .collect::<Vec<_>>(),
        )
        .bind(events.iter().map(|(_, id)| *id).collect::<Vec<_>>())
        .execute(&mut **tx)
        .await?;
    }

    let (key_commands, command_keys): (Vec<i64>, Vec<i64>) = planned
        .iter()
        .flat_map(|p| {
            let id = command_id(&p.command);
            p.command_key_ids.iter().map(move |key| (id, *key))
        })
        .unzip();
    if !key_commands.is_empty() {
        sqlx::query(sqlx::AssertSqlSafe(format!(
            "INSERT INTO {schema}.command_encryption_keys (command_id, encryption_key_id) \
             SELECT * FROM unnest($1::bigint[], $2::bigint[])"
        )))
        .bind(&key_commands)
        .bind(&command_keys)
        .execute(&mut **tx)
        .await?;
    }
    let (key_events, event_keys): (Vec<i64>, Vec<i64>) = planned
        .iter()
        .flat_map(|p| {
            p.events
                .iter()
                .zip(&p.event_key_ids)
                .flat_map(|(event, keys)| keys.iter().map(move |key| (event.sequence, *key)))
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

    let keyed: Vec<(&PlannedCommand, &str)> = planned
        .iter()
        .filter_map(|p| p.idempotency_key.as_deref().map(|key| (p, key)))
        .collect();
    if !keyed.is_empty() {
        // `triggered_event_sequences` is an array per row, which `unnest`
        // can't take as an array of arrays of different lengths - so each
        // row's goes as a JSON array.
        sqlx::query(sqlx::AssertSqlSafe(format!(
            "INSERT INTO {schema}.idempotency_keys \
             (command_type_name, client_id, idempotency_key, triggered_event_sequences, created_at) \
             SELECT command_type_name, client_id, idempotency_key, \
                    ARRAY(SELECT jsonb_array_elements_text(sequences::jsonb)::bigint), created_at \
             FROM unnest($1::text[], $2::text[], $3::text[], $4::text[], $5::timestamptz[]) \
                  AS u(command_type_name, client_id, idempotency_key, sequences, created_at)"
        )))
        .bind(
            keyed
                .iter()
                .map(|(p, _)| p.command.command_type.name.as_str())
                .collect::<Vec<_>>(),
        )
        .bind(
            keyed
                .iter()
                .map(|(p, _)| p.command.metadata.client_id.as_str())
                .collect::<Vec<_>>(),
        )
        .bind(keyed.iter().map(|(_, key)| *key).collect::<Vec<_>>())
        .bind(
            keyed
                .iter()
                .map(|(p, _)| {
                    serde_json::to_string(
                        &p.events.iter().map(|e| e.sequence).collect::<Vec<_>>(),
                    )
                    .expect("a list of numbers serialises")
                })
                .collect::<Vec<_>>(),
        )
        .bind(
            keyed
                .iter()
                .map(|(p, _)| p.now)
                .map(ToSqlx::to_sqlx)
                .collect::<Vec<_>>(),
        )
        .execute(&mut **tx)
        .await?;
    }

    let blob_claims: Vec<(&BlobClaim, Option<i64>, Timestamp)> = planned
        .iter()
        .flat_map(|p| {
            let id = command_id(&p.command);
            let now = p.now;
            p.blob_claims
                .iter()
                .map(move |claim| (claim, Some(id), now))
        })
        .collect();
    if !blob_claims.is_empty() {
        record_blob_claims_with_timestamps(tx, bounded_context, &blob_claims).await?;
    }

    if !sync_projections.is_empty() {
        let events: Vec<&Event> = events.iter().map(|(event, _)| *event).collect();
        fold_events_into_sync_projections_in_tx(
            tx,
            bounded_context,
            &events,
            projection_dispatcher,
            sync_projections,
        )
        .await?;
    }
    Ok(())
}

/// Folds a batch's `events`, already inserted on `tx` and in sequence
/// order, into every one of `sync_projections` at once - what folding
/// them one by one with [`fold_event_into_sync_projections_in_tx`] does,
/// with a few statements per projection instead of two per key per event
/// (docs/architecture.md §196, §277), locking all sync projections together
/// in `ORDER BY name FOR NO KEY UPDATE` and checking `projection_rebuilds`
/// in one separate statement only when required (§276).
pub(in crate::db) async fn fold_events_into_sync_projections_in_tx(
    tx: &mut Transaction<'_, Postgres>,
    bounded_context: &str,
    events: &[&Event],
    dispatcher: &dyn crate::plugin::ProjectionDispatcher,
    sync_projections: &[String],
) -> crate::error::Result<()> {
    let Some(last) = events.last() else {
        return Ok(());
    };
    let schema = schema_ident(bounded_context);
    let locked_map =
        lock_projections_and_check_paused(tx, bounded_context, sync_projections, dispatcher, false)
            .await?;
    for projection_name in sync_projections {
        let Some(locked) = locked_map.get(projection_name) else {
            return Err(crate::error::Error::row_not_found());
        };
        if locked.live_fold_paused {
            return Err(crate::projections::Error::LiveFoldPaused(projection_name.clone()).into());
        }
        // As in `fold_event_into_sync_projections_in_tx`: a projection
        // this instance doesn't declare can't be folded here, and a write
        // that it consumes is refused (docs/architecture.md §160).
        let Some(default_state_json) = dispatcher.default_state(bounded_context, projection_name)
        else {
            let mut types: Vec<&str> = events.iter().map(|e| e.event_type.name.as_str()).collect();
            types.sort_unstable();
            types.dedup();
            let consumes: bool = sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
                "SELECT EXISTS (SELECT 1 FROM {schema}.projection_consumed_event_types \
                 WHERE projection_name = $1 AND event_type_name = ANY($2))"
            )))
            .bind(projection_name)
            .bind(&types)
            .fetch_one(&mut **tx)
            .await?;
            if consumes {
                return Err(crate::event_store::Error::SyncProjectionNotDeclared(
                    projection_name.clone(),
                )
                .into());
            }
            sqlx::query(sqlx::AssertSqlSafe(format!(
                "UPDATE {schema}.projections SET caught_up_to = $1 WHERE name = $2"
            )))
            .bind(last.sequence)
            .bind(projection_name)
            .execute(&mut **tx)
            .await?;
            continue;
        };
        let owner_tag_key = locked.owner_tag_key.as_deref().or_else(|| {
            dispatcher
                .owner_tag_key(bounded_context, projection_name)
                .flatten()
        });

        let mut touched: Vec<(&Event, Vec<String>)> = Vec::new();
        let mut keys: Vec<String> = Vec::new();
        let mut seen = HashSet::new();
        for event in events {
            let event_keys = dispatcher
                .keys(bounded_context, projection_name, event)
                .unwrap_or_default();
            for key in &event_keys {
                if seen.insert(key.clone()) {
                    keys.push(key.clone());
                }
            }
            if !event_keys.is_empty() {
                touched.push((event, event_keys));
            }
        }

        if !keys.is_empty() {
            keys.sort_unstable();
            let mut states = lock_projection_states(
                tx,
                &schema,
                false,
                projection_name,
                &keys,
                &default_state_json,
            )
            .await?;

            for (event, event_keys) in &touched {
                let owner = event_owner(owner_tag_key, event);
                fold_into_projection_states(
                    dispatcher,
                    bounded_context,
                    projection_name,
                    &mut states,
                    event_keys,
                    event,
                    &owner,
                )?;
            }

            write_projection_states(tx, &schema, false, projection_name, &states).await?;
        }

        sqlx::query(sqlx::AssertSqlSafe(format!(
            "UPDATE {schema}.projections SET caught_up_to = $1 WHERE name = $2"
        )))
        .bind(last.sequence)
        .bind(projection_name)
        .execute(&mut **tx)
        .await?;
    }
    Ok(())
}
