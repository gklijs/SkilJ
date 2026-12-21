//! Opening a command batch's leader transaction: the bounded context's
//! row and its `sequence` row locked before the batch is drained
//! (issue #36, docs/architecture.md §58, §196).

use super::*;

pub(super) fn outcome_events(outcome: &SubmitCommandOutcome) -> Vec<&Event> {
    match outcome {
        SubmitCommandOutcome::Accepted { events, .. } => events.iter().collect(),
        _ => Vec::new(),
    }
}

pub(super) async fn publish_appended_events(
    broadcaster: &crate::event_store::EventBroadcaster,
    event_cache: &crate::event_cache::EventCache,
    outcome: &SubmitCommandOutcome,
) {
    publish_appended_batch(broadcaster, event_cache, std::iter::once(outcome)).await;
}

pub(crate) async fn publish_appended_batch<'a>(
    broadcaster: &crate::event_store::EventBroadcaster,
    event_cache: &crate::event_cache::EventCache,
    outcomes: impl IntoIterator<Item = &'a SubmitCommandOutcome>,
) {
    let events: Vec<&Event> = outcomes
        .into_iter()
        .flat_map(|outcome| match outcome {
            SubmitCommandOutcome::Accepted { events, .. } => events.as_slice(),
            _ => &[],
        })
        .collect();
    for event in &events {
        broadcaster.publish(event);
        record_event_appended(event);
    }
    event_cache.append_batch(&events).await;
}

pub(in crate::db) fn command_consistency_query_from_value(
    dispatcher: &dyn crate::plugin::CommandDispatcher,
    command_type: &CommandType,
    mappings: Option<&[crate::shared::QueryItemMapping]>,
    parsed: &serde_json::Value,
) -> crate::error::Result<Vec<QueryItem>> {
    let bounded_context = &command_type.bounded_context.name;
    match mappings {
        Some(mappings) => crate::payload_json::derive_query_from_value(
            mappings,
            parsed,
            &dispatcher.blind_index(),
            bounded_context,
        ),
        None => Ok(Vec::new()),
    }
}

/// The re-checks of every command in `batch` whose read is older than
/// the lock, as one tag query (docs/architecture.md §196): over the union
/// of their consistency tags, from the lowest position any of them starts
/// at, up to `locked_highest`.
pub(super) async fn batch_recheck_delta(
    conn: &mut sqlx::PgConnection,
    dispatcher: &dyn crate::plugin::CommandDispatcher,
    batch: &[PreparedBatchCommand],
    locked_highest: i64,
) -> crate::error::Result<Option<Vec<Event>>> {
    let mut from: Option<i64> = None;
    let mut tags: Vec<Tag> = Vec::new();
    for entry in batch {
        let item = &entry.command;
        let covered = recheck_from(
            &item.bounded_context_events,
            item.snapshot.as_ref().map(|s| s.as_of_sequence),
            item.covered_through,
        );
        let derived_query;
        let query = match entry.consistency_query.as_deref() {
            Some(pre) => pre,
            None => {
                derived_query =
                    command_consistency_query(dispatcher, &item.command_type, &item.payload)?;
                &derived_query
            }
        };
        if covered >= locked_highest || crate::event_store::query_reads_nothing(query) {
            continue;
        }
        for tag in item
            .consistency_tags
            .iter()
            .filter(|tag| !query.is_empty() || tag.value.is_some())
        {
            from = Some(from.map_or(covered, |f| f.min(covered)));
            if !tags.contains(tag) {
                tags.push(tag.clone());
            }
        }
    }
    let (Some(from), Some(first)) = (from, batch.first()) else {
        return Ok(None);
    };
    let padded = tags.len().next_power_of_two();
    let last = tags
        .last()
        .cloned()
        .expect("a command needing a re-check has tags");
    tags.resize(padded, last);
    let mut known = std::collections::HashMap::new();
    for entry in batch {
        for (name, event_type) in &entry.command.event_types_by_name {
            known
                .entry(name.clone())
                .or_insert_with(|| event_type.clone());
        }
    }
    let started = std::time::Instant::now();
    let mut events = list_events_for_bounded_context_matching_tags_with_bc(
        conn,
        &first.command.command_type.bounded_context,
        &tags,
        Some(from),
        Some(&known),
        None,
    )
    .await?;
    events.retain(|e| e.sequence <= locked_highest);
    tracing::debug!(
        bounded_context = %first.command.command_type.bounded_context.name,
        delta_query_us = started.elapsed().as_micros(),
        delta_rows = events.len(),
        "command decide delta query"
    );
    Ok(Some(events))
}

/// Crate-private sidecar carrying an optional pre-derived consistency query
/// alongside [`BatchedCommand`] so the public `BatchedCommand` struct stays
/// completely unmodified.
pub(crate) struct PreparedBatchCommand {
    pub(crate) command: BatchedCommand,
    pub(crate) consistency_query: Option<Vec<QueryItem>>,
}

impl PreparedBatchCommand {
    pub(crate) fn from_batched(command: BatchedCommand) -> Self {
        Self {
            command,
            consistency_query: None,
        }
    }
}

/// [`commit_command_batch`] accepting [`PreparedBatchCommand`] sidecars so
/// commands prepared via `CommandBatcher::prepare_command` reuse their
/// pre-derived consistency queries; with `notify`, the committed events'
/// `pg_notify` is queued on that broadcaster after the commit
/// (docs/architecture.md §278).
#[tracing::instrument(skip_all, fields(batch_size = batch.len()))]
pub(crate) async fn commit_command_batch_with(
    leader_tx: CommandBatchLeaderTx,
    dispatcher: &dyn crate::plugin::CommandDispatcher,
    projection_dispatcher: &dyn crate::plugin::ProjectionDispatcher,
    key_service: Option<&KeyService>,
    batch: Vec<PreparedBatchCommand>,
    notify: Option<(&super::Pool, &crate::event_store::EventBroadcaster)>,
    slow: Option<&crate::slow_command::SlowCommandWarnings>,
) -> crate::error::Result<Vec<BatchedCommandResult>> {
    let CommandBatchLeaderTx {
        mut tx,
        bounded_context_name,
        locked_highest,
        sync_projections,
        payload_limits,
        generation,
    } = leader_tx;
    let payload_limits = payload_limits.apply(projection_dispatcher.payload_limits());

    COMMAND_BATCH_SIZE.record(
        batch.len() as u64,
        &[KeyValue::new(
            "bounded_context",
            bounded_context_name.clone(),
        )],
    );
    tracing::debug!(
        bounded_context = %bounded_context_name,
        batch_size = batch.len(),
        "command batch committed"
    );

    let batch_len = batch.len();
    let mut savepoint = AsSetSavepoint::default();
    let as_set = match write_command_batch_as_set(
        &mut tx,
        &mut savepoint,
        dispatcher,
        projection_dispatcher,
        key_service,
        &batch,
        locked_highest,
        &sync_projections,
        &generation,
        slow,
        &payload_limits,
    )
    .await
    {
        Ok(written) => Some(written),
        Err(e) => {
            tracing::debug!(
                bounded_context = %bounded_context_name,
                batch_size = batch_len,
                error = %e,
                "command batch not written as a set - replaying it one command at a time"
            );
            if savepoint.open {
                sqlx::query(sqlx::AssertSqlSafe(format!(
                    "ROLLBACK TO SAVEPOINT {AS_SET_SAVEPOINT}"
                )))
                .execute(&mut *tx)
                .await?;
            }
            None
        }
    };
    let (results, timing) = match as_set {
        Some(written) => written,
        None => {
            commit_command_batch_per_command(
                &mut tx,
                dispatcher,
                projection_dispatcher,
                key_service,
                &bounded_context_name,
                locked_highest,
                &sync_projections,
                &generation,
                batch,
                slow,
                &payload_limits,
            )
            .await?
        }
    };

    let commit_started = std::time::Instant::now();
    let events: Vec<&Event> = results
        .iter()
        .flatten()
        .flat_map(|outcome| match outcome {
            SubmitCommandOutcome::Accepted { events, .. } => events.as_slice(),
            _ => &[],
        })
        .collect();
    match notify {
        Some((pool, broadcaster)) => commit_and_notify(tx, pool, broadcaster, &events).await?,
        None => crate::db::commit(tx).await?,
    }
    let commit_elapsed = commit_started.elapsed();

    tracing::debug!(
        bounded_context = %bounded_context_name,
        batch_size = batch_len,
        as_set = timing.as_set,
        decide_us = timing.decide.as_micros(),
        sequence_us = timing.sequence.as_micros(),
        persist_us = timing.persist.as_micros(),
        commit_us = commit_elapsed.as_micros(),
        "command batch phase timing"
    );

    Ok(results)
}

/// The lock-acquiring half of [`submit_command_batch`], pulled out
/// (issue #36) so `command_batcher::CommandBatcher::run_as_leader`
/// can await this - the one part of the batch's own processing whose
/// duration is meant to grow the batch, per this module's own doc comment
/// on the self-tuning design - *before* draining the queue, not after.
/// The previous, unsplit `submit_command_batch` made `run_as_leader` drain
/// first and lock second, which defeated that self-tuning window (a batch
/// almost never grew past whoever raced to become leader) and, worse,
/// meant that if this step alone hung, the caller had no chance to
/// give every already-queued follower a real answer, since draining
/// happened somewhere the caller no longer controlled once this
/// combined function was already inside it.
///
/// `idle_in_transaction_session_timeout`, when `Some`, is issued as a
/// `SET LOCAL` on this transaction's own connection right after opening
/// it, before the lock wait - a defense-in-depth backstop (issue
/// #36's own recommendation #3): if this transaction's connection ever
/// does stall indefinitely - a stuck decider, a hung downstream await,
/// anything that leaves it holding the bounded-context lock without
/// making forward progress - Postgres itself kills the idle session
/// after the timeout, releasing the lock so a later batch can proceed
/// instead of every writer to this bounded context queueing forever
/// behind a wedge no automatic mechanism ever clears. `SET LOCAL` scopes
/// the change to this one transaction; it's gone the moment `tx` commits,
/// rolls back, or (if the timeout itself fires) Postgres closes it, so it
/// never leaks onto whatever this pooled connection is handed to next.
///
/// What the timeout does and doesn't measure: Postgres's idle clock only
/// runs *between* statements on this session, and restarts after each
/// one - so it bounds the gap between two consecutive statements (one
/// command's in-memory decide, or a run of consecutive rejected commands
/// that issue none), never the whole batch. The blocked
/// `SELECT ... FOR UPDATE` lock wait is an *active* statement, so it is
/// not covered (nor meant to be): the timeout only protects the phase
/// after the lock is held.
pub async fn begin_command_batch_leader_tx(
    pool: &Pool,
    bounded_context_name: &str,
    idle_in_transaction_session_timeout: Option<std::time::Duration>,
) -> crate::error::Result<CommandBatchLeaderTx> {
    // Each phase timed on its own for the `command batch leader lock
    // phases` debug event below: it splits what the batcher's `command
    // batch leader lock wait` measures as a whole, and changes nothing.
    let started = std::time::Instant::now();
    let mut tx = pool.begin().await?;
    let began = started.elapsed();
    // The bounded context's row before its `sequence`, as every writer
    // takes them (docs/architecture.md §230): a deletion waits for the
    // batch, and each command's keys are checked against this lifetime.
    let generation = lock_context_generation(&mut tx, bounded_context_name).await?;
    let context_locked = started.elapsed();
    // The timeout rides on the lock statement itself, as `set_config(...,
    // true)` - `SET LOCAL`'s function form - rather than a statement of
    // its own (docs/architecture.md §196). Evaluated as the row is read,
    // possibly before the lock wait ends, which changes nothing: the
    // timeout only counts time the session is idle, never a statement
    // waiting on a lock.
    let schema = schema_ident(bounded_context_name);
    let (locked_highest, payload_limits) = match idle_in_transaction_session_timeout {
        Some(timeout) => {
            let (locked_highest, max_payload_bytes, warn_payload_bytes): (
                i64,
                Option<i64>,
                Option<i64>,
            ) = sqlx::query_as(sqlx::AssertSqlSafe(format!(
                "SELECT next_value, {PAYLOAD_LIMIT_COLUMNS} FROM {schema}.sequence s \
                 WHERE set_config('idle_in_transaction_session_timeout', $1, true) IS NOT NULL \
                 FOR UPDATE"
            )))
            .bind(format!("{}ms", timeout.as_millis()))
            .fetch_one(&mut *tx)
            .await?;
            (
                locked_highest,
                PayloadLimitsOverride {
                    max_payload_bytes,
                    warn_payload_bytes,
                },
            )
        }
        None => lock_bounded_context_sequence_with_limits(&mut tx, bounded_context_name).await?,
    };
    // The sequence statement's time is client side: one round trip plus
    // the wait for the row lock, not the server's lock wait alone.
    let sequence_locked = started.elapsed();
    tracing::debug!(
        bounded_context = %bounded_context_name,
        begin_us = began.as_micros(),
        context_lock_us = context_locked.saturating_sub(began).as_micros(),
        sequence_statement_us = sequence_locked.saturating_sub(context_locked).as_micros(),
        "command batch leader lock phases"
    );
    let sync_projections = sync_projection_names(&mut tx, bounded_context_name).await?;
    Ok(CommandBatchLeaderTx {
        tx,
        bounded_context_name: bounded_context_name.to_string(),
        locked_highest,
        sync_projections,
        payload_limits,
        generation,
    })
}
