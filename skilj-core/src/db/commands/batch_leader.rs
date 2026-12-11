//! Opening a command batch's leader transaction: the bounded context's
//! row and its `sequence` row locked before the batch is drained
//! (issue #36, docs/architecture.md §58, §196).

use super::*;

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
