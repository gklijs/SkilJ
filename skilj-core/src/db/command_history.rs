//! The history a command would be decided on, read without deciding: the
//! optimistic read [`resolve_command_submission`] starts with, and what the
//! MCP servers' `command_history` and `replay_command` tools show
//! (docs/architecture.md §262).

use super::commands::{command_consistency_query_from_value, decided_on};
use super::*;

/// What [`read_command_history`] read.
pub struct CommandHistory {
    /// Every event the read loaded, a superset of `matching_events`.
    pub bounded_context_events: Vec<Event>,
    /// The position `bounded_context_events` is complete through - see
    /// `list_events_for_bounded_context_matching_tags_cached`.
    pub covered_through: i64,
    /// The consistency tags derived from the payload.
    pub consistency_tags: Vec<Tag>,
    /// The command type's own consistency query, derived from the payload
    /// - empty for one that declares none (docs/architecture.md §198).
    pub consistency_query: Vec<QueryItem>,
    /// The events `decide()` is handed, in sequence order.
    pub matching_events: Vec<Event>,
    /// The snapshot the command type's `snapshot()` resolved, if any.
    pub snapshot_context: Option<ResolvedSnapshot>,
    /// The states of the query's snapshot items, as of the read
    /// (docs/architecture.md §202) - empty for a query without any.
    pub snapshot_states: Vec<crate::plugin::SnapshotState>,
    /// How long reading the history took, snapshot rows included
    /// (docs/architecture.md §203).
    pub read_time: std::time::Duration,
}

/// Derives the consistency tags and query of `payload` for `command_type`,
/// resolves a snapshot context if one applies (`resolve_snapshot_context`)
/// and reads the matching events (tag-indexed - [docs/architecture.md §19](../../../docs/architecture.md#optional-snapshotting-matching-events)'s
/// own "Problem 1" fix): everything [`resolve_command_submission`] does
/// before `decide()`, and nothing it writes. It brings the bounded context's
/// schema up to date first (`ensure_bounded_context_current`), which on a
/// read-only connection fails when a patch is needed.
pub async fn read_command_history(
    pool: &Pool,
    dispatcher: &dyn crate::plugin::CommandDispatcher,
    snapshot_dispatcher: &dyn crate::plugin::SnapshotDispatcher,
    event_cache: &crate::event_cache::EventCache,
    command_type: &CommandType,
    payload: &str,
) -> crate::error::Result<CommandHistory> {
    // docs/architecture.md §200: a bounded context an older instance added
    // during a rolling deploy has no `consistency_query` column for the
    // command to be written with. Once per process per bounded context.
    ensure_bounded_context_current(pool, &command_type.bounded_context).await?;
    let bounded_context_name = command_type.bounded_context.name.clone();
    let blind = dispatcher.blind_index();
    let query_mappings = dispatcher.consistency_query(&bounded_context_name, &command_type.name);
    let needs_parse = !command_type.tag_mappings.is_empty()
        || query_mappings
            .as_ref()
            .is_some_and(|mappings| mappings.iter().any(|m| !m.tag_mappings.is_empty()));
    let parsed = needs_parse.then(|| {
        serde_json::from_str::<serde_json::Value>(payload).unwrap_or(serde_json::Value::Null)
    });
    let consistency_tags = match parsed.as_ref() {
        Some(value) => crate::payload_json::derive_tags_from_value(
            &command_type.tag_mappings,
            value,
            &blind,
            &bounded_context_name,
        )?,
        None => Vec::new(),
    };
    let consistency_query = command_consistency_query_from_value(
        dispatcher,
        command_type,
        query_mappings.as_deref(),
        parsed.as_ref().unwrap_or(&serde_json::Value::Null),
    )?;
    let default_tags: Vec<_> = consistency_tags
        .iter()
        .filter(|tag| tag.value.is_some())
        .cloned()
        .collect();

    // `build()` refuses a snapshot together with a query; a dispatcher
    // built by hand that has both gets the query.
    let snapshot_context = match dispatcher.snapshot_name(&bounded_context_name, &command_type.name)
    {
        Some(Some(snapshot_name)) if consistency_query.is_empty() => {
            resolve_snapshot_context(
                pool,
                &bounded_context_name,
                snapshot_dispatcher,
                snapshot_name,
                &consistency_tags,
            )
            .await?
        }
        _ => None,
    };

    let read_started = std::time::Instant::now();
    let mut snapshot_states = Vec::new();
    let (bounded_context_events, covered_through) =
        if crate::event_store::query_reads_nothing(&consistency_query) {
            // docs/architecture.md §201: no history to read, and the re-check
            // under the lock skips it too, so the position it would start from
            // doesn't matter.
            (Vec::new(), -1)
        } else if crate::event_store::query_has_snapshots(&consistency_query) {
            let (events, covered_through, states) = read_query_with_snapshots(
                pool,
                event_cache,
                dispatcher,
                &bounded_context_name,
                &consistency_query,
            )
            .await?;
            snapshot_states = states;
            (events, covered_through)
        } else if consistency_query.is_empty() {
            list_events_for_bounded_context_matching_tags_cached(
                pool,
                event_cache,
                &bounded_context_name,
                &default_tags,
                snapshot_context.as_ref().map(|ctx| ctx.as_of_sequence),
            )
            .await?
        } else {
            list_events_matching_query_cached(
                pool,
                event_cache,
                &bounded_context_name,
                &consistency_query,
                None,
            )
            .await?
        };
    let matching_events = crate::event_store::select_matching_events(
        &decided_on(&consistency_query, &consistency_tags),
        &bounded_context_events,
    );
    let read_time = read_started.elapsed();

    Ok(CommandHistory {
        bounded_context_events,
        covered_through,
        consistency_tags,
        consistency_query,
        matching_events,
        snapshot_context,
        snapshot_states,
        read_time,
    })
}
