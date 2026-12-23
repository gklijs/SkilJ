//! Persistence for projection records rule groups.

use super::*;

// --- Projection / ProjectionRebuild ---

/// Projection registration metadata without loading `consumed_event_types`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ProjectionHeader {
    /// The bounded context the projection is registered in.
    pub bounded_context_name: String,
    /// The projection's name, unique within its bounded context.
    pub name: String,
    /// The JSON Schema describing the projection's state.
    pub schema: String,
    /// The schema version.
    pub schema_version: i64,
    /// Whether live writes update this projection inline in their commit transaction.
    pub sync: bool,
    /// The highest event sequence folded into this projection, or `None` if untouched.
    pub caught_up_to: Option<i64>,
    /// Optional owner tag key for per-instance scope checks.
    pub owner_tag_key: Option<String>,
    /// Optional capability required to read this projection.
    pub requires_capability: Option<String>,
}

#[derive(sqlx::FromRow)]
pub(super) struct ProjectionRow {
    pub(super) name: String,
    pub(super) schema: String,
    pub(super) schema_version: i64,
    pub(super) sync: bool,
    pub(super) caught_up_to: Option<i64>,
    pub(super) requires_capability: Option<String>,
    pub(super) owner_tag_key: Option<String>,
}

impl ProjectionRow {
    pub(super) fn into_header(self, bounded_context_name: &str) -> ProjectionHeader {
        ProjectionHeader {
            bounded_context_name: bounded_context_name.to_owned(),
            name: self.name,
            schema: self.schema,
            schema_version: self.schema_version,
            sync: self.sync,
            caught_up_to: self.caught_up_to,
            owner_tag_key: self.owner_tag_key,
            requires_capability: self.requires_capability,
        }
    }

    fn into_projection(
        self,
        bounded_context: BoundedContext,
        consumed_event_types: Vec<EventType>,
    ) -> Projection {
        Projection {
            bounded_context,
            name: self.name,
            schema: self.schema,
            schema_version: self.schema_version,
            consumed_event_types,
            sync: self.sync,
            caught_up_to: self.caught_up_to,
            owner_tag_key: self.owner_tag_key,
            requires_capability: self.requires_capability,
        }
    }
}

struct ProjectionEventTypeRow {
    projection_name: String,
    event_type: super::event_types::EventTypeRow,
}

impl<'r> sqlx::FromRow<'r, sqlx::postgres::PgRow> for ProjectionEventTypeRow {
    fn from_row(row: &'r sqlx::postgres::PgRow) -> std::result::Result<Self, sqlx::Error> {
        use sqlx::Row as _;
        Ok(Self {
            projection_name: row.try_get("projection_name")?,
            event_type: super::event_types::EventTypeRow::from_row(row)?,
        })
    }
}

fn aliased_event_type_columns(alias: &str) -> String {
    super::event_types::EVENT_TYPE_COLUMNS
        .split(", ")
        .map(|col| format!("{alias}.{}", col.trim()))
        .collect::<Vec<_>>()
        .join(", ")
}

/// Loads `consumed_event_types` for one projection (`projection_name = Some`)
/// or every projection (`None`) in `bc` using one `JOIN {schema}.event_types`
/// query, grouped by projection name and sorted by event type name.
///
/// `event_types` is named before the junction table: Postgres locks a
/// statement's relations in the order it names them, and
/// `DROP SCHEMA ... CASCADE` locks `event_types` first, so the other order
/// deadlocks with deleting the bounded context (docs/architecture.md §251,
/// §276).
async fn load_consumed_event_types(
    pool: &Pool,
    bc: &BoundedContext,
    projection_name: Option<&str>,
) -> crate::error::Result<std::collections::HashMap<String, Vec<EventType>>> {
    let schema = schema_ident(&bc.name);
    let et_cols = aliased_event_type_columns("et");
    let rows: Vec<ProjectionEventTypeRow> = match projection_name {
        Some(name) => {
            sqlx::query_as(sqlx::AssertSqlSafe(format!(
                "SELECT j.projection_name, {et_cols} \
             FROM {schema}.event_types et \
             JOIN {schema}.projection_consumed_event_types j ON j.event_type_name = et.name \
             WHERE j.projection_name = $1 \
             ORDER BY j.projection_name, et.name"
            )))
            .bind(name)
            .fetch_all(pool)
            .await?
        }
        None => {
            sqlx::query_as(sqlx::AssertSqlSafe(format!(
                "SELECT j.projection_name, {et_cols} \
             FROM {schema}.event_types et \
             JOIN {schema}.projection_consumed_event_types j ON j.event_type_name = et.name \
             ORDER BY j.projection_name, et.name"
            )))
            .fetch_all(pool)
            .await?
        }
    };
    let mut grouped: std::collections::HashMap<String, Vec<EventType>> =
        std::collections::HashMap::new();
    for row in rows {
        grouped
            .entry(row.projection_name)
            .or_default()
            .push(row.event_type.into_domain(bc.clone()));
    }
    for event_types in grouped.values_mut() {
        event_types.sort_by(|a, b| a.name.cmp(&b.name));
    }
    Ok(grouped)
}

pub(super) async fn replace_consumed_event_types(
    executor: &mut sqlx::PgConnection,
    bounded_context: &str,
    join_table: &str,
    projection_name: &str,
    event_types: &[EventType],
) -> crate::error::Result<()> {
    let schema = schema_ident(bounded_context);
    sqlx::query(sqlx::AssertSqlSafe(format!(
        "DELETE FROM {schema}.{join_table} WHERE projection_name = $1"
    )))
    .bind(projection_name)
    .execute(&mut *executor)
    .await?;
    for et in event_types {
        sqlx::query(sqlx::AssertSqlSafe(format!(
            "INSERT INTO {schema}.{join_table} (projection_name, event_type_name) VALUES ($1,$2)"
        )))
        .bind(projection_name)
        .bind(&et.name)
        .execute(&mut *executor)
        .await?;
    }
    Ok(())
}

pub(super) const PROJECTION_COLUMNS: &str =
    "name, schema, schema_version, sync, caught_up_to, requires_capability, owner_tag_key";

/// See `upsert_event_type` above - same upsert shape, plus replacing this
/// projection's `projection_consumed_event_types` join rows wholesale
/// (simpler and plenty fast enough for a small, admin-managed list than
/// diffing old vs. new membership).
///
/// Both statements run inside one transaction, not back-to-back on the
/// bare pool: two concurrent `upsert_projection` calls for the same
/// `projection.name` (e.g. a rolling deploy's two instances reconciling
/// at once, or - what actually surfaced this, see `skilj-demo`'s test
/// suite - two `#[test]`s racing to register the same projection) used
/// to each run their own `DELETE` then `INSERT` directly against `pool`
/// with no lock between them, so both could pass the `DELETE` before
/// either reached its `INSERT`, then both try to insert the identical
/// `(projection_name, event_type_name)` row and one loses to
/// `projection_consumed_event_types_pkey`. Wrapping the row upsert and
/// the join-table replace in a single transaction fixes this for free:
/// the `INSERT ... ON CONFLICT (name) DO UPDATE` against `projections`
/// takes (and, on the losing side, waits on) that row's lock for the
/// rest of the transaction, so a second concurrent call can't reach its
/// own `DELETE`/`INSERT` pair until the first has committed.
#[tracing::instrument(skip_all)]
pub async fn upsert_projection(pool: &Pool, projection: &Projection) -> crate::error::Result<()> {
    let mut tx = pool.begin().await?;
    upsert_projection_in_tx(&mut tx, projection).await?;
    crate::db::commit(tx).await?;
    notify_registration_changed(pool).await;
    Ok(())
}

/// [`upsert_projection`] inside the caller's transaction, without the
/// commit or the registration-changed notification.
pub(super) async fn upsert_projection_in_tx(
    tx: &mut Transaction<'_, Postgres>,
    projection: &Projection,
) -> crate::error::Result<()> {
    let schema = schema_ident(&projection.bounded_context.name);
    sqlx::query(sqlx::AssertSqlSafe(format!(
        "INSERT INTO {schema}.projections ({PROJECTION_COLUMNS}) \
         VALUES ($1,$2,$3,$4,$5,$6,$7) \
         ON CONFLICT (name) DO UPDATE SET \
            schema = EXCLUDED.schema, schema_version = EXCLUDED.schema_version, \
            sync = EXCLUDED.sync, caught_up_to = EXCLUDED.caught_up_to, \
            requires_capability = EXCLUDED.requires_capability, owner_tag_key = EXCLUDED.owner_tag_key"
    )))
    .bind(&projection.name)
    .bind(&projection.schema)
    .bind(projection.schema_version)
    .bind(projection.sync)
    .bind(projection.caught_up_to)
    .bind(&projection.requires_capability)
    .bind(&projection.owner_tag_key)
    .execute(&mut **tx)
    .await?;
    replace_consumed_event_types(
        tx,
        &projection.bounded_context.name,
        "projection_consumed_event_types",
        &projection.name,
        &projection.consumed_event_types,
    )
    .await
}

/// Per-key state accumulated while folding a chunk or event in memory: locked
/// before folding via [`lock_projection_states`] and persisted once via
/// [`write_projection_states`].
pub(super) struct ProjectionFoldState {
    pub(super) as_of_sequence: i64,
    pub(super) state: String,
    pub(super) owner: Option<String>,
    pub(super) folded: bool,
}

/// Locks existing rows for `keys` in `projection_state` (or `projection_rebuild_state`
/// when `rebuild` is true) in sorted `key` order via `SELECT ... FOR NO KEY UPDATE`,
/// and initializes any absent keys in memory with `default_state_json` at
/// `as_of_sequence = -1`.
///
/// A dummy `INSERT ... ON CONFLICT DO NOTHING` for the keys that have no
/// row yet runs first, within the same transaction. This restores
/// first-writer serialization on absent rows that commit `3070b2c`
/// inadvertently removed: `SELECT ... FOR NO KEY UPDATE` cannot lock a row
/// that does not exist, so two concurrent first-writers both initialized an
/// absent key in memory and raced to `write_projection_states`, where the
/// monotonic `as_of_sequence < EXCLUDED.as_of_sequence` guard is a
/// stale-overwrite guard, not an update-loss guard — the complete fold
/// was silently discarded (equal `as_of`) or overwritten by a partial
/// higher-`as_of` fold. The dummy insert blocks a concurrent first-writer
/// on the winner's uncommitted row, exactly as the old
/// `get_or_create_projection_state_for_update`'s `INSERT ... ON CONFLICT
/// DO UPDATE` did, but with `DO NOTHING` so existing rows incur no
/// update WAL — the subsequent `SELECT ... FOR NO KEY UPDATE` is what
/// locks those (docs/architecture.md §276).
pub(super) async fn lock_projection_states(
    conn: &mut sqlx::PgConnection,
    schema: &str,
    rebuild: bool,
    projection_name: &str,
    keys: &[String],
    default_state_json: &str,
) -> crate::error::Result<std::collections::HashMap<String, ProjectionFoldState>> {
    if keys.is_empty() {
        return Ok(std::collections::HashMap::new());
    }
    let mut sorted_keys = keys.to_vec();
    sorted_keys.sort_unstable();
    sorted_keys.dedup();

    // Create-and-serialize absent rows: `ON CONFLICT DO NOTHING` blocks a
    // concurrent first-writer on this transaction's uncommitted insert, so
    // the subsequent `SELECT ... FOR NO KEY UPDATE` reads the winner's
    // committed state and folds on top of it rather than from a stale
    // in-memory default.
    if rebuild {
        sqlx::query(sqlx::AssertSqlSafe(format!(
            "INSERT INTO {schema}.projection_rebuild_state \
             (projection_name, status, key, state, as_of_sequence, updated_at) \
             SELECT $1, 'building', u.key, $2, -1, now() \
             FROM unnest($3::text[]) AS u(key) \
             ON CONFLICT (projection_name, status, key) DO NOTHING"
        )))
        .bind(projection_name)
        .bind(default_state_json)
        .bind(&sorted_keys)
        .execute(&mut *conn)
        .await?;
    } else {
        sqlx::query(sqlx::AssertSqlSafe(format!(
            "INSERT INTO {schema}.projection_state \
             (projection_name, key, state, as_of_sequence, updated_at) \
             SELECT $1, u.key, $2, -1, now() \
             FROM unnest($3::text[]) AS u(key) \
             ON CONFLICT (projection_name, key) DO NOTHING"
        )))
        .bind(projection_name)
        .bind(default_state_json)
        .bind(&sorted_keys)
        .execute(&mut *conn)
        .await?;
    }

    let rows: Vec<(String, i64, String)> = if rebuild {
        sqlx::query_as(sqlx::AssertSqlSafe(format!(
            "SELECT key, as_of_sequence, state FROM {schema}.projection_rebuild_state \
             WHERE projection_name = $1 AND status = 'building' AND key = ANY($2) \
             ORDER BY key FOR NO KEY UPDATE"
        )))
    } else {
        sqlx::query_as(sqlx::AssertSqlSafe(format!(
            "SELECT key, as_of_sequence, state FROM {schema}.projection_state \
             WHERE projection_name = $1 AND key = ANY($2) \
             ORDER BY key FOR NO KEY UPDATE"
        )))
    }
    .bind(projection_name)
    .bind(&sorted_keys)
    .fetch_all(&mut *conn)
    .await?;

    let mut states: std::collections::HashMap<String, ProjectionFoldState> =
        std::collections::HashMap::with_capacity(keys.len());
    for (key, as_of_sequence, state) in rows {
        states.insert(
            key,
            ProjectionFoldState {
                as_of_sequence,
                state,
                owner: None,
                folded: false,
            },
        );
    }
    for key in keys {
        states
            .entry(key.clone())
            .or_insert_with(|| ProjectionFoldState {
                as_of_sequence: -1,
                state: default_state_json.to_owned(),
                owner: None,
                folded: false,
            });
    }
    Ok(states)
}

/// Folds `event` into each key's state in `states`, respecting the
/// `as_of_sequence >= event.sequence` guard so already-folded rows are left
/// unmodified (`folded` remains `false`).
pub(super) fn fold_into_projection_states(
    dispatcher: &dyn crate::plugin::ProjectionDispatcher,
    bounded_context: &str,
    projection_name: &str,
    states: &mut std::collections::HashMap<String, ProjectionFoldState>,
    keys: &[String],
    event: &Event,
    owner: &Option<String>,
) -> crate::error::Result<()> {
    for key in keys {
        let entry = states
            .get_mut(key)
            .expect("every planned key's row was initialized in lock_projection_states");
        if entry.as_of_sequence >= event.sequence {
            continue;
        }
        if let Some(result) =
            dispatcher.project(bounded_context, projection_name, &entry.state, event, key)
        {
            entry.state = result?;
        }
        entry.as_of_sequence = event.sequence;
        if owner.is_some() {
            entry.owner.clone_from(owner);
        }
        entry.folded = true;
    }
    Ok(())
}

/// Persists every folded entry in `states` in one key-sorted
/// `INSERT ... ON CONFLICT DO UPDATE` statement guarded by
/// `as_of_sequence < EXCLUDED.as_of_sequence`. Rows with `folded == false`
/// are skipped; when no key was folded, no SQL statement runs.
pub(super) async fn write_projection_states(
    conn: &mut sqlx::PgConnection,
    schema: &str,
    rebuild: bool,
    projection_name: &str,
    states: &std::collections::HashMap<String, ProjectionFoldState>,
) -> crate::error::Result<()> {
    let mut folded: Vec<(&str, &ProjectionFoldState)> = states
        .iter()
        .filter(|(_, s)| s.folded)
        .map(|(key, s)| (key.as_str(), s))
        .collect();
    if folded.is_empty() {
        return Ok(());
    }
    folded.sort_unstable_by(|a, b| a.0.cmp(b.0));

    let mut keys = Vec::with_capacity(folded.len());
    let mut folded_states = Vec::with_capacity(folded.len());
    let mut owners = Vec::with_capacity(folded.len());
    let mut as_of_sequences = Vec::with_capacity(folded.len());
    for (key, state) in folded {
        keys.push(key);
        folded_states.push(state.state.as_str());
        owners.push(state.owner.as_deref());
        as_of_sequences.push(state.as_of_sequence);
    }

    let query = if rebuild {
        format!(
            "INSERT INTO {schema}.projection_rebuild_state \
             (projection_name, status, key, state, owner, as_of_sequence, updated_at) \
             SELECT $1, 'building', u.key, u.state, u.owner, u.as_of_sequence, now() \
             FROM unnest($2::text[], $3::text[], $4::text[], $5::bigint[]) \
             AS u(key, state, owner, as_of_sequence) \
             ON CONFLICT (projection_name, status, key) DO UPDATE SET \
                 state = EXCLUDED.state, \
                 owner = COALESCE(EXCLUDED.owner, {schema}.projection_rebuild_state.owner), \
                 as_of_sequence = EXCLUDED.as_of_sequence, \
                 updated_at = now() \
             WHERE {schema}.projection_rebuild_state.as_of_sequence < EXCLUDED.as_of_sequence"
        )
    } else {
        format!(
            "INSERT INTO {schema}.projection_state \
             (projection_name, key, state, owner, as_of_sequence, updated_at) \
             SELECT $1, u.key, u.state, u.owner, u.as_of_sequence, now() \
             FROM unnest($2::text[], $3::text[], $4::text[], $5::bigint[]) \
             AS u(key, state, owner, as_of_sequence) \
             ON CONFLICT (projection_name, key) DO UPDATE SET \
                 state = EXCLUDED.state, \
                 owner = COALESCE(EXCLUDED.owner, {schema}.projection_state.owner), \
                 as_of_sequence = EXCLUDED.as_of_sequence, \
                 updated_at = now() \
             WHERE {schema}.projection_state.as_of_sequence < EXCLUDED.as_of_sequence"
        )
    };
    sqlx::query(sqlx::AssertSqlSafe(query))
        .bind(projection_name)
        .bind(&keys)
        .bind(&folded_states)
        .bind(&owners)
        .bind(&as_of_sequences)
        .execute(&mut *conn)
        .await?;
    Ok(())
}

/// Folds one `event` into `keys` of `projection_name` in a single sorted
/// `SELECT ... FOR NO KEY UPDATE` lock + in-memory fold + single key-sorted
/// `INSERT ... ON CONFLICT DO UPDATE` write.
#[allow(
    clippy::too_many_arguments,
    reason = "shared single-event fold helper across sync writes and history backfills"
)]
pub(super) async fn fold_single_event_into_projection_states(
    conn: &mut sqlx::PgConnection,
    schema: &str,
    bounded_context: &str,
    projection_name: &str,
    dispatcher: &dyn crate::plugin::ProjectionDispatcher,
    default_state_json: &str,
    owner_tag_key: Option<&str>,
    keys: &[String],
    event: &Event,
) -> crate::error::Result<()> {
    if keys.is_empty() {
        return Ok(());
    }
    let mut lock_keys = keys.to_vec();
    lock_keys.sort_unstable();
    lock_keys.dedup();
    let mut states = lock_projection_states(
        conn,
        schema,
        false,
        projection_name,
        &lock_keys,
        default_state_json,
    )
    .await?;
    let owner = event_owner(owner_tag_key, event);
    fold_into_projection_states(
        dispatcher,
        bounded_context,
        projection_name,
        &mut states,
        keys,
        event,
        &owner,
    )?;
    write_projection_states(conn, schema, false, projection_name, &states).await
}

/// The owner `event` gives a projection row: the value of its tag keyed
/// `owner_tag_key`, when it has one with a non-null value - see
/// [`write_projection_states`]. Shared with `catch_up_bounded_context`'s
/// chunked fold (docs/architecture.md §182).
pub(super) fn event_owner(owner_tag_key: Option<&str>, event: &Event) -> Option<String> {
    owner_tag_key.and_then(|owner_tag_key| {
        event
            .tags
            .iter()
            .find(|tag| tag.key == owner_tag_key)
            .and_then(|tag| tag.value.clone())
    })
}

/// Set in every `snapshots.snapshot_version` this version writes: its
/// rows fold an event into every value of the tag key the event carries
/// (docs/architecture.md §202), where earlier versions folded it into the
/// first only. A row without it - written before the upgrade, or by an
/// older instance during a rolling deploy - never matches, so it is
/// treated as at an older `Snapshot::VERSION`: absent to a command, and
/// reset and refolded by catch-up when an event next touches its value.
pub(super) const SNAPSHOT_EVERY_VALUE_FOLD: i64 = 1 << 40;

/// The `snapshots.snapshot_version` a row folded by this version at
/// `Snapshot::VERSION` `version` carries.
pub(super) fn stored_snapshot_version(version: u64) -> i64 {
    (version as i64) | SNAPSHOT_EVERY_VALUE_FOLD
}

/// The `Snapshot::VERSION` a stored `snapshot_version` was folded at, as
/// the read functions report it: 0 for a row from before
/// [`SNAPSHOT_EVERY_VALUE_FOLD`], which no current `VERSION` trusts.
pub(super) fn reported_snapshot_version(stored: i64) -> u64 {
    if stored & SNAPSHOT_EVERY_VALUE_FOLD == 0 {
        0
    } else {
        (stored & !SNAPSHOT_EVERY_VALUE_FOLD) as u64
    }
}

/// `(snapshot_version, as_of_sequence, state, updated_at)` -
/// `get_snapshot_state`'s own return shape, named to satisfy
/// `clippy::type_complexity` rather than because anything else reuses
/// it.
pub(super) type SnapshotStateRow = (u64, i64, String, Timestamp);

/// One snapshot's own materialised state, JSON-encoded, alongside the
/// `snapshot_version` it was written at, the `sequence` it's folded up
/// to, and when that last happened - `None` when nothing has ever been
/// written for this `(snapshot_name, tag_key, tag_value)` triple. Every
/// caller (the GraphQL inspection endpoint, and `submit_command`'s own
/// snapshot-accelerated `decide_from_snapshot` path) treats both
/// "nothing yet" and "a stored `snapshot_version` that no longer
/// matches the currently-registered `Snapshot::VERSION`" identically -
/// a cold start, not an error - see `CommandType::decide_from_snapshot`'s
/// own doc comment. The version is reported without the every-value
/// flag the stored column carries, and as 0 for a row folded before
/// docs/architecture.md §202.
#[tracing::instrument(skip_all, fields(bounded_context = %bounded_context))]
pub async fn get_snapshot_state(
    pool: &Pool,
    bounded_context: &str,
    snapshot_name: &str,
    tag_key: &str,
    tag_value: &str,
) -> crate::error::Result<Option<SnapshotStateRow>> {
    let schema = schema_ident(bounded_context);
    let row: Option<(i64, i64, String, jiff_sqlx::Timestamp)> =
        sqlx::query_as(sqlx::AssertSqlSafe(format!(
        "SELECT snapshot_version, as_of_sequence, state::text, updated_at FROM {schema}.snapshots \
         WHERE snapshot_name = $1 AND tag_key = $2 AND tag_value = $3"
    )))
        .bind(snapshot_name)
        .bind(tag_key)
        .bind(tag_value)
        .fetch_optional(pool)
        .await?;
    Ok(row.map(|(version, as_of_sequence, state, updated_at)| {
        (
            reported_snapshot_version(version),
            as_of_sequence,
            state,
            updated_at.to_jiff(),
        )
    }))
}

/// `get_snapshot_state`'s own sibling, also returning the row's `owner`
/// column - cross-tenant read fix (docs/architecture.md's own write-up
/// of these passes). A separate function rather than changing
/// `get_snapshot_state`'s own return shape: that function's other
/// caller, `submit_command`'s snapshot-accelerated `decide_from_snapshot`
/// path, is a write-path internal accelerator, not a caller read -
/// deliberately untouched here, the same "`ProcessCommand`'s
/// `matching_events` is deliberately untouched" principle the raw-event
/// pass already stated. Only `snapshot_query::inspect_snapshot_field`,
/// which needs `owner` to enforce `RoleAccessMapping.scope`, calls this
/// one instead.
pub async fn get_snapshot_state_and_owner(
    pool: &Pool,
    bounded_context: &str,
    snapshot_name: &str,
    tag_key: &str,
    tag_value: &str,
) -> crate::error::Result<Option<(SnapshotStateRow, Option<String>)>> {
    type RawSnapshotStateAndOwnerRow = (i64, i64, String, jiff_sqlx::Timestamp, Option<String>);
    let schema = schema_ident(bounded_context);
    let row: Option<RawSnapshotStateAndOwnerRow> = sqlx::query_as(sqlx::AssertSqlSafe(format!(
        "SELECT snapshot_version, as_of_sequence, state::text, updated_at, owner \
         FROM {schema}.snapshots WHERE snapshot_name = $1 AND tag_key = $2 AND tag_value = $3"
    )))
    .bind(snapshot_name)
    .bind(tag_key)
    .bind(tag_value)
    .fetch_optional(pool)
    .await?;
    Ok(
        row.map(|(version, as_of_sequence, state, updated_at, owner)| {
            (
                (
                    reported_snapshot_version(version),
                    as_of_sequence,
                    state,
                    updated_at.to_jiff(),
                ),
                owner,
            )
        }),
    )
}

/// For each `(snapshot_name, tag_key, tag_value, Snapshot::VERSION)`, in
/// order, the stored row's `(as_of_sequence, state)` when it is current -
/// folded at that `VERSION` under the every-value rule
/// ([`stored_snapshot_version`]) - and `None` when there is none or it
/// isn't. One statement for all of them (docs/architecture.md §202).
pub(super) async fn get_current_snapshot_rows(
    pool: &Pool,
    bounded_context: &str,
    wanted: &[(&str, &str, &str, u64)],
) -> crate::error::Result<Vec<Option<(i64, String)>>> {
    if wanted.is_empty() {
        return Ok(Vec::new());
    }
    let schema = schema_ident(bounded_context);
    let names: Vec<&str> = wanted.iter().map(|w| w.0).collect();
    let keys: Vec<&str> = wanted.iter().map(|w| w.1).collect();
    let values: Vec<&str> = wanted.iter().map(|w| w.2).collect();
    let versions: Vec<i64> = wanted
        .iter()
        .map(|w| stored_snapshot_version(w.3))
        .collect();
    let rows: Vec<(i32, i64, String)> = sqlx::query_as(sqlx::AssertSqlSafe(format!(
        "SELECT w.ord::int, s.as_of_sequence, s.state::text          FROM unnest($1::text[], $2::text[], $3::text[], $4::bigint[])              WITH ORDINALITY AS w(snapshot_name, tag_key, tag_value, snapshot_version, ord)          JOIN {schema}.snapshots s ON s.snapshot_name = w.snapshot_name              AND s.tag_key = w.tag_key AND s.tag_value = w.tag_value              AND s.snapshot_version = w.snapshot_version"
    )))
    .bind(&names)
    .bind(&keys)
    .bind(&values)
    .bind(&versions)
    .fetch_all(pool)
    .await?;
    let mut found = vec![None; wanted.len()];
    for (ord, as_of_sequence, state) in rows {
        found[ord as usize - 1] = Some((as_of_sequence, state));
    }
    Ok(found)
}

/// What `submit_command`'s own snapshot-accelerated `decide_from_snapshot`
/// call needs, resolved from a stored `snapshots` row (or a cold start).
pub struct ResolvedSnapshot {
    pub state_json: String,
    pub as_of_sequence: i64,
}

/// Shared by `skilj-graphql`'s `submitCommand` resolver and `skilj-rest`'s
/// `post_commands_trigger` route ([docs/architecture.md §19](../../../docs/architecture.md#optional-snapshotting-matching-events)), so the "does
/// this command take the snapshot-accelerated path" decision lives once,
/// not duplicated per surface the way plenty of resolver-local logic
/// legitimately is elsewhere - this one has real, non-trivial rules
/// worth keeping in exactly one place.
///
/// `None` when `snapshot_name` isn't actually registered
/// (`SnapshotDispatcher::tag_key` returning `None`), or when
/// `consistency_tags` isn't *exactly* the snapshot's own single
/// `TAG_KEY` - `CommandType::snapshot()`'s own doc comment on why a
/// multi-tag command opting in is a silent fallback, not an error.
/// `Some` otherwise: a fresh/cold snapshot (nothing stored yet, or a
/// stored `snapshot_version` that no longer matches the currently-
/// registered one - "model changed", `CommandType::decide_from_snapshot`'s
/// own doc comment) resolves to `Snapshot::State::default()`,
/// JSON-encoded, at `as_of_sequence: -1` - the same cold-start shape
/// `fold_snapshot_chunk_in_tx` gives the background catch-up task.
pub async fn resolve_snapshot_context(
    pool: &Pool,
    bounded_context: &str,
    snapshot_dispatcher: &dyn crate::plugin::SnapshotDispatcher,
    snapshot_name: &str,
    consistency_tags: &[Tag],
) -> crate::error::Result<Option<ResolvedSnapshot>> {
    let Some(tag_key) = snapshot_dispatcher.tag_key(bounded_context, snapshot_name) else {
        return Ok(None);
    };
    let [only_tag] = consistency_tags else {
        return Ok(None);
    };
    if only_tag.key != tag_key {
        return Ok(None);
    }
    let Some(tag_value) = &only_tag.value else {
        return Ok(None);
    };

    let version = snapshot_dispatcher
        .version(bounded_context, snapshot_name)
        .unwrap_or(0);
    let stored = get_current_snapshot_rows(
        pool,
        bounded_context,
        &[(snapshot_name, tag_key, tag_value.as_str(), version)],
    )
    .await?
    .pop()
    .flatten();
    let (as_of_sequence, state_json) = match stored {
        Some((as_of_sequence, state_json)) => (as_of_sequence, state_json),
        _ => (
            -1,
            snapshot_dispatcher
                .default_state(bounded_context, snapshot_name)
                .unwrap_or_default(),
        ),
    };
    Ok(Some(ResolvedSnapshot {
        state_json,
        as_of_sequence,
    }))
}

/// The background catch-up task's own progress marker for every
/// registered snapshot in one bounded context, in one query -
/// issue #15's batched replacement for what used to be a `get_snapshot_progress`
/// call per snapshot name (one query each). A name absent from the
/// returned map has never had a catch-up tick yet - `catch_up_snapshots`
/// treats that the same as this function's own predecessor did
/// (`unwrap_or(-1)` at the call site), just without a per-name round
/// trip to discover it. Plain read, no lock: only used to compute
/// `catch_up_snapshots`' own starting point for the *next* tick, never
/// to decide whether a specific write is safe - that's
/// `fold_snapshot_chunk_in_tx`'s own job, per row.
pub(super) async fn list_snapshot_progress_for_bounded_context(
    pool: &Pool,
    bounded_context: &str,
) -> crate::error::Result<std::collections::HashMap<String, i64>> {
    let schema = schema_ident(bounded_context);
    let rows: Vec<(String, i64)> = sqlx::query_as(sqlx::AssertSqlSafe(format!(
        "SELECT snapshot_name, caught_up_to FROM {schema}.snapshot_progress"
    )))
    .fetch_all(pool)
    .await?;
    Ok(rows.into_iter().collect())
}

/// Advances (or seeds) one snapshot's own progress marker - called once
/// per event `catch_up_snapshots` processes, for every registered
/// snapshot, regardless of whether that particular event actually
/// touched any of its rows - the identical "position always advances,
/// state only changes when consumed" treatment `Projection`'s own
/// `caught_up_to` already gets.
pub(super) async fn upsert_snapshot_progress(
    executor: impl sqlx::PgExecutor<'_>,
    schema: &str,
    snapshot_name: &str,
    caught_up_to: i64,
) -> crate::error::Result<()> {
    sqlx::query(sqlx::AssertSqlSafe(format!(
        "INSERT INTO {schema}.snapshot_progress (snapshot_name, caught_up_to) VALUES ($1, $2) \
         ON CONFLICT (snapshot_name) DO UPDATE SET caught_up_to = $2"
    )))
    .bind(snapshot_name)
    .bind(caught_up_to)
    .execute(executor)
    .await?;
    Ok(())
}

/// One projection instance's own materialised state, JSON-encoded -
/// `None` when nothing has touched this `(projection_name, key)` pair
/// yet (a legitimate, common state now that instances are created
/// lazily - a customer with no purchase history yet, say - not an
/// error; `resolvers::projection_query` falls back to
/// `ProjectionDispatcher::default_state` for it, the same value a fresh
/// instance would lazily start from).
#[tracing::instrument(skip_all, fields(bounded_context = %bounded_context))]
pub async fn get_projection_state(
    pool: &Pool,
    bounded_context: &str,
    projection_name: &str,
    key: &str,
) -> crate::error::Result<Option<String>> {
    let schema = schema_ident(bounded_context);
    let row: Option<(String,)> = sqlx::query_as(sqlx::AssertSqlSafe(format!(
        "SELECT state FROM {schema}.projection_state WHERE projection_name = $1 AND key = $2"
    )))
    .bind(projection_name)
    .bind(key)
    .fetch_optional(pool)
    .await?;
    Ok(row.map(|(state,)| state))
}

/// `get_projection_state`'s own twin, also returning the row's `owner`
/// column - cross-tenant projection read fix (docs/architecture.md's own
/// write-up of this pass). A separate function rather than changing
/// `get_projection_state`'s own return shape: that function has many
/// existing callers (tests included) uninterested in `owner` at all: only
/// `projection_query`'s resolver, which needs `owner` to enforce
/// `RoleAccessMapping.scope` (see `projections::query_projection`), calls
/// this one instead. `None` for "no row at all" (an untouched key) is not
/// distinguished from `Some((state, None))` at the SQL level by this
/// function - only the caller decides what "no proven owner" versus "no
/// row yet" means for its own enforcement.
pub async fn get_projection_state_and_owner(
    pool: &Pool,
    bounded_context: &str,
    projection_name: &str,
    key: &str,
) -> crate::error::Result<Option<(String, Option<String>)>> {
    let schema = schema_ident(bounded_context);
    let row: Option<(String, Option<String>)> = sqlx::query_as(sqlx::AssertSqlSafe(format!(
        "SELECT state, owner FROM {schema}.projection_state \
         WHERE projection_name = $1 AND key = $2"
    )))
    .bind(projection_name)
    .bind(key)
    .fetch_optional(pool)
    .await?;
    Ok(row)
}

/// A projection instance as stored, read in one statement, so the position
/// is the one the state was folded to.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StoredProjectionRow {
    /// The state, JSON-encoded.
    pub state: String,
    /// The owner column; `None` when no event has proven one.
    pub owner: Option<String>,
    /// The sequence of the last event folded into it, -1 for none.
    pub as_of_sequence: i64,
}

/// One instance's stored row, for serving it: `None` for an untouched key.
pub async fn get_stored_projection_row(
    pool: &Pool,
    bounded_context: &str,
    projection_name: &str,
    key: &str,
) -> crate::error::Result<Option<StoredProjectionRow>> {
    let schema = schema_ident(bounded_context);
    let row: Option<(String, Option<String>, i64)> = sqlx::query_as(sqlx::AssertSqlSafe(format!(
        "SELECT state, owner, as_of_sequence FROM {schema}.projection_state \
         WHERE projection_name = $1 AND key = $2"
    )))
    .bind(projection_name)
    .bind(key)
    .fetch_optional(pool)
    .await?;
    Ok(
        row.map(|(state, owner, as_of_sequence)| StoredProjectionRow {
            state,
            owner,
            as_of_sequence,
        }),
    )
}

/// [`get_projection_state_and_owner`] for many `keys` of one projection in
/// one statement - federation's `_entities` resolves a router's whole page
/// of instances at once (docs/architecture.md §199). Keys with no row are
/// absent from the map.
pub async fn get_projection_states_and_owners(
    pool: &Pool,
    bounded_context: &str,
    projection_name: &str,
    keys: &[String],
) -> crate::error::Result<std::collections::HashMap<String, StoredProjectionRow>> {
    let schema = schema_ident(bounded_context);
    let rows: Vec<(String, String, Option<String>, i64)> =
        sqlx::query_as(sqlx::AssertSqlSafe(format!(
            "SELECT key, state, owner, as_of_sequence FROM {schema}.projection_state \
             WHERE projection_name = $1 AND key = ANY($2)"
        )))
        .bind(projection_name)
        .bind(keys)
        .fetch_all(pool)
        .await?;
    Ok(rows
        .into_iter()
        .map(|(key, state, owner, as_of_sequence)| {
            let row = StoredProjectionRow {
                state,
                owner,
                as_of_sequence,
            };
            (key, row)
        })
        .collect())
}

/// A building `ProjectionRebuild`'s own materialised state, JSON-encoded,
/// for one instance/`key`. `None` when either nothing is staged at all
/// or a staged rebuild hasn't reached this key yet (`catch_up_bounded_context`
/// hasn't reached it in a poll tick yet, or the dispatcher has never
/// recognised it - see `ProjectionDispatcher::default_state`). Mirrors
/// `get_projection_state` above - for tests and anything else wanting to
/// read this row directly outside the consumer's own row-locked
/// transaction.
#[tracing::instrument(skip_all, fields(bounded_context = %bounded_context))]
pub async fn get_projection_rebuild_state(
    pool: &Pool,
    bounded_context: &str,
    projection_name: &str,
    key: &str,
) -> crate::error::Result<Option<String>> {
    let schema = schema_ident(bounded_context);
    // Always the `'building'` row: a pending rebuild is never folded, so
    // it has no state of its own.
    let row: Option<(String,)> = sqlx::query_as(sqlx::AssertSqlSafe(format!(
        "SELECT state FROM {schema}.projection_rebuild_state \
         WHERE projection_name = $1 AND status = 'building' AND key = $2"
    )))
    .bind(projection_name)
    .bind(key)
    .fetch_optional(pool)
    .await?;
    Ok(row.map(|(state,)| state))
}

#[tracing::instrument(skip_all, fields(bounded_context = %bounded_context))]
/// Just `name`'s `caught_up_to` - `None` if no such projection, `Some(None)`
/// if it has folded nothing yet. The one column `ProjectionQuery`'s
/// `waitForSequence` loop polls, in one query rather than
/// [`get_projection`]'s three (docs/architecture.md §88).
pub async fn projection_caught_up_to(
    pool: &Pool,
    bounded_context: &str,
    name: &str,
) -> crate::error::Result<Option<Option<i64>>> {
    let schema = schema_ident(bounded_context);
    let row: Option<(Option<i64>,)> = sqlx::query_as(sqlx::AssertSqlSafe(format!(
        "SELECT caught_up_to FROM {schema}.projections WHERE name = $1"
    )))
    .bind(name)
    .fetch_optional(pool)
    .await?;
    Ok(row.map(|(caught_up_to,)| caught_up_to))
}

/// Reads one projection's header metadata without loading `consumed_event_types`.
/// Runs 1 SQL query on an existing bounded context (falling back on missing
/// schema/table errors to check whether the context exists, so missing or
/// hard-deleted contexts return `Ok(None)` without swallowing real SQL errors).
#[tracing::instrument(skip_all, fields(bounded_context = %bounded_context))]
pub async fn get_projection_header(
    pool: &Pool,
    bounded_context: &str,
    name: &str,
) -> crate::error::Result<Option<ProjectionHeader>> {
    let schema = schema_ident(bounded_context);
    let row: Option<ProjectionRow> = match sqlx::query_as(sqlx::AssertSqlSafe(format!(
        "SELECT {PROJECTION_COLUMNS} FROM {schema}.projections WHERE name = $1"
    )))
    .bind(name)
    .fetch_optional(pool)
    .await
    {
        Ok(row) => row,
        Err(err) => {
            let err: crate::error::Error = err.into();
            if is_missing_schema(&err)
                && get_bounded_context(pool, bounded_context).await?.is_none()
            {
                return Ok(None);
            }
            return Err(err);
        }
    };
    Ok(row.map(|r| r.into_header(bounded_context)))
}

/// Reads every projection's header metadata in `bounded_context`, sorted by
/// `name` (Rust `str::cmp`), without loading `consumed_event_types`. Runs
/// 1 SQL query on an existing bounded context (falling back on missing
/// schema/table errors to check whether the context exists, so missing or
/// hard-deleted contexts return `Ok(Vec::new())` without swallowing real SQL
/// errors).
#[tracing::instrument(skip_all, fields(bounded_context = %bounded_context))]
pub async fn list_projection_headers(
    pool: &Pool,
    bounded_context: &str,
) -> crate::error::Result<Vec<ProjectionHeader>> {
    let schema = schema_ident(bounded_context);
    let rows: Vec<ProjectionRow> = match sqlx::query_as(sqlx::AssertSqlSafe(format!(
        "SELECT {PROJECTION_COLUMNS} FROM {schema}.projections"
    )))
    .fetch_all(pool)
    .await
    {
        Ok(rows) => rows,
        Err(err) => {
            let err: crate::error::Error = err.into();
            if is_missing_schema(&err)
                && get_bounded_context(pool, bounded_context).await?.is_none()
            {
                return Ok(Vec::new());
            }
            return Err(err);
        }
    };
    let mut headers: Vec<ProjectionHeader> = rows
        .into_iter()
        .map(|row| row.into_header(bounded_context))
        .collect();
    headers.sort_by(|a, b| a.name.cmp(&b.name));
    Ok(headers)
}

/// Reads one `Projection` with its `consumed_event_types` loaded in a single
/// `JOIN {schema}.event_types` query.
pub async fn get_projection(
    pool: &Pool,
    bounded_context: &str,
    name: &str,
) -> crate::error::Result<Option<Projection>> {
    let Some(bc) = get_bounded_context(pool, bounded_context).await? else {
        return Ok(None);
    };
    let schema = schema_ident(bounded_context);
    let Some(row): Option<ProjectionRow> = sqlx::query_as(sqlx::AssertSqlSafe(format!(
        "SELECT {PROJECTION_COLUMNS} FROM {schema}.projections WHERE name = $1"
    )))
    .bind(name)
    .fetch_optional(pool)
    .await?
    else {
        return Ok(None);
    };
    let mut grouped = load_consumed_event_types(pool, &bc, Some(name)).await?;
    let consumed = grouped.remove(name).unwrap_or_default();
    Ok(Some(row.into_projection(bc, consumed)))
}

/// Every `Projection` registered in one bounded context - backs
/// `TypeRegistration`'s own `exposes: for projection in
/// bounded_context.projections`. Loads all `consumed_event_types` in one
/// `JOIN {schema}.event_types` query instead of per-projection or
/// per-event-type loops.
#[tracing::instrument(skip_all, fields(bounded_context = %bounded_context))]
pub async fn list_projections_for_bounded_context(
    pool: &Pool,
    bounded_context: &str,
) -> crate::error::Result<Vec<Projection>> {
    let Some(bc) = get_bounded_context(pool, bounded_context).await? else {
        return Ok(Vec::new());
    };
    let schema = schema_ident(bounded_context);
    let rows: Vec<ProjectionRow> = sqlx::query_as(sqlx::AssertSqlSafe(format!(
        "SELECT {PROJECTION_COLUMNS} FROM {schema}.projections"
    )))
    .fetch_all(pool)
    .await?;
    if rows.is_empty() {
        return Ok(Vec::new());
    }

    let mut grouped = load_consumed_event_types(pool, &bc, None).await?;
    let mut projections: Vec<Projection> = rows
        .into_iter()
        .map(|row| {
            let consumed = grouped.remove(&row.name).unwrap_or_default();
            row.into_projection(bc.clone(), consumed)
        })
        .collect();
    // Name order, and part of the contract for the same reason
    // `list_bounded_contexts`'s is: `skilj-graphql`'s schema build walks
    // these in order and resolves generated type-name collisions
    // first-wins, so whichever projection survives a collision is decided
    // by the order it walks them in. Two contexts colliding needs names
    // like `a_b` + `c` against `a` + `b_c`, but one bounded context can
    // collide with itself too - a nested `{parent}_{field}` type name can
    // equal another of its own top-level names - and then the row order
    // Postgres happens to return is what decides it.
    projections.sort_by(|a, b| a.name.cmp(&b.name));
    Ok(projections)
}

/// The names of `bounded_context`'s `sync` projections - all
/// `insert_event_and_update_sync_projections_in_tx` needs of them (the
/// `ProjectionDispatcher` answers everything else by name). Every call
/// site fetches it once per commit and passes the same slice to every
/// event that commit inserts (issue #32).
///
/// Read on the caller's own transaction, after it took this bounded
/// context's `sequence` row lock: `promote_projection_rebuild` - the one
/// place a projection's `sync` flag can flip mid-flight - takes that same
/// lock before it promotes (drift audit finding #6), so the two can't
/// interleave. It must not be a separate pooled read (docs/architecture.md
/// §116): every other writer to this bounded context waits on that lock
/// holding a connection, so with a pool's worth of them waiting the
/// holder could never get a second one, and all of them failed at the
/// acquire timeout.
#[tracing::instrument(skip_all, fields(bounded_context = %bounded_context))]
pub async fn sync_projection_names(
    conn: &mut sqlx::PgConnection,
    bounded_context: &str,
) -> crate::error::Result<Vec<String>> {
    let schema = schema_ident(bounded_context);
    Ok(sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
        "SELECT name FROM {schema}.projections WHERE sync ORDER BY name"
    )))
    .fetch_all(conn)
    .await?)
}

#[derive(sqlx::FromRow)]
pub(super) struct ProjectionRebuildRow {
    pub(super) projection_name: String,
    pub(super) schema: String,
    pub(super) schema_version: i64,
    pub(super) sync: bool,
    pub(super) caught_up_to: Option<i64>,
    pub(super) status: String,
}

pub(super) fn projection_rebuild_status_to_str(status: ProjectionRebuildStatus) -> &'static str {
    match status {
        ProjectionRebuildStatus::Pending => "pending",
        ProjectionRebuildStatus::Building => "building",
    }
}

pub(super) fn projection_rebuild_status_from_str(s: &str) -> ProjectionRebuildStatus {
    match s {
        "building" => ProjectionRebuildStatus::Building,
        _ => ProjectionRebuildStatus::Pending,
    }
}

pub(super) const PROJECTION_REBUILD_COLUMNS: &str =
    "projection_name, schema, schema_version, sync, caught_up_to, status";

/// Loads `consumed_event_types` for one `projection_rebuilds` row in a single
/// `JOIN {schema}.event_types` query, naming `event_types` first for the
/// same reason as [`load_consumed_event_types`].
pub(super) async fn rebuild_consumed_event_types(
    pool: &Pool,
    bc: &BoundedContext,
    projection_name: &str,
    status: ProjectionRebuildStatus,
) -> crate::error::Result<Vec<EventType>> {
    let schema = schema_ident(&bc.name);
    let et_cols = aliased_event_type_columns("et");
    let rows: Vec<super::event_types::EventTypeRow> = sqlx::query_as(sqlx::AssertSqlSafe(format!(
        "SELECT {et_cols} \
         FROM {schema}.event_types et \
         JOIN {schema}.projection_rebuild_consumed_event_types j ON j.event_type_name = et.name \
         WHERE j.projection_name = $1 AND j.status = $2 \
         ORDER BY et.name"
    )))
    .bind(projection_name)
    .bind(projection_rebuild_status_to_str(status))
    .fetch_all(pool)
    .await?;

    let mut event_types: Vec<EventType> = rows
        .into_iter()
        .map(|row| row.into_domain(bc.clone()))
        .collect();
    event_types.sort_by(|a, b| a.name.cmp(&b.name));
    Ok(event_types)
}

pub(super) async fn replace_rebuild_consumed_event_types(
    conn: &mut sqlx::PgConnection,
    bounded_context: &str,
    projection_name: &str,
    status: ProjectionRebuildStatus,
    event_types: &[EventType],
) -> crate::error::Result<()> {
    let schema = schema_ident(bounded_context);
    let status = projection_rebuild_status_to_str(status);
    sqlx::query(sqlx::AssertSqlSafe(format!(
        "DELETE FROM {schema}.projection_rebuild_consumed_event_types \
         WHERE projection_name = $1 AND status = $2"
    )))
    .bind(projection_name)
    .bind(status)
    .execute(&mut *conn)
    .await?;
    for et in event_types {
        sqlx::query(sqlx::AssertSqlSafe(format!(
            "INSERT INTO {schema}.projection_rebuild_consumed_event_types \
             (projection_name, status, event_type_name) VALUES ($1,$2,$3)"
        )))
        .bind(projection_name)
        .bind(status)
        .bind(&et.name)
        .execute(&mut *conn)
        .await?;
    }
    Ok(())
}

/// Projection metadata read under a row lock together with whether live
/// folding is currently paused for this process.
pub(super) struct LockedProjection {
    pub(super) caught_up_to: Option<i64>,
    pub(super) sync: bool,
    pub(super) live_fold_paused: bool,
}

fn paused_without_rebuild_check(
    dispatcher: &dyn crate::plugin::ProjectionDispatcher,
    bounded_context: &str,
    name: &str,
    live_schema: &str,
) -> Option<bool> {
    if dispatcher.live_fold_compatible(bounded_context, name) {
        Some(false)
    } else if dispatcher
        .state_schema(bounded_context, name)
        .is_some_and(|compiled| compiled != live_schema)
    {
        Some(true)
    } else {
        None
    }
}

/// Locks `{schema}.projections` for `name` with `FOR SHARE` (`share = true`)
/// or `FOR NO KEY UPDATE` (`share = false`), returning `None` if the row does
/// not exist.
///
/// Statement 1 reads `(caught_up_to, sync, schema)` under the lock so
/// PostgreSQL `READ COMMITTED` EvalPlanQual refreshes all three columns if the
/// row was updated concurrently while waiting on the lock.
///
/// When `!dispatcher.live_fold_compatible(bounded_context, name)` and
/// `dispatcher.state_schema(...)` is `Some(compiled)` differing from
/// `live_schema`, live folding is already known to be paused (`true`) without
/// running Statement 2. Otherwise (when `state_schema` is `None` or equals
/// `live_schema`), Statement 2 checks
/// `EXISTS (SELECT 1 FROM {schema}.projection_rebuilds WHERE projection_name = $1)`
/// **under the held lock** rather than merging it into Statement 1:
/// `upsert_projection_rebuild` locks `{schema}.projections` with
/// `FOR NO KEY UPDATE` without updating it, so under `READ COMMITTED`
/// EvalPlanQual a merged `EXISTS` subquery would evaluate against the pre-wait
/// snapshot and miss a concurrently staged rebuild (docs/architecture.md §276).
pub(super) async fn lock_projection_and_check_paused(
    conn: &mut sqlx::PgConnection,
    bounded_context: &str,
    name: &str,
    dispatcher: &dyn crate::plugin::ProjectionDispatcher,
    share: bool,
) -> crate::error::Result<Option<LockedProjection>> {
    let schema = schema_ident(bounded_context);
    let lock_clause = if share {
        "FOR SHARE"
    } else {
        "FOR NO KEY UPDATE"
    };
    let row: Option<(Option<i64>, bool, String)> = sqlx::query_as(sqlx::AssertSqlSafe(format!(
        "SELECT caught_up_to, sync, schema FROM {schema}.projections WHERE name = $1 {lock_clause}"
    )))
    .bind(name)
    .fetch_optional(&mut *conn)
    .await?;
    let Some((caught_up_to, sync, live_schema)) = row else {
        return Ok(None);
    };
    let live_fold_paused =
        match paused_without_rebuild_check(dispatcher, bounded_context, name, &live_schema) {
            Some(paused) => paused,
            None => {
                sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
            "SELECT EXISTS (SELECT 1 FROM {schema}.projection_rebuilds WHERE projection_name = $1)"
        )))
                .bind(name)
                .fetch_one(&mut *conn)
                .await?
            }
        };
    Ok(Some(LockedProjection {
        caught_up_to,
        sync,
        live_fold_paused,
    }))
}

/// Batched counterpart of [`lock_projection_and_check_paused`] for multi-projection
/// sync folds (docs/architecture.md §276, §277).
///
/// Short-circuits empty `names` with zero queries and delegates a single name
/// to [`lock_projection_and_check_paused`]. For multiple names, Statement 1
/// locks rows in deterministic `ORDER BY name` order, and Statement 2 checks
/// `projection_rebuilds` in a separate statement under the held locks **only**
/// when at least one returned projection requires it, preserving `READ COMMITTED`
/// EvalPlanQual semantics against `upsert_projection_rebuild`.
pub(super) async fn lock_projections_and_check_paused(
    conn: &mut sqlx::PgConnection,
    bounded_context: &str,
    names: &[String],
    dispatcher: &dyn crate::plugin::ProjectionDispatcher,
    share: bool,
) -> crate::error::Result<std::collections::HashMap<String, LockedProjection>> {
    let mut locked = std::collections::HashMap::new();
    match names {
        [] => return Ok(locked),
        [name] => {
            if let Some(entry) =
                lock_projection_and_check_paused(conn, bounded_context, name, dispatcher, share)
                    .await?
            {
                locked.insert(name.clone(), entry);
            }
            return Ok(locked);
        }
        _ => {}
    }
    let schema = schema_ident(bounded_context);
    let lock_clause = if share {
        "FOR SHARE"
    } else {
        "FOR NO KEY UPDATE"
    };
    let rows: Vec<(String, Option<i64>, bool, String)> =
        sqlx::query_as(sqlx::AssertSqlSafe(format!(
            "SELECT name, caught_up_to, sync, schema FROM {schema}.projections \
             WHERE name = ANY($1) ORDER BY name {lock_clause}"
        )))
        .bind(names)
        .fetch_all(&mut *conn)
        .await?;

    let mut preliminary = Vec::with_capacity(rows.len());
    let mut needs_rebuild_check = Vec::new();
    for (name, caught_up_to, sync, live_schema) in rows {
        let paused = paused_without_rebuild_check(dispatcher, bounded_context, &name, &live_schema);
        if paused.is_none() {
            needs_rebuild_check.push(name.clone());
        }
        preliminary.push((name, caught_up_to, sync, paused));
    }

    let rebuilding: std::collections::HashSet<String> = if needs_rebuild_check.is_empty() {
        std::collections::HashSet::new()
    } else {
        let found: Vec<(String,)> = sqlx::query_as(sqlx::AssertSqlSafe(format!(
            "SELECT DISTINCT projection_name FROM {schema}.projection_rebuilds \
             WHERE projection_name = ANY($1)"
        )))
        .bind(&needs_rebuild_check)
        .fetch_all(&mut *conn)
        .await?;
        found.into_iter().map(|(name,)| name).collect()
    };

    for (name, caught_up_to, sync, paused) in preliminary {
        let live_fold_paused = paused.unwrap_or_else(|| rebuilding.contains(&name));
        locked.insert(
            name,
            LockedProjection {
                caught_up_to,
                sync,
                live_fold_paused,
            },
        );
    }
    Ok(locked)
}

/// Upsert **within `rebuild.status`'s own row** - matching
/// `RegisterProjection`'s own "restaging replaces the pending row"
/// semantics (`ON CONFLICT (projection_name, status)`, not
/// `projection_name` alone - see `provision_bounded_context_schema`'s own
/// doc comment on why one projection can have both a pending and a
/// building row at once). Never call this to persist a *status
/// transition* (pending becoming building) - that would leave the old
/// row behind as a stale duplicate under its own now-wrong status instead
/// of replacing it; see `transition_projection_rebuild_to_building` for
/// that case, the only one `rebuild_projection`'s own output is ever fed
/// into.
///
/// Note that `register_projection`'s own struct-update construction
/// (`ProjectionRebuild { caught_up_to: None, ..staged.clone() }`) sets
/// `caught_up_to` back to `None` on every restage - any progress
/// `catch_up_bounded_context` had already made toward the old
/// `schema`/`consumed_event_types` is invalidated the moment this is
/// called. This function doesn't touch `projection_rebuild_state` itself,
/// since `catch_up_bounded_context` is what notices `caught_up_to = None`
/// and resets that row, using whatever the *current* dispatcher considers
/// the default (see `ProjectionDispatcher::default_state`'s own doc
/// comment for why it, not this function, has to be the one deciding
/// that value).
#[tracing::instrument(skip_all)]
pub async fn upsert_projection_rebuild(
    pool: &Pool,
    rebuild: &ProjectionRebuild,
) -> crate::error::Result<()> {
    let schema = schema_ident(&rebuild.projection.bounded_context.name);
    let mut tx = pool.begin().await?;
    sqlx::query(sqlx::AssertSqlSafe(format!(
        "SELECT 1 FROM {schema}.sequence FOR UPDATE"
    )))
    .execute(&mut *tx)
    .await?;
    sqlx::query(sqlx::AssertSqlSafe(format!(
        "SELECT 1 FROM {schema}.projections WHERE name = $1 FOR NO KEY UPDATE"
    )))
    .bind(&rebuild.projection.name)
    .execute(&mut *tx)
    .await?;
    sqlx::query(sqlx::AssertSqlSafe(format!(
        "INSERT INTO {schema}.projection_rebuilds ({PROJECTION_REBUILD_COLUMNS}) \
         VALUES ($1,$2,$3,$4,$5,$6) \
         ON CONFLICT (projection_name, status) DO UPDATE SET \
            schema = EXCLUDED.schema, schema_version = EXCLUDED.schema_version, \
            sync = EXCLUDED.sync, caught_up_to = EXCLUDED.caught_up_to"
    )))
    .bind(&rebuild.projection.name)
    .bind(&rebuild.schema)
    .bind(rebuild.schema_version)
    .bind(rebuild.sync)
    .bind(rebuild.caught_up_to)
    .bind(projection_rebuild_status_to_str(rebuild.status))
    .execute(&mut *tx)
    .await?;
    replace_rebuild_consumed_event_types(
        &mut tx,
        &rebuild.projection.bounded_context.name,
        &rebuild.projection.name,
        rebuild.status,
        &rebuild.consumed_event_types,
    )
    .await?;
    crate::db::commit(tx).await?;
    Ok(())
}

/// Persists `rebuild_projection`'s own output - a pending row transitioning
/// to building, per `rule RebuildProjection`'s `ensures: staged.status =
/// building`. One transaction: the old `(projection_name, 'pending')` row
/// and its own join rows are deleted, and the new `(projection_name,
/// 'building')` row (`rebuild`, already carrying `status: Building`) is
/// inserted in their place - never both left behind as if this were two
/// independent rows, and never a window in which neither exists if this
/// fails partway. `ON CONFLICT (projection_name, status) DO UPDATE` on the
/// insert half is defensive, not the expected path: `RebuildProjection`'s
/// own `requires: staged.status = pending` doesn't check for an
/// *already*-building row, so a caller triggering it while one is still
/// replaying re-stages the build under the freshly toggled row rather
/// than erroring - still at most one building row afterward, satisfying
/// `UniqueRebuildPerProjectionAndStatus` either way.
///
/// The caller's own `staged` snapshot is only a pre-check, not a lock -
/// the same lesson `promote_projection_rebuild` already recorded (drift
/// audit finding #6) and `upsert_projection_rebuild` already applies. A
/// concurrent `discardProjectionRebuild` can delete the pending row in
/// the gap between that read and this call, so this function locks the
/// parent `{schema}.projections` row with `FOR NO KEY UPDATE` (the same
/// lock `upsert_projection_rebuild` takes, serializing the two mutations
/// against each other) and re-checks that the pending row still exists
/// under it before deleting/inserting. If a concurrent discard already
/// removed it, this returns `NoProjectionRebuildStaged` instead of
/// resurrecting a building row from a stale read - without this, the
/// background catch-up worker would fold and promote the resurrected
/// rebuild, violating `DiscardProjectionRebuild`'s `ensures: not exists
/// staged` (the discarded, possibly schema-incompatible definition
/// becomes live, unrecoverably on an archived bounded context).
#[tracing::instrument(skip_all)]
pub async fn transition_projection_rebuild_to_building(
    pool: &Pool,
    rebuild: &ProjectionRebuild,
) -> crate::error::Result<()> {
    debug_assert_eq!(
        rebuild.status,
        ProjectionRebuildStatus::Building,
        "transition_projection_rebuild_to_building's own rebuild must already carry status: \
         Building - rebuild_projection's own output does"
    );
    let mut tx = pool.begin().await?;
    let schema = schema_ident(&rebuild.projection.bounded_context.name);
    let pending = projection_rebuild_status_to_str(ProjectionRebuildStatus::Pending);

    // Lock the parent projection row so a concurrent `discardProjectionRebuild`
    // (which takes the same lock in `delete_projection_rebuild`) can't
    // interleave its DELETE with this transition - the same treatment
    // `upsert_projection_rebuild` already gives a restage.
    sqlx::query(sqlx::AssertSqlSafe(format!(
        "SELECT 1 FROM {schema}.projections WHERE name = $1 FOR NO KEY UPDATE"
    )))
    .bind(&rebuild.projection.name)
    .execute(&mut *tx)
    .await?;

    // Re-check that the pending row the caller's snapshot saw still exists
    // under the lock. A concurrent discard that committed first will have
    // deleted it; resurrecting a building row from the stale read would let
    // the background worker fold and promote a definition an admin discarded.
    let staged: Option<(String,)> = sqlx::query_as(sqlx::AssertSqlSafe(format!(
        "SELECT projection_name FROM {schema}.projection_rebuilds \
         WHERE projection_name = $1 AND status = $2"
    )))
    .bind(&rebuild.projection.name)
    .bind(pending)
    .fetch_optional(&mut *tx)
    .await?;
    if staged.is_none() {
        return Err(crate::projections::Error::NoProjectionRebuildStaged.into());
    }

    sqlx::query(sqlx::AssertSqlSafe(format!(
        "DELETE FROM {schema}.projection_rebuild_consumed_event_types \
         WHERE projection_name = $1 AND status = $2"
    )))
    .bind(&rebuild.projection.name)
    .bind(pending)
    .execute(&mut *tx)
    .await?;
    sqlx::query(sqlx::AssertSqlSafe(format!(
        "DELETE FROM {schema}.projection_rebuilds WHERE projection_name = $1 AND status = $2"
    )))
    .bind(&rebuild.projection.name)
    .bind(pending)
    .execute(&mut *tx)
    .await?;

    sqlx::query(sqlx::AssertSqlSafe(format!(
        "INSERT INTO {schema}.projection_rebuilds ({PROJECTION_REBUILD_COLUMNS}) \
         VALUES ($1,$2,$3,$4,$5,$6) \
         ON CONFLICT (projection_name, status) DO UPDATE SET \
            schema = EXCLUDED.schema, schema_version = EXCLUDED.schema_version, \
            sync = EXCLUDED.sync, caught_up_to = EXCLUDED.caught_up_to"
    )))
    .bind(&rebuild.projection.name)
    .bind(&rebuild.schema)
    .bind(rebuild.schema_version)
    .bind(rebuild.sync)
    .bind(rebuild.caught_up_to)
    .bind(projection_rebuild_status_to_str(rebuild.status))
    .execute(&mut *tx)
    .await?;
    let building = projection_rebuild_status_to_str(rebuild.status);
    sqlx::query(sqlx::AssertSqlSafe(format!(
        "DELETE FROM {schema}.projection_rebuild_consumed_event_types \
         WHERE projection_name = $1 AND status = $2"
    )))
    .bind(&rebuild.projection.name)
    .bind(building)
    .execute(&mut *tx)
    .await?;
    for et in &rebuild.consumed_event_types {
        sqlx::query(sqlx::AssertSqlSafe(format!(
            "INSERT INTO {schema}.projection_rebuild_consumed_event_types \
             (projection_name, status, event_type_name) VALUES ($1,$2,$3)"
        )))
        .bind(&rebuild.projection.name)
        .bind(building)
        .bind(&et.name)
        .execute(&mut *tx)
        .await?;
    }

    crate::db::commit(tx).await?;
    Ok(())
}

/// Just `projection_name`'s `caught_up_to` for the rebuild at `status` -
/// `None` if no such rebuild row exists, `Some(None)` if it has folded nothing yet.
pub(super) async fn projection_rebuild_caught_up_to(
    pool: &Pool,
    bounded_context: &str,
    projection_name: &str,
    status: ProjectionRebuildStatus,
) -> crate::error::Result<Option<Option<i64>>> {
    let schema = schema_ident(bounded_context);
    let row: Option<(Option<i64>,)> = sqlx::query_as(sqlx::AssertSqlSafe(format!(
        "SELECT caught_up_to FROM {schema}.projection_rebuilds \
         WHERE projection_name = $1 AND status = $2"
    )))
    .bind(projection_name)
    .bind(projection_rebuild_status_to_str(status))
    .fetch_optional(pool)
    .await?;
    Ok(row.map(|(caught_up_to,)| caught_up_to))
}

/// `None` when this projection has no rebuild staged *at this `status`* -
/// the `staged` parameter `register_projection`/`rebuild_projection`/
/// `discard_projection_rebuild` each expect "as already looked up by the
/// caller" (see their own doc comments) is always the *pending* row per
/// the spec's own `let staged = ProjectionRebuild{projection: ...,
/// status: pending}` in every one of those three rules -
/// `catch_up_bounded_context` is the one caller that asks for `Building`
/// instead.
#[tracing::instrument(skip_all, fields(bounded_context = %bounded_context))]
pub async fn get_projection_rebuild(
    pool: &Pool,
    bounded_context: &str,
    projection_name: &str,
    status: ProjectionRebuildStatus,
) -> crate::error::Result<Option<ProjectionRebuild>> {
    let Some(projection) = get_projection(pool, bounded_context, projection_name).await? else {
        return Ok(None);
    };
    let schema = schema_ident(bounded_context);
    let Some(row): Option<ProjectionRebuildRow> = sqlx::query_as(sqlx::AssertSqlSafe(format!(
        "SELECT {PROJECTION_REBUILD_COLUMNS} FROM {schema}.projection_rebuilds \
         WHERE projection_name = $1 AND status = $2"
    )))
    .bind(projection_name)
    .bind(projection_rebuild_status_to_str(status))
    .fetch_optional(pool)
    .await?
    else {
        return Ok(None);
    };
    debug_assert_eq!(
        row.projection_name, projection_name,
        "projection_rebuilds row matched the WHERE clause but its own projection_name column disagrees"
    );
    let consumed =
        rebuild_consumed_event_types(pool, &projection.bounded_context, projection_name, status)
            .await?;
    Ok(Some(ProjectionRebuild {
        projection,
        schema: row.schema,
        schema_version: row.schema_version,
        consumed_event_types: consumed,
        sync: row.sync,
        caught_up_to: row.caught_up_to,
        status: projection_rebuild_status_from_str(&row.status),
    }))
}

/// Persists `discard_projection_rebuild`'s outcome - the spec's own
/// `ensures` is a deletion (`not exists staged`), which that pure
/// function can't perform itself (see its own doc comment); this is the
/// caller-side deletion it hands back to. `status` is always `Pending` in
/// practice - `DiscardProjectionRebuild`'s own `staged` is a pending row
/// by definition (see `rule DiscardProjectionRebuild`'s `let`) - but a
/// real parameter rather than hardcoded, matching `get_projection_rebuild`'s
/// own shape, since the caller (not this function) is what already knows
/// which row `discard_projection_rebuild`'s own `staged` argument was.
///
/// The caller's own `staged` snapshot is only a pre-check, not a lock -
/// a concurrent `rebuildProjection` can transition the pending row to
/// building in the gap between that read and this call. This function
/// locks the parent `{schema}.projections` row with `FOR NO KEY UPDATE`
/// (the same lock `upsert_projection_rebuild` and
/// `transition_projection_rebuild_to_building` take, serializing the two
/// mutations against each other) and checks the `projection_rebuilds`
/// DELETE's row count: 0 rows means a concurrent transition already moved
/// the pending row to building, so this returns
/// `NoProjectionRebuildStaged` instead of reporting a silent no-op as
/// success - the mirror image of the transition's own re-check.
#[tracing::instrument(skip_all, fields(bounded_context = %bounded_context))]
pub async fn delete_projection_rebuild(
    pool: &Pool,
    bounded_context: &str,
    projection_name: &str,
    status: ProjectionRebuildStatus,
) -> crate::error::Result<()> {
    let schema = schema_ident(bounded_context);
    let status = projection_rebuild_status_to_str(status);
    let mut tx = pool.begin().await?;

    // Lock the parent projection row so a concurrent
    // `transition_projection_rebuild_to_building` (which takes the same
    // lock) can't interleave its pending→building transition with this
    // discard - the same treatment `upsert_projection_rebuild` gives a
    // restage.
    sqlx::query(sqlx::AssertSqlSafe(format!(
        "SELECT 1 FROM {schema}.projections WHERE name = $1 FOR NO KEY UPDATE"
    )))
    .bind(projection_name)
    .execute(&mut *tx)
    .await?;

    sqlx::query(sqlx::AssertSqlSafe(format!(
        "DELETE FROM {schema}.projection_rebuild_consumed_event_types \
         WHERE projection_name = $1 AND status = $2"
    )))
    .bind(projection_name)
    .bind(status)
    .execute(&mut *tx)
    .await?;
    let deleted = sqlx::query(sqlx::AssertSqlSafe(format!(
        "DELETE FROM {schema}.projection_rebuilds WHERE projection_name = $1 AND status = $2"
    )))
    .bind(projection_name)
    .bind(status)
    .execute(&mut *tx)
    .await?;
    // 0 rows means a concurrent `transition_projection_rebuild_to_building`
    // already moved this pending row to building - report the same
    // `NoProjectionRebuildStaged` the pure function's own `staged = None`
    // check gives, rather than a silent success that leaves the building
    // row the admin intended to discard in place.
    if deleted.rows_affected() == 0 {
        return Err(crate::projections::Error::NoProjectionRebuildStaged.into());
    }

    crate::db::commit(tx).await?;
    Ok(())
}

// --- Partition progress tables ---

/// issue #25's investigation (docs/architecture.md §50/§51) -
/// one row per `(projection_name, partition_index)` a partitioned async
/// `Projection` (`Projection::PARTITION_COUNT > 1`) has ever had a
/// `catch_up_partitioned_projection` tick seed or advance. `caught_up_to`
/// here is this one partition's own position, distinct from
/// `projections.caught_up_to` - the latter stays the single external
/// source of truth (`Projection.caughtUpTo` over GraphQL,
/// `wait_until_caught_up`), rolled up as the `MIN(caught_up_to)` across
/// a projection's own partition rows every tick. `DEFAULT -1` matches
/// `projection_state.as_of_sequence`'s own "nothing folded yet"
/// convention. `partition_count` records the `Projection::PARTITION_COUNT`
/// the writing instance used, so `catch_up_partitioned_projection` can
/// detect a rolling deploy running a different count and refuse to trust
/// watermarks advanced under a different key→partition mapping (see that
/// function's own doc comment for the full safety argument). `NULL` for
/// rows written before this column existed — treated as "count unknown,
/// trust it" so a deploy of this fix onto an already-provisioned context
/// with no count change is a no-op. Same `impl PgExecutor`/`CREATE TABLE
/// IF NOT EXISTS` + `ALTER TABLE ... ADD COLUMN IF NOT EXISTS` treatment
/// as every sibling `ensure_*_table` function here - see
/// `ensure_idempotency_keys_table`'s own doc comment for the full
/// "brand-new bounded context vs. patching an already-provisioned one"
/// story.
pub async fn ensure_projection_partition_progress_table<'e>(
    executor: impl sqlx::PgExecutor<'e>,
    bounded_context: &str,
) -> crate::error::Result<()> {
    let schema = schema_ident(bounded_context);
    sqlx::raw_sql(sqlx::AssertSqlSafe(format!(
        "CREATE TABLE IF NOT EXISTS {schema}.projection_partition_progress (
            projection_name TEXT NOT NULL REFERENCES {schema}.projections (name),
            partition_index INT NOT NULL,
            caught_up_to BIGINT NOT NULL DEFAULT -1,
            partition_count INT,
            updated_at TIMESTAMPTZ NOT NULL,
            PRIMARY KEY (projection_name, partition_index)
        );
        {patch}",
        patch = add_columns_patch(
            &schema,
            "projection_partition_progress",
            &["partition_count"],
            format!("ALTER TABLE {schema}.projection_partition_progress ADD COLUMN IF NOT EXISTS partition_count INT")
        )
    )))
    .execute(executor)
    .await?;
    Ok(())
}

/// `Snapshot`'s own twin of `ensure_projection_partition_progress_table`
/// just above - one row per `(snapshot_name, partition_index)` a
/// partitioned `Snapshot` (`Snapshot::PARTITION_COUNT > 1`) has ever had
/// a `catch_up_partitioned_snapshot` tick seed or advance
/// (docs/architecture.md §52). `caught_up_to` is this one partition's
/// own position, distinct from `snapshot_progress.caught_up_to` - the
/// latter stays the single external rollup (`MIN(caught_up_to)` across
/// a snapshot's own partition rows every tick), the identical relation
/// `projections.caught_up_to`/`projection_partition_progress` already
/// has. `DEFAULT -1` matches `snapshots.as_of_sequence`'s own "nothing
/// folded yet" convention. `partition_count` records the writing
/// instance's `Snapshot::PARTITION_COUNT` for the identical mismatch-
/// detection purpose `ensure_projection_partition_progress_table`'s own
/// doc comment describes. No `REFERENCES` clause, unlike the
/// `Projection` twin - `snapshots` has no backing registration table to
/// reference, so there's nothing to foreign-key against and no
/// table-creation-ordering constraint here.
pub async fn ensure_snapshot_partition_progress_table<'e>(
    executor: impl sqlx::PgExecutor<'e>,
    bounded_context: &str,
) -> crate::error::Result<()> {
    let schema = schema_ident(bounded_context);
    sqlx::raw_sql(sqlx::AssertSqlSafe(format!(
        "CREATE TABLE IF NOT EXISTS {schema}.snapshot_partition_progress (
            snapshot_name TEXT NOT NULL,
            partition_index INT NOT NULL,
            caught_up_to BIGINT NOT NULL DEFAULT -1,
            partition_count INT,
            updated_at TIMESTAMPTZ NOT NULL,
            PRIMARY KEY (snapshot_name, partition_index)
        );
        {patch}",
        patch = add_columns_patch(
            &schema,
            "snapshot_partition_progress",
            &["partition_count"],
            format!("ALTER TABLE {schema}.snapshot_partition_progress ADD COLUMN IF NOT EXISTS partition_count INT")
        )
    )))
    .execute(executor)
    .await?;
    Ok(())
}

// --- Partition progress tables ---

/// issue #25's investigation (docs/architecture.md §50/§51) -
/// one row per `(projection_name, partition_index)` a partitioned async
/// `Projection` (`Projection::PARTITION_COUNT > 1`) has ever had a
/// `catch_up_partitioned_projection` tick seed or advance. `caught_up_to`
/// here is this one partition's own position, distinct from
/// `projections.caught_up_to` - the latter stays the single external
/// source of truth (`Projection.caughtUpTo` over GraphQL,
/// `wait_until_caught_up`), rolled up as the `MIN(caught_up_to)` across
/// a projection's own partition rows every tick. `DEFAULT -1` matches
/// `projection_state.as_of_sequence`'s own "nothing folded yet"
/// convention. `partition_count` records the `Projection::PARTITION_COUNT`
/// the writing instance used, so `catch_up_partitioned_projection` can
/// detect a rolling deploy running a different count and refuse to trust
/// watermarks advanced under a different key→partition mapping (see that
/// function's own doc comment for the full safety argument). `NULL` for
/// rows written before this column existed — treated as "count unknown,
/// trust it" so a deploy of this fix onto an already-provisioned context
/// with no count change is a no-op. Same `impl PgExecutor`/`CREATE TABLE
/// IF NOT EXISTS` + `ALTER TABLE ... ADD COLUMN IF NOT EXISTS` treatment
/// as every sibling `ensure_*_table` function here - see
/// `ensure_idempotency_keys_table`'s own doc comment for the full
/// "brand-new bounded context vs. patching an already-provisioned one"
/// story.
pub async fn ensure_projection_partition_progress_table<'e>(
    executor: impl sqlx::PgExecutor<'e>,
    bounded_context: &str,
) -> crate::error::Result<()> {
    let schema = schema_ident(bounded_context);
    sqlx::raw_sql(sqlx::AssertSqlSafe(format!(
        "CREATE TABLE IF NOT EXISTS {schema}.projection_partition_progress (
            projection_name TEXT NOT NULL REFERENCES {schema}.projections (name),
            partition_index INT NOT NULL,
            caught_up_to BIGINT NOT NULL DEFAULT -1,
            partition_count INT,
            updated_at TIMESTAMPTZ NOT NULL,
            PRIMARY KEY (projection_name, partition_index)
        );
        {patch}",
        patch = add_columns_patch(
            &schema,
            "projection_partition_progress",
            &["partition_count"],
            format!("ALTER TABLE {schema}.projection_partition_progress ADD COLUMN IF NOT EXISTS partition_count INT")
        )
    )))
    .execute(executor)
    .await?;
    Ok(())
}

/// `Snapshot`'s own twin of `ensure_projection_partition_progress_table`
/// just above - one row per `(snapshot_name, partition_index)` a
/// partitioned `Snapshot` (`Snapshot::PARTITION_COUNT > 1`) has ever had
/// a `catch_up_partitioned_snapshot` tick seed or advance
/// (docs/architecture.md §52). `caught_up_to` is this one partition's
/// own position, distinct from `snapshot_progress.caught_up_to` - the
/// latter stays the single external rollup (`MIN(caught_up_to)` across
/// a snapshot's own partition rows every tick), the identical relation
/// `projections.caught_up_to`/`projection_partition_progress` already
/// has. `DEFAULT -1` matches `snapshots.as_of_sequence`'s own "nothing
/// folded yet" convention. `partition_count` records the writing
/// instance's `Snapshot::PARTITION_COUNT` for the identical mismatch-
/// detection purpose `ensure_projection_partition_progress_table`'s own
/// doc comment describes. No `REFERENCES` clause, unlike the
/// `Projection` twin - `snapshots` has no backing registration table to
/// reference, so there's nothing to foreign-key against and no
/// table-creation-ordering constraint here.
pub async fn ensure_snapshot_partition_progress_table<'e>(
    executor: impl sqlx::PgExecutor<'e>,
    bounded_context: &str,
) -> crate::error::Result<()> {
    let schema = schema_ident(bounded_context);
    sqlx::raw_sql(sqlx::AssertSqlSafe(format!(
        "CREATE TABLE IF NOT EXISTS {schema}.snapshot_partition_progress (
            snapshot_name TEXT NOT NULL,
            partition_index INT NOT NULL,
            caught_up_to BIGINT NOT NULL DEFAULT -1,
            partition_count INT,
            updated_at TIMESTAMPTZ NOT NULL,
            PRIMARY KEY (snapshot_name, partition_index)
        );
        {patch}",
        patch = add_columns_patch(
            &schema,
            "snapshot_partition_progress",
            &["partition_count"],
            format!("ALTER TABLE {schema}.snapshot_partition_progress ADD COLUMN IF NOT EXISTS partition_count INT")
        )
    )))
    .execute(executor)
    .await?;
    Ok(())
}
