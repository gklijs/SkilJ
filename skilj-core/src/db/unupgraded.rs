//! Reads that create and upgrade nothing, for a database startup hasn't
//! brought up to date (docs/architecture.md §159, §259).

use super::*;

/// The keys among `tag_mappings` whose blindness disagrees with
/// `blind_keys`, the bounded context's blind tags: mapped blind without
/// being one, or plainly while being one - what the type upserts refuse
/// with `blind_tag_mismatch` (docs/architecture.md §205, §259). Each key
/// once, in mapping order.
pub fn blind_mapping_mismatches(tag_mappings: &[TagMapping], blind_keys: &[String]) -> Vec<String> {
    let mut mismatched: Vec<String> = Vec::new();
    for mapping in tag_mappings {
        if mapping.blind != blind_keys.contains(&mapping.key) && !mismatched.contains(&mapping.key)
        {
            mismatched.push(mapping.key.clone());
        }
    }
    mismatched
}

/// Whether the table or view `name` (schema-qualified, or in the search
/// path) exists - `bounded_contexts`, say, which no instance has created on
/// a database none has started on (docs/architecture.md §259).
pub async fn relation_exists(pool: &Pool, name: &str) -> crate::error::Result<bool> {
    Ok(sqlx::query_scalar("SELECT to_regclass($1) IS NOT NULL")
        .bind(name)
        .fetch_one(pool)
        .await?)
}

/// The tag keys of `bounded_context`'s stored blind tags, read without
/// creating anything: none when the bounded context predates the
/// `blind_tags` table (docs/architecture.md §259).
pub async fn stored_blind_tag_keys(
    pool: &Pool,
    bounded_context: &str,
) -> crate::error::Result<Vec<String>> {
    let schema = schema_ident(bounded_context);
    if !relation_exists(pool, &format!("{schema}.blind_tags")).await? {
        return Ok(Vec::new());
    }
    Ok(sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
        "SELECT tag_key FROM {schema}.blind_tags ORDER BY tag_key"
    )))
    .fetch_all(pool)
    .await?)
}

/// Whether a registered event or command type of `bounded_context` maps
/// `tag_key` in the clear - why [`register_blind_tag`] refuses a new blind
/// tag with `blind_tag_key_in_use` (docs/architecture.md §205). Reads only.
pub async fn tag_key_mapped_in_the_clear<'e>(
    executor: impl sqlx::PgExecutor<'e>,
    bounded_context: &str,
    tag_key: &str,
) -> crate::error::Result<bool> {
    let schema = schema_ident(bounded_context);
    let (in_use,): (bool,) = sqlx::query_as(sqlx::AssertSqlSafe(format!(
        "SELECT EXISTS (SELECT 1 FROM {schema}.event_types t, \
            jsonb_array_elements(t.tag_mappings) m \
            WHERE m->>'key' = $1 AND NOT coalesce((m->>'blind')::boolean, false)) \
         OR EXISTS (SELECT 1 FROM {schema}.command_types t, \
            jsonb_array_elements(t.tag_mappings) m \
            WHERE m->>'key' = $1 AND NOT coalesce((m->>'blind')::boolean, false))"
    )))
    .bind(tag_key)
    .fetch_one(executor)
    .await?;
    Ok(in_use)
}

/// The columns startup's schema upgrade adds to `event_types` and
/// `command_types`, with the value each then has in a stored row:
/// [`ensure_event_scoping_columns`], [`ensure_private_field_columns`] and
/// [`ensure_blob_field_columns`].
const UPGRADE_ADDED_TYPE_COLUMNS: [(&str, &str); 3] = [
    ("owner_tag_key", "NULL::text"),
    ("private_fields", "'[]'::jsonb"),
    ("blob_fields", "'[]'::jsonb"),
];

/// `columns`, a type table's column list, as a select list that reads a
/// bounded context whose `table` predates some of them as startup's schema
/// upgrade will leave it: each column the upgrade adds that is missing is
/// the value the upgrade gives it (docs/architecture.md §159, §259). Any
/// other missing column stays, and the read fails as the full one does.
pub(super) async fn columns_as_upgraded(
    pool: &Pool,
    bounded_context: &str,
    table: &str,
    columns: &str,
) -> crate::error::Result<String> {
    // `pg_attribute`, as the upgrade's own `add_columns_patch` decides:
    // unlike `information_schema`, it lists a column the role may not read.
    let present: Vec<String> = sqlx::query_scalar(
        "SELECT attname::text FROM pg_attribute \
         WHERE attrelid = to_regclass($1) AND attnum > 0 AND NOT attisdropped",
    )
    .bind(format!("{}.{table}", schema_ident(bounded_context)))
    .fetch_all(pool)
    .await?;
    Ok(columns
        .split(',')
        .map(str::trim)
        .map(|column| {
            match UPGRADE_ADDED_TYPE_COLUMNS
                .iter()
                .find(|(added, _)| *added == column)
            {
                Some((_, value)) if !present.iter().any(|p| p == column) => {
                    format!("{value} AS {column}")
                }
                _ => column.to_string(),
            }
        })
        .collect::<Vec<_>>()
        .join(", "))
}

/// A stored registration's state or payload schema, and its tag mappings
/// when its table has them, read with no column a later release added -
/// for a bounded context whose schema predates the columns the full read
/// selects (docs/architecture.md §159, §259). `None` when nothing is
/// registered under `name`.
pub async fn registration_schema(
    pool: &Pool,
    bounded_context: &str,
    table: RegistrationTable,
    name: &str,
) -> crate::error::Result<Option<(String, Vec<TagMapping>)>> {
    let schema = schema_ident(bounded_context);
    let has_tag_mappings: bool = sqlx::query_scalar(
        "SELECT EXISTS (SELECT 1 FROM information_schema.columns \
         WHERE table_schema = $1 AND table_name = $2 AND column_name = 'tag_mappings')",
    )
    .bind(format!("bc_{bounded_context}"))
    .bind(table.table())
    .fetch_one(pool)
    .await?;
    if has_tag_mappings {
        let row: Option<(String, Json<Vec<TagMapping>>)> =
            sqlx::query_as(sqlx::AssertSqlSafe(format!(
                "SELECT schema, tag_mappings FROM {schema}.{} WHERE name = $1",
                table.table()
            )))
            .bind(name)
            .fetch_optional(pool)
            .await?;
        Ok(row.map(|(schema, tag_mappings)| (schema, tag_mappings.0)))
    } else {
        let row: Option<(String,)> = sqlx::query_as(sqlx::AssertSqlSafe(format!(
            "SELECT schema FROM {schema}.{} WHERE name = $1",
            table.table()
        )))
        .bind(name)
        .fetch_optional(pool)
        .await?;
        Ok(row.map(|(schema,)| (schema, Vec::new())))
    }
}
