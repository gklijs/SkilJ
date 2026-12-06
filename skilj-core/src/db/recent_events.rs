//! The newest events of a bounded context, narrowed by event type and tags:
//! what the MCP servers' `read_events` tool reads (docs/architecture.md
//! §262).

use super::events::{
    all_event_types, event_tags_select, events_from_rows, EventRowAnyType, TagOrder,
};
use super::*;

/// The newest `limit` events of `bounded_context`, newest first: of one of
/// `event_types` (any type when empty), carrying every one of `tags` (a tag
/// whose value is `None` matches an event whose payload left the field
/// out). An unknown bounded context answers no events.
///
/// The first tag is read through `event_tags`, newest first and at most
/// `limit` per event type (docs/architecture.md §210), and every other tag
/// checked on the events it finds, as a consistency query item with tags
/// is read; without tags it walks the events backwards. Reads only.
#[tracing::instrument(skip_all, fields(bounded_context = %bounded_context))]
pub async fn list_recent_events_matching(
    pool: &Pool,
    bounded_context: &str,
    event_types: &[String],
    tags: &[Tag],
    limit: i64,
) -> crate::error::Result<Vec<Event>> {
    let Some(bc) = get_bounded_context(pool, bounded_context).await? else {
        return Ok(Vec::new());
    };
    let limit = limit.max(0);
    let schema = schema_ident(bounded_context);
    let columns = "event_type_name, sequence, payload, metadata_type, metadata_version, \
         metadata_client_id, metadata_created_at, metadata_correlation_id, \
         metadata_causation_id, tags, origin_kind, origin_source_content, \
         origin_source_context, origin_command_id";
    let rows: Vec<EventRowAnyType> = match tags.split_first() {
        None => {
            sqlx::query_as(sqlx::AssertSqlSafe(format!(
                "SELECT {columns} FROM {schema}.events \
                 WHERE (cardinality($1::text[]) = 0 OR event_type_name = ANY($1::text[])) \
                 ORDER BY sequence DESC LIMIT $2"
            )))
            .bind(event_types)
            .bind(limit)
            .fetch_all(pool)
            .await?
        }
        Some((first, rest)) => {
            // Parameters: the first tag's key and value, the types, the
            // other tags and the limit.
            let value = if first.value.is_some() {
                "= $2"
            } else {
                "IS NULL AND $2::text IS NULL"
            };
            let types = if event_types.is_empty() {
                all_event_types(&schema)
            } else {
                "$3::text[]".to_string()
            };
            let filter = format!(
                " AND EXISTS (SELECT 1 FROM {schema}.events r \
                 WHERE r.sequence = t.sequence AND r.tags @> $4::jsonb)"
            );
            let select = event_tags_select(
                &schema,
                "$1",
                value,
                &types,
                &filter,
                Some((TagOrder::Newest, "$5::bigint".to_string())),
            );
            sqlx::query_as(sqlx::AssertSqlSafe(format!(
                "SELECT {columns} FROM {schema}.events \
                 WHERE sequence = ANY(ARRAY({select})) \
                 AND (cardinality($3::text[]) = 0 OR event_type_name = ANY($3::text[])) \
                 ORDER BY sequence DESC LIMIT $5::bigint"
            )))
            .bind(&first.key)
            .bind(&first.value)
            .bind(event_types)
            .bind(serde_json::to_string(rest).expect("Tag serialisation is infallible"))
            .bind(limit)
            .fetch_all(pool)
            .await?
        }
    };
    events_from_rows(&mut *pool.acquire().await?, &bc, rows, None).await
}
