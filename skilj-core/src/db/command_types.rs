//! Persistence for command types rule groups.

use super::*;

// --- CommandType ---

#[derive(sqlx::FromRow)]
pub(super) struct CommandTypeRow {
    pub(super) name: String,
    pub(super) schema: String,
    pub(super) schema_version: i64,
    pub(super) tag_mappings: Json<Vec<TagMapping>>,
    pub(super) owner_tag_key: Option<String>,
    pub(super) sensitive_fields: Json<Vec<SensitiveField>>,
    pub(super) rest_trigger_allowed: bool,
    pub(super) private_fields: Json<Vec<PrivateField>>,
    pub(super) blob_fields: Json<Vec<crate::blob::BlobField>>,
}

impl CommandTypeRow {
    pub(super) fn into_domain(self, bounded_context: BoundedContext) -> CommandType {
        CommandType {
            bounded_context,
            name: self.name,
            schema: self.schema,
            schema_version: self.schema_version,
            tag_mappings: self.tag_mappings.0,
            owner_tag_key: self.owner_tag_key,
            sensitive_fields: self.sensitive_fields.0,
            private_fields: self.private_fields.0,
            blob_fields: self.blob_fields.0,
            rest_trigger_allowed: self.rest_trigger_allowed,
        }
    }
}

pub(super) const COMMAND_TYPE_COLUMNS: &str =
    "name, schema, schema_version, tag_mappings, owner_tag_key, \
    sensitive_fields, rest_trigger_allowed, private_fields, blob_fields";

/// [`get_event_type_before_upgrade`] for a command type: the stored
/// registration as startup's schema upgrade will leave it
/// (docs/architecture.md §259). Reads only.
pub async fn get_command_type_before_upgrade(
    pool: &Pool,
    bc: &BoundedContext,
    name: &str,
) -> crate::error::Result<Option<CommandType>> {
    let columns =
        columns_as_upgraded(pool, &bc.name, "command_types", COMMAND_TYPE_COLUMNS).await?;
    let schema = schema_ident(&bc.name);
    let row: Option<CommandTypeRow> = sqlx::query_as(sqlx::AssertSqlSafe(format!(
        "SELECT {columns} FROM {schema}.command_types WHERE name = $1"
    )))
    .bind(name)
    .fetch_optional(pool)
    .await?;
    Ok(row.map(|r| r.into_domain(bc.clone())))
}

/// See `upsert_event_type` above - same shape and reasoning.
#[tracing::instrument(skip_all)]
pub async fn upsert_command_type(pool: &Pool, ct: &CommandType) -> crate::error::Result<()> {
    check_blind_tag_mappings(pool, &ct.bounded_context.name, &ct.tag_mappings).await?;
    let schema = schema_ident(&ct.bounded_context.name);
    let mut tx = pool.begin().await?;
    let existing: Option<(Json<Vec<TagMapping>>,)> = sqlx::query_as(sqlx::AssertSqlSafe(format!(
        "SELECT tag_mappings FROM {schema}.command_types WHERE name = $1 FOR UPDATE"
    )))
    .bind(&ct.name)
    .fetch_optional(&mut *tx)
    .await?;

    let (was_conflict,): (bool,) = sqlx::query_as(sqlx::AssertSqlSafe(format!(
        "INSERT INTO {schema}.command_types ({COMMAND_TYPE_COLUMNS}) \
         VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9) \
         ON CONFLICT (name) DO UPDATE SET \
            schema = EXCLUDED.schema, schema_version = EXCLUDED.schema_version, \
            tag_mappings = EXCLUDED.tag_mappings, owner_tag_key = EXCLUDED.owner_tag_key, \
            sensitive_fields = EXCLUDED.sensitive_fields, \
            rest_trigger_allowed = EXCLUDED.rest_trigger_allowed, \
            private_fields = EXCLUDED.private_fields, \
            blob_fields = EXCLUDED.blob_fields \
         RETURNING (xmax::text <> '0')"
    )))
    .bind(&ct.name)
    .bind(&ct.schema)
    .bind(ct.schema_version)
    .bind(Json(&ct.tag_mappings))
    .bind(&ct.owner_tag_key)
    .bind(Json(&ct.sensitive_fields))
    .bind(ct.rest_trigger_allowed)
    .bind(Json(&ct.private_fields))
    .bind(Json(&ct.blob_fields))
    .fetch_one(&mut *tx)
    .await?;

    let needs_rederive = match &existing {
        Some((prev,)) => !super::scoping_tags::plain_tag_mappings_equal(&prev.0, &ct.tag_mappings),
        None => was_conflict || super::scoping_tags::has_plain_tag_mappings(&ct.tag_mappings),
    };
    if needs_rederive {
        let (has_cp_tags, has_pd_tags) =
            super::scoping_tags::scoping_tables_present(&mut tx, &schema).await?;
        if has_cp_tags {
            sqlx::query(sqlx::AssertSqlSafe(format!(
                "UPDATE {schema}.command_proposals \
                    SET tags = {schema}.extract_plain_tags($2, payload) \
                  WHERE command_type_name = $1 \
                    AND tags IS DISTINCT FROM {schema}.extract_plain_tags($2, payload)"
            )))
            .bind(&ct.name)
            .bind(Json(&ct.tag_mappings))
            .execute(&mut *tx)
            .await?;
        }
        if has_pd_tags {
            sqlx::query(sqlx::AssertSqlSafe(format!(
                "UPDATE {schema}.parked_deliveries p \
                    SET tags = CASE \
                        WHEN p.kind IN ('cross_context_route', 'deadline') THEN \
                            {schema}.extract_plain_tags($3, p.request_json::text) \
                        ELSE \
                            {schema}.extract_plain_tags($3, (p.request_json->'payload')::text) \
                    END \
                  WHERE ( \
                      (p.kind IN ('cross_context_route', 'deadline') \
                       AND p.target_bounded_context = $1 \
                       AND p.target_command_type = $2) \
                      OR (p.kind = 'command_trigger' \
                          AND (p.request_json ? 'payload') \
                          AND EXISTS ( \
                              SELECT 1 FROM {schema}.access_tokens tok \
                               WHERE tok.id = p.access_token_id \
                                 AND tok.kind = 'command' \
                                 AND tok.command_type_name = $2 \
                          )) \
                  ) \
                    AND p.tags IS DISTINCT FROM CASE \
                        WHEN p.kind IN ('cross_context_route', 'deadline') THEN \
                            {schema}.extract_plain_tags($3, p.request_json::text) \
                        ELSE \
                            {schema}.extract_plain_tags($3, (p.request_json->'payload')::text) \
                    END"
            )))
            .bind(&ct.bounded_context.name)
            .bind(&ct.name)
            .bind(Json(&ct.tag_mappings))
            .execute(&mut *tx)
            .await?;
        }
    }
    crate::db::commit(tx).await?;
    notify_registration_changed(pool).await;
    Ok(())
}
