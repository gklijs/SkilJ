//! Persistence and snapshot-consistent listings for private-field grants
//! (docs/architecture.md §31, §124, §229, §233).

use super::*;

#[derive(sqlx::FromRow)]
pub(super) struct PrivateFieldGrantRow {
    pub(super) id: String,
    pub(super) grantor_role_id: String,
    pub(super) grantee_role_id: String,
    pub(super) event_sequence: Option<i64>,
    pub(super) command_id: Option<i64>,
    pub(super) field: Option<String>,
    pub(super) status: String,
    #[sqlx(try_from = "jiff_sqlx::Timestamp")]
    pub(super) created_at: Timestamp,
    #[sqlx(try_from = "NullableTimestamp")]
    pub(super) revoked_at: Option<Timestamp>,
}

impl PrivateFieldGrantRow {
    /// `Ok(None)` - not a panic - when `grantor_role_id`/`grantee_role_id`
    /// names a `Role` that's gone by the time this looks it up, the same
    /// "gone by the time you look" treatment `RoleAccessMappingRow::
    /// into_domain` already gives an analogous race (see that method's
    /// own doc comment, docs/architecture.md's own write-up of that
    /// hardening pass) - `Role` rows are never hard-deleted in this
    /// codebase, so this is a defensive match for a race that shouldn't
    /// occur in practice, not one known to.
    pub(super) async fn into_domain(
        self,
        pool: &Pool,
        bounded_context: &BoundedContext,
    ) -> crate::error::Result<Option<PrivateFieldGrant>> {
        let Some(grantor) = get_role(pool, &self.grantor_role_id).await? else {
            return Ok(None);
        };
        let Some(grantee) = get_role(pool, &self.grantee_role_id).await? else {
            return Ok(None);
        };
        let command_id = match self.command_id {
            Some(internal_id) => {
                match get_command_by_id(pool, &bounded_context.name, internal_id).await? {
                    Some(command) => Some(command.id),
                    None => return Ok(None),
                }
            }
            None => None,
        };
        Ok(Some(PrivateFieldGrant {
            id: self.id,
            bounded_context: bounded_context.clone(),
            grantor,
            grantee,
            event_sequence: self.event_sequence,
            command_id,
            field: self.field,
            status: token_status_from_str(&self.status),
            created_at: self.created_at,
            revoked_at: self.revoked_at,
        }))
    }
}

pub(super) const PRIVATE_FIELD_GRANT_COLUMNS: &str =
    "id, grantor_role_id, grantee_role_id, event_sequence, command_id, status, created_at, revoked_at, field";

/// Inserts the grant and records nothing: how tests seed one, and a
/// bypass of the access trail (docs/architecture.md §229) for anyone else.
/// Unlike a role mapping, a private-field grant made this way is never
/// baselined, so it has no `PrivateFieldAccessGranted` at all.
/// [`grant_private_field_access_with_trail`] is the write that records it.
#[tracing::instrument(skip_all)]
pub async fn insert_private_field_grant(
    pool: &Pool,
    grant: &PrivateFieldGrant,
) -> crate::error::Result<()> {
    let command_id = private_field_grant_command_id(pool, grant).await?;
    insert_private_field_grant_row(pool, grant, command_id).await
}

/// The internal id of the command a grant names, if it names one.
pub(super) async fn private_field_grant_command_id(
    pool: &Pool,
    grant: &PrivateFieldGrant,
) -> crate::error::Result<Option<i64>> {
    Ok(match grant.command_id.as_deref() {
        Some(external_id) => Some(
            command_internal_id(pool, &grant.bounded_context.name, external_id)
                .await?
                .ok_or_else(crate::error::Error::row_not_found)?,
        ),
        None => None,
    })
}

pub(super) async fn insert_private_field_grant_row<'e>(
    executor: impl sqlx::PgExecutor<'e>,
    grant: &PrivateFieldGrant,
    command_id: Option<i64>,
) -> crate::error::Result<()> {
    let schema = schema_ident(&grant.bounded_context.name);
    sqlx::query(sqlx::AssertSqlSafe(format!(
        "INSERT INTO {schema}.private_field_grants ({PRIVATE_FIELD_GRANT_COLUMNS}) \
         VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9)"
    )))
    .bind(&grant.id)
    .bind(&grant.grantor.id)
    .bind(&grant.grantee.id)
    .bind(grant.event_sequence)
    .bind(command_id)
    .bind(token_status_to_str(grant.status))
    .bind(grant.created_at.to_sqlx())
    .bind(grant.revoked_at.map(|t| t.to_sqlx()))
    .bind(grant.field.as_deref())
    .execute(executor)
    .await?;
    Ok(())
}

/// Every `PrivateFieldGrant` in one bounded context, active or revoked alike.
/// Retained as a full-context lookup helper; `listPrivateFieldGrants` reads
/// grantor-filtered rows via [`list_private_field_grants_snapshot`], and
/// event/command rendering loads only active grants for the reader via
/// [`list_active_private_field_grants_for_grantee`].
#[tracing::instrument(skip_all)]
pub async fn list_private_field_grants_for_context(
    pool: &Pool,
    bounded_context: &str,
) -> crate::error::Result<Vec<PrivateFieldGrant>> {
    let Some(bc) = get_bounded_context(pool, bounded_context).await? else {
        return Ok(Vec::new());
    };
    let schema = schema_ident(bounded_context);
    let rows: Vec<PrivateFieldGrantRow> = sqlx::query_as(sqlx::AssertSqlSafe(format!(
        "SELECT {PRIVATE_FIELD_GRANT_COLUMNS} FROM {schema}.private_field_grants"
    )))
    .fetch_all(pool)
    .await?;
    grants_from_rows(pool, &bc, rows).await
}

/// The active grants naming `grantee` in `bounded_context` - all that
/// rendering a record for `grantee` ever consults (`entitled_to_read_private_field`
/// only counts an active grant whose grantee is the reader's own Role).
/// Every event and command read renders with these, a subscription for
/// every event it delivers, so this reads through the
/// `private_field_grants_by_grantee` index rather than the whole table,
/// which is what those reads used to load, a few queries per row
/// (docs/architecture.md §124).
#[tracing::instrument(skip_all, fields(bounded_context = %bounded_context))]
pub async fn list_active_private_field_grants_for_grantee(
    pool: &Pool,
    bounded_context: &str,
    grantee: &Role,
) -> crate::error::Result<Vec<PrivateFieldGrant>> {
    let Some(bc) = get_bounded_context(pool, bounded_context).await? else {
        return Ok(Vec::new());
    };
    list_active_private_field_grants_for_grantee_with_bc(pool, &bc, grantee).await
}

/// [`list_active_private_field_grants_for_grantee`] when the caller already
/// holds the bounded context row, avoiding a redundant `get_bounded_context`
/// lookup.
pub(super) async fn list_active_private_field_grants_for_grantee_with_bc(
    pool: &Pool,
    bc: &BoundedContext,
    grantee: &Role,
) -> crate::error::Result<Vec<PrivateFieldGrant>> {
    let schema = schema_ident(&bc.name);
    let rows: Vec<PrivateFieldGrantRow> = sqlx::query_as(sqlx::AssertSqlSafe(format!(
        "SELECT {PRIVATE_FIELD_GRANT_COLUMNS} FROM {schema}.private_field_grants \
         WHERE grantee_role_id = $1 AND status = 'active'"
    )))
    .bind(&grantee.id)
    .fetch_all(pool)
    .await?;
    grants_from_rows(pool, bc, rows).await
}

/// Every `PrivateFieldGrant` made by `grantor_role_id` in `bc`, active or
/// revoked alike, hydrated over `conn`.
pub(super) async fn list_private_field_grants_for_grantor_on(
    conn: &mut sqlx::PgConnection,
    bc: &BoundedContext,
    grantor_role_id: &str,
) -> crate::error::Result<Vec<PrivateFieldGrant>> {
    let schema = schema_ident(&bc.name);
    let rows: Vec<PrivateFieldGrantRow> = sqlx::query_as(sqlx::AssertSqlSafe(format!(
        "SELECT {PRIVATE_FIELD_GRANT_COLUMNS} FROM {schema}.private_field_grants \
         WHERE grantor_role_id = $1"
    )))
    .bind(grantor_role_id)
    .fetch_all(&mut *conn)
    .await?;
    grants_from_rows_on(conn, bc, rows).await
}

/// Lists outgoing private-field grants in `bounded_context` over `conn`
/// inside `begin_repeatable_read_only`.
async fn list_private_field_grants_on(
    conn: &mut sqlx::PgConnection,
    caller_role_id: &str,
    bounded_context: &str,
    grantor_role_id: Option<&str>,
) -> crate::error::Result<Option<Vec<PrivateFieldGrant>>> {
    // Lock context tables before touching `public.roles` /
    // `public.role_access_mappings` (§251), ordering `commands` before
    // `private_field_grants` to match `DROP SCHEMA ... CASCADE`'s OID lock
    // order (`hard_delete_bounded_context_with_trail`'s `SHARE ROW EXCLUSIVE`
    // on `private_field_grants` does not block `ACCESS SHARE`). Any error here
    // returns directly to `list_private_field_grants_snapshot`, which rolls
    // back the read-only transaction, so no savepoint round trips are needed.
    let schema = schema_ident(bounded_context);
    if let Err(err) = sqlx::query(sqlx::AssertSqlSafe(format!(
        "LOCK TABLE {schema}.commands, {schema}.private_field_grants IN ACCESS SHARE MODE"
    )))
    .execute(&mut *conn)
    .await
    {
        let mapped = crate::error::Error::from(err);
        if super::is_missing_schema(&mapped) {
            return Err(crate::access_control::Error::GrantNotActive.into());
        }
        return Err(mapped);
    }
    let Some(access_mapping) =
        get_active_role_access_mapping_on(&mut *conn, caller_role_id, bounded_context).await?
    else {
        return Err(crate::access_control::Error::GrantNotActive.into());
    };
    let subject_id = crate::access_control::authorize_private_field_grant_listing(
        &access_mapping,
        grantor_role_id,
    )?;
    let grantor_id = if subject_id == access_mapping.role.id {
        access_mapping.role.id.as_str()
    } else {
        match get_role_on(&mut *conn, subject_id).await? {
            Some(_) => subject_id,
            None => return Ok(None),
        }
    };
    let rows = list_private_field_grants_for_grantor_on(
        &mut *conn,
        &access_mapping.bounded_context,
        grantor_id,
    )
    .await?;
    Ok(Some(rows))
}

/// Lists outgoing private-field grants in `bounded_context` in a fresh
/// `REPEATABLE READ READ ONLY` transaction so caller authorization, grantor
/// lookup, and grant hydration observe one consistent snapshot without taking
/// row locks.
///
/// Acquires `ACCESS SHARE` locks on `{schema}.commands` and
/// `{schema}.private_field_grants` (mapping a missing schema directly to
/// `GrantNotActive` before rolling back the read-only transaction) before
/// touching `roles` or `role_access_mappings`, matching
/// `DROP SCHEMA ... CASCADE` lock ordering (docs/architecture.md §251).
///
/// Authorizes `grantor_role_id` against the caller's active mapping before
/// looking up a foreign grantor role or querying grants. Returns `Ok(None)`
/// only when the caller is authorized to inspect `grantor_role_id` and that
/// role does not exist; returns `GrantNotActive`, `InsufficientAccessLevel`,
/// or `UnscopedAdminRequired` otherwise. Revoked grants are included.
#[tracing::instrument(skip_all, fields(bounded_context = %bounded_context))]
pub async fn list_private_field_grants_snapshot(
    pool: &Pool,
    caller_role_id: &str,
    bounded_context: &str,
    grantor_role_id: Option<&str>,
) -> crate::error::Result<Option<Vec<PrivateFieldGrant>>> {
    let mut tx = begin_repeatable_read_only(pool).await?;
    let result =
        list_private_field_grants_on(&mut tx, caller_role_id, bounded_context, grantor_role_id)
            .await;
    match result {
        Ok(value) => {
            tx.rollback().await?;
            Ok(value)
        }
        Err(err) => {
            let _ = tx.rollback().await;
            Err(err)
        }
    }
}

fn collect_grant_lookup_ids(rows: &[PrivateFieldGrantRow]) -> (Vec<&str>, Vec<i64>) {
    let mut role_ids: Vec<&str> = rows
        .iter()
        .flat_map(|r| [r.grantor_role_id.as_str(), r.grantee_role_id.as_str()])
        .collect();
    role_ids.sort_unstable();
    role_ids.dedup();

    let mut command_ids: Vec<i64> = rows.iter().filter_map(|r| r.command_id).collect();
    command_ids.sort_unstable();
    command_ids.dedup();

    (role_ids, command_ids)
}

fn hydrate_private_field_grants(
    bc: &BoundedContext,
    rows: Vec<PrivateFieldGrantRow>,
    roles: &std::collections::HashMap<String, Role>,
    command_external_ids: &std::collections::HashMap<i64, String>,
) -> Vec<PrivateFieldGrant> {
    rows.into_iter()
        .filter_map(|row| {
            let command_id = match row.command_id {
                Some(internal_id) => Some(command_external_ids.get(&internal_id)?.clone()),
                None => None,
            };
            Some(PrivateFieldGrant {
                id: row.id,
                bounded_context: bc.clone(),
                grantor: roles.get(&row.grantor_role_id)?.clone(),
                grantee: roles.get(&row.grantee_role_id)?.clone(),
                event_sequence: row.event_sequence,
                command_id,
                field: row.field,
                status: token_status_from_str(&row.status),
                created_at: row.created_at,
                revoked_at: row.revoked_at,
            })
        })
        .collect()
}

/// `PrivateFieldGrantRow::into_domain` for many rows at once over an existing
/// connection: every Role they name in one query, every command they name in
/// one more, instead of two or more queries per row. Rows naming a Role or
/// command that's gone are skipped, as `into_domain` skips them.
async fn grants_from_rows_on(
    conn: &mut sqlx::PgConnection,
    bc: &BoundedContext,
    rows: Vec<PrivateFieldGrantRow>,
) -> crate::error::Result<Vec<PrivateFieldGrant>> {
    if rows.is_empty() {
        return Ok(Vec::new());
    }
    let (role_ids, command_ids) = collect_grant_lookup_ids(&rows);
    let roles: std::collections::HashMap<String, Role> =
        sqlx::query_as::<_, RoleRow>(sqlx::AssertSqlSafe(format!(
            "SELECT {ROLE_COLUMNS} FROM roles WHERE id = ANY($1)"
        )))
        .bind(&role_ids)
        .fetch_all(&mut *conn)
        .await?
        .into_iter()
        .map(|row| {
            let role = row.into_domain();
            (role.id.clone(), role)
        })
        .collect();

    let command_external_ids: std::collections::HashMap<i64, String> = if command_ids.is_empty() {
        std::collections::HashMap::new()
    } else {
        let schema = schema_ident(&bc.name);
        sqlx::query_as::<_, (i64, String)>(sqlx::AssertSqlSafe(format!(
            "SELECT id, external_id FROM {schema}.commands WHERE id = ANY($1)"
        )))
        .bind(&command_ids)
        .fetch_all(&mut *conn)
        .await?
        .into_iter()
        .collect()
    };

    Ok(hydrate_private_field_grants(
        bc,
        rows,
        &roles,
        &command_external_ids,
    ))
}

/// `PrivateFieldGrantRow::into_domain` for many rows at once over `pool`,
/// checking out a connection per query rather than pinning one across role and
/// command lookups and domain hydration: every Role they name in one query,
/// every command they name in one more. Rows naming a Role or command that's
/// gone are skipped, as `into_domain` skips them.
pub(super) async fn grants_from_rows(
    pool: &Pool,
    bc: &BoundedContext,
    rows: Vec<PrivateFieldGrantRow>,
) -> crate::error::Result<Vec<PrivateFieldGrant>> {
    if rows.is_empty() {
        return Ok(Vec::new());
    }
    let (role_ids, command_ids) = collect_grant_lookup_ids(&rows);
    let roles: std::collections::HashMap<String, Role> =
        sqlx::query_as::<_, RoleRow>(sqlx::AssertSqlSafe(format!(
            "SELECT {ROLE_COLUMNS} FROM roles WHERE id = ANY($1)"
        )))
        .bind(&role_ids)
        .fetch_all(pool)
        .await?
        .into_iter()
        .map(|row| {
            let role = row.into_domain();
            (role.id.clone(), role)
        })
        .collect();

    let command_external_ids: std::collections::HashMap<i64, String> = if command_ids.is_empty() {
        std::collections::HashMap::new()
    } else {
        let schema = schema_ident(&bc.name);
        sqlx::query_as::<_, (i64, String)>(sqlx::AssertSqlSafe(format!(
            "SELECT id, external_id FROM {schema}.commands WHERE id = ANY($1)"
        )))
        .bind(&command_ids)
        .fetch_all(pool)
        .await?
        .into_iter()
        .collect()
    };

    Ok(hydrate_private_field_grants(
        bc,
        rows,
        &roles,
        &command_external_ids,
    ))
}

#[tracing::instrument(skip_all)]
pub async fn get_private_field_grant(
    pool: &Pool,
    bounded_context: &str,
    id: &str,
) -> crate::error::Result<Option<PrivateFieldGrant>> {
    let Some(bc) = get_bounded_context(pool, bounded_context).await? else {
        return Ok(None);
    };
    let schema = schema_ident(bounded_context);
    let row: Option<PrivateFieldGrantRow> = sqlx::query_as(sqlx::AssertSqlSafe(format!(
        "SELECT {PRIVATE_FIELD_GRANT_COLUMNS} FROM {schema}.private_field_grants WHERE id = $1"
    )))
    .bind(id)
    .fetch_optional(pool)
    .await?;
    match row {
        Some(row) => row.into_domain(pool, &bc).await,
        None => Ok(None),
    }
}

/// Persists a `revoke_private_field_access` outcome - a status-only
/// update, the same shape `revoke_active_role_access_mapping` already
/// has, addressed by `id` rather than a composite key since a grant's
/// own `id` is already unambiguous (see `PrivateFieldGrant.id`'s own doc
/// comment).
/// `true` when an active grant was updated, `false` when there was none
/// (already revoked by a concurrent request): the trail records a
/// revocation only on `true`.
/// Records nothing itself, so a bypass of the access trail like
/// [`insert_private_field_grant`]: [`revoke_private_field_access_with_trail`]
/// is the write that records `PrivateFieldAccessRevoked`.
#[tracing::instrument(skip_all)]
pub async fn update_private_field_grant<'e>(
    executor: impl sqlx::PgExecutor<'e>,
    grant: &PrivateFieldGrant,
) -> crate::error::Result<bool> {
    let schema = schema_ident(&grant.bounded_context.name);
    let done = sqlx::query(sqlx::AssertSqlSafe(format!(
        "UPDATE {schema}.private_field_grants SET status = $1, revoked_at = $2 \
         WHERE id = $3 AND status = 'active'"
    )))
    .bind(token_status_to_str(grant.status))
    .bind(grant.revoked_at.map(|t| t.to_sqlx()))
    .bind(&grant.id)
    .execute(executor)
    .await?;
    Ok(done.rows_affected() == 1)
}

#[derive(sqlx::FromRow)]
struct LockedEventGrantTarget {
    payload: String,
    metadata_type: String,
    metadata_version: i64,
    metadata_client_id: String,
    #[sqlx(try_from = "jiff_sqlx::Timestamp")]
    metadata_created_at: Timestamp,
    tags: Json<Vec<Tag>>,
    event_type_name: String,
    owner_tag_key: Option<String>,
    private_fields: Json<Vec<PrivateField>>,
}

#[derive(sqlx::FromRow)]
struct LockedCommandGrantTarget {
    internal_id: i64,
    external_id: String,
    payload: String,
    metadata_type: String,
    metadata_version: i64,
    metadata_client_id: String,
    #[sqlx(try_from = "jiff_sqlx::Timestamp")]
    metadata_created_at: Timestamp,
    consistency_tags: Json<Vec<Tag>>,
    command_type_name: String,
    owner_tag_key: Option<String>,
    private_fields: Json<Vec<PrivateField>>,
}

/// `GrantPrivateFieldAccessForEvent`/`ForCommand`'s write: rejects non-active
/// grant inputs (`PrivateFieldGrantNotActive`), locks context lifetime,
/// grantor and grantee roles (`FOR SHARE` in ascending id order), and the
/// active grantor mapping (`FOR SHARE OF m`), loads any named event or command
/// together with its `{schema}.event_types` or `{schema}.command_types` row
/// (`FOR SHARE OF et`/`ct`) in a single joined query on the same transaction
/// connection (without hydrating originating commands, and projecting the
/// record's `payload` only when an `Addressed` private field is checked) so
/// concurrent type re-registrations tightening `owner_tag_key` or altering
/// `private_fields` serialize with the grant, revalidates the pure grant rule
/// (including owner scope and unscoped-only blanket grants), and inserts the
/// grant and `PrivateFieldAccessGranted` together (§229). Fails, and grants
/// nothing, when the admin bounded context is missing or the named record is
/// gone (never turning a missing record into a blanket grant).
#[tracing::instrument(skip_all)]
pub async fn grant_private_field_access_with_trail(
    pool: &Pool,
    grant: &PrivateFieldGrant,
) -> crate::error::Result<()> {
    if grant.status != crate::access_control::TokenStatus::Active || grant.revoked_at.is_some() {
        return Err(crate::access_control::Error::PrivateFieldGrantNotActive.into());
    }
    let admin = require_admin_bounded_context(pool).await?;
    let mut tx = pool.begin().await?;
    // Lock order: bounded_contexts -> roles (sorted) -> role_access_mappings
    // -> context tables (joined SELECT ... FOR SHARE OF event_types/command_types)
    // -> admin sequence.
    match lock_context_generation(&mut tx, &grant.bounded_context.name).await {
        Ok(_gen) => {}
        Err(crate::error::Error::Database(sqlx::Error::RowNotFound)) => {
            return Err(crate::access_control::Error::GrantNotActive.into());
        }
        Err(err) => return Err(err),
    }
    let roles = lock_roles_share(
        &mut tx,
        &[grant.grantor.id.as_str(), grant.grantee.id.as_str()],
    )
    .await?;
    let Some(grantor_mapping) = lock_active_role_access_mapping_share(
        &mut tx,
        &grant.grantor.id,
        &grant.bounded_context.name,
    )
    .await?
    else {
        return Err(crate::access_control::Error::GrantNotActive.into());
    };
    let Some(grantee) = roles.get(&grant.grantee.id) else {
        return Err(crate::access_control::Error::RoleNotActive.into());
    };
    let (validated, internal_command_id) = match (grant.event_sequence, grant.command_id.as_deref())
    {
        (Some(_), Some(_)) => {
            return Err(crate::error::Error::Database(sqlx::Error::RowNotFound));
        }
        (Some(seq), None) => {
            let schema = schema_ident(&grantor_mapping.bounded_context.name);
            let target: LockedEventGrantTarget = sqlx::query_as(sqlx::AssertSqlSafe(format!(
                "SELECT CASE \
                            WHEN EXISTS ( \
                                SELECT 1 \
                                FROM jsonb_array_elements(et.private_fields::jsonb) AS pf \
                                WHERE pf ->> 'kind' = 'addressed' \
                                  AND ($2::text IS NULL OR pf ->> 'field' = $2) \
                            ) \
                            THEN e.payload \
                            ELSE '{{}}' \
                        END AS payload, \
                        e.metadata_type, e.metadata_version, e.metadata_client_id, \
                        e.metadata_created_at, e.tags, \
                        et.name AS event_type_name, et.owner_tag_key, et.private_fields \
                 FROM {schema}.events e \
                 JOIN {schema}.event_types et ON et.name = e.event_type_name \
                 WHERE e.sequence = $1 \
                 FOR SHARE OF et"
            )))
            .bind(seq)
            .bind(grant.field.as_deref())
            .fetch_optional(&mut *tx)
            .await?
            .ok_or_else(crate::error::Error::row_not_found)?;
            let event = Event {
                bounded_context: grantor_mapping.bounded_context.clone(),
                event_type: EventType {
                    bounded_context: grantor_mapping.bounded_context.clone(),
                    name: target.event_type_name,
                    schema: String::new(),
                    schema_version: 1,
                    tag_mappings: Vec::new(),
                    owner_tag_key: target.owner_tag_key,
                    sensitive_fields: Vec::new(),
                    private_fields: target.private_fields.0,
                    blob_fields: Vec::new(),
                    external_creation_allowed: false,
                    direct_creation_allowed: false,
                    system_triggered_allowed: false,
                    system_triggered_schedule: None,
                    missed_occurrence_policy: None,
                    schedule_position: None,
                    last_fired_at: None,
                    event_read_allowed: false,
                },
                payload: target.payload,
                metadata: Metadata {
                    r#type: target.metadata_type,
                    version: target.metadata_version,
                    client_id: target.metadata_client_id,
                    created_at: target.metadata_created_at,
                    correlation_id: None,
                    causation_id: None,
                },
                sequence: seq,
                tags: target.tags.0,
                encryption_keys: Vec::new(),
                origin: EventOrigin::DirectlyCreated,
            };
            let validated = crate::access_control::grant_private_field_access_for_event(
                &grantor_mapping,
                grantee,
                Some(&event),
                grant.field.as_deref(),
                grant.id.clone(),
                grant.created_at,
            )?;
            (validated, None)
        }
        (None, Some(ext_id)) => {
            let schema = schema_ident(&grantor_mapping.bounded_context.name);
            let target: LockedCommandGrantTarget = sqlx::query_as(sqlx::AssertSqlSafe(format!(
                "SELECT c.id AS internal_id, c.external_id, \
                        CASE \
                            WHEN EXISTS ( \
                                SELECT 1 \
                                FROM jsonb_array_elements(ct.private_fields::jsonb) AS pf \
                                WHERE pf ->> 'kind' = 'addressed' \
                                  AND ($2::text IS NULL OR pf ->> 'field' = $2) \
                            ) \
                            THEN c.payload \
                            ELSE '{{}}' \
                        END AS payload, \
                        c.metadata_type, c.metadata_version, c.metadata_client_id, \
                        c.metadata_created_at, c.consistency_tags, \
                        ct.name AS command_type_name, ct.owner_tag_key, ct.private_fields \
                 FROM {schema}.commands c \
                 JOIN {schema}.command_types ct ON ct.name = c.command_type_name \
                 WHERE c.external_id = $1 \
                 FOR SHARE OF ct"
            )))
            .bind(ext_id)
            .bind(grant.field.as_deref())
            .fetch_optional(&mut *tx)
            .await?
            .ok_or_else(crate::error::Error::row_not_found)?;
            let internal_id = target.internal_id;
            let command = Command {
                id: target.external_id,
                bounded_context: grantor_mapping.bounded_context.clone(),
                command_type: CommandType {
                    bounded_context: grantor_mapping.bounded_context.clone(),
                    name: target.command_type_name,
                    schema: String::new(),
                    schema_version: 1,
                    tag_mappings: Vec::new(),
                    owner_tag_key: target.owner_tag_key,
                    sensitive_fields: Vec::new(),
                    private_fields: target.private_fields.0,
                    blob_fields: Vec::new(),
                    rest_trigger_allowed: false,
                },
                payload: target.payload,
                metadata: Metadata {
                    r#type: target.metadata_type,
                    version: target.metadata_version,
                    client_id: target.metadata_client_id,
                    created_at: target.metadata_created_at,
                    correlation_id: None,
                    causation_id: None,
                },
                encryption_keys: Vec::new(),
                consistency_tags: target.consistency_tags.0,
                consistency_query: Vec::new(),
                consistency_boundary: None,
            };
            let validated = crate::access_control::grant_private_field_access_for_command(
                &grantor_mapping,
                grantee,
                Some(&command),
                grant.field.as_deref(),
                grant.id.clone(),
                grant.created_at,
            )?;
            (validated, Some(internal_id))
        }
        (None, None) => {
            let validated = crate::access_control::grant_private_field_access_for_event(
                &grantor_mapping,
                grantee,
                None,
                grant.field.as_deref(),
                grant.id.clone(),
                grant.created_at,
            )?;
            (validated, None)
        }
    };
    insert_private_field_grant_row(&mut *tx, &validated, internal_command_id).await?;
    record_access_event(
        &mut tx,
        &admin,
        AccessChange::private_field_granted(&validated),
    )
    .await?;
    crate::db::commit(tx).await?;
    Ok(())
}

/// `RevokePrivateFieldAccess`'s write: ends the active grant and records
/// `PrivateFieldAccessRevoked` in one transaction. Nothing is recorded, and
/// `false` is returned, when the grant was no longer active.
#[tracing::instrument(skip_all)]
pub async fn revoke_private_field_access_with_trail(
    pool: &Pool,
    revoked: &PrivateFieldGrant,
) -> crate::error::Result<bool> {
    let admin = require_admin_bounded_context(pool).await?;
    let mut tx = pool.begin().await?;
    if !update_private_field_grant(&mut *tx, revoked).await? {
        return Ok(false);
    }
    record_access_event(
        &mut tx,
        &admin,
        AccessChange::private_field_revoked(revoked),
    )
    .await?;
    crate::db::commit(tx).await?;
    Ok(true)
}
