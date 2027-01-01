//! Persistence for access rule groups.

use super::*;

// --- RoleAccessMapping ---

#[derive(sqlx::FromRow)]
pub(super) struct RoleAccessMappingRow {
    pub(super) role_id: String,
    pub(super) bounded_context: String,
    pub(super) level: String,
    pub(super) can_read_sensitive: bool,
    pub(super) scope: Option<String>,
    pub(super) capabilities: Vec<String>,
    pub(super) delegable: Vec<String>,
    pub(super) status: String,
    #[sqlx(try_from = "jiff_sqlx::Timestamp")]
    pub(super) created_at: Timestamp,
    #[sqlx(try_from = "NullableTimestamp")]
    pub(super) revoked_at: Option<Timestamp>,
}

pub(super) const ROLE_ACCESS_MAPPING_COLUMNS: &str =
    "role_id, bounded_context, level, can_read_sensitive, scope, capabilities, delegable, \
     status, created_at, revoked_at";

const QUALIFIED_ROLE_ACCESS_MAPPING_COLUMNS: &str =
    "m.role_id, m.bounded_context, m.level, m.can_read_sensitive, m.scope, m.capabilities, \
     m.delegable, m.status, m.created_at, m.revoked_at";

#[tracing::instrument(skip_all)]
pub async fn insert_role_access_mapping<'e>(
    executor: impl sqlx::PgExecutor<'e>,
    mapping: &RoleAccessMapping,
) -> crate::error::Result<()> {
    sqlx::query(sqlx::AssertSqlSafe(format!(
        "INSERT INTO role_access_mappings ({ROLE_ACCESS_MAPPING_COLUMNS}) \
         VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10)"
    )))
    .bind(&mapping.role.id)
    .bind(&mapping.bounded_context.name)
    .bind(access_level_to_str(mapping.level))
    .bind(mapping.can_read_sensitive)
    .bind(&mapping.scope)
    .bind(mapping.capabilities.iter().collect::<Vec<_>>())
    .bind(mapping.delegable.iter().collect::<Vec<_>>())
    .bind(role_status_to_str(mapping.status))
    .bind(mapping.created_at.to_sqlx())
    .bind(mapping.revoked_at.map(|t| t.to_sqlx()))
    .execute(executor)
    .await?;
    Ok(())
}

fn active_role_access_mapping_select(where_and_tail: &str) -> String {
    let aliased = |columns: &str, alias: &str| {
        columns
            .split(", ")
            .map(|col| format!("{alias}.{} AS {alias}_{}", col.trim(), col.trim()))
            .collect::<Vec<_>>()
            .join(", ")
    };
    format!(
        "SELECT {}, {}, {} \
         FROM role_access_mappings m \
         JOIN roles mr ON mr.id = m.role_id \
         JOIN bounded_contexts bc ON bc.name = m.bounded_context \
         {HYDRATED_BOUNDED_CONTEXT_JOINS} \
         {where_and_tail}",
        aliased(ROLE_ACCESS_MAPPING_COLUMNS, "m"),
        aliased(ROLE_COLUMNS, "mr"),
        hydrated_bounded_context_columns(),
    )
}

fn active_role_access_mapping_from_row(
    row: &sqlx::postgres::PgRow,
) -> crate::error::Result<RoleAccessMapping> {
    use sqlx::Row;
    let role = Role {
        id: row.try_get("mr_id")?,
        external_subject: row.try_get("mr_external_subject")?,
        name: row.try_get("mr_name")?,
        superadmin: row.try_get("mr_superadmin")?,
        status: role_status_from_str(&row.try_get::<String, _>("mr_status")?),
        created_at: row
            .try_get::<jiff_sqlx::Timestamp, _>("mr_created_at")?
            .to_jiff(),
        revoked_at: row
            .try_get::<Option<jiff_sqlx::Timestamp>, _>("mr_revoked_at")?
            .map(jiff_sqlx::Timestamp::to_jiff),
        identity_subject_key: row.try_get("mr_identity_subject_key")?,
    };
    let bounded_context = hydrated_bounded_context(row)?;
    let capabilities: Vec<String> = row.try_get("m_capabilities")?;
    let delegable: Vec<String> = row.try_get("m_delegable")?;
    Ok(RoleAccessMapping {
        role,
        bounded_context,
        level: access_level_from_str(&row.try_get::<String, _>("m_level")?),
        can_read_sensitive: row.try_get("m_can_read_sensitive")?,
        scope: row.try_get("m_scope")?,
        capabilities: capabilities.into_iter().collect(),
        delegable: delegable.into_iter().collect(),
        status: role_status_from_str(&row.try_get::<String, _>("m_status")?),
        created_at: row
            .try_get::<jiff_sqlx::Timestamp, _>("m_created_at")?
            .to_jiff(),
        revoked_at: row
            .try_get::<Option<jiff_sqlx::Timestamp>, _>("m_revoked_at")?
            .map(jiff_sqlx::Timestamp::to_jiff),
    })
}

/// [`get_active_role_access_mapping`] on any executor or transaction
/// connection, allowing callers inside a `REPEATABLE READ READ ONLY` snapshot
/// to authorize and list from one database snapshot without taking row locks.
pub(super) async fn get_active_role_access_mapping_on<'e>(
    executor: impl sqlx::PgExecutor<'e>,
    role_id: &str,
    bounded_context: &str,
) -> crate::error::Result<Option<RoleAccessMapping>> {
    let sql = active_role_access_mapping_select(
        "WHERE m.role_id = $1 AND m.bounded_context = $2 \
         AND m.status = 'active' AND mr.status = 'active'",
    );
    let Some(row) = sqlx::query(sqlx::AssertSqlSafe(sql))
        .bind(role_id)
        .bind(bounded_context)
        .fetch_optional(executor)
        .await?
    else {
        return Ok(None);
    };
    active_role_access_mapping_from_row(&row).map(Some)
}

/// Locks and hydrates an active mapping on `conn` (`FOR UPDATE OF m` when
/// `for_update` is true, `FOR SHARE OF m` otherwise). Callers lock
/// `bounded_contexts` `FOR KEY SHARE` and `roles` `FOR SHARE` first.
async fn lock_active_role_access_mapping(
    conn: &mut sqlx::PgConnection,
    role_id: &str,
    bounded_context: &str,
    for_update: bool,
) -> crate::error::Result<Option<RoleAccessMapping>> {
    let lock = if for_update {
        "FOR UPDATE OF m"
    } else {
        "FOR SHARE OF m"
    };
    let sql = active_role_access_mapping_select(&format!(
        "WHERE m.role_id = $1 AND m.bounded_context = $2 \
         AND m.status = 'active' AND mr.status = 'active' \
         {lock}"
    ));
    let Some(row) = sqlx::query(sqlx::AssertSqlSafe(sql))
        .bind(role_id)
        .bind(bounded_context)
        .fetch_optional(conn)
        .await?
    else {
        return Ok(None);
    };
    active_role_access_mapping_from_row(&row).map(Some)
}

/// Locks and hydrates an active mapping `FOR SHARE OF m` on `conn` (callers
/// lock `bounded_contexts` `FOR KEY SHARE` and `roles` `FOR SHARE` first).
pub(super) async fn lock_active_role_access_mapping_share(
    conn: &mut sqlx::PgConnection,
    role_id: &str,
    bounded_context: &str,
) -> crate::error::Result<Option<RoleAccessMapping>> {
    lock_active_role_access_mapping(conn, role_id, bounded_context, false).await
}

/// `None` when this `(role, bounded_context)` pair has no *active*
/// mapping, its role is missing/inactive, or its bounded context is missing.
/// Active mappings onto archived bounded contexts are still returned so callers
/// emit `BoundedContextArchived` rather than `GrantNotActive`. Loaded in a
/// single SQL join.
#[tracing::instrument(skip_all, fields(bounded_context = %bounded_context))]
pub async fn get_active_role_access_mapping(
    pool: &Pool,
    role_id: &str,
    bounded_context: &str,
) -> crate::error::Result<Option<RoleAccessMapping>> {
    get_active_role_access_mapping_on(pool, role_id, bounded_context).await
}

/// Most capabilities one grant may hold, and most it may delegate
/// (`invariant CapabilitiesAreWellFormed`). Enforced here too, in the
/// statement that adds one, so two concurrent grants cannot both pass a
/// count each read before the other wrote.
pub const MAX_CAPABILITIES_PER_MAPPING: usize = 16;

/// Add `capability` to the active mapping's `capabilities`, in one
/// statement: `true` when it was added, `false` when the mapping is
/// gone or revoked, already holds it, or already holds
/// [`MAX_CAPABILITIES_PER_MAPPING`].
#[tracing::instrument(skip_all, fields(bounded_context = %bounded_context))]
pub async fn add_mapping_capability<'e>(
    executor: impl sqlx::PgExecutor<'e>,
    role_id: &str,
    bounded_context: &str,
    capability: &str,
) -> crate::error::Result<bool> {
    let done = sqlx::query(
        "UPDATE role_access_mappings SET capabilities = array_append(capabilities, $1) \
         WHERE role_id = $2 AND bounded_context = $3 AND status = 'active' \
         AND NOT ($1 = ANY(capabilities)) AND cardinality(capabilities) < $4",
    )
    .bind(capability)
    .bind(role_id)
    .bind(bounded_context)
    .bind(MAX_CAPABILITIES_PER_MAPPING as i32)
    .execute(executor)
    .await?;
    Ok(done.rows_affected() == 1)
}

/// Remove `capability` from the active mapping's `capabilities`: `true`
/// when it was held and is now gone.
#[tracing::instrument(skip_all, fields(bounded_context = %bounded_context))]
pub async fn remove_mapping_capability<'e>(
    executor: impl sqlx::PgExecutor<'e>,
    role_id: &str,
    bounded_context: &str,
    capability: &str,
) -> crate::error::Result<bool> {
    let done = sqlx::query(
        "UPDATE role_access_mappings SET capabilities = array_remove(capabilities, $1) \
         WHERE role_id = $2 AND bounded_context = $3 AND status = 'active' \
         AND $1 = ANY(capabilities)",
    )
    .bind(capability)
    .bind(role_id)
    .bind(bounded_context)
    .execute(executor)
    .await?;
    Ok(done.rows_affected() == 1)
}

/// Replace the active mapping's `delegable` set: `true` when the mapping
/// was active and so changed, `false` when the mapping is gone or revoked
/// or the set is over [`MAX_CAPABILITIES_PER_MAPPING`]. The size guard is
/// enforced again here, in the statement itself, so an oversized set is
/// refused even if the caller's own check were bypassed - the same
/// defense-in-depth [`add_mapping_capability`] takes.
#[tracing::instrument(skip_all, fields(bounded_context = %bounded_context))]
pub async fn set_mapping_delegable<'e>(
    executor: impl sqlx::PgExecutor<'e>,
    role_id: &str,
    bounded_context: &str,
    delegable: &std::collections::BTreeSet<String>,
) -> crate::error::Result<bool> {
    let done = sqlx::query(
        "UPDATE role_access_mappings SET delegable = $1 \
         WHERE role_id = $2 AND bounded_context = $3 AND status = 'active' \
         AND cardinality($1) <= $4",
    )
    .bind(delegable.iter().collect::<Vec<_>>())
    .bind(role_id)
    .bind(bounded_context)
    .bind(MAX_CAPABILITIES_PER_MAPPING as i32)
    .execute(executor)
    .await?;
    Ok(done.rows_affected() == 1)
}

// --- the access trail (docs/architecture.md §229) ---

/// The `admin` bounded context, which every trail event is written to.
/// An error rather than a skipped write when it is missing: a change that
/// cannot be recorded is not made.
#[tracing::instrument(skip_all)]
pub async fn require_admin_bounded_context(pool: &Pool) -> crate::error::Result<BoundedContext> {
    require_bounded_context(pool, crate::bootstrap::ADMIN_BOUNDED_CONTEXT_NAME).await
}

/// `rule RecordAccessEvent`: appends `change` to the admin bounded
/// context on `tx`, so it commits or rolls back with the change it
/// describes. The admin context's `sequence` row lock is held until `tx`
/// ends, which is what keeps its log gapless. Not broadcast and not put in
/// the event cache: nothing subscribes to these, and a read that misses
/// the cache falls back to the database.
#[tracing::instrument(skip_all, fields(kind = change.kind.name()))]
pub async fn record_access_event(
    tx: &mut Transaction<'_, Postgres>,
    admin: &BoundedContext,
    change: AccessChange,
) -> crate::error::Result<()> {
    let sequence = next_sequence(&mut **tx, &admin.name).await?;
    let event = change.try_into_event(admin, sequence, Timestamp::now())?;
    insert_event(&mut **tx, &event, None).await
}

/// `GrantRoleAccessMapping`/`CreateBoundedContextFromTemplate`'s write:
/// inserts the mapping and records `AccessGranted` in one transaction.
/// `actor_role_id` is the granting Role, `None` for a grant no Role made
/// (local mode's seed). `insert_role_access_mapping` alone writes no
/// trail; startup's baseline (`baseline_access_events`) covers a row made
/// that way.
#[tracing::instrument(skip_all)]
pub async fn grant_role_access_mapping_with_trail(
    pool: &Pool,
    mapping: &RoleAccessMapping,
    actor_role_id: Option<&str>,
) -> crate::error::Result<()> {
    let admin = require_admin_bounded_context(pool).await?;
    let mut tx = pool.begin().await?;
    // Lock the `roles` row first (same order as `revoke_role_and_mappings`:
    // `roles -> role_access_mappings -> admin sequence`) so a grant cannot
    // commit against a concurrently revoked role.
    let status: Option<String> =
        sqlx::query_scalar("SELECT status FROM roles WHERE id = $1 FOR UPDATE")
            .bind(&mapping.role.id)
            .fetch_optional(&mut *tx)
            .await?;
    if status.as_deref() != Some("active") {
        return Err(crate::access_control::Error::RoleNotActive.into());
    }
    insert_role_access_mapping(&mut *tx, mapping).await?;
    record_access_event(
        &mut tx,
        &admin,
        AccessChange::granted(mapping, actor_role_id),
    )
    .await?;
    crate::db::commit(tx).await?;
    Ok(())
}

/// `RevokeRoleAccessMapping`'s write: revokes the active mapping and
/// records `AccessRevoked` in one transaction. Nothing is recorded when
/// there was no active mapping to revoke (two requests racing, a stale
/// list): `false`, as for [`change_mapping_capability_with_trail`].
#[tracing::instrument(skip_all, fields(bounded_context = %bounded_context))]
pub async fn revoke_role_access_mapping_with_trail(
    pool: &Pool,
    role_id: &str,
    bounded_context: &str,
    revoked_at: Timestamp,
    actor_role_id: &str,
) -> crate::error::Result<bool> {
    let admin = require_admin_bounded_context(pool).await?;
    let mut tx = pool.begin().await?;
    if !revoke_active_role_access_mapping(&mut *tx, role_id, bounded_context, revoked_at).await? {
        return Ok(false);
    }
    record_access_event(
        &mut tx,
        &admin,
        AccessChange::revoked(role_id, bounded_context, actor_role_id, false),
    )
    .await?;
    crate::db::commit(tx).await?;
    Ok(true)
}

#[expect(
    clippy::too_many_arguments,
    reason = "shared transaction implementation for both the checked and bool capability writers"
)]
async fn change_mapping_capability_impl(
    pool: &Pool,
    role_id: &str,
    bounded_context: &str,
    capability: &str,
    grant: bool,
    actor_role_id: &str,
    via_admin: bool,
    missing_target_is_noop: bool,
) -> crate::error::Result<Option<RoleAccessMapping>> {
    let admin = require_admin_bounded_context(pool).await?;
    let mut tx = pool.begin().await?;
    // Lock order: `bounded_contexts` (`FOR KEY SHARE`, serializing with
    // `hard_delete_bounded_context_with_trail`'s `FOR UPDATE` on
    // `bounded_contexts`) -> `roles` (`FOR SHARE`, sorted, matching
    // `revoke_role_and_mappings`) -> `role_access_mappings` (sorted) ->
    // admin sequence.
    let context_present = match lock_context_generation(&mut tx, bounded_context).await {
        Ok(_gen) => true,
        Err(crate::error::Error::Database(sqlx::Error::RowNotFound)) => {
            if via_admin {
                return Err(crate::access_control::Error::GrantNotActive.into());
            }
            false
        }
        Err(err) => return Err(err),
    };
    if !context_present {
        let roles = lock_roles_share(&mut tx, &[actor_role_id]).await?;
        let Some(actor_role) = roles.get(actor_role_id) else {
            return Err(crate::access_control::Error::RoleNotActive.into());
        };
        crate::access_control::require_active_superadmin(actor_role)?;
        return if missing_target_is_noop {
            Ok(None)
        } else {
            Err(crate::access_control::Error::GrantNotActive.into())
        };
    }
    let roles = lock_roles_share(&mut tx, &[actor_role_id, role_id]).await?;
    // Lock actor mapping FOR SHARE OF m and target mapping FOR UPDATE OF m in
    // ascending role_id order so concurrent delegations by the same admin on
    // distinct targets do not serialize on the actor row.
    let (actor_mapping, target_mapping) = if via_admin {
        match actor_role_id.cmp(role_id) {
            std::cmp::Ordering::Less => {
                let actor =
                    lock_active_role_access_mapping(&mut tx, actor_role_id, bounded_context, false)
                        .await?;
                let target =
                    lock_active_role_access_mapping(&mut tx, role_id, bounded_context, true)
                        .await?;
                (actor, target)
            }
            std::cmp::Ordering::Greater => {
                let target =
                    lock_active_role_access_mapping(&mut tx, role_id, bounded_context, true)
                        .await?;
                let actor =
                    lock_active_role_access_mapping(&mut tx, actor_role_id, bounded_context, false)
                        .await?;
                (actor, target)
            }
            std::cmp::Ordering::Equal => {
                let target =
                    lock_active_role_access_mapping(&mut tx, role_id, bounded_context, true)
                        .await?;
                (target.clone(), target)
            }
        }
    } else {
        let target =
            lock_active_role_access_mapping(&mut tx, role_id, bounded_context, true).await?;
        (None, target)
    };
    let actor = if via_admin {
        let Some(actor_mapping) = actor_mapping.as_ref() else {
            return Err(crate::access_control::Error::GrantNotActive.into());
        };
        crate::access_control::CapabilityActor::Admin(actor_mapping)
    } else {
        let Some(actor_role) = roles.get(actor_role_id) else {
            return Err(crate::access_control::Error::RoleNotActive.into());
        };
        crate::access_control::require_active_superadmin(actor_role)?;
        crate::access_control::CapabilityActor::Superadmin(actor_role)
    };
    let Some(target) = target_mapping.as_ref() else {
        return if missing_target_is_noop {
            Ok(None)
        } else {
            Err(crate::access_control::Error::GrantNotActive.into())
        };
    };
    let decision = if grant {
        crate::access_control::grant_capability(actor, target, capability)
    } else {
        crate::access_control::revoke_capability(actor, target, capability)
    };
    let updated = match decision {
        Ok(updated) => updated,
        Err(crate::error::Error::AccessControl(
            crate::access_control::Error::CapabilityNotAdded
            | crate::access_control::Error::CapabilityNotRevoked,
        )) if missing_target_is_noop => return Ok(None),
        Err(err) => return Err(err),
    };
    let applied = if grant {
        add_mapping_capability(&mut *tx, role_id, bounded_context, capability).await?
    } else {
        remove_mapping_capability(&mut *tx, role_id, bounded_context, capability).await?
    };
    if !applied {
        return if missing_target_is_noop {
            Ok(None)
        } else {
            Err(if grant {
                crate::access_control::Error::CapabilityNotAdded
            } else {
                crate::access_control::Error::CapabilityNotRevoked
            }
            .into())
        };
    }
    record_access_event(
        &mut tx,
        &admin,
        AccessChange::capability(
            grant,
            role_id,
            bounded_context,
            actor_role_id,
            capability,
            via_admin,
        ),
    )
    .await?;
    crate::db::commit(tx).await?;
    Ok(Some(updated))
}

/// The capability mutations' checked write: locks context lifetime, actor and
/// target roles (`FOR SHARE` in ascending id order), and the required active
/// mappings (actor `FOR SHARE OF m` when `via_admin`, target `FOR UPDATE OF m`,
/// in ascending `role_id` order), revalidates
/// [`crate::access_control::grant_capability`] or
/// [`crate::access_control::revoke_capability`] against those live rows,
/// applies the atomic capability update, records the trail event in the same
/// transaction, and returns the updated locked mapping.
#[tracing::instrument(skip_all, fields(bounded_context = %bounded_context))]
pub async fn change_mapping_capability_checked_with_trail(
    pool: &Pool,
    role_id: &str,
    bounded_context: &str,
    capability: &str,
    grant: bool,
    actor_role_id: &str,
    via_admin: bool,
) -> crate::error::Result<RoleAccessMapping> {
    change_mapping_capability_impl(
        pool,
        role_id,
        bounded_context,
        capability,
        grant,
        actor_role_id,
        via_admin,
        false,
    )
    .await?
    .ok_or_else(|| crate::access_control::Error::GrantNotActive.into())
}

/// The capability mutations' write: locks and revalidates actor and target
/// authority inside the transaction (see
/// [`change_mapping_capability_checked_with_trail`]), then applies the grant
/// or revoke and records the event together. Returns `false` when the target
/// mapping is gone/revoked or the capability change is a no-op (nothing is
/// recorded); unauthorized or narrowed actors still fail with the core error.
#[tracing::instrument(skip_all, fields(bounded_context = %bounded_context))]
pub async fn change_mapping_capability_with_trail(
    pool: &Pool,
    role_id: &str,
    bounded_context: &str,
    capability: &str,
    grant: bool,
    actor_role_id: &str,
    via_admin: bool,
) -> crate::error::Result<bool> {
    Ok(change_mapping_capability_impl(
        pool,
        role_id,
        bounded_context,
        capability,
        grant,
        actor_role_id,
        via_admin,
        true,
    )
    .await?
    .is_some())
}

/// `SetDelegableCapabilities`' write, with its `DelegableCapabilitiesSet`
/// event in the same transaction.
#[tracing::instrument(skip_all, fields(bounded_context = %bounded_context))]
pub async fn set_mapping_delegable_with_trail(
    pool: &Pool,
    role_id: &str,
    bounded_context: &str,
    delegable: &std::collections::BTreeSet<String>,
    actor_role_id: &str,
) -> crate::error::Result<bool> {
    let admin = require_admin_bounded_context(pool).await?;
    let mut tx = pool.begin().await?;
    if !set_mapping_delegable(&mut *tx, role_id, bounded_context, delegable).await? {
        return Ok(false);
    }
    record_access_event(
        &mut tx,
        &admin,
        AccessChange::delegable_set(role_id, bounded_context, actor_role_id, delegable),
    )
    .await?;
    crate::db::commit(tx).await?;
    Ok(true)
}

/// Registers the access event types in the admin bounded context
/// (`rule RegisterAccessEventTypes`): each missing one is added, and one
/// already registered gets its schema brought up to date when the library
/// describes it differently now (a release that adds an optional payload
/// field, say), so the stored schema never lags what is written. Nothing
/// else about a registered type is touched, and a restart with nothing new
/// changes nothing. Must run after the per-context startup patches, since
/// the rows carry columns they add.
#[tracing::instrument(skip_all)]
pub async fn register_access_event_types(pool: &Pool) -> crate::error::Result<()> {
    let admin = require_admin_bounded_context(pool).await?;
    for kind in AccessEventKind::ALL {
        let wanted = crate::access_trail::access_event_type(&admin, kind);
        let current = get_event_type(pool, &admin.name, kind.name()).await?;
        let up_to_date = current.as_ref().is_some_and(|current| {
            let parse = |schema: &str| serde_json::from_str::<serde_json::Value>(schema).ok();
            parse(&current.schema).is_some() && parse(&current.schema) == parse(&wanted.schema)
        });
        if !up_to_date {
            upsert_event_type(pool, &wanted).await?;
        }
    }
    Ok(())
}

/// The admin context's `events.origin_kind` check, widened to accept
/// `skilj_recorded`. Only the admin context's table is changed: it is the
/// only one that holds such events, and leaving every other context's
/// check as it was keeps a large events table from being rescanned. Runs
/// the `ALTER` only while the check lacks the value (docs/architecture.md
/// §158).
#[tracing::instrument(skip_all)]
pub async fn ensure_admin_events_origin_kind(pool: &Pool) -> crate::error::Result<()> {
    let schema = schema_ident(crate::bootstrap::ADMIN_BOUNDED_CONTEXT_NAME);
    let mut tx = pool.begin().await?;
    // Instances starting together take turns: the second finds the check
    // already widened. (Without the lock a constraint dropped by the first
    // reads back as NULL to the second's catalog query.)
    sqlx::query("SELECT pg_advisory_xact_lock(hashtext('skilj_admin_events_origin_kind'))")
        .execute(&mut *tx)
        .await?;
    let current: Option<(String, Option<String>)> = sqlx::query_as(sqlx::AssertSqlSafe(format!(
        "SELECT conname::text, pg_get_constraintdef(oid) FROM pg_constraint \
         WHERE conrelid = '{schema}.events'::regclass AND contype = 'c' \
         AND pg_get_constraintdef(oid) LIKE '%origin_kind%'"
    )))
    .fetch_optional(&mut *tx)
    .await?;
    let Some((name, definition)) = current else {
        return Ok(());
    };
    if definition.is_some_and(|definition| definition.contains("skilj_recorded")) {
        return Ok(());
    }
    let name = name.replace('"', "\"\"");
    sqlx::query(sqlx::AssertSqlSafe(format!(
        "ALTER TABLE {schema}.events DROP CONSTRAINT \"{name}\""
    )))
    .execute(&mut *tx)
    .await?;
    sqlx::query(sqlx::AssertSqlSafe(format!(
        "ALTER TABLE {schema}.events ADD CONSTRAINT events_origin_kind_check CHECK (\
         origin_kind IN ('external_triggered', 'directly_created', 'command_triggered', \
         'system_triggered', 'skilj_recorded'))"
    )))
    .execute(&mut *tx)
    .await?;
    crate::db::commit(tx).await?;
    Ok(())
}

/// The whole of the trail's startup: the admin events table accepts
/// `skilj_recorded`, the access trail's event types and the master-key
/// trail's (docs/architecture.md §230) are registered, and every grant
/// without history is baselined. Returns how many it baselined. Needs the
/// admin bounded context to exist.
#[tracing::instrument(skip_all)]
pub async fn ensure_access_trail(pool: &Pool) -> crate::error::Result<usize> {
    ensure_admin_events_origin_kind(pool).await?;
    register_access_event_types(pool).await?;
    register_master_key_event_types(pool).await?;
    baseline_access_events(pool).await
}

/// `rule BaselineAccessEvents`: one `AccessBaselined` event for each
/// active mapping that has no access event yet, recording what it holds
/// now. Safe to repeat and safe to run on several instances at once: each
/// baseline re-checks under the admin context's `sequence` row lock, so
/// the loser finds the winner's event and writes nothing. Returns how many
/// it wrote.
#[tracing::instrument(skip_all)]
pub async fn baseline_access_events(pool: &Pool) -> crate::error::Result<usize> {
    let admin = require_admin_bounded_context(pool).await?;
    let schema = schema_ident(&admin.name);
    let mut written = 0;
    for listed in list_role_access_mappings(pool).await? {
        if listed.status != RoleStatus::Active {
            continue;
        }
        let mut tx = pool.begin().await?;
        // The mapping row first, as every writer does (a revoke or a
        // capability change locks the row, then takes the sequence lock):
        // the other order deadlocks. Re-read under that lock, because the
        // listing above is stale by now: a grant revoked or deleted since
        // is not ours to baseline, and one whose capabilities changed
        // must be baselined with what it holds now.
        let row: Option<RoleAccessMappingRow> = sqlx::query_as(sqlx::AssertSqlSafe(format!(
            "SELECT {ROLE_ACCESS_MAPPING_COLUMNS} FROM role_access_mappings \
             WHERE role_id = $1 AND bounded_context = $2 AND status = 'active' FOR UPDATE"
        )))
        .bind(&listed.role.id)
        .bind(&listed.bounded_context.name)
        .fetch_optional(&mut *tx)
        .await?;
        let Some(row) = row else {
            continue;
        };
        let mapping = RoleAccessMapping {
            level: access_level_from_str(&row.level),
            can_read_sensitive: row.can_read_sensitive,
            scope: row.scope,
            capabilities: row.capabilities.into_iter().collect(),
            delegable: row.delegable.into_iter().collect(),
            ..listed
        };
        // The lock `next_sequence` takes, taken next: the existence check
        // below then cannot race another instance's baseline.
        sqlx::query(sqlx::AssertSqlSafe(format!(
            "SELECT next_value FROM {schema}.sequence FOR UPDATE"
        )))
        .execute(&mut *tx)
        .await?;
        // Covered means the trail already says the grant is held, not that
        // some event names it: a grant a raw writer made and a capability
        // change then touched has a `CapabilityGranted` and no start, and
        // one raw-re-granted after an `AccessRevoked` folds to not held.
        let records =
            access_event_records(&mut *tx, &mapping.role.id, &mapping.bounded_context.name).await?;
        if fold_access_events(&records, Timestamp::MAX).held {
            continue;
        }
        record_access_event(&mut tx, &admin, AccessChange::baselined(&mapping)).await?;
        crate::db::commit(tx).await?;
        written += 1;
    }
    Ok(written)
}

/// Every access event for one grant, oldest first (`AccessHistory` folds
/// them).
#[tracing::instrument(skip_all, fields(bounded_context = %bounded_context))]
pub async fn list_access_event_records(
    pool: &Pool,
    role_id: &str,
    bounded_context: &str,
) -> crate::error::Result<Vec<AccessEventRecord>> {
    access_event_records(pool, role_id, bounded_context).await
}

/// [`list_access_event_records`] on any executor, so the baseline can read
/// a grant's history inside the transaction that holds the admin context's
/// sequence lock. One grant's history is one tagged read: the events whose
/// `role` tag is the Role and whose `bounded_context` tag is the context,
/// through `event_tags` (§210) rather than a scan of the payloads. A row
/// that does not parse is an error, not a gap: an audit read that silently
/// dropped a revocation would answer wrongly.
pub(super) async fn access_event_records<'e>(
    executor: impl sqlx::PgExecutor<'e>,
    role_id: &str,
    bounded_context: &str,
) -> crate::error::Result<Vec<AccessEventRecord>> {
    let schema = schema_ident(crate::bootstrap::ADMIN_BOUNDED_CONTEXT_NAME);
    let rows: Vec<(String, String, jiff_sqlx::Timestamp)> =
        sqlx::query_as(sqlx::AssertSqlSafe(format!(
            "SELECT e.event_type_name, e.payload, e.metadata_created_at FROM {schema}.events e \
         WHERE e.sequence IN (SELECT sequence FROM {schema}.event_tags \
             WHERE tag_key = 'role' AND tag_value = $2 AND event_type_name = ANY($1)) \
         AND e.sequence IN (SELECT sequence FROM {schema}.event_tags \
             WHERE tag_key = 'bounded_context' AND tag_value = $3 AND event_type_name = ANY($1)) \
         ORDER BY e.sequence"
        )))
        .bind(
            AccessEventKind::ALL
                .iter()
                .filter(|kind| kind.is_mapping_event())
                .map(|kind| kind.name())
                .collect::<Vec<_>>(),
        )
        .bind(role_id)
        .bind(bounded_context)
        .fetch_all(executor)
        .await?;
    Ok(rows
        .into_iter()
        .map(|(name, payload, created_at)| {
            let kind = AccessEventKind::from_name(&name).ok_or_else(|| {
                sqlx::Error::Decode(format!("{name} is not an access event type").into())
            })?;
            let payload =
                serde_json::from_str(&payload).map_err(|e| sqlx::Error::Decode(e.into()))?;
            Ok(AccessEventRecord {
                kind,
                payload,
                created_at: created_at.to_jiff(),
            })
        })
        .collect::<Result<Vec<_>, sqlx::Error>>()?)
}

/// Every `RoleAccessMapping` this engine currently knows of, active or
/// not - the full-snapshot parameter `grant_role_access_mapping`'s own
/// `existing_mappings` expects (see its doc comment). Same "small,
/// admin-managed, unscoped is fine" reasoning as `list_roles`. A row
/// whose role or bounded context was concurrently hard-deleted between
/// this method's own `SELECT` and `RoleAccessMappingRow::into_domain`'s
/// follow-up lookups is silently dropped, not an error - see that
/// method's own doc comment.
#[tracing::instrument(skip_all)]
pub async fn list_role_access_mappings(
    pool: &Pool,
) -> crate::error::Result<Vec<RoleAccessMapping>> {
    let rows: Vec<RoleAccessMappingRow> = sqlx::query_as(sqlx::AssertSqlSafe(format!(
        "SELECT {ROLE_ACCESS_MAPPING_COLUMNS} FROM role_access_mappings"
    )))
    .fetch_all(pool)
    .await?;
    mappings_from_rows(pool, rows, None).await
}

/// Every active `RoleAccessMapping` on `bounded_context` - what every
/// GraphQL resolver returning a `BoundedContext` shows with it
/// (`boundedContexts` for every context). It used to list every mapping
/// in the deployment and filter, at two queries per mapping
/// (docs/architecture.md §126).
#[tracing::instrument(skip_all, fields(bounded_context = %bounded_context.name))]
pub async fn list_active_role_access_mappings_for_bounded_context(
    pool: &Pool,
    bounded_context: &BoundedContext,
) -> crate::error::Result<Vec<RoleAccessMapping>> {
    let rows: Vec<RoleAccessMappingRow> = sqlx::query_as(sqlx::AssertSqlSafe(format!(
        "SELECT {QUALIFIED_ROLE_ACCESS_MAPPING_COLUMNS} FROM role_access_mappings m \
         JOIN roles r ON r.id = m.role_id \
         WHERE m.bounded_context = $1 AND m.status = 'active' AND r.status = 'active' \
         ORDER BY m.id"
    )))
    .bind(&bounded_context.name)
    .fetch_all(pool)
    .await?;
    mappings_from_rows(pool, rows, Some(bounded_context)).await
}

/// Lists capability-delegation data (`(delegable, visible_mappings)`) for
/// `caller_role_id` in `bounded_context` over `conn` inside
/// `begin_repeatable_read_only`.
async fn list_capability_delegation_on(
    conn: &mut sqlx::PgConnection,
    caller_role_id: &str,
    bounded_context: &str,
) -> crate::error::Result<(std::collections::BTreeSet<String>, Vec<RoleAccessMapping>)> {
    let Some(admin) =
        get_active_role_access_mapping_on(&mut *conn, caller_role_id, bounded_context)
            .await?
            .filter(|m| m.level == AccessLevel::Admin)
    else {
        return Err(crate::access_control::Error::GrantNotActive.into());
    };
    let scope_filter = if admin.role.superadmin {
        None
    } else {
        admin.scope.as_deref()
    };
    let rows: Vec<RoleAccessMappingRow> = sqlx::query_as(sqlx::AssertSqlSafe(format!(
        "SELECT {QUALIFIED_ROLE_ACCESS_MAPPING_COLUMNS} FROM role_access_mappings m \
         JOIN roles r ON r.id = m.role_id \
         WHERE m.bounded_context = $1 AND m.status = 'active' AND r.status = 'active' \
         AND ($2::text IS NULL OR m.scope = $2) \
         ORDER BY m.id"
    )))
    .bind(&admin.bounded_context.name)
    .bind(scope_filter)
    .fetch_all(&mut *conn)
    .await?;
    let mappings = mappings_from_rows_on(&mut *conn, rows, &admin.bounded_context).await?;
    Ok((admin.delegable, mappings))
}

/// Lists capability-delegation data (`(delegable, visible_mappings)`) for
/// `caller_role_id` in `bounded_context` in a fresh `REPEATABLE READ READ ONLY`
/// transaction so caller lookup, admin authorization, and grant hydration
/// observe one consistent snapshot without taking row locks.
///
/// Requires an active `Admin` mapping even for a superadmin, preserving
/// `require_admin_mapping` (`GrantNotActive` otherwise). Active superadmins
/// and unscoped admins see every active grant in `bounded_context`; scoped
/// ordinary admins see only active grants whose `scope` equals their own.
#[tracing::instrument(skip_all, fields(bounded_context = %bounded_context))]
pub async fn list_capability_delegation_snapshot(
    pool: &Pool,
    caller_role_id: &str,
    bounded_context: &str,
) -> crate::error::Result<(std::collections::BTreeSet<String>, Vec<RoleAccessMapping>)> {
    let mut tx = begin_repeatable_read_only(pool).await?;
    let result = list_capability_delegation_on(&mut tx, caller_role_id, bounded_context).await;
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

/// `RoleAccessMappingRow::into_domain` for many rows belonging to one already
/// hydrated `bc` over an existing snapshot connection: every Role they name in
/// one query instead of per row. A row naming a Role that's gone is skipped.
async fn mappings_from_rows_on(
    conn: &mut sqlx::PgConnection,
    rows: Vec<RoleAccessMappingRow>,
    bc: &BoundedContext,
) -> crate::error::Result<Vec<RoleAccessMapping>> {
    if rows.is_empty() {
        return Ok(Vec::new());
    }
    let mut role_ids: Vec<&str> = rows.iter().map(|r| r.role_id.as_str()).collect();
    role_ids.sort_unstable();
    role_ids.dedup();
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

    Ok(rows
        .into_iter()
        .filter_map(|row| {
            Some(RoleAccessMapping {
                role: roles.get(&row.role_id)?.clone(),
                bounded_context: bc.clone(),
                level: access_level_from_str(&row.level),
                can_read_sensitive: row.can_read_sensitive,
                scope: row.scope,
                capabilities: row.capabilities.into_iter().collect(),
                delegable: row.delegable.into_iter().collect(),
                status: role_status_from_str(&row.status),
                created_at: row.created_at,
                revoked_at: row.revoked_at,
            })
        })
        .collect())
}

/// `RoleAccessMappingRow::into_domain` for many rows at once over `pool`,
/// checking out a connection per query rather than pinning one across multiple
/// bounded-context lookups: every Role they name in one query, and each
/// distinct bounded context once (`known`, when the caller already has it, not
/// at all). A row naming a Role or bounded context that's gone is skipped.
pub(super) async fn mappings_from_rows(
    pool: &Pool,
    rows: Vec<RoleAccessMappingRow>,
    known: Option<&BoundedContext>,
) -> crate::error::Result<Vec<RoleAccessMapping>> {
    if rows.is_empty() {
        return Ok(Vec::new());
    }
    let mut role_ids: Vec<&str> = rows.iter().map(|r| r.role_id.as_str()).collect();
    role_ids.sort_unstable();
    role_ids.dedup();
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

    let mut contexts: std::collections::HashMap<String, Option<BoundedContext>> =
        std::collections::HashMap::new();
    if let Some(bc) = known {
        contexts.insert(bc.name.clone(), Some(bc.clone()));
    }
    for row in &rows {
        if !contexts.contains_key(&row.bounded_context) {
            let bc = get_bounded_context(pool, &row.bounded_context).await?;
            contexts.insert(row.bounded_context.clone(), bc);
        }
    }

    Ok(rows
        .into_iter()
        .filter_map(|row| {
            Some(RoleAccessMapping {
                role: roles.get(&row.role_id)?.clone(),
                bounded_context: contexts.get(&row.bounded_context)?.clone()?,
                level: access_level_from_str(&row.level),
                can_read_sensitive: row.can_read_sensitive,
                scope: row.scope,
                capabilities: row.capabilities.into_iter().collect(),
                delegable: row.delegable.into_iter().collect(),
                status: role_status_from_str(&row.status),
                created_at: row.created_at,
                revoked_at: row.revoked_at,
            })
        })
        .collect())
}

/// The names of the bounded contexts `role_id` has an active mapping to -
/// just the names, for the per-caller GraphQL schema
/// (docs/architecture.md §138), which needs nothing else.
pub async fn list_accessible_bounded_context_names(
    pool: &Pool,
    role_id: &str,
) -> crate::error::Result<std::collections::BTreeSet<String>> {
    let names: Vec<String> = sqlx::query_scalar(
        "SELECT DISTINCT m.bounded_context FROM role_access_mappings m \
         JOIN roles r ON r.id = m.role_id \
         WHERE m.role_id = $1 AND m.status = 'active' AND r.status = 'active'",
    )
    .bind(role_id)
    .fetch_all(pool)
    .await?;
    Ok(names.into_iter().collect())
}

/// One active mapping as [`list_accessible_grants`] returns it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AccessibleGrant {
    /// The bounded context the mapping is to.
    pub bounded_context: String,
    /// The capabilities the mapping holds.
    pub capabilities: Vec<String>,
    /// The mapping's access level.
    pub level: crate::access_control::AccessLevel,
}

/// What `role_id` may see of each bounded context it has an active
/// mapping to: the name, the capabilities that mapping holds and its
/// level. For the per-caller GraphQL schema, which leaves a projection out
/// for a caller not holding the capability it requires
/// (docs/architecture.md §228), and the admin root fields out for a
/// caller with no admin-level mapping (§265).
pub async fn list_accessible_grants(
    pool: &Pool,
    role_id: &str,
) -> crate::error::Result<Vec<AccessibleGrant>> {
    let rows: Vec<(String, Vec<String>, String)> = sqlx::query_as(
        "SELECT m.bounded_context, m.capabilities, m.level FROM role_access_mappings m \
         JOIN roles r ON r.id = m.role_id \
         WHERE m.role_id = $1 AND m.status = 'active' AND r.status = 'active'",
    )
    .bind(role_id)
    .fetch_all(pool)
    .await?;
    Ok(rows
        .into_iter()
        .map(|(bounded_context, capabilities, level)| AccessibleGrant {
            bounded_context,
            capabilities,
            level: access_level_from_str(&level),
        })
        .collect())
}

/// Every currently-*active* `RoleAccessMapping` for one active `Role`.
#[tracing::instrument(skip_all)]
pub async fn list_active_role_access_mappings_for_role(
    pool: &Pool,
    role_id: &str,
) -> crate::error::Result<Vec<RoleAccessMapping>> {
    let rows: Vec<RoleAccessMappingRow> = sqlx::query_as(sqlx::AssertSqlSafe(format!(
        "SELECT {QUALIFIED_ROLE_ACCESS_MAPPING_COLUMNS} FROM role_access_mappings m \
         JOIN roles r ON r.id = m.role_id \
         WHERE m.role_id = $1 AND m.status = 'active' AND r.status = 'active'"
    )))
    .bind(role_id)
    .fetch_all(pool)
    .await?;
    mappings_from_rows(pool, rows, None).await
}

/// Persists a `revoke_role_access_mapping` (or `revoke_role`'s own
/// cascade) outcome directly, by the same unambiguous `(role_id,
/// bounded_context, status = 'active')` triple `get_active_role_access_mapping`
/// reads by - safe without needing a synthetic id, since at most one row
/// can ever match (see the migration's own partial unique index). `impl
/// PgExecutor` - same reasoning as `update_role`'s own doc comment.
/// `true` when an active mapping was revoked, `false` when there was none
/// (already revoked by a concurrent request, or never made): the trail
/// records a revocation only on `true`.
#[tracing::instrument(skip_all, fields(bounded_context = %bounded_context))]
pub async fn revoke_active_role_access_mapping<'e>(
    executor: impl sqlx::PgExecutor<'e>,
    role_id: &str,
    bounded_context: &str,
    revoked_at: Timestamp,
) -> crate::error::Result<bool> {
    let done = sqlx::query(
        "UPDATE role_access_mappings SET status = 'revoked', revoked_at = $1 \
         WHERE role_id = $2 AND bounded_context = $3 AND status = 'active'",
    )
    .bind(revoked_at.to_sqlx())
    .bind(role_id)
    .bind(bounded_context)
    .execute(executor)
    .await?;
    Ok(done.rows_affected() == 1)
}

/// `rule RevokeRole`'s own atomic whole - the role's own status update
/// and every one of its now-`revoked` `RoleAccessMapping`s, in one
/// transaction (drift audit P4 batch + docs/architecture.md §272): locks the
/// `roles` row first, refuses if it is no longer active, then locks and
/// revokes every currently active mapping in the same transaction so a
/// concurrent `grantRoleAccessMapping` can never leave an active mapping on
/// a revoked role. Returns the bounded contexts whose active mappings were
/// revoked.
#[tracing::instrument(skip_all)]
pub async fn revoke_role_and_mappings(
    pool: &Pool,
    role: &Role,
    actor_role_id: &str,
) -> crate::error::Result<Vec<String>> {
    let admin = require_admin_bounded_context(pool).await?;
    let revoked_at = role.revoked_at.unwrap_or_else(Timestamp::now);
    let mut tx = pool.begin().await?;
    let updated = sqlx::query(
        "UPDATE roles SET status = 'revoked', revoked_at = $1 \
         WHERE id = $2 AND status = 'active'",
    )
    .bind(revoked_at.to_sqlx())
    .bind(&role.id)
    .execute(&mut *tx)
    .await?;
    if updated.rows_affected() == 0 {
        return Err(crate::access_control::Error::RoleNotActive.into());
    }
    // Every one of the role's mapping rows first, before the admin
    // context's `sequence` is locked by the first event below: every other
    // writer takes a mapping row and then the sequence, and taking the
    // second mapping row while holding the sequence deadlocks with one of
    // them - a baseline holding that row and waiting for the sequence.
    let bounded_contexts: Vec<String> = sqlx::query_scalar(
        "SELECT bounded_context FROM role_access_mappings \
         WHERE role_id = $1 AND status = 'active' ORDER BY bounded_context FOR UPDATE",
    )
    .bind(&role.id)
    .fetch_all(&mut *tx)
    .await?;
    let mut revoked_contexts = Vec::with_capacity(bounded_contexts.len());
    for bounded_context in bounded_contexts {
        if !revoke_active_role_access_mapping(&mut *tx, &role.id, &bounded_context, revoked_at)
            .await?
        {
            continue;
        }
        record_access_event(
            &mut tx,
            &admin,
            AccessChange::revoked(&role.id, &bounded_context, actor_role_id, true),
        )
        .await?;
        revoked_contexts.push(bounded_context);
    }
    crate::db::commit(tx).await?;
    Ok(revoked_contexts)
}
