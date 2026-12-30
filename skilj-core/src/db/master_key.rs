//! The master keys' storage side (docs/architecture.md §230): one state
//! row per key - the default key and every bounded context's own - the
//! bounded contexts given keys of their own, the master-key trail's
//! events, startup's checks of the stored data keys, the rewrap, the
//! retirement and the deletion of a key no bounded context uses any more.

use super::{
    get_event_type, insert_event, next_sequence, require_admin_bounded_context, schema_ident,
    upsert_event_type, version_column, Pool,
};
use crate::encryption::provider::{KeyProvider, WrappedDataKey};
use crate::encryption::trail::{
    master_key_event_type, MasterKeyChange, MasterKeyEventKind, RotationReason,
};
use crate::encryption::{self, KeyService, StoredWrap};
use crate::event_store::BoundedContext;
use jiff::Timestamp;
use jiff_sqlx::ToSqlx;
use sqlx::pool::PoolConnection;
use sqlx::{Postgres, Transaction};
use std::collections::{BTreeMap, BTreeSet};

/// Registers the master-key trail's event types in the admin bounded
/// context, the way `register_access_event_types` registers the access
/// trail's: a missing one is added, a stale schema refreshed.
#[tracing::instrument(skip_all)]
pub async fn register_master_key_event_types(pool: &Pool) -> crate::error::Result<()> {
    let admin = require_admin_bounded_context(pool).await?;
    for kind in MasterKeyEventKind::ALL {
        let wanted = master_key_event_type(&admin, kind);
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

async fn record(
    tx: &mut Transaction<'_, Postgres>,
    admin: &BoundedContext,
    change: MasterKeyChange,
) -> crate::error::Result<()> {
    let sequence = next_sequence(&mut **tx, &admin.name).await?;
    let event = change.try_into_event(admin, sequence, Timestamp::now())?;
    insert_event(&mut **tx, &event, None).await
}

/// One master key and where its rotation stands: an
/// `encryption_master_keys` row.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MasterKeyState {
    /// The key's provider name.
    pub provider: String,
    /// The key's name for a bounded context's own key, `None` for the
    /// default key.
    pub key: Option<String>,
    /// The version new data keys are wrapped under and every data key is
    /// rewrapped to.
    pub version: u32,
    /// When it came into use.
    pub rotated_at: Timestamp,
    /// Whether the versions below retire as soon as the rewrap is done.
    pub retire_immediately: bool,
    /// When every data key of its bounded contexts was found wrapped under
    /// `version`; `None` while the rewrap is pending.
    pub rewrapped_at: Option<Timestamp>,
    /// Every version below this one is retired.
    pub retired_below: u32,
    /// Whether skilj created the key, and so deletes it when unused.
    pub created_by_skilj: bool,
    /// When the key, used by no bounded context, is deleted or let go.
    pub delete_after: Option<Timestamp>,
    /// Raised by every assignment to the key, and by a data key behind it
    /// that turned out readable after all: a rewrap is marked done only
    /// when it is still the one read before the assignments were.
    pub assignment_epoch: i64,
}

type StateRow = (
    String,
    Option<String>,
    i32,
    jiff_sqlx::Timestamp,
    bool,
    Option<jiff_sqlx::Timestamp>,
    i32,
    bool,
    Option<jiff_sqlx::Timestamp>,
    i64,
);

fn to_state(row: StateRow) -> MasterKeyState {
    let (
        provider,
        key,
        version,
        rotated_at,
        retire_immediately,
        rewrapped_at,
        retired_below,
        created_by_skilj,
        delete_after,
        assignment_epoch,
    ) = row;
    MasterKeyState {
        provider,
        key,
        version: u32::try_from(version).unwrap_or(0),
        rotated_at: rotated_at.to_jiff(),
        retire_immediately,
        rewrapped_at: rewrapped_at.map(jiff_sqlx::Timestamp::to_jiff),
        retired_below: u32::try_from(retired_below).unwrap_or(0),
        created_by_skilj,
        delete_after: delete_after.map(jiff_sqlx::Timestamp::to_jiff),
        assignment_epoch,
    }
}

const STATE_COLUMNS: &str = "provider, key, version, rotated_at, retire_immediately, \
     rewrapped_at, retired_below, created_by_skilj, delete_after, assignment_epoch";

/// Every master key's state row, the default key's first.
#[tracing::instrument(skip_all)]
pub async fn master_key_states(pool: &Pool) -> crate::error::Result<Vec<MasterKeyState>> {
    let rows: Vec<StateRow> = sqlx::query_as(sqlx::AssertSqlSafe(format!(
        "SELECT {STATE_COLUMNS} FROM encryption_master_keys ORDER BY key NULLS FIRST, provider"
    )))
    .fetch_all(pool)
    .await?;
    Ok(rows.into_iter().map(to_state).collect())
}

/// The state row of the key named `provider`, `None` before it was used.
#[tracing::instrument(skip_all)]
pub async fn master_key_state(
    pool: &Pool,
    provider: &str,
) -> crate::error::Result<Option<MasterKeyState>> {
    let row: Option<StateRow> = sqlx::query_as(sqlx::AssertSqlSafe(format!(
        "SELECT {STATE_COLUMNS} FROM encryption_master_keys WHERE provider = $1"
    )))
    .bind(provider)
    .fetch_optional(pool)
    .await?;
    Ok(row.map(to_state))
}

async fn lock_key(tx: &mut Transaction<'_, Postgres>, provider: &str) -> crate::error::Result<()> {
    sqlx::query("SELECT pg_advisory_xact_lock(hashtext('skilj_encryption_master_key:' || $1))")
        .bind(provider)
        .execute(&mut **tx)
        .await?;
    Ok(())
}

async fn locked_state(
    tx: &mut Transaction<'_, Postgres>,
    provider: &str,
) -> crate::error::Result<Option<MasterKeyState>> {
    let row: Option<StateRow> = sqlx::query_as(sqlx::AssertSqlSafe(format!(
        "SELECT {STATE_COLUMNS} FROM encryption_master_keys WHERE provider = $1 FOR UPDATE"
    )))
    .bind(provider)
    .fetch_optional(&mut **tx)
    .await?;
    Ok(row.map(to_state))
}

/// Makes every key skilj keeps state for known to `key_service`, so a data
/// key wrapped by any of them - a bounded context's previous key, or one
/// another instance assigned - finds its key.
pub async fn register_known_keys<'e>(
    executor: impl sqlx::PgExecutor<'e>,
    key_service: &KeyService,
) -> crate::error::Result<()> {
    let keys: Vec<String> =
        sqlx::query_scalar("SELECT key FROM encryption_master_keys WHERE key IS NOT NULL")
            .fetch_all(executor)
            .await?;
    for key in keys {
        key_service.provider_for(Some(&key))?;
    }
    Ok(())
}

/// What [`rotate_master_key`] does.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum Rotation {
    /// Records the provider's latest version as the one in use, without
    /// rotating: a key's first use (`Adopted`), or a rotation made outside
    /// skilj (`External`). Does nothing when it is already recorded.
    Record(RotationReason),
    /// Rotates at the provider, then records it.
    Rotate(RotationReason),
}

/// Records a new version of `provider`'s key in use, with
/// `EncryptionMasterKeyRotated`, in one transaction (docs/architecture.md
/// §230) - rotating at the provider first for [`Rotation::Rotate`]. `key`
/// is the key's name for a bounded context's own key. Under an advisory
/// lock per key held for the whole of it, so instances acting together
/// rotate once: `due`, when given, is checked under the lock. Answers the
/// version recorded, `None` when nothing was done.
///
/// A rotation that reached the provider but not the database is found the
/// next time: the provider's latest version is past the recorded one, and
/// it is recorded as `External`.
#[tracing::instrument(skip_all, fields(provider = %provider.name()))]
pub async fn rotate_master_key(
    pool: &Pool,
    provider: &dyn KeyProvider,
    key: Option<&str>,
    rotation: Rotation,
    retire_immediately: bool,
    actor_role_id: Option<&str>,
    due: Option<jiff::SignedDuration>,
) -> crate::error::Result<Option<u32>> {
    rotate_master_key_inner(
        pool,
        provider,
        key,
        rotation,
        retire_immediately,
        actor_role_id,
        due,
        None,
    )
    .await
}

/// [`rotate_master_key`] for the key `bounded_context` uses, chosen from
/// what the caller read of it: `key` is the bounded context's own key, or
/// `None` for the default key it shares. Under the key's lock the
/// bounded context is read again, and the rotation is refused with the
/// missing-row error when it is gone or no longer uses that key - a
/// context deleted between the caller's read and the rotation must not
/// turn into a rotation of the default key.
#[tracing::instrument(skip_all, fields(provider = %provider.name()))]
pub async fn rotate_master_key_for_bounded_context(
    pool: &Pool,
    provider: &dyn KeyProvider,
    bounded_context: &str,
    key: Option<&str>,
    retire_immediately: bool,
    actor_role_id: Option<&str>,
) -> crate::error::Result<Option<u32>> {
    rotate_master_key_inner(
        pool,
        provider,
        key,
        Rotation::Rotate(RotationReason::Requested),
        retire_immediately,
        actor_role_id,
        None,
        Some(bounded_context),
    )
    .await
}

#[allow(
    clippy::too_many_arguments,
    reason = "the public wrappers pass what each caller knows; a struct would only rename them"
)]
async fn rotate_master_key_inner(
    pool: &Pool,
    provider: &dyn KeyProvider,
    key: Option<&str>,
    rotation: Rotation,
    retire_immediately: bool,
    actor_role_id: Option<&str>,
    due: Option<jiff::SignedDuration>,
    for_bounded_context: Option<&str>,
) -> crate::error::Result<Option<u32>> {
    let admin = require_admin_bounded_context(pool).await?;
    // Recording runs at every check, on every instance, for every key: the
    // provider is asked first, with no lock held, and nothing is locked at
    // all when its version is already recorded - the state row's lock
    // blocks provisioning for the key's contexts, and must not wait on a
    // network round trip each time (docs/architecture.md §230).
    let asked = match rotation {
        Rotation::Record(_) => {
            let versions = provider.versions().await?;
            let recorded = master_key_state(pool, provider.name()).await?;
            if recorded.is_some_and(|s| s.version >= versions.latest) {
                return Ok(None);
            }
            Some(versions)
        }
        Rotation::Rotate(_) => None,
    };
    let mut tx = pool.begin().await?;
    lock_key(&mut tx, provider.name()).await?;
    let current = locked_state(&mut tx, provider.name()).await?;
    // A context-scoped rotation goes on only while the bounded context is
    // there and still uses the key it was chosen for: a context deleted
    // since the caller read it never rotates the default key.
    if let Some(bounded_context) = for_bounded_context {
        let still = existing_bounded_context_key(&mut *tx, bounded_context).await?;
        if still.as_deref() != key {
            return Err(crate::error::Error::row_not_found());
        }
    }
    // A bounded-context key's state row is made by the assignment, and
    // removed with the key: a check or a scheduled rotation that went on
    // from what it read before another instance deleted the key must not
    // make the row again. A rotation someone asked for is refused rather
    // than answered as if it had been done.
    if key.is_some() && current.is_none() {
        return match (rotation, due) {
            (Rotation::Rotate(_), None) => Err(crate::error::Error::row_not_found()),
            _ => Ok(None),
        };
    }
    let now = Timestamp::now();
    if let (Some(every), Some(state)) = (due, &current) {
        // Compared as a signed difference rather than `rotated_at + every`,
        // matching `secret_needs_refresh`: `Timestamp` spans +-9999 years while
        // `SignedDuration` spans +-i64::MAX seconds, so adding them can
        // overflow and panic. Negative differences (clock skew) compare less
        // than positive `every` and read as not due.
        if state.rewrapped_at.is_none() || now.duration_since(state.rotated_at) < every {
            return Ok(None);
        }
    }
    let (version, reason, versions) = match (rotation, asked) {
        (Rotation::Record(reason), Some(versions)) => {
            if current
                .as_ref()
                .is_some_and(|s| s.version >= versions.latest)
            {
                return Ok(None);
            }
            (versions.latest, reason, Some(versions))
        }
        // A rotation is serialised by the lock, so it calls the provider
        // under it: rare, and asked for.
        (Rotation::Rotate(reason), _) => (provider.rotate().await?, reason, None),
        (Rotation::Record(_), None) => unreachable!("a recording asked the provider above"),
    };
    let retired_below = match (&current, versions) {
        (Some(state), _) => state.retired_below,
        (None, Some(versions)) => versions.min_decryption,
        (None, None) => provider.versions().await?.min_decryption,
    };
    sqlx::query(
        "INSERT INTO encryption_master_keys \
         (provider, key, version, rotated_at, retire_immediately, rewrapped_at, retired_below) \
         VALUES ($1, $2, $3, $4, $5, NULL, $6) \
         ON CONFLICT (provider) DO UPDATE SET version = EXCLUDED.version, \
         rotated_at = EXCLUDED.rotated_at, retire_immediately = EXCLUDED.retire_immediately, \
         rewrapped_at = NULL",
    )
    .bind(provider.name())
    .bind(key)
    .bind(version_column(version)?)
    .bind(now.to_sqlx())
    .bind(retire_immediately)
    .bind(version_column(retired_below)?)
    .execute(&mut *tx)
    .await?;
    record(
        &mut tx,
        &admin,
        MasterKeyChange::rotated(
            provider.name(),
            version,
            current.as_ref().map(|s| s.version),
            reason,
            retire_immediately,
            actor_role_id,
        ),
    )
    .await?;
    crate::db::commit(tx).await?;
    Ok(Some(version))
}

/// Marks the rewrap of `provider`'s key to `version` done, when `version`
/// is still the one in use and no bounded context was assigned the key
/// since `epoch` was read - read before the assignments the rewrap went by,
/// so a context assigned meanwhile, which that rewrap didn't cover, keeps
/// it pending. So does a data key that lost its unreadable mark meanwhile
/// (`mark_data_keys_behind_for`), which that rewrap passed by. Answers
/// whether it did.
pub async fn mark_data_keys_rewrapped(
    pool: &Pool,
    provider: &str,
    version: u32,
    epoch: i64,
) -> crate::error::Result<bool> {
    let updated = sqlx::query(
        "UPDATE encryption_master_keys SET rewrapped_at = $1 \
         WHERE provider = $2 AND version = $3 AND rewrapped_at IS NULL \
         AND assignment_epoch = $4",
    )
    .bind(Timestamp::now().to_sqlx())
    .bind(provider)
    .bind(version_column(version)?)
    .bind(epoch)
    .execute(pool)
    .await?;
    Ok(updated.rows_affected() == 1)
}

/// Marks the rewrap of `provider`'s key pending again: a data key behind
/// it was found after it was marked done, or a bounded context was moved
/// onto it.
pub async fn mark_data_keys_behind(pool: &Pool, provider: &str) -> crate::error::Result<()> {
    sqlx::query("UPDATE encryption_master_keys SET rewrapped_at = NULL WHERE provider = $1")
        .bind(provider)
        .execute(pool)
        .await?;
    Ok(())
}

/// [`mark_data_keys_behind`] for `provider`'s key when a data key stored
/// as `row_provider` under `row_version` is behind it - another key's, a
/// legacy one, or an older version - on the caller's connection. For a
/// data key that turned out readable after all (docs/architecture.md
/// §247): the rewrap had passed it by, and takes it at the next check.
///
/// It raises the key's `assignment_epoch` as an assignment does, and also
/// when the rewrap is pending already: a rewrap check running meanwhile
/// read its rows while this data key was still marked, and must not mark
/// the rewrap done on what it saw.
pub(super) async fn mark_data_keys_behind_for<'e>(
    executor: impl sqlx::PgExecutor<'e>,
    provider: &str,
    row_provider: Option<&str>,
    row_version: Option<i32>,
) -> crate::error::Result<()> {
    sqlx::query(
        "UPDATE encryption_master_keys \
         SET rewrapped_at = NULL, assignment_epoch = assignment_epoch + 1 \
         WHERE provider = $1 \
         AND ($2::TEXT IS DISTINCT FROM provider OR $3::INTEGER IS NULL OR $3 < version)",
    )
    .bind(provider)
    .bind(row_provider)
    .bind(row_version)
    .execute(executor)
    .await?;
    Ok(())
}

/// Retires every version of `provider`'s key below `version` at the
/// provider and records `EncryptionMasterKeyRetired`, under the key's lock,
/// so it can't interleave with a rotation. Does nothing when they already
/// are, or - checked under that lock, across every bounded context, not
/// just the ones assigned the key - while any data key that still counts is
/// wrapped by it under an older version: a context moving off the key to a
/// key of its own keeps its data keys under this one until the move is
/// done, and retiring would make them unreadable (docs/architecture.md
/// §230). Answers whether it retired.
#[tracing::instrument(skip_all, fields(provider = %provider.name()))]
pub async fn retire_master_key_versions(
    pool: &Pool,
    key_service: &KeyService,
    provider: &dyn KeyProvider,
    version: u32,
) -> crate::error::Result<bool> {
    let admin = require_admin_bounded_context(pool).await?;
    let mut tx = pool.begin().await?;
    lock_key(&mut tx, provider.name()).await?;
    let Some(state) = locked_state(&mut tx, provider.name()).await? else {
        return Ok(false);
    };
    if state.version != version || state.retired_below >= version {
        return Ok(false);
    }
    if key_rows_below_on(&mut tx, provider.name(), version, state.rotated_at).await? {
        tracing::info!(
            provider = provider.name(),
            below = version,
            "retirement postponed: data keys are still wrapped under an older version"
        );
        return Ok(false);
    }
    provider.retire_below(version).await?;
    sqlx::query("UPDATE encryption_master_keys SET retired_below = $1 WHERE provider = $2")
        .bind(version_column(version)?)
        .bind(provider.name())
        .execute(&mut *tx)
        .await?;
    record(
        &mut tx,
        &admin,
        MasterKeyChange::retired(provider.name(), version),
    )
    .await?;
    crate::db::commit(tx).await?;
    key_service.clear_cache();
    Ok(true)
}

/// A bounded context's own key, by its name at the provider; `None` for
/// one that uses the default key.
pub async fn bounded_context_key<'e>(
    executor: impl sqlx::PgExecutor<'e>,
    bounded_context: &str,
) -> crate::error::Result<Option<String>> {
    Ok(
        sqlx::query_scalar("SELECT key FROM encryption_key_assignments WHERE bounded_context = $1")
            .bind(bounded_context)
            .fetch_optional(executor)
            .await?,
    )
}

/// `bounded_context`'s generation and own key (`None` for the default
/// key), read together; the missing-row error when there is no such
/// bounded context.
pub(super) async fn bounded_context_key_and_generation<'e>(
    executor: impl sqlx::PgExecutor<'e>,
    bounded_context: &str,
) -> crate::error::Result<(super::ContextGeneration, Option<String>)> {
    let row: Option<(String, Option<String>)> = sqlx::query_as(
        "SELECT c.generation::TEXT, a.key FROM bounded_contexts c \
         LEFT JOIN encryption_key_assignments a ON a.bounded_context = c.name \
         WHERE c.name = $1",
    )
    .bind(bounded_context)
    .fetch_optional(executor)
    .await?;
    let (generation, key) = row.ok_or_else(crate::error::Error::row_not_found)?;
    Ok((super::ContextGeneration::from_column(generation), key))
}

/// The incarnation of the state row of the key named `provider`: a value
/// the row gets when it is inserted and keeps until the key is deleted, so
/// a key deleted and recorded again under the same name has another one.
/// `None` when skilj keeps no state for it - before the default key's
/// first recording, or once a bounded-context key was deleted.
pub(super) async fn key_incarnation<'e>(
    executor: impl sqlx::PgExecutor<'e>,
    provider: &str,
) -> crate::error::Result<Option<String>> {
    Ok(sqlx::query_scalar(
        "SELECT incarnation::TEXT FROM encryption_master_keys WHERE provider = $1",
    )
    .bind(provider)
    .fetch_optional(executor)
    .await?)
}

/// The incarnation and the lowest version not retired of the key named
/// `provider`, its state row taken `FOR SHARE` until the caller's
/// transaction ends: a retirement or a deletion of the key, which take the
/// row `FOR UPDATE` under the key's lock, waits for it, and one that came
/// first is seen. `None` when skilj keeps no state for the key.
pub(super) async fn lock_key_state_for_wrap(
    conn: &mut sqlx::PgConnection,
    provider: &str,
) -> crate::error::Result<Option<(String, u32)>> {
    let row: Option<(String, i32)> = sqlx::query_as(
        "SELECT incarnation::TEXT, retired_below FROM encryption_master_keys \
         WHERE provider = $1 FOR SHARE",
    )
    .bind(provider)
    .fetch_optional(conn)
    .await?;
    Ok(row.map(|(incarnation, retired_below)| {
        (incarnation, u32::try_from(retired_below).unwrap_or(0))
    }))
}

/// Every bounded context with a key of its own, by its key's name.
pub async fn encryption_key_assignments(
    pool: &Pool,
) -> crate::error::Result<BTreeMap<String, String>> {
    let rows: Vec<(String, String)> =
        sqlx::query_as("SELECT bounded_context, key FROM encryption_key_assignments")
            .fetch_all(pool)
            .await?;
    Ok(rows.into_iter().collect())
}

/// Gives `bounded_context` the key `key` of the default key's provider, or
/// the default key back for `None` (docs/architecture.md §230), recorded as
/// `EncryptionKeyAssigned` with `actor_role_id`. With `create`, skilj
/// creates the key at the provider first and, once no bounded context uses
/// it any more, deletes it again; otherwise it must exist already, and is
/// only ever let go of. The bounded context's data keys move to the new
/// key in the background: its rewrap is marked pending. Answers the key's
/// state.
#[tracing::instrument(skip_all, fields(bounded_context = %bounded_context))]
pub async fn assign_encryption_key(
    pool: &Pool,
    key_service: &KeyService,
    bounded_context: &str,
    key: Option<&str>,
    create: bool,
    actor_role_id: Option<&str>,
) -> crate::error::Result<MasterKeyState> {
    // The lifetime this assignment is for, read before the provider is
    // called: the transaction below refuses another one.
    let generation = super::context_generation(pool, bounded_context).await?;
    let provider = key_service.provider_for(key)?;
    // A key with the default key's own name - Vault's default key `skilj`,
    // assigned as `skilj` - would be the default key under two lifecycles.
    if key.is_some() && provider.name() == key_service.provider_name() {
        return Err(encryption::Error::ProviderRefused {
            provider: provider.name().to_string(),
            message: "that is the default key; assign no key to use it".into(),
        }
        .into());
    }
    // Only a key this call really created is skilj's to delete later: a
    // provider's `create` answers whether it did, so a key that existed
    // already - a customer's - is never claimed.
    let created = if create && key.is_some() {
        provider.create().await?
    } else {
        false
    };
    // Asked before anything is written: refuses a key that doesn't exist or
    // can't be reached, with nothing recorded.
    let versions = provider.versions().await?;
    let admin = require_admin_bounded_context(pool).await?;
    let mut tx = pool.begin().await?;
    // The bounded context's row first, `FOR KEY SHARE` - as every writer
    // takes it, before the key's lock (docs/architecture.md §230): its
    // deletion waits for this transaction, and one that came first, or a
    // context created again under the name since, is seen here.
    let parent_current = match super::lock_context_generation(&mut tx, bounded_context).await {
        Ok(current) => current == generation,
        Err(crate::error::Error::Database(sqlx::Error::RowNotFound)) => false,
        Err(err) => return Err(err),
    };
    // A request that lost its bounded context records nothing - unless it
    // created a key at the provider, which stays recorded as skilj's so
    // the tick deletes it like any key no bounded context uses.
    if !parent_current && !created {
        return Err(crate::error::Error::row_not_found());
    }
    // The key's first recording and the assignment are one transaction,
    // under the key's lock: a check must never see the key's state without
    // its assignment - an unused key, to be deleted (docs/architecture.md
    // §230).
    lock_key(&mut tx, provider.name()).await?;
    let current = locked_state(&mut tx, provider.name()).await?;
    if current.is_none() {
        sqlx::query(
            "INSERT INTO encryption_master_keys \
             (provider, key, version, rotated_at, retire_immediately, rewrapped_at, \
              retired_below, created_by_skilj) VALUES ($1, $2, $3, $4, false, NULL, $5, $6)",
        )
        .bind(provider.name())
        .bind(key)
        .bind(version_column(versions.latest)?)
        .bind(Timestamp::now().to_sqlx())
        .bind(version_column(versions.min_decryption)?)
        .bind(created)
        .execute(&mut *tx)
        .await?;
        record(
            &mut tx,
            &admin,
            MasterKeyChange::rotated(
                provider.name(),
                versions.latest,
                None,
                RotationReason::Adopted,
                false,
                actor_role_id,
            ),
        )
        .await?;
    }
    if !parent_current {
        // No assignment and no `EncryptionKeyAssigned`: only the key this
        // call created, recorded as skilj's (above, or on the row another
        // assignment recorded meanwhile).
        sqlx::query(
            "UPDATE encryption_master_keys SET created_by_skilj = true WHERE provider = $1",
        )
        .bind(provider.name())
        .execute(&mut *tx)
        .await?;
        crate::db::commit(tx).await?;
        return Err(crate::error::Error::row_not_found());
    }
    let previous: Option<String> = sqlx::query_scalar(
        "SELECT provider FROM encryption_key_assignments WHERE bounded_context = $1 FOR UPDATE",
    )
    .bind(bounded_context)
    .fetch_optional(&mut *tx)
    .await?;
    let previous = previous.unwrap_or_else(|| key_service.provider_name().to_string());
    match key {
        Some(key) => {
            sqlx::query(
                "INSERT INTO encryption_key_assignments \
                 (bounded_context, key, provider, assigned_at) VALUES ($1, $2, $3, $4) \
                 ON CONFLICT (bounded_context) DO UPDATE SET key = EXCLUDED.key, \
                 provider = EXCLUDED.provider, assigned_at = EXCLUDED.assigned_at",
            )
            .bind(bounded_context)
            .bind(key)
            .bind(provider.name())
            .bind(Timestamp::now().to_sqlx())
            .execute(&mut *tx)
            .await?;
        }
        None => {
            sqlx::query("DELETE FROM encryption_key_assignments WHERE bounded_context = $1")
                .bind(bounded_context)
                .execute(&mut *tx)
                .await?;
        }
    }
    sqlx::query(
        "UPDATE encryption_master_keys SET rewrapped_at = NULL, delete_after = NULL, \
         created_by_skilj = created_by_skilj OR $2, \
         assignment_epoch = assignment_epoch + 1 WHERE provider = $1",
    )
    .bind(provider.name())
    .bind(created)
    .execute(&mut *tx)
    .await?;
    record(
        &mut tx,
        &admin,
        MasterKeyChange::assigned(
            provider.name(),
            bounded_context,
            &previous,
            created,
            actor_role_id,
        ),
    )
    .await?;
    crate::db::commit(tx).await?;
    master_key_state(pool, provider.name())
        .await?
        .ok_or_else(crate::error::Error::row_not_found)
}

/// Does nothing, and is kept so callers still compile: an assignment is
/// removed by the database with its bounded context (a foreign key with
/// `ON DELETE CASCADE`), in the deleting transaction, so there is nothing
/// left to forget afterwards.
#[deprecated(note = "assignments are removed with their bounded context by the database")]
#[allow(
    clippy::unused_async,
    reason = "the signature of a public function is kept"
)]
pub async fn forget_assignments_of_deleted_contexts(
    _pool: &Pool,
    _existing: &BTreeSet<String>,
) -> crate::error::Result<()> {
    Ok(())
}

/// The key `bounded_context` has of its own, `None` when it uses the
/// default key, read together with the bounded context: a name that is no
/// bounded context is the missing-row error, never read as one without a
/// key of its own.
pub async fn existing_bounded_context_key<'e>(
    executor: impl sqlx::PgExecutor<'e>,
    bounded_context: &str,
) -> crate::error::Result<Option<String>> {
    let row: Option<Option<String>> = sqlx::query_scalar(
        "SELECT a.key FROM bounded_contexts c \
         LEFT JOIN encryption_key_assignments a ON a.bounded_context = c.name \
         WHERE c.name = $1",
    )
    .bind(bounded_context)
    .fetch_optional(executor)
    .await?;
    row.ok_or_else(crate::error::Error::row_not_found)
}

/// The bounded contexts whose key assignment is older than the bounded
/// context itself (`assigned_at` before `created_at`), by name. Migration
/// 0011 keeps such an assignment rather than guess: it may have been made
/// for a deleted bounded context of the same name, before assignments were
/// removed with their context, or the clocks of two instances may simply
/// disagree. Startup warns about each one and the preflight report lists
/// them, for an operator to check against the `EncryptionKeyAssigned`
/// history (docs/architecture.md §230). Assigning the bounded context a
/// key again - its own or the default - replaces the assignment and ends
/// the warning.
pub async fn encryption_key_assignments_predating_context<'e>(
    executor: impl sqlx::PgExecutor<'e>,
) -> crate::error::Result<Vec<String>> {
    Ok(sqlx::query_scalar(
        "SELECT a.bounded_context FROM encryption_key_assignments a \
         JOIN bounded_contexts c ON c.name = a.bounded_context \
         WHERE a.assigned_at < c.created_at ORDER BY a.bounded_context",
    )
    .fetch_all(executor)
    .await?)
}

/// Sets when an unused bounded-context key is deleted, if not set yet.
/// Under the key's lock, which an assignment takes too, and only while no
/// bounded context is assigned the key: a grace period starts from when
/// the key stopped being used, never while it is (docs/architecture.md
/// §230).
pub async fn schedule_key_deletion(
    pool: &Pool,
    provider: &str,
    at: Timestamp,
) -> crate::error::Result<()> {
    let mut tx = pool.begin().await?;
    lock_key(&mut tx, provider).await?;
    sqlx::query(
        "UPDATE encryption_master_keys SET delete_after = $2 \
         WHERE provider = $1 AND key IS NOT NULL AND delete_after IS NULL \
         AND NOT EXISTS (SELECT 1 FROM encryption_key_assignments WHERE provider = $1)",
    )
    .bind(provider)
    .bind(at.to_sqlx())
    .execute(&mut *tx)
    .await?;
    crate::db::commit(tx).await?;
    Ok(())
}

/// Deletes an unused bounded-context key once its deletion is due: at the
/// provider when skilj created it, and its state row either way, recorded
/// as `EncryptionKeyDeleted`. Under the key's lock, and only while no
/// bounded context is assigned it again and - checked again under that
/// lock - no data key is wrapped by it. Its state row is taken `FOR
/// UPDATE`, which waits for any provisioning or rewrap batch that took it
/// `FOR SHARE` to wrap with the key, so their rows are seen; one that comes
/// later finds no row and wraps nothing with it. Answers whether it did.
#[tracing::instrument(skip_all, fields(provider = %provider.name()))]
pub async fn delete_unused_key(
    pool: &Pool,
    key_service: &KeyService,
    provider: &dyn KeyProvider,
) -> crate::error::Result<bool> {
    let admin = require_admin_bounded_context(pool).await?;
    let mut tx = pool.begin().await?;
    lock_key(&mut tx, provider.name()).await?;
    let Some(state) = locked_state(&mut tx, provider.name()).await? else {
        return Ok(false);
    };
    let assigned: bool = sqlx::query_scalar(
        "SELECT EXISTS (SELECT 1 FROM encryption_key_assignments WHERE provider = $1)",
    )
    .bind(provider.name())
    .fetch_one(&mut *tx)
    .await?;
    let due = state.delete_after.is_some_and(|at| at <= Timestamp::now());
    if state.key.is_none() || assigned || !due {
        return Ok(false);
    }
    if key_in_use_on(&mut tx, provider.name()).await? {
        sqlx::query("UPDATE encryption_master_keys SET delete_after = NULL WHERE provider = $1")
            .bind(provider.name())
            .execute(&mut *tx)
            .await?;
        crate::db::commit(tx).await?;
        return Ok(false);
    }
    if state.created_by_skilj {
        provider.delete().await?;
    }
    sqlx::query("DELETE FROM encryption_master_keys WHERE provider = $1")
        .bind(provider.name())
        .execute(&mut *tx)
        .await?;
    record(
        &mut tx,
        &admin,
        MasterKeyChange::deleted(provider.name(), state.created_by_skilj),
    )
    .await?;
    crate::db::commit(tx).await?;
    key_service.clear_cache();
    Ok(true)
}

/// The distinct providers named on `bounded_context`'s active data keys,
/// and whether any is from before key providers: one index probe per
/// provider, however many data keys there are.
async fn stored_providers(
    pool: &Pool,
    bounded_context: &str,
) -> crate::error::Result<(Vec<String>, bool)> {
    let schema = schema_ident(bounded_context);
    let providers: Vec<String> = sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
        "WITH RECURSIVE named(provider) AS ( \
             (SELECT key_provider FROM {schema}.encryption_keys \
              WHERE status = 'active' AND key_provider IS NOT NULL \
              AND unreadable_since IS NULL \
              ORDER BY key_provider LIMIT 1) \
             UNION ALL \
             SELECT (SELECT k.key_provider FROM {schema}.encryption_keys k \
                     WHERE k.status = 'active' AND k.key_provider > named.provider \
                     AND k.unreadable_since IS NULL \
                     ORDER BY k.key_provider LIMIT 1) \
             FROM named WHERE named.provider IS NOT NULL \
         ) SELECT provider FROM named WHERE provider IS NOT NULL"
    )))
    .fetch_all(pool)
    .await?;
    let legacy: bool = sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
        "SELECT EXISTS (SELECT 1 FROM {schema}.encryption_keys \
         WHERE status = 'active' AND key_provider IS NULL AND wrapped_key IS NOT NULL \
         AND unreadable_since IS NULL)"
    )))
    .fetch_one(pool)
    .await?;
    Ok((providers, legacy))
}

/// What startup found in one bounded context's active data keys.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct DataKeyWraps {
    /// Some are wrapped by the legacy master key (and it unwraps them).
    pub legacy: bool,
}

/// Startup's check of one bounded context's active data keys
/// (docs/architecture.md §230): refused with
/// `encryption_key_provider_changed` when one was wrapped by a key
/// `key_service` doesn't know (another provider, or a key nothing records),
/// with `encryption_key_material_changed` when a key answers to the right
/// name but unwraps none of the newest data keys it is recorded on, with
/// `encryption_legacy_master_key_required` when legacy ones are stored and
/// no legacy master key is configured, and with
/// `encryption_legacy_master_key_changed` when it doesn't unwrap the newest
/// of them. Call [`register_known_keys`] first.
///
/// `settled` holds the keys already checked this startup - verified, or
/// with no verdict because the provider didn't answer - so each key costs
/// a few unwraps once per startup, not once per bounded context, and an
/// unreachable provider one timeout, not one per bounded context.
#[tracing::instrument(skip_all, fields(bounded_context = %bounded_context))]
pub async fn check_data_key_wraps(
    pool: &Pool,
    bounded_context: &str,
    key_service: &KeyService,
    settled: &mut BTreeSet<String>,
) -> crate::error::Result<DataKeyWraps> {
    let (providers, legacy) = stored_providers(pool, bounded_context).await?;
    if let Some(stored) = providers
        .iter()
        .find(|p| key_service.provider_named(p).is_none())
    {
        return Err(encryption::Error::ProviderChanged {
            stored: stored.clone(),
            configured: key_service.provider_name().to_string(),
        }
        .into());
    }
    let schema = schema_ident(bounded_context);
    // The same name doesn't prove the same key: a key file recreated at the
    // same path, or another Vault cluster with the same key path, names its
    // key alike. Unwrapping a few of the newest data keys tells them apart
    // before anything is wrapped by, or marked unreadable under, the wrong
    // key. Only a refusal of the ciphertext counts against the key: a data
    // key under a retired version says nothing about the key's material
    // (the rewrap marks it), and a provider that can't answer is no verdict.
    let pending: Vec<&String> = providers.iter().filter(|p| !settled.contains(*p)).collect();
    for provider in pending {
        let newest: Vec<(Vec<u8>, i32)> = sqlx::query_as(sqlx::AssertSqlSafe(format!(
            "SELECT wrapped_key, master_key_version FROM {schema}.encryption_keys \
             WHERE status = 'active' AND key_provider = $1 AND wrapped_key IS NOT NULL \
             AND unreadable_since IS NULL ORDER BY id DESC LIMIT {KEY_PROBES}"
        )))
        .bind(provider)
        .fetch_all(pool)
        .await?;
        let mut refused = 0;
        let mut settle = false;
        for (wrapped, version) in &newest {
            let probe = key_service
                .unwrap(StoredWrap {
                    provider: Some(provider),
                    version: u32::try_from(*version).ok(),
                    ciphertext: wrapped,
                    nonce: None,
                })
                .await;
            match probe {
                Ok(_) => {
                    settle = true;
                    break;
                }
                Err(encryption::Error::DecryptFailed) => refused += 1,
                Err(encryption::Error::KeyVersionRetired { .. }) => {}
                Err(err) => {
                    tracing::warn!(
                        provider = %provider,
                        error = %err,
                        "could not check the key's data keys at startup"
                    );
                    settle = true;
                    break;
                }
            }
        }
        if !settle && refused > 0 {
            return Err(encryption::Error::KeyMaterialChanged {
                provider: provider.clone(),
                bounded_context: bounded_context.to_string(),
            }
            .into());
        }
        // Only retired ones, or none: nothing told; another context may.
        if settle {
            settled.insert(provider.clone());
        }
    }
    if !legacy {
        return Ok(DataKeyWraps { legacy: false });
    }
    // Several of the newest, not just one: a single corrupt row must not
    // read as the wrong key and keep every instance from starting.
    let newest: Vec<(Vec<u8>, Option<Vec<u8>>)> = sqlx::query_as(sqlx::AssertSqlSafe(format!(
        "SELECT wrapped_key, wrap_nonce FROM {schema}.encryption_keys \
         WHERE status = 'active' AND key_provider IS NULL AND wrapped_key IS NOT NULL \
         AND unreadable_since IS NULL ORDER BY id DESC LIMIT {LEGACY_PROBES}"
    )))
    .fetch_all(pool)
    .await?;
    for (wrapped, nonce) in &newest {
        match key_service
            .unwrap(StoredWrap {
                provider: None,
                version: None,
                ciphertext: wrapped,
                nonce: nonce.as_deref(),
            })
            .await
        {
            Ok(_) => return Ok(DataKeyWraps { legacy: true }),
            Err(encryption::Error::DecryptFailed) => {}
            Err(err) => return Err(err.into()),
        }
    }
    Err(encryption::Error::LegacyMasterKeyChanged {
        bounded_context: bounded_context.to_string(),
    }
    .into())
}

/// How many of a bounded context's newest legacy data keys startup tries
/// the legacy master key on.
const LEGACY_PROBES: i64 = 5;

/// How many of a bounded context's newest data keys per key startup tries
/// to unwrap, to tell the key's material apart from another with its name.
const KEY_PROBES: i64 = 5;

/// The condition for a data key that still counts: not marked unreadable,
/// or marked before `$since` - the key's last rotation, so each rotation
/// tries a marked data key once more, in case the cause was a key since
/// put right.
fn readable_since(since: &str) -> String {
    format!("(unreadable_since IS NULL OR unreadable_since < {since})")
}

/// Whether any of `bounded_context`'s active data keys is not wrapped by
/// `provider` under `version` or later - leaving out the ones marked
/// unreadable since `since`, the key's last rotation, which this rotation
/// already tried.
pub async fn data_keys_behind(
    pool: &Pool,
    bounded_context: &str,
    provider: &str,
    version: u32,
    since: Timestamp,
) -> crate::error::Result<bool> {
    let schema = schema_ident(bounded_context);
    let counts = readable_since("$3");
    let behind: bool = sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
        "SELECT EXISTS (SELECT 1 FROM {schema}.encryption_keys \
             WHERE status = 'active' AND key_provider IS NULL AND wrapped_key IS NOT NULL \
             AND {counts}) \
         OR EXISTS (SELECT 1 FROM {schema}.encryption_keys \
             WHERE status = 'active' AND (key_provider < $1 OR key_provider > $1) \
             AND {counts}) \
         OR EXISTS (SELECT 1 FROM {schema}.encryption_keys \
             WHERE status = 'active' AND key_provider = $1 AND master_key_version < $2 \
             AND {counts})"
    )))
    .bind(provider)
    .bind(version_column(version)?)
    .bind(since.to_sqlx())
    .fetch_one(pool)
    .await?;
    Ok(behind)
}

/// Whether any bounded context still has an active data key wrapped by
/// `provider` - which keeps it from being deleted. One marked unreadable
/// counts too: the cause may be put right, and deleting the key would make
/// that impossible. One deleted meanwhile is skipped.
pub async fn key_in_use(pool: &Pool, provider: &str) -> crate::error::Result<bool> {
    let mut tx = pool.begin().await?;
    let used = key_in_use_on(&mut tx, provider).await?;
    tx.rollback().await?;
    Ok(used)
}

/// Whether any bounded context has a data key that still counts (not
/// marked unreadable since `since`) wrapped by `provider` under a version
/// below `version`.
async fn key_rows_below_on(
    conn: &mut sqlx::PgConnection,
    provider: &str,
    version: u32,
    since: Timestamp,
) -> crate::error::Result<bool> {
    Ok(!contexts_below_on(conn, provider, version, since, true)
        .await?
        .is_empty())
}

/// The bounded contexts with a data key that still counts (not marked
/// unreadable since `since`) wrapped by `provider` under a version below
/// `version` - whatever key they are assigned now: one that moved to
/// another key can have left some behind (docs/architecture.md §247).
pub async fn contexts_with_data_keys_below(
    pool: &Pool,
    provider: &str,
    version: u32,
    since: Timestamp,
) -> crate::error::Result<Vec<String>> {
    let mut tx = pool.begin().await?;
    let contexts = contexts_below_on(&mut tx, provider, version, since, false).await?;
    tx.rollback().await?;
    Ok(contexts)
}

/// [`contexts_with_data_keys_below`] on a connection in a transaction,
/// only the first one found with `first_only`. A savepoint per context,
/// as in [`key_in_use_on`].
async fn contexts_below_on(
    conn: &mut sqlx::PgConnection,
    provider: &str,
    version: u32,
    since: Timestamp,
    first_only: bool,
) -> crate::error::Result<Vec<String>> {
    let names: Vec<String> = sqlx::query_scalar("SELECT name FROM bounded_contexts ORDER BY name")
        .fetch_all(&mut *conn)
        .await?;
    let counts = readable_since("$3");
    let mut found = Vec::new();
    for name in names {
        let schema = schema_ident(&name);
        sqlx::query("SAVEPOINT key_rows_below")
            .execute(&mut *conn)
            .await?;
        let below = sqlx::query_scalar::<_, bool>(sqlx::AssertSqlSafe(format!(
            "SELECT EXISTS (SELECT 1 FROM {schema}.encryption_keys \
             WHERE status = 'active' AND key_provider = $1 AND master_key_version < $2 \
             AND {counts})"
        )))
        .bind(provider)
        .bind(version_column(version)?)
        .bind(since.to_sqlx())
        .fetch_one(&mut *conn)
        .await
        .map_err(crate::error::Error::from);
        match below {
            Ok(below) => {
                sqlx::query("RELEASE SAVEPOINT key_rows_below")
                    .execute(&mut *conn)
                    .await?;
                if below {
                    found.push(name);
                    if first_only {
                        break;
                    }
                }
            }
            Err(err) if super::is_missing_schema(&err) => {
                sqlx::query("ROLLBACK TO SAVEPOINT key_rows_below")
                    .execute(&mut *conn)
                    .await?;
                sqlx::query("RELEASE SAVEPOINT key_rows_below")
                    .execute(&mut *conn)
                    .await?;
            }
            Err(err) => return Err(err),
        }
    }
    Ok(found)
}

async fn key_in_use_on(
    conn: &mut sqlx::PgConnection,
    provider: &str,
) -> crate::error::Result<bool> {
    let names: Vec<String> = sqlx::query_scalar("SELECT name FROM bounded_contexts")
        .fetch_all(&mut *conn)
        .await?;
    for name in names {
        let schema = schema_ident(&name);
        // A savepoint, so a schema dropped meanwhile doesn't abort a
        // caller's transaction.
        sqlx::query("SAVEPOINT key_in_use")
            .execute(&mut *conn)
            .await?;
        let used = sqlx::query_scalar::<_, bool>(sqlx::AssertSqlSafe(format!(
            "SELECT EXISTS (SELECT 1 FROM {schema}.encryption_keys \
             WHERE status = 'active' AND key_provider = $1)"
        )))
        .bind(provider)
        .fetch_one(&mut *conn)
        .await
        .map_err(crate::error::Error::from);
        match used {
            Ok(true) => {
                sqlx::query("RELEASE SAVEPOINT key_in_use")
                    .execute(&mut *conn)
                    .await?;
                return Ok(true);
            }
            Ok(false) => {}
            Err(err) if super::is_missing_schema(&err) => {
                sqlx::query("ROLLBACK TO SAVEPOINT key_in_use")
                    .execute(&mut *conn)
                    .await?;
            }
            Err(err) => return Err(err),
        }
        sqlx::query("RELEASE SAVEPOINT key_in_use")
            .execute(&mut *conn)
            .await?;
    }
    Ok(false)
}

/// Whether a rewrap of `bounded_context` towards `target` still has a
/// purpose: the bounded context is there - with the generation `expected`,
/// when given - and `target` is still the key it uses, its own or the
/// default. Answers the generation it has, `None` when not. With `lock`,
/// in the transaction storing a batch, the bounded context's row is taken
/// `FOR KEY SHARE` (see [`super::lock_context_generation`]): its deletion
/// waits for the batch. An assignment committed after this check leaves
/// the batch's data keys behind the new key, which marks its rewrap
/// pending, and the next check moves them like any other.
async fn rewrap_still_wanted(
    conn: &mut sqlx::PgConnection,
    bounded_context: &str,
    key_service: &KeyService,
    target: &str,
    expected: Option<&super::ContextGeneration>,
    lock: bool,
) -> crate::error::Result<Option<super::ContextGeneration>> {
    let current = if lock {
        super::lock_context_generation(&mut *conn, bounded_context).await
    } else {
        super::context_generation(&mut *conn, bounded_context).await
    };
    let current = match current {
        Ok(current) => current,
        Err(crate::error::Error::Database(sqlx::Error::RowNotFound)) => return Ok(None),
        Err(err) => return Err(err),
    };
    if expected.is_some_and(|expected| expected != &current) {
        return Ok(None);
    }
    let key = bounded_context_key(&mut *conn, bounded_context).await?;
    if key_service.provider_for(key.as_deref())?.name() != target {
        return Ok(None);
    }
    Ok(Some(current))
}

/// What [`rewrap_data_keys`] did in one bounded context.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct RewrapOutcome {
    /// Active data keys now wrapped by the target key's version in use.
    pub rewrapped: u64,
    /// Active data keys found unreadable - no configured key unwraps them -
    /// and marked so (`unreadable_since`): left as they were, and from then
    /// on no longer counted as behind, so they hold up neither the end of
    /// the rewrap nor the retirement.
    pub unreadable: u64,
}

/// How many times in a row a rewrap batch is made again because its wraps
/// came out under a version retired meanwhile, before the run fails.
const STALE_VERSION_RETRIES: u32 = 5;

/// How many data keys one rewrap batch covers.
const REWRAP_BATCH: i64 = 200;

type RewrapRow = (i64, Vec<u8>, Option<Vec<u8>>, Option<String>, Option<i32>);

/// Whether `err` says this one data key can't be unwrapped by any
/// configured key - corrupt, under a retired version, or wrapped by a key
/// nothing records - rather than that the provider or the configuration
/// is failing, which a later run may get past.
fn definitively_unreadable(err: &encryption::Error) -> bool {
    matches!(
        err,
        encryption::Error::DecryptFailed
            | encryption::Error::KeyVersionRetired { .. }
            | encryption::Error::ProviderChanged { .. }
    )
}

/// [`rewrap_data_keys`], by one instance at a time for the same key and
/// bounded context: `None` when another holds it. Instances checking
/// together would otherwise each rewrap the same rows - twice the provider
/// calls - and each record an `EncryptionDataKeysRewrapped` with part of
/// the counts. A session-level advisory lock on one connection, held for
/// the run: one connection per running rewrap, not one per batch.
///
/// Dropped mid-run - `Skilj::shutdown` aborting the loop that runs it -
/// the lock's connection is closed rather than given back to the pool
/// (docs/architecture.md §250); the batches already committed stay, and the next
/// run carries on from where the rows stand.
pub async fn rewrap_data_keys_once(
    pool: &Pool,
    bounded_context: &str,
    key_service: &KeyService,
    target: &dyn KeyProvider,
    version: u32,
    since: Timestamp,
    retiring: Option<&str>,
) -> crate::error::Result<Option<RewrapOutcome>> {
    let mut lock = HeldLock(Some(pool.acquire().await?));
    let name = format!("skilj_rewrap:{}:{bounded_context}", target.name());
    let held: bool = match lock.0.as_deref_mut() {
        Some(conn) => {
            sqlx::query_scalar("SELECT pg_try_advisory_lock(hashtext($1))")
                .bind(&name)
                .fetch_one(conn)
                .await?
        }
        None => false,
    };
    if !held {
        lock.give_back();
        return Ok(None);
    }
    let outcome = rewrap_data_keys(
        pool,
        bounded_context,
        key_service,
        target,
        version,
        since,
        retiring,
    )
    .await;
    lock.release(&name).await;
    outcome.map(Some)
}

/// The pooled connection a session-level advisory lock was taken on. A
/// session's lock lasts as long as the session, and a pooled connection
/// outlives the task that took it: given back still holding the lock,
/// every later [`rewrap_data_keys_once`] would find it held for as long
/// as the pool keeps that connection. So unless it is given back - not
/// locked, or unlocked - dropping it closes the connection, which ends
/// the session and its lock (docs/architecture.md §250).
struct HeldLock(Option<PoolConnection<Postgres>>);

impl HeldLock {
    /// Back to the pool: it holds no lock.
    fn give_back(mut self) {
        drop(self.0.take());
    }

    /// Unlocks `name` and gives the connection back; closes it instead
    /// when the unlock fails or is dropped before it answers.
    async fn release(mut self, name: &str) {
        let Some(conn) = self.0.as_deref_mut() else {
            return;
        };
        let released = sqlx::query("SELECT pg_advisory_unlock(hashtext($1))")
            .bind(name)
            .execute(conn)
            .await;
        if released.is_ok() {
            self.give_back();
        }
    }
}

impl Drop for HeldLock {
    fn drop(&mut self) {
        if let Some(conn) = self.0.take() {
            drop(conn.detach());
        }
    }
}

/// Rewraps every active data key of `bounded_context` that isn't wrapped
/// by `target` under `version` or later (docs/architecture.md §230): one
/// `target` already wrapped through its own rewrap (Vault does it without
/// the data key leaving it), one another key wrapped - the bounded
/// context's previous key - by unwrapping it with that key and wrapping it
/// with `target`, and a legacy one with the legacy master key - a batch's
/// rows in one unwrap batch per key they name and one wrap batch by
/// `target` (docs/architecture.md §246). The data key stays the same, so
/// no event, command or secret is rewritten.
///
/// In batches, each its own transaction; each row is updated only if it
/// still holds what was read, so a concurrent `forgetSubject` or another
/// instance's rewrap wins. Each batch takes `target`'s state row `FOR
/// SHARE` before it writes, so a deletion of the key waits for it, and a
/// batch after a deletion finds no row and stops instead of storing data
/// keys wrapped by a deleted key.
///
/// A data key that is definitively unreadable is marked `unreadable_since`
/// in its batch; a provider or configuration failure ends the run with the
/// error instead, for the next one to retry. A data key marked before
/// `since` - the key's last rotation - is tried once more, in case the
/// cause was a key since put right; one that still fails is marked again.
///
/// `EncryptionDataKeysRewrapped`, with this run's counts, is recorded in the
/// transaction of the batch that leaves nothing behind - or, when the rows
/// left were taken away meanwhile, on its own once the run finds none - so
/// a crash can't leave the work done and the event missing. Only when the
/// run changed something. `retiring` is the key whose retirement asked for
/// this run - one the bounded context left data keys under
/// (docs/architecture.md §247) - and is named in the event.
#[tracing::instrument(skip_all, fields(bounded_context = %bounded_context))]
pub async fn rewrap_data_keys(
    pool: &Pool,
    bounded_context: &str,
    key_service: &KeyService,
    target: &dyn KeyProvider,
    version: u32,
    since: Timestamp,
    retiring: Option<&str>,
) -> crate::error::Result<RewrapOutcome> {
    // Before any batch's transaction: a second pooled connection while one
    // is held is what §117 rules out.
    let admin = require_admin_bounded_context(pool).await?;
    let schema = schema_ident(bounded_context);
    let target_name = target.name().to_string();
    let behind_filter = format!(
        "status = 'active' AND wrapped_key IS NOT NULL AND {} \
         AND (key_provider IS NULL OR key_provider <> $1 OR master_key_version < $2)",
        readable_since("$3")
    );
    let event = |outcome: RewrapOutcome| {
        MasterKeyChange::rewrapped_for_retirement(
            &target_name,
            version,
            bounded_context,
            outcome.rewrapped,
            outcome.unreadable,
            retiring,
        )
    };
    let mut outcome = RewrapOutcome::default();
    // What the run is for, read before any provider call: the bounded
    // context's lifetime, which must still use `target`, and the target's
    // state row. A context deleted, created again, or given another key
    // since the caller chose `target` is left alone: the next check
    // rewraps it towards the key it has then (docs/architecture.md §230).
    let Some(generation) = rewrap_still_wanted(
        &mut *pool.acquire().await?,
        bounded_context,
        key_service,
        &target_name,
        None,
        false,
    )
    .await?
    else {
        return Ok(outcome);
    };
    let incarnation = key_incarnation(pool, &target_name).await?;
    let mut after = 0i64;
    // Batches made again because their wraps came out under a version
    // retired meanwhile: bounded, so a provider that keeps answering
    // under a retired version fails the run instead of looping.
    let mut stale_versions = 0;
    loop {
        // Again before each batch is read, so no provider is asked to
        // rewrap a batch nothing would store.
        if rewrap_still_wanted(
            &mut *pool.acquire().await?,
            bounded_context,
            key_service,
            &target_name,
            Some(&generation),
            false,
        )
        .await?
        .is_none()
        {
            if outcome != RewrapOutcome::default() {
                let mut tx = pool.begin().await?;
                record(&mut tx, &admin, event(outcome)).await?;
                crate::db::commit(tx).await?;
            }
            break;
        }
        let batch_start = after;
        let rows: Vec<RewrapRow> = sqlx::query_as(sqlx::AssertSqlSafe(format!(
            "SELECT id, wrapped_key, wrap_nonce, key_provider, master_key_version \
             FROM {schema}.encryption_keys WHERE {behind_filter} AND id > $4 \
             ORDER BY id LIMIT $5"
        )))
        .bind(&target_name)
        .bind(version_column(version)?)
        .bind(since.to_sqlx())
        .bind(after)
        .bind(REWRAP_BATCH)
        .fetch_all(pool)
        .await?;
        let Some(last) = rows.last() else {
            // The rows the last batch saw behind it were taken away
            // meanwhile (a `forgetSubject`), so no batch recorded the event.
            if outcome != RewrapOutcome::default() {
                let mut tx = pool.begin().await?;
                record(&mut tx, &admin, event(outcome)).await?;
                crate::db::commit(tx).await?;
            }
            break;
        };
        after = last.0;

        let mut done: Vec<(i64, Vec<u8>, WrappedDataKey)> = Vec::with_capacity(rows.len());
        let mut unreadable: Vec<(i64, Vec<u8>)> = Vec::new();
        let mut same_key = Vec::new();
        // The ones another key wrapped, or the legacy master key.
        let mut moving: Vec<RewrapRow> = Vec::new();
        for row in rows {
            if row.3.as_deref() != Some(target_name.as_str()) {
                moving.push(row);
                continue;
            }
            let (id, wrapped, _, _, row_version) = row;
            same_key.push((
                id,
                WrappedDataKey {
                    version: row_version.and_then(|v| u32::try_from(v).ok()).unwrap_or(0),
                    ciphertext: wrapped,
                },
            ));
        }
        if !moving.is_empty() {
            // One unwrap batch per key the rows name and one wrap batch by
            // the target, rather than two provider calls per row (§246).
            let stored: Vec<StoredWrap<'_>> = moving
                .iter()
                .map(|(_, wrapped, nonce, provider, row_version)| StoredWrap {
                    provider: provider.as_deref(),
                    version: row_version.and_then(|v| u32::try_from(v).ok()),
                    ciphertext: wrapped,
                    nonce: nonce.as_deref(),
                })
                .collect();
            let unwrapped = key_service.unwrap_batch(&stored).await;
            drop(stored);
            let mut readable: Vec<(i64, Vec<u8>)> = Vec::with_capacity(moving.len());
            let mut data_keys: Vec<[u8; 32]> = Vec::with_capacity(moving.len());
            for ((id, wrapped, ..), result) in moving.into_iter().zip(unwrapped) {
                match result {
                    Ok(data_key) => {
                        readable.push((id, wrapped));
                        data_keys.push(*data_key.bytes());
                    }
                    Err(err) if definitively_unreadable(&err) => {
                        tracing::warn!(encryption_key_id = id, error = %err, "data key unreadable, marked");
                        unreadable.push((id, wrapped));
                    }
                    Err(err) => return Err(err.into()),
                }
            }
            let rewrapped = target.wrap_batch(&data_keys).await?;
            if rewrapped.len() != readable.len() {
                return Err(encryption::Error::ProviderRefused {
                    provider: target_name.clone(),
                    message: format!(
                        "wrap_batch answered {} wraps for {} data keys",
                        rewrapped.len(),
                        readable.len()
                    ),
                }
                .into());
            }
            for ((id, old), new) in readable.into_iter().zip(rewrapped) {
                done.push((id, old, new));
            }
        }
        if !same_key.is_empty() {
            let inputs: Vec<WrappedDataKey> = same_key.iter().map(|(_, w)| w.clone()).collect();
            let results = target.rewrap(&inputs).await?;
            for ((id, old), result) in same_key.into_iter().zip(results) {
                match result {
                    Ok(rewrapped) => done.push((id, old.ciphertext, rewrapped)),
                    // A per-item failure is about that one ciphertext: a
                    // provider answers it as `DecryptFailed` or retired.
                    Err(err) if definitively_unreadable(&err) => {
                        tracing::warn!(encryption_key_id = id, error = %err, "data key unreadable, marked");
                        unreadable.push((id, old.ciphertext));
                    }
                    Err(err) => return Err(err.into()),
                }
            }
        }

        let mut tx = pool.begin().await?;
        // The bounded context's row first, as every writer takes it, then
        // the target's state row, then the data keys.
        if rewrap_still_wanted(
            &mut tx,
            bounded_context,
            key_service,
            &target_name,
            Some(&generation),
            true,
        )
        .await?
        .is_none()
        {
            tx.rollback().await?;
            after = batch_start;
            continue;
        }
        // `FOR SHARE`: a deletion or retirement of the key waits for this
        // batch, and one that came first is seen.
        let Some((kept_incarnation, retired_below)) =
            lock_key_state_for_wrap(&mut tx, &target_name).await?
        else {
            return Err(encryption::Error::ProviderRefused {
                provider: target_name.clone(),
                message: "the key was deleted while its data keys were being rewrapped".into(),
            }
            .into());
        };
        if incarnation
            .as_ref()
            .is_some_and(|read| read != &kept_incarnation)
        {
            return Err(encryption::Error::ProviderRefused {
                provider: target_name.clone(),
                message: "the key was deleted and created again while its data keys were being \
                          rewrapped"
                    .into(),
            }
            .into());
        }
        // Wrapped under a version retired meanwhile: rewrapped again from
        // a fresh read rather than stored unreadable.
        if done.iter().any(|(_, _, w)| w.version < retired_below) {
            tx.rollback().await?;
            stale_versions += 1;
            if stale_versions >= STALE_VERSION_RETRIES {
                return Err(encryption::Error::ProviderRefused {
                    provider: target_name.clone(),
                    message: format!(
                        "wrapped under a version below {retired_below}, which is retired, \
                         {STALE_VERSION_RETRIES} times in a row"
                    ),
                }
                .into());
            }
            after = batch_start;
            continue;
        }
        if !done.is_empty() {
            let ids: Vec<i64> = done.iter().map(|(id, _, _)| *id).collect();
            let old: Vec<Vec<u8>> = done.iter().map(|(_, old, _)| old.clone()).collect();
            let new: Vec<Vec<u8>> = done.iter().map(|(_, _, w)| w.ciphertext.clone()).collect();
            let versions: Vec<i32> = done
                .iter()
                .map(|(_, _, w)| version_column(w.version))
                .collect::<crate::error::Result<_>>()?;
            let updated = sqlx::query(sqlx::AssertSqlSafe(format!(
                "UPDATE {schema}.encryption_keys k \
                 SET wrapped_key = u.new, wrap_nonce = NULL, key_provider = $1, \
                     master_key_version = u.version, unreadable_since = NULL \
                 FROM UNNEST($2::BIGINT[], $3::BYTEA[], $4::BYTEA[], $5::INTEGER[]) \
                     AS u(id, old, new, version) \
                 WHERE k.id = u.id AND k.status = 'active' AND k.wrapped_key = u.old"
            )))
            .bind(&target_name)
            .bind(&ids)
            .bind(&old)
            .bind(&new)
            .bind(&versions)
            .execute(&mut *tx)
            .await?;
            outcome.rewrapped += updated.rows_affected();
        }
        if !unreadable.is_empty() {
            let ids: Vec<i64> = unreadable.iter().map(|(id, _)| *id).collect();
            let old: Vec<Vec<u8>> = unreadable.iter().map(|(_, old)| old.clone()).collect();
            let marked = sqlx::query(sqlx::AssertSqlSafe(format!(
                "UPDATE {schema}.encryption_keys k SET unreadable_since = $1 \
                 FROM UNNEST($2::BIGINT[], $3::BYTEA[]) AS u(id, old) \
                 WHERE k.id = u.id AND k.status = 'active' AND k.wrapped_key = u.old"
            )))
            .bind(Timestamp::now().to_sqlx())
            .bind(&ids)
            .bind(&old)
            .execute(&mut *tx)
            .await?;
            outcome.unreadable += marked.rows_affected();
        }
        let more: bool = sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
            "SELECT EXISTS (SELECT 1 FROM {schema}.encryption_keys \
             WHERE {behind_filter} AND id > $4)"
        )))
        .bind(&target_name)
        .bind(version_column(version)?)
        .bind(since.to_sqlx())
        .bind(after)
        .fetch_one(&mut *tx)
        .await?;
        if !more && outcome != RewrapOutcome::default() {
            record(&mut tx, &admin, event(outcome)).await?;
        }
        crate::db::commit(tx).await?;
        stale_versions = 0;
        if !more {
            break;
        }
    }
    Ok(outcome)
}
