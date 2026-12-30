//! Persistence for encryption keys rule groups.

use super::*;

// --- EncryptionKey ---

/// Distinct non-reserved `subject_key` namespaces declared across
/// `sensitive_fields` and subject-encrypted `blob_fields`.
pub(super) fn protected_subject_keys(
    sensitive_fields: &[SensitiveField],
    blob_fields: &[crate::blob::BlobField],
) -> Vec<String> {
    let mut keys = std::collections::BTreeSet::new();
    for sf in sensitive_fields {
        if !secrets::is_reserved_subject_key(&sf.subject_key) {
            keys.insert(sf.subject_key.clone());
        }
    }
    for bf in blob_fields {
        if let Some(subject_key) = &bf.subject_key {
            if !secrets::is_reserved_subject_key(subject_key) {
                keys.insert(subject_key.clone());
            }
        }
    }
    keys.into_iter().collect()
}

/// Every distinct `(subject_key, subject_value)` pair the parsed `payload`
/// names through either `sensitive_fields` or subject-encrypted `blob_fields`.
pub(super) fn protected_subjects(
    sensitive_fields: &[SensitiveField],
    blob_fields: &[crate::blob::BlobField],
    payload: &serde_json::Value,
) -> Vec<(String, String)> {
    let mut subjects = Vec::new();
    crate::payload_json::push_sensitive_field_subjects(sensitive_fields, payload, &mut subjects);
    crate::blob::push_blob_field_subjects(blob_fields, payload, &mut subjects);
    subjects
}

/// [`protected_subjects`] for a payload still in its text, parsed once for
/// both kinds of field. Malformed JSON returns
/// [`crate::event_store::Error::PayloadDecodeFailed`] when either kind is
/// declared; with neither, the text isn't parsed.
pub(super) fn try_protected_subjects(
    sensitive_fields: &[SensitiveField],
    blob_fields: &[crate::blob::BlobField],
    payload: &str,
) -> crate::error::Result<Vec<(String, String)>> {
    if sensitive_fields.is_empty() && !crate::blob::has_subject_encrypted_blob(blob_fields) {
        return Ok(Vec::new());
    }
    let parsed: serde_json::Value = serde_json::from_str(payload)
        .map_err(|error| crate::event_store::Error::PayloadDecodeFailed(error.to_string()))?;
    Ok(protected_subjects(sensitive_fields, blob_fields, &parsed))
}

/// Query used by [`payload_subject_forgotten_since`] to check whether a
/// subject's key in `schema` (an already-quoted identifier) was destroyed at
/// or after `$3`. Public, hidden, so tests can `EXPLAIN` this exact query.
#[doc(hidden)]
pub fn subject_forgotten_since_sql(schema: &str) -> String {
    format!(
        "SELECT EXISTS (SELECT 1 FROM {schema}.encryption_keys \
         WHERE subject_key = $1 AND subject_value = $2 \
           AND status = 'destroyed' AND destroyed_at >= $3)"
    )
}

/// Query used by [`lock_and_check_subjects_forgotten_since`] to lock a
/// subject's `encryption_keys` rows in `schema` (an already-quoted
/// identifier) `FOR SHARE`. Public, hidden, so tests can `EXPLAIN` this
/// exact query.
#[doc(hidden)]
pub fn lock_subject_keys_sql(schema: &str) -> String {
    format!(
        "SELECT status, destroyed_at FROM {schema}.encryption_keys \
         WHERE subject_key = $1 AND subject_value = $2 FOR SHARE"
    )
}

/// Query used by [`mentioned_subject_forgotten_since`] to lock candidate
/// `encryption_keys` rows in `schema` (an already-quoted identifier)
/// `FOR SHARE` in `(subject_key, subject_value, id)` order, matching
/// [`lock_and_check_subjects_forgotten_since`] and the
/// `encryption_keys_by_subject` index order. Public, hidden, so tests can
/// `EXPLAIN` this exact query.
#[doc(hidden)]
pub fn mentioned_subject_keys_sql(schema: &str) -> String {
    format!(
        "SELECT status, destroyed_at FROM {schema}.encryption_keys \
         WHERE subject_key = ANY($1) AND subject_value = ANY($2) \
         ORDER BY subject_key, subject_value, id FOR SHARE"
    )
}

fn any_row_destroyed_since(rows: Vec<(String, NullableTimestamp)>, since: Timestamp) -> bool {
    rows.into_iter().any(|(status, destroyed_at)| {
        let destroyed_at: Option<Timestamp> = destroyed_at.into();
        status == "destroyed" && destroyed_at.is_some_and(|at| at >= since)
    })
}

async fn payload_subject_forgotten_since(
    pool: &Pool,
    bounded_context: &str,
    sensitive_fields: &[SensitiveField],
    blob_fields: &[crate::blob::BlobField],
    payload: &str,
    since: Timestamp,
) -> crate::error::Result<bool> {
    let subjects = try_protected_subjects(sensitive_fields, blob_fields, payload)?;
    if subjects.is_empty() {
        return Ok(false);
    }
    let schema = schema_ident(bounded_context);
    let sql = subject_forgotten_since_sql(&schema);
    for (subject_key, subject_value) in subjects {
        let destroyed: bool = sqlx::query_scalar(sqlx::AssertSqlSafe(sql.as_str()))
            .bind(&subject_key)
            .bind(&subject_value)
            .bind(since.to_sqlx())
            .fetch_one(pool)
            .await?;
        if destroyed {
            return Ok(true);
        }
    }
    Ok(false)
}

/// Locks each named subject's `encryption_keys` rows `FOR SHARE` inside `tx`
/// and checks whether any was destroyed at or after `since`. Taking `FOR SHARE`
/// serializes park transactions against concurrent `forgetSubject` key
/// destruction so a parked delivery cannot slip past both the pre-destroy and
/// post-destroy sweeps. `subjects` are distinct, as [`protected_subjects`]
/// returns them; they are locked in sorted order, so two transactions naming
/// the same subjects can't deadlock.
pub(super) async fn lock_and_check_subjects_forgotten_since(
    tx: &mut Transaction<'_, Postgres>,
    bounded_context: &str,
    mut subjects: Vec<(String, String)>,
    since: Timestamp,
) -> crate::error::Result<bool> {
    if subjects.is_empty() {
        return Ok(false);
    }
    let schema = schema_ident(bounded_context);
    let sql = lock_subject_keys_sql(&schema);
    subjects.sort_unstable();
    for (subject_key, subject_value) in subjects {
        let rows: Vec<(String, NullableTimestamp)> =
            sqlx::query_as(sqlx::AssertSqlSafe(sql.as_str()))
                .bind(&subject_key)
                .bind(&subject_value)
                .fetch_all(&mut **tx)
                .await?;
        if any_row_destroyed_since(rows, since) {
            return Ok(true);
        }
    }
    Ok(false)
}

/// Park-time fallback when [`protected_subjects`] yields no subject on a
/// protected type: extracts deduplicated scalar leaves from `request_json`
/// via `collect_json_mentions`, locks matching `encryption_keys` rows for the
/// type's declared protected `subject_keys` `FOR SHARE` inside `tx`, and
/// checks whether any was destroyed at or after `since`.
pub(super) async fn mentioned_subject_forgotten_since(
    tx: &mut Transaction<'_, Postgres>,
    bounded_context: &str,
    subject_keys: &[String],
    request_json: &serde_json::Value,
    since: Timestamp,
) -> crate::error::Result<bool> {
    if subject_keys.is_empty() {
        return Ok(false);
    }
    let mentions = super::routes::collect_json_mentions(request_json);
    if mentions.is_empty() {
        return Ok(false);
    }
    let schema = schema_ident(bounded_context);
    let rows: Vec<(String, NullableTimestamp)> =
        sqlx::query_as(sqlx::AssertSqlSafe(mentioned_subject_keys_sql(&schema)))
            .bind(subject_keys)
            .bind(&mentions)
            .fetch_all(&mut **tx)
            .await?;
    Ok(any_row_destroyed_since(rows, since))
}

/// Whether a subject `payload`'s sensitive or subject-encrypted blob fields
/// name (by `command_type`'s declarations) had a key destroyed at or after
/// `since`. A plaintext copy of that payload made before then - a pending
/// proposal, a deadline's stored target payload, a parked delivery - holds
/// data the erasure meant to remove: submitting it would provision a fresh
/// key and write the forgotten values back (docs/architecture.md §221, audit
/// 2026-11-30). A subject has at most one active key, so any destruction
/// since `since` means the key the copy belonged to is gone, even if a
/// later submission has provisioned a new one.
pub async fn subject_forgotten_since(
    pool: &Pool,
    command_type: &CommandType,
    payload: &str,
    since: Timestamp,
) -> crate::error::Result<bool> {
    payload_subject_forgotten_since(
        pool,
        &command_type.bounded_context.name,
        &command_type.sensitive_fields,
        &command_type.blob_fields,
        payload,
        since,
    )
    .await
}

/// [`subject_forgotten_since`] for an [`EventType`]'s sensitive and
/// subject-encrypted blob fields.
pub async fn event_type_subject_forgotten_since(
    pool: &Pool,
    event_type: &EventType,
    payload: &str,
    since: Timestamp,
) -> crate::error::Result<bool> {
    payload_subject_forgotten_since(
        pool,
        &event_type.bounded_context.name,
        &event_type.sensitive_fields,
        &event_type.blob_fields,
        payload,
        since,
    )
    .await
}

pub(super) fn encryption_key_status_from_str(s: &str) -> EncryptionKeyStatus {
    match s {
        "destroyed" => EncryptionKeyStatus::Destroyed,
        _ => EncryptionKeyStatus::Active,
    }
}

#[derive(sqlx::FromRow)]
pub(super) struct EncryptionKeyRow {
    pub(super) id: i64,
    pub(super) subject_key: String,
    pub(super) subject_value: String,
    pub(super) status: String,
    #[sqlx(try_from = "jiff_sqlx::Timestamp")]
    pub(super) created_at: Timestamp,
    #[sqlx(try_from = "NullableTimestamp")]
    pub(super) destroyed_at: Option<Timestamp>,
    pub(super) wrapped_key: Option<Vec<u8>>,
    pub(super) wrap_nonce: Option<Vec<u8>>,
    /// The key provider that wrapped it (docs/architecture.md §230),
    /// `NULL` for one wrapped by the legacy raw master key.
    pub(super) key_provider: Option<String>,
    /// The master key version it is wrapped under, `NULL` for a legacy one.
    pub(super) master_key_version: Option<i32>,
    /// When a rewrap found no configured key unwraps it.
    #[sqlx(try_from = "NullableTimestamp")]
    pub(super) unreadable_since: Option<Timestamp>,
}

impl EncryptionKeyRow {
    pub(super) fn to_domain(&self, bounded_context: BoundedContext) -> EncryptionKey {
        EncryptionKey {
            bounded_context,
            subject_key: self.subject_key.clone(),
            subject_value: self.subject_value.clone(),
            status: encryption_key_status_from_str(&self.status),
            created_at: self.created_at,
            destroyed_at: self.destroyed_at,
        }
    }
}

pub(super) const ENCRYPTION_KEY_COLUMNS: &str =
    "id, subject_key, subject_value, status, created_at, \
     destroyed_at, wrapped_key, wrap_nonce, key_provider, master_key_version, unreadable_since";

/// `event_store::protect_sensitive_fields`'s own get-or-create - "each key
/// provisioned exactly once... idempotent... repeat calls find the key
/// already provisioned rather than creating another one" (the note above
/// `rule CreateExternalEvent`). Not literally inside the same transaction
/// as the event/command write it protects - reuses the same "pre-resolve,
/// then inject as a plain closure" shape `next_sequence`'s own callers
/// already use for the identical "pure core needs a value only I/O can
/// produce" problem (see docs/architecture.md's write-up of this pass).
/// `ON CONFLICT ... DO NOTHING RETURNING` first, falling back to a plain
/// `SELECT` on the race-lost case - the standard upsert-or-fetch idiom,
/// safe under `encryption_keys_unique_active`'s own partial unique index.
///
/// Returns the row's own synthetic `id` alongside the domain entity (which
/// has none, matching `entity EncryptionKey` itself) and the unwrapped
/// `DataKey` - the same "domain struct has no id, caller gets one back
/// anyway for FK purposes" treatment `insert_command`'s own return value
/// already has. The caller needs `id` to link `event_encryption_keys`/
/// `command_encryption_keys` join rows once the event/command itself is
/// inserted.
///
/// Refuses the secrets namespace (`secrets::is_reserved_subject_key`): an
/// application's declared `SensitiveField` cannot provision or share a
/// secret version's key. A secret version's own key is provisioned by
/// `put_secret_value` through the private `get_or_create_encryption_key_on`.
#[tracing::instrument(skip_all, fields(bounded_context = %bounded_context))]
pub async fn get_or_create_encryption_key(
    pool: &Pool,
    bounded_context: &str,
    subject_key: &str,
    subject_value: &str,
    key_service: &KeyService,
) -> crate::error::Result<(EncryptionKey, i64, DataKey)> {
    if secrets::is_reserved_subject_key(subject_key) {
        return Err(secrets::Error::ReservedSubjectKey.into());
    }
    let bc = require_bounded_context(pool, bounded_context).await?;
    provision_encryption_key(
        Db::Pool(pool),
        bc,
        None,
        subject_key,
        subject_value,
        key_service,
    )
    .await
}

/// [`get_or_create_encryption_key`] on a connection the caller holds,
/// with the bounded context already in hand. A command's own post-lock
/// provisioning runs it on the transaction holding the bounded context's
/// `sequence` lock, so it never needs a second pooled connection while
/// holding that lock (docs/architecture.md §117). A key created there
/// becomes durable with the command that needed it, or not at all.
///
/// The caller's transaction must already hold one of the bounded
/// context's tables (the `sequence` lock, a secret's version row), so the
/// bounded context can't be deleted under it. `generation`, when given,
/// is the lifetime the caller's earlier work belongs to: a bounded
/// context with another one is the missing-row error.
pub(super) async fn get_or_create_encryption_key_on(
    conn: &mut sqlx::PgConnection,
    bc: BoundedContext,
    generation: Option<&ContextGeneration>,
    subject_key: &str,
    subject_value: &str,
    key_service: &KeyService,
) -> crate::error::Result<(EncryptionKey, i64, DataKey)> {
    provision_encryption_key(
        Db::Conn(conn),
        bc,
        generation,
        subject_key,
        subject_value,
        key_service,
    )
    .await
}

/// What a data key about to be generated is wrapped by, as read before the
/// provider is called: the bounded context's lifetime, its own key (`None`
/// for the default key), and the key's state row's incarnation - `None`
/// before the default key's first recording.
struct WrapTarget {
    generation: ContextGeneration,
    key: Option<String>,
    incarnation: Option<String>,
}

/// How storing a freshly wrapped data key ended.
enum Stored {
    Inserted(Box<EncryptionKeyRow>),
    /// A concurrent provisioner stored one first: read it.
    LostRace,
    /// What the wrap was prepared against changed while the provider
    /// answered - the bounded context's key, or the key's state: wrap
    /// again from a fresh read.
    Stale,
}

/// [`get_or_create_encryption_key_on`] on either a held connection or the
/// pool (see [`Db`]).
///
/// Before the provider is called, the bounded context's generation, its
/// key and that key's state row are read (docs/architecture.md §230). The
/// wrapped data key is stored only if, in the storing transaction, the
/// bounded context still has that generation (the missing-row error
/// otherwise, `generation` included when given) and that key, and the
/// key's state row - taken `FOR SHARE`, which a retirement or deletion
/// takes `FOR UPDATE` under the key's lock - is still the same
/// incarnation and retires no version the data key is wrapped under.
/// Otherwise the wrap is dropped and made again from a fresh read.
pub(super) async fn provision_encryption_key(
    mut db: Db<'_>,
    bc: BoundedContext,
    generation: Option<&ContextGeneration>,
    subject_key: &str,
    subject_value: &str,
    key_service: &KeyService,
) -> crate::error::Result<(EncryptionKey, i64, DataKey)> {
    let bounded_context = bc.name.clone();
    let bounded_context = bounded_context.as_str();

    // docs/architecture.md §107: normally one pass. Another pass only when
    // the insert lost to a concurrent provisioner *and* that key was
    // destroyed (a concurrent `forgetSubject`) before this re-read it -
    // no active key at all, so provisioning again is the right outcome
    // (new data about a subject after its erasure gets a new key). This
    // used to `expect` and panic. Bounded, so a pathological churn is an
    // error, not a hang.
    const ATTEMPTS: usize = 5;
    for _ in 0..ATTEMPTS {
        let existing = get_active_encryption_key_row(
            &mut *db.conn().await?,
            bounded_context,
            subject_key,
            subject_value,
        )
        .await?;
        if let Some(row) = existing {
            // On a held connection this is a writer's transaction (the
            // command paths' provisioning under the bounded context's lock).
            let holding_write_lock = matches!(db, Db::Conn(_));
            let data_key = unwrap_row(
                &mut db,
                bounded_context,
                key_service,
                &row,
                holding_write_lock,
            )
            .await?;
            return Ok((row.to_domain(bc), row.id, data_key));
        }

        // The bounded context's own key, or the default one
        // (docs/architecture.md §230) - read every time, so a key assigned
        // on another instance is used from then on - with the context's
        // lifetime and the key's state row, before the provider is called.
        let target = {
            let mut conn = db.conn().await?;
            let (current, key) =
                master_key::bounded_context_key_and_generation(&mut *conn, bounded_context).await?;
            if generation.is_some_and(|expected| expected != &current) {
                return Err(crate::error::Error::row_not_found());
            }
            let name = key_service.provider_for(key.as_deref())?.name().to_string();
            let incarnation = master_key::key_incarnation(&mut *conn, &name).await?;
            WrapTarget {
                generation: current,
                key,
                incarnation,
            }
        };
        let provider = key_service.provider_for(target.key.as_deref())?;
        // A bounded context's own key that is gone - the context was given
        // another key and this one deleted since the assignment was read -
        // isn't asked to wrap anything (Vault may even create a missing key
        // on encrypt): the next pass reads the assignment again.
        if target.key.is_some() && target.incarnation.is_none() {
            continue;
        }
        let (data_key, wrapped) = match key_service.generate_with(provider.as_ref()).await {
            Ok(generated) => generated,
            // The same, found by the provider: try again only when the
            // assignment did change meanwhile.
            Err(err)
                if target.key.is_some()
                    && master_key::bounded_context_key(&mut *db.conn().await?, bounded_context)
                        .await?
                        != target.key =>
            {
                tracing::info!(error = %err, "bounded context's key changed while wrapping; again");
                continue;
            }
            Err(err) => return Err(err.into()),
        };
        let stored = match &mut db {
            // On the pool, in a transaction of its own that takes the
            // bounded context's row first, as the deletions do.
            Db::Pool(pool) => {
                let mut tx = pool.begin().await?;
                lock_expected_generation(&mut tx, bounded_context, &target.generation).await?;
                let stored = store_wrapped_data_key(
                    &mut tx,
                    bounded_context,
                    &target,
                    provider.name(),
                    &wrapped,
                    subject_key,
                    subject_value,
                )
                .await?;
                if matches!(stored, Stored::Inserted(_)) {
                    crate::db::commit(tx).await?;
                }
                stored
            }
            // The caller's transaction holds one of the context's tables:
            // the generation is read without a lock.
            Db::Conn(conn) => {
                if !generation_is(conn, bounded_context, &target.generation).await? {
                    return Err(crate::error::Error::row_not_found());
                }
                store_wrapped_data_key(
                    conn,
                    bounded_context,
                    &target,
                    provider.name(),
                    &wrapped,
                    subject_key,
                    subject_value,
                )
                .await?
            }
        };
        match stored {
            Stored::Inserted(row) => return Ok((row.to_domain(bc), row.id, data_key)),
            Stored::Stale => {
                tracing::info!("bounded context's key changed while wrapping; again");
            }
            // The next pass reads the row the other provisioner created
            // (never the key just generated here, which was never persisted
            // and would silently disagree with it).
            Stored::LostRace => {}
        }
    }
    Err(crate::error::Error::row_not_found())
}

/// Stores a data key `provider` wrapped as `wrapped`, on `conn`, if what
/// `target` read before the wrap still holds: the bounded context's key is
/// the same, and the key's state row - taken `FOR SHARE`, so a retirement
/// or deletion of the key waits for this transaction - is the same
/// incarnation and has retired no version the data key is wrapped under.
/// The default key before its first recording has no state row to check:
/// nothing can have been retired or deleted yet.
async fn store_wrapped_data_key(
    conn: &mut sqlx::PgConnection,
    bounded_context: &str,
    target: &WrapTarget,
    provider: &str,
    wrapped: &crate::encryption::provider::WrappedDataKey,
    subject_key: &str,
    subject_value: &str,
) -> crate::error::Result<Stored> {
    if master_key::bounded_context_key(&mut *conn, bounded_context).await? != target.key {
        return Ok(Stored::Stale);
    }
    let state = master_key::lock_key_state_for_wrap(&mut *conn, provider).await?;
    let current = match (&target.incarnation, &state) {
        (Some(read), Some((incarnation, retired_below))) => {
            read == incarnation && *retired_below <= wrapped.version
        }
        // The default key, recorded since the read.
        (None, Some((_, retired_below))) => {
            target.key.is_none() && *retired_below <= wrapped.version
        }
        (None, None) => target.key.is_none(),
        // Deleted since the read.
        (Some(_), None) => false,
    };
    if !current {
        return Ok(Stored::Stale);
    }
    let schema = schema_ident(bounded_context);
    let inserted: Option<EncryptionKeyRow> = sqlx::query_as(sqlx::AssertSqlSafe(format!(
        "INSERT INTO {schema}.encryption_keys \
         (subject_key, subject_value, status, created_at, wrapped_key, key_provider, \
         master_key_version) \
         VALUES ($1, $2, 'active', $3, $4, $5, $6) \
         ON CONFLICT (subject_key, subject_value) WHERE status = 'active' DO NOTHING \
         RETURNING {ENCRYPTION_KEY_COLUMNS}"
    )))
    .bind(subject_key)
    .bind(subject_value)
    .bind(Timestamp::now().to_sqlx())
    .bind(&wrapped.ciphertext)
    .bind(provider)
    .bind(version_column(wrapped.version)?)
    .fetch_optional(&mut *conn)
    .await?;
    Ok(match inserted {
        Some(row) => Stored::Inserted(Box::new(row)),
        None => Stored::LostRace,
    })
}

/// Where a provisioning or a read runs its SQL (docs/architecture.md §230):
/// on a connection the caller holds - a command's transaction under the
/// bounded context's `sequence` lock - or on the pool, a connection taken
/// for each statement and given back before any key provider is called, so
/// a slow provider doesn't hold pool connections while it answers.
pub(super) enum Db<'c> {
    Conn(&'c mut sqlx::PgConnection),
    Pool(&'c Pool),
}

/// A connection for one statement: the caller's, or one from the pool.
pub(super) enum Held<'a> {
    Borrowed(&'a mut sqlx::PgConnection),
    Owned(sqlx::pool::PoolConnection<Postgres>),
}

impl std::ops::Deref for Held<'_> {
    type Target = sqlx::PgConnection;
    fn deref(&self) -> &Self::Target {
        match self {
            Held::Borrowed(conn) => conn,
            Held::Owned(conn) => conn,
        }
    }
}

impl std::ops::DerefMut for Held<'_> {
    fn deref_mut(&mut self) -> &mut Self::Target {
        match self {
            Held::Borrowed(conn) => conn,
            Held::Owned(conn) => conn,
        }
    }
}

impl Db<'_> {
    pub(super) async fn conn(&mut self) -> crate::error::Result<Held<'_>> {
        Ok(match self {
            Db::Conn(conn) => Held::Borrowed(conn),
            Db::Pool(pool) => Held::Owned(pool.acquire().await?),
        })
    }
}

/// A master key version as the `master_key_version` column stores it.
pub(super) fn version_column(version: u32) -> crate::error::Result<i32> {
    i32::try_from(version).map_err(|_| {
        encryption::Error::ProviderRefused {
            provider: "?".into(),
            message: format!("master key version {version} is out of range"),
        }
        .into()
    })
}

/// How `row`'s data key is stored, for [`KeyService::unwrap`].
pub(super) fn stored_wrap(
    row: &EncryptionKeyRow,
) -> Result<encryption::StoredWrap<'_>, encryption::Error> {
    let wrapped_key =
        row.wrapped_key
            .as_deref()
            .ok_or_else(|| encryption::Error::ProviderRefused {
                provider: row.key_provider.as_deref().unwrap_or("?").into(),
                message: format!(
                    "encryption_keys row {} is active but has no wrapped key",
                    row.id
                ),
            })?;
    Ok(encryption::StoredWrap {
        provider: row.key_provider.as_deref(),
        version: row.master_key_version.and_then(|v| u32::try_from(v).ok()),
        ciphertext: wrapped_key,
        nonce: row.wrap_nonce.as_deref(),
    })
}

/// The data key an active row holds, through the key service
/// (docs/architecture.md §230): the key that wrapped it, or the legacy
/// master key for a row from before providers. A key this process hasn't
/// used yet - one another instance gave a bounded context - is looked up
/// once among the keys skilj records, on `executor`, and tried again.
///
/// A row marked unreadable that unwraps after all - its key was put right -
/// has its mark cleared, so it counts again for the rewrap, the retirement
/// and the key's deletion, and when it is behind the bounded context's key
/// that key's rewrap is made pending again, to bring it there.
pub(super) async fn unwrap_row(
    db: &mut Db<'_>,
    bounded_context: &str,
    key_service: &KeyService,
    row: &EncryptionKeyRow,
    holding_write_lock: bool,
) -> crate::error::Result<DataKey> {
    let stored = stored_wrap(row)?;
    let unwrap = |stored| async move {
        if holding_write_lock {
            key_service.unwrap_holding_write_lock(stored).await
        } else {
            key_service.unwrap(stored).await
        }
    };
    let data_key = match unwrap(stored).await {
        Err(encryption::Error::ProviderChanged { .. }) => {
            master_key::register_known_keys(&mut *db.conn().await?, key_service).await?;
            unwrap(stored).await?
        }
        other => other?,
    };
    if row.unreadable_since.is_some() {
        // Readable after all, and no rewrap is looking: the one that
        // marked it is done. The bounded context's key gets its rewrap
        // pending again, so the next check brings this data key to it -
        // and a key the context used before is not kept in use by it
        // (docs/architecture.md §247). Before the mark is cleared: a
        // rewrap batch takes the key's row and then the data key's, and
        // the other order here could deadlock with one.
        //
        // Both in one transaction - a savepoint in a caller's - so no
        // rewrap check finds the rewrap pending and the data key still
        // marked: it would pass the data key by and mark the rewrap done,
        // leaving the data key where it is for good.
        let its_key =
            master_key::bounded_context_key(&mut *db.conn().await?, bounded_context).await?;
        let current = key_service.provider_for(its_key.as_deref())?;
        let schema = schema_ident(bounded_context);
        let mut conn = db.conn().await?;
        let mut tx = sqlx::Connection::begin(&mut *conn).await?;
        master_key::mark_data_keys_behind_for(
            &mut *tx,
            current.name(),
            row.key_provider.as_deref(),
            row.master_key_version,
        )
        .await?;
        sqlx::query(sqlx::AssertSqlSafe(format!(
            "UPDATE {schema}.encryption_keys SET unreadable_since = NULL \
             WHERE id = $1 AND wrapped_key = $2"
        )))
        .bind(row.id)
        .bind(stored.ciphertext)
        .execute(&mut *tx)
        .await?;
        crate::db::commit(tx).await?;
    }
    Ok(data_key)
}

/// The pre-resolution step every `event_store::protect_sensitive_fields`
/// caller needs before it can call that pure function at all - see
/// `docs/architecture.md`'s write-up of this pass and
/// `event_store::sensitive_field_subjects`'s own doc comment. Resolves
/// (get-or-creates) every `EncryptionKey` `payload` will need, merging
/// into `resolved` rather than returning a fresh map - a caller
/// protecting more than one payload against the same subject (a command
/// and the events it produces, in `process_command`'s case) calls this
/// once per payload, accumulating into the same map, so a shared subject
/// resolves to the identical `EncryptionKey` everywhere, exactly as the
/// spec requires. A no-op, no `key_service` needed, when `sensitive_fields`
/// is empty or names no subjects actually present in `payload` - the
/// identical "empty is a no-op" register `protect_sensitive_fields`
/// itself is in. `key_service: None` with something to resolve is a real,
/// actionable configuration error, not a silent skip.
#[tracing::instrument(skip_all, fields(bounded_context = %bounded_context))]
pub async fn resolve_encryption_keys(
    pool: &Pool,
    bounded_context: &str,
    sensitive_fields: &[SensitiveField],
    payload: &str,
    key_service: Option<&KeyService>,
    resolved: &mut std::collections::HashMap<(String, String), (EncryptionKey, i64, DataKey)>,
) -> crate::error::Result<()> {
    resolve_encryption_keys_in(
        pool,
        bounded_context,
        &mut None,
        sensitive_fields,
        payload,
        key_service,
        resolved,
    )
    .await
}

/// [`resolve_encryption_keys`] for one lifetime of the bounded context
/// (docs/architecture.md §230): `generation` is read before the first key
/// is looked up or provisioned, when the caller has none yet, and every
/// key is provisioned against it - a bounded context deleted and created
/// again since is the missing-row error. The caller checks the same
/// generation in the transaction that stores what these keys protect
/// ([`lock_expected_generation`]), so nothing prepared for one lifetime is
/// stored in the next. Left `None` when there was nothing to resolve.
pub(super) async fn resolve_encryption_keys_in(
    pool: &Pool,
    bounded_context: &str,
    generation: &mut Option<ContextGeneration>,
    sensitive_fields: &[SensitiveField],
    payload: &str,
    key_service: Option<&KeyService>,
    resolved: &mut std::collections::HashMap<(String, String), (EncryptionKey, i64, DataKey)>,
) -> crate::error::Result<()> {
    let subjects = crate::event_store::try_sensitive_field_subjects(sensitive_fields, payload)?;
    resolve_encryption_key_subjects(
        pool,
        bounded_context,
        generation,
        subjects,
        key_service,
        resolved,
    )
    .await
}

pub(super) async fn resolve_encryption_keys_in_value(
    pool: &Pool,
    bounded_context: &str,
    generation: &mut Option<ContextGeneration>,
    sensitive_fields: &[SensitiveField],
    payload: &serde_json::Value,
    key_service: Option<&KeyService>,
    resolved: &mut std::collections::HashMap<(String, String), (EncryptionKey, i64, DataKey)>,
) -> crate::error::Result<()> {
    if sensitive_fields.is_empty() {
        return Ok(());
    }
    let mut subjects = Vec::new();
    crate::payload_json::push_sensitive_field_subjects(sensitive_fields, payload, &mut subjects);
    resolve_encryption_key_subjects(
        pool,
        bounded_context,
        generation,
        subjects,
        key_service,
        resolved,
    )
    .await
}

async fn resolve_encryption_key_subjects(
    pool: &Pool,
    bounded_context: &str,
    generation: &mut Option<ContextGeneration>,
    subjects: Vec<(String, String)>,
    key_service: Option<&KeyService>,
    resolved: &mut std::collections::HashMap<(String, String), (EncryptionKey, i64, DataKey)>,
) -> crate::error::Result<()> {
    if subjects.is_empty() {
        return Ok(());
    }
    let key_service = key_service.ok_or(encryption::Error::MasterKeyNotConfigured)?;
    let generation = match generation {
        Some(generation) => generation,
        None => generation.insert(context_generation(pool, bounded_context).await?),
    };
    let bc = require_bounded_context(pool, bounded_context).await?;
    for (subject_key, subject_value) in subjects {
        if resolved.contains_key(&(subject_key.clone(), subject_value.clone())) {
            continue;
        }
        if secrets::is_reserved_subject_key(&subject_key) {
            return Err(secrets::Error::ReservedSubjectKey.into());
        }
        let provisioned = provision_encryption_key(
            Db::Pool(pool),
            bc.clone(),
            Some(generation),
            &subject_key,
            &subject_value,
            key_service,
        )
        .await?;
        resolved.insert((subject_key, subject_value), provisioned);
    }
    Ok(())
}

/// The read-side twin of `resolve_encryption_keys` above - the
/// pre-resolution step `event_store::render_event`/`render_command`'s own
/// caller needs before it can call either pure function at all. Same
/// accumulator-across-a-batch shape (a subject shared across many
/// events/commands in one query resolves once, not once per row) -
/// `resolvers::event_query`/`command_query`/`event_subscription` each
/// call this once per event/command in the batch being rendered,
/// accumulating into the same map.
///
/// Unlike the write side, this **filters by
/// `event_store::sensitive_field_is_granted` first** - only a subject
/// this caller is actually granted decrypt access to is ever looked up,
/// so an unauthorised caller's query needs no `key_service` at all, no
/// matter how many sensitive fields the payload declares. `key_service:
/// None` with at least one *granted* subject to resolve is a real,
/// actionable configuration error (confirmed via `AskUserQuestion` before
/// building - mirrors `resolve_encryption_keys`'s own identical
/// precedent) - a caller who *is* entitled to see a decrypted value
/// deserves to know the server can't produce one, not silent ciphertext
/// indistinguishable from "you're not authorised." A subject that *is*
/// granted but has no active key (destroyed by `ForgetSubject`, or never
/// provisioned) is recorded in `resolved` as `None` - `render_event`/
/// `render_command`'s own `resolve_data_key` closure sees `None` for it,
/// the correct crypto-shredding outcome, not an error. Recording the
/// miss, rather than leaving the subject out, is what stops a forgotten
/// subject shared across a page of events from being looked up again
/// for every one of them.
#[tracing::instrument(skip_all, fields(bounded_context = %bounded_context))]
pub async fn resolve_data_keys_for_reading(
    pool: &Pool,
    bounded_context: &str,
    sensitive_fields: &[SensitiveField],
    payload: &str,
    access_mapping: &crate::access_control::RoleAccessMapping,
    key_service: Option<&KeyService>,
    resolved: &mut std::collections::HashMap<(String, String), Option<DataKey>>,
) -> crate::error::Result<()> {
    let granted_subjects: Vec<(String, String)> =
        crate::event_store::try_sensitive_field_subjects(sensitive_fields, payload)?
            .into_iter()
            .filter(|(subject_key, subject_value)| {
                crate::event_store::sensitive_field_is_granted(
                    access_mapping,
                    subject_key,
                    subject_value,
                )
            })
            .collect();
    if granted_subjects.is_empty() {
        return Ok(());
    }
    let key_service = key_service.ok_or(encryption::Error::MasterKeyNotConfigured)?;
    for (subject_key, subject_value) in granted_subjects {
        if resolved.contains_key(&(subject_key.clone(), subject_value.clone())) {
            continue;
        }
        let data_key = get_active_data_key(
            pool,
            bounded_context,
            &subject_key,
            &subject_value,
            key_service,
        )
        .await?;
        resolved.insert((subject_key, subject_value), data_key);
    }
    Ok(())
}

/// The `id`s `insert_event_and_update_sync_projections`/`insert_command`
/// need for their own join-row writes, for exactly the `EncryptionKey`s a
/// `protect_sensitive_fields` call actually returned as used (`Event`/
/// `Command.encryption_keys`) - re-keyed back into `resolved` by
/// `(subject_key, subject_value)`, the only identity `EncryptionKey`
/// itself carries.
#[tracing::instrument(skip_all)]
pub fn encryption_key_ids(
    used: &[EncryptionKey],
    resolved: &std::collections::HashMap<(String, String), (EncryptionKey, i64, DataKey)>,
) -> Vec<i64> {
    used.iter()
        .map(|k| {
            resolved
                .get(&(k.subject_key.clone(), k.subject_value.clone()))
                .expect("every key protect_sensitive_fields used came from resolve_encryption_keys' own resolve_key closure, so it must still be in the map that built it")
                .1
        })
        .collect()
}

pub(super) async fn get_active_encryption_key_row(
    executor: impl sqlx::PgExecutor<'_>,
    bounded_context: &str,
    subject_key: &str,
    subject_value: &str,
) -> crate::error::Result<Option<EncryptionKeyRow>> {
    let schema = schema_ident(bounded_context);
    let row: Option<EncryptionKeyRow> = sqlx::query_as(sqlx::AssertSqlSafe(format!(
        "SELECT {ENCRYPTION_KEY_COLUMNS} FROM {schema}.encryption_keys \
         WHERE subject_key = $1 AND subject_value = $2 AND status = 'active'"
    )))
    .bind(subject_key)
    .bind(subject_value)
    .fetch_optional(executor)
    .await?;
    Ok(row)
}

/// The active `EncryptionKey` for one subject, if any - `resolvers::
/// subject_erasure`'s own lookup before calling the pure `forget_subject`
/// (§SubjectErasure's `context key: EncryptionKey where ... status =
/// active`). No key material - `get_or_create_encryption_key` is the only
/// function that ever needs (and returns) that.
#[tracing::instrument(skip_all, fields(bounded_context = %bounded_context))]
pub async fn get_active_encryption_key(
    pool: &Pool,
    bounded_context: &str,
    subject_key: &str,
    subject_value: &str,
) -> crate::error::Result<Option<EncryptionKey>> {
    let Some(bc) = get_bounded_context(pool, bounded_context).await? else {
        return Ok(None);
    };
    Ok(
        get_active_encryption_key_row(pool, bounded_context, subject_key, subject_value)
            .await?
            .map(|row| row.to_domain(bc)),
    )
}

/// [`get_active_encryption_key`] with the validated row's own synthetic
/// `id` alongside the domain entity (which carries none, matching `entity
/// EncryptionKey` itself). `resolvers::subject_erasure`'s own
/// read-validate-destroy cycle uses this so the destroy step can scope its
/// `UPDATE` to the exact row that was validated - `WHERE id = $n AND
/// status = 'active'` - instead of matching by subject identity, which
/// under a concurrent erasure-plus-re-provision would latch onto a
/// freshly provisioned key the caller never validated and crypto-shred it
/// (docs/architecture.md §107: data written after an erasure gets a new
/// key, and that key must survive). The `id` is the same one
/// `get_or_create_encryption_key` already returns for FK-linking.
#[tracing::instrument(skip_all, fields(bounded_context = %bounded_context))]
pub async fn get_active_encryption_key_with_id(
    pool: &Pool,
    bounded_context: &str,
    subject_key: &str,
    subject_value: &str,
) -> crate::error::Result<Option<(EncryptionKey, i64)>> {
    let Some(bc) = get_bounded_context(pool, bounded_context).await? else {
        return Ok(None);
    };
    Ok(
        get_active_encryption_key_row(pool, bounded_context, subject_key, subject_value)
            .await?
            .map(|row| (row.to_domain(bc), row.id)),
    )
}

/// The real decrypt-on-read pass's own lookup - the active subject's
/// `DataKey`, unwrapped and ready to decrypt with, if any. Composes
/// `get_active_encryption_key_row` (already used by `get_or_create_encryption_key`)
/// with the identical `unwrap_row` that function already calls - no new
/// SQL. `None` covers both "never provisioned" and "destroyed by
/// `ForgetSubject`" identically, matching `resolve_data_keys_for_reading`'s
/// own doc comment for why that's correct crypto-shredding behaviour, not
/// a gap.
///
/// Refuses the secrets namespace (`secrets::is_reserved_subject_key`): a
/// secret version's key is only ever unwrapped by `fetch_secret_value`,
/// which goes through the private `get_active_data_key_on`. An
/// application's declared `SensitiveField` cannot read a secret's key.
#[tracing::instrument(skip_all, fields(bounded_context = %bounded_context))]
pub async fn get_active_data_key(
    pool: &Pool,
    bounded_context: &str,
    subject_key: &str,
    subject_value: &str,
    key_service: &KeyService,
) -> crate::error::Result<Option<DataKey>> {
    if secrets::is_reserved_subject_key(subject_key) {
        return Err(secrets::Error::ReservedSubjectKey.into());
    }
    get_active_data_key_on(
        pool,
        bounded_context,
        subject_key,
        subject_value,
        key_service,
    )
    .await
}

/// [`get_active_data_key`] without the reserved-namespace guard - the shared
/// body, used by `fetch_secret_value` (which is *how* the reserved
/// namespace is meant to be reached) and by the public wrapper above.
pub(super) async fn get_active_data_key_on(
    pool: &Pool,
    bounded_context: &str,
    subject_key: &str,
    subject_value: &str,
    key_service: &KeyService,
) -> crate::error::Result<Option<DataKey>> {
    match get_active_encryption_key_row(pool, bounded_context, subject_key, subject_value).await? {
        Some(row) => Ok(Some(
            unwrap_row(
                &mut Db::Pool(pool),
                bounded_context,
                key_service,
                &row,
                false,
            )
            .await?,
        )),
        None => Ok(None),
    }
}

/// Resolve only the active data key for the declared projection subject.
/// An absent or forgotten key needs no configured key service.
pub async fn projection_subject_data_key(
    pool: &Pool,
    bounded_context: &str,
    subject_key: &str,
    subject_value: &str,
    key_service: Option<&KeyService>,
) -> crate::error::Result<Option<DataKey>> {
    if secrets::is_reserved_subject_key(subject_key) {
        return Err(secrets::Error::ReservedSubjectKey.into());
    }
    let Some(row) =
        get_active_encryption_key_row(pool, bounded_context, subject_key, subject_value).await?
    else {
        return Ok(None);
    };
    let key_service = key_service.ok_or(encryption::Error::MasterKeyNotConfigured)?;
    unwrap_row(
        &mut Db::Pool(pool),
        bounded_context,
        key_service,
        &row,
        false,
    )
    .await
    .map(Some)
}

/// `projections::read_projection`'s own pre-resolution step - every active
/// `EncryptionKey`'s own `DataKey`, for `subject_value` alone, across
/// *every* `subject_key` namespace - unlike `get_active_data_key` above,
/// which needs the exact `subject_key` a declared `SensitiveField` names,
/// this is the automatic, undeclared case: a projection's own instance
/// `key` is a subject value with no known-in-advance namespace, so every
/// namespace with an active key for it is a real candidate (see
/// `encryption::decrypt_ciphertext_leaves`'s own doc comment for why
/// trying more than one candidate is safe, not a heuristic). Empty when
/// nothing matches - no `key_service` needed at all in that case, the
/// identical "nothing to resolve, no key required" property
/// `resolve_data_keys_for_reading` already has. A **non-empty** match
/// with `key_service: None` is the identical hard, actionable
/// configuration error `resolve_encryption_keys`/`resolve_data_keys_for_reading`
/// already raise for the same underlying reason - confirmed with the
/// user before building real decrypt-on-read at all.
///
/// Excludes the secrets namespace (`secrets::SUBJECT_KEY`): a projection
/// never holds a secret version's ciphertext, and a secret's key is only
/// ever unwrapped by `fetch_secret_value`, so a subject value that
/// happens to match a secret version must not hand its `DataKey` out here.
#[tracing::instrument(skip_all, fields(bounded_context = %bounded_context))]
pub async fn list_active_data_keys_for_subject_value(
    pool: &Pool,
    bounded_context: &str,
    subject_value: &str,
    key_service: Option<&KeyService>,
) -> crate::error::Result<Vec<DataKey>> {
    let schema = schema_ident(bounded_context);
    let rows: Vec<EncryptionKeyRow> = sqlx::query_as(sqlx::AssertSqlSafe(format!(
        "SELECT {ENCRYPTION_KEY_COLUMNS} FROM {schema}.encryption_keys \
         WHERE subject_value = $1 AND status = 'active' AND subject_key <> $2"
    )))
    .bind(subject_value)
    .bind(secrets::SUBJECT_KEY)
    .fetch_all(pool)
    .await?;
    if rows.is_empty() {
        return Ok(Vec::new());
    }
    let key_service = key_service.ok_or(encryption::Error::MasterKeyNotConfigured)?;
    let mut data_keys = Vec::with_capacity(rows.len());
    let mut db = Db::Pool(pool);
    for row in &rows {
        data_keys.push(unwrap_row(&mut db, bounded_context, key_service, row, false).await?);
    }
    Ok(data_keys)
}

/// Persists `forget_subject`'s outcome - real crypto-shredding, not just
/// the status flip: `wrapped_key`/`wrap_nonce` are set to `NULL` in the
/// same statement, so even the master key can no longer recover this
/// subject's `DataKey` afterwards (see `forget_subject`'s own doc comment:
/// "this function's own caller enacts \[it\] by destroying the key row").
/// Scoped to `status = 'active'` in the `WHERE` clause purely
/// defensively, since the pure rule already rejects an inactive key
/// before this is ever called.
///
/// Returns [`crate::event_store::Error::EncryptionKeyNotActive`] when the
/// `UPDATE` affects zero rows - the validated key was destroyed by a
/// concurrent erasure between the read and this destroy - instead of
/// silently reporting success. A concurrent `forgetSubject` that lost the
/// race is a benign no-op for the *row* it tried to destroy, but it must
/// not return `Ok` describing a key it never touched.
///
/// Refuses the secrets namespace (`secrets::is_reserved_subject_key`): a
/// secret version's key is only ever shredded by `put_secret_value`/
/// `revoke_secret`, which retire the version row in the same transaction.
#[tracing::instrument(skip_all, fields(bounded_context = %bounded_context))]
pub async fn destroy_encryption_key(
    pool: &Pool,
    bounded_context: &str,
    subject_key: &str,
    subject_value: &str,
    destroyed_at: Timestamp,
) -> crate::error::Result<()> {
    if secrets::is_reserved_subject_key(subject_key) {
        return Err(secrets::Error::ReservedSubjectKey.into());
    }
    let schema = schema_ident(bounded_context);
    destroy_encryption_key_on(pool, &schema, subject_key, subject_value, destroyed_at).await
}

/// [`destroy_encryption_key`] scoped to the exact row that was validated,
/// not to "whatever active key exists for this subject at destroy time".
/// `resolvers::subject_erasure`'s read-validate-destroy cycle reads the
/// key (unlocked, minutes-to-seconds before this runs) then runs five
/// erasure sweeps before destroying; matching the destroy by subject
/// identity in that window lets a concurrent second erasure - still
/// running from a stale read of a key the first erasure already destroyed
/// - latch onto a freshly re-provisioned key (docs/architecture.md §107)
/// and crypto-shred it, making all post-erasure data written under it
/// permanently unreadable while returning `Ok` with a payload describing
/// the stale key it never destroyed.
///
/// Scoping to `WHERE id = $n AND status = 'active'` closes that window:
/// the second erasure's `UPDATE` affects zero rows (the id it validated is
/// already `destroyed`) and returns
/// [`crate::event_store::Error::EncryptionKeyNotActive`] instead of shredding
/// the re-provisioned key. The returned `EncryptionKey` is built from the
/// row actually destroyed (`RETURNING`), not from the stale pre-sweep
/// pure-rule clone, so the mutation payload cannot describe a row it
/// never touched.
///
/// Not used by the secrets path: a secret version's key is shredded by
/// `put_secret_value`/`revoke_secret` via the internal
/// `destroy_encryption_key_on` in the same transaction that retires the
/// version row, which is safe by construction. This function is the
/// subject-erasure resolver's own destroy, scoped to the row
/// [`get_active_encryption_key_with_id`] returned.
#[tracing::instrument(skip_all, fields(bounded_context = %bounded_context))]
pub async fn destroy_encryption_key_by_id(
    pool: &Pool,
    bounded_context: &str,
    key_id: i64,
    destroyed_at: Timestamp,
) -> crate::error::Result<EncryptionKey> {
    let bc = require_bounded_context(pool, bounded_context).await?;
    let schema = schema_ident(bounded_context);
    let row: Option<EncryptionKeyRow> = sqlx::query_as(sqlx::AssertSqlSafe(format!(
        "UPDATE {schema}.encryption_keys SET status = 'destroyed', destroyed_at = $1, \
         wrapped_key = NULL, wrap_nonce = NULL \
         WHERE id = $2 AND status = 'active' \
         RETURNING {ENCRYPTION_KEY_COLUMNS}"
    )))
    .bind(destroyed_at.to_sqlx())
    .bind(key_id)
    .fetch_optional(pool)
    .await?;
    row.map(|r| r.to_domain(bc))
        .ok_or_else(|| crate::error::Error::from(crate::event_store::Error::EncryptionKeyNotActive))
}

/// [`destroy_encryption_key`] on any executor, with the schema already in
/// hand - so a secret rotation (`put_secret_value`) or revocation
/// (`revoke_secret`) can shred the superseded version's key in the *same*
/// transaction that retires it, never a second pooled connection and never
/// a window where the version is gone but its key is not.
///
/// Returns [`crate::event_store::Error::EncryptionKeyNotActive`] when the
/// `UPDATE` affects zero rows. The secrets path calls this in the same
/// transaction that just read the active version, so zero rows is a real
/// error, not a benign race outcome. The public
/// [`destroy_encryption_key`] - used by tests that first provision a key -
/// has the same behaviour.
pub(super) async fn destroy_encryption_key_on(
    executor: impl sqlx::PgExecutor<'_>,
    schema: &str,
    subject_key: &str,
    subject_value: &str,
    destroyed_at: Timestamp,
) -> crate::error::Result<()> {
    let result = sqlx::query(sqlx::AssertSqlSafe(format!(
        "UPDATE {schema}.encryption_keys SET status = 'destroyed', destroyed_at = $1, \
         wrapped_key = NULL, wrap_nonce = NULL \
         WHERE subject_key = $2 AND subject_value = $3 AND status = 'active'"
    )))
    .bind(destroyed_at.to_sqlx())
    .bind(subject_key)
    .bind(subject_value)
    .execute(executor)
    .await?;
    if result.rows_affected() == 0 {
        return Err(crate::error::Error::from(
            crate::event_store::Error::EncryptionKeyNotActive,
        ));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::{protected_subject_keys, protected_subjects, try_protected_subjects};
    use crate::blob::BlobField;
    use crate::shared::SensitiveField;

    #[test]
    fn protected_subject_keys_dedups_and_excludes_reserved_secret_namespace() {
        let sensitive = vec![
            SensitiveField::new("email", "user", "user_id"),
            SensitiveField::new("secret_val", crate::secrets::SUBJECT_KEY, "secret_id"),
        ];
        let blobs = vec![
            BlobField::new("plain"),
            BlobField::with_subject("doc1", "user", "user_id"),
            BlobField::with_subject("doc2", "tenant", "tenant_id"),
            BlobField::with_subject("doc3", crate::secrets::SUBJECT_KEY, "secret_id"),
        ];
        assert_eq!(
            protected_subject_keys(&sensitive, &blobs),
            vec!["tenant".to_string(), "user".to_string()]
        );
        assert!(protected_subject_keys(&[], &[BlobField::new("plain")]).is_empty());
    }

    #[test]
    fn protected_subjects_merges_sensitive_and_blob_subjects_once() {
        let sensitive = vec![SensitiveField::new("email", "customer", "customer_id")];
        let blobs = vec![
            BlobField::new("plain"),
            BlobField::with_subject("doc1", "customer", "customer_id"),
            BlobField::with_subject("doc2", "tenant", "tenant_id"),
        ];
        let payload = serde_json::json!({ "customer_id": "c1", "tenant_id": 99 });
        let expected = vec![
            ("customer".to_string(), "c1".to_string()),
            ("tenant".to_string(), "99".to_string()),
        ];
        assert_eq!(protected_subjects(&sensitive, &blobs, &payload), expected);
        assert_eq!(
            try_protected_subjects(&sensitive, &blobs, &payload.to_string()).unwrap(),
            expected
        );
    }

    #[test]
    fn try_protected_subjects_parses_only_when_a_protected_field_is_declared() {
        assert!(
            try_protected_subjects(&[], &[BlobField::new("plain")], "not json")
                .unwrap()
                .is_empty()
        );
        let blobs = vec![BlobField::with_subject("doc", "customer", "customer_id")];
        assert!(try_protected_subjects(&[], &blobs, "not json").is_err());
        let sensitive = vec![SensitiveField::new("email", "customer", "customer_id")];
        assert!(try_protected_subjects(&sensitive, &[], "not json").is_err());
    }
}
