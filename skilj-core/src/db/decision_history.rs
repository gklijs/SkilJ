//! Decrypted, temporary event history for pure command decisions.

use super::*;
use std::borrow::Cow;

/// Decrypt copies only: the stored history, event cache, fold inputs and
/// rejection history must never receive these plaintext payloads. The locked
/// path uses its existing connection and retains subject key locks to commit.
pub(super) async fn decision_history<'a>(
    db: &mut Db<'_>,
    events: &'a [Event],
    key_service: Option<&KeyService>,
) -> crate::error::Result<Cow<'a, [Event]>> {
    if events
        .iter()
        .all(|event| event.event_type.sensitive_fields.is_empty())
    {
        return Ok(Cow::Borrowed(events));
    }
    let locked = matches!(db, Db::Conn(_));
    type Subject = (String, String, String);
    let mut decrypted = events.to_vec();

    // Phase 1: parse the protected payloads and read (and, under the lock,
    // lock) each distinct subject's key row, in history order.
    let mut parsed: Vec<Option<serde_json::Value>> = Vec::with_capacity(decrypted.len());
    let mut rows: Vec<(Subject, EncryptionKeyRow)> = Vec::new();
    let mut seen: std::collections::HashSet<Subject> = std::collections::HashSet::new();
    for event in &decrypted {
        // Mixed histories keep unprotected payloads byte-for-byte. They need
        // neither JSON conversion nor cryptographic validation. The slice API
        // still requires owning the complete vector when any event changes.
        if event.event_type.sensitive_fields.is_empty() {
            parsed.push(None);
            continue;
        }
        let unavailable = || crate::event_store::Error::SensitiveHistoryUnavailable {
            sequence: event.sequence,
            event_type: event.event_type.name.clone(),
        };
        let payload: serde_json::Value =
            serde_json::from_str(&event.payload).map_err(|_| unavailable())?;
        for field in &event.event_type.sensitive_fields {
            let Some(leaf) = crate::event_store::payload_field_value(&payload, &field.field)
                .filter(|value| !value.is_null())
            else {
                continue;
            };
            leaf.as_str().ok_or_else(unavailable)?;
            let subject_value =
                crate::event_store::payload_field_value(&payload, &field.subject_field)
                    .and_then(crate::event_store::json_scalar_to_string)
                    .ok_or_else(unavailable)?;
            let subject = (
                event.bounded_context.name.clone(),
                field.subject_key.clone(),
                subject_value.clone(),
            );
            if seen.contains(&subject) {
                continue;
            }
            if secrets::is_reserved_subject_key(&field.subject_key) {
                return Err(unavailable().into());
            }
            let schema = schema_ident(&event.bounded_context.name);
            let lock = if locked { " FOR NO KEY UPDATE" } else { "" };
            let row: EncryptionKeyRow = sqlx::query_as(sqlx::AssertSqlSafe(format!(
                "SELECT {ENCRYPTION_KEY_COLUMNS} FROM {schema}.encryption_keys \
                 WHERE subject_key = $1 AND subject_value = $2 AND status = 'active'{lock}"
            )))
            .bind(&field.subject_key)
            .bind(&subject_value)
            .fetch_optional(&mut *db.conn().await?)
            .await?
            .ok_or_else(unavailable)?;
            seen.insert(subject.clone());
            rows.push((subject, row));
        }
        parsed.push(Some(payload));
    }

    // Phase 2: unwrap the data keys. Ordinary rows go to the provider
    // together rather than one round trip after another - under the lock
    // every writer of the bounded context waits for this (audit
    // 2026-11-30) - and, there, through the slots reserved for lock
    // holders. A row marked unreadable, or a key this process hasn't
    // registered yet, needs `unwrap_row`'s writes on this connection, so
    // it goes through it, one at a time, as before.
    let mut resolved: std::collections::HashMap<Subject, DataKey> =
        std::collections::HashMap::with_capacity(rows.len());
    if !rows.is_empty() {
        let service = key_service.ok_or(encryption::Error::MasterKeyNotConfigured)?;
        let together: Vec<usize> = rows
            .iter()
            .enumerate()
            .filter(|(_, (_, row))| row.unreadable_since.is_none())
            .map(|(index, _)| index)
            .collect();
        let answers = futures_util::future::join_all(together.iter().map(|&index| {
            let stored = stored_wrap(&rows[index].1);
            async move {
                if locked {
                    service.unwrap_holding_write_lock(stored).await
                } else {
                    service.unwrap(stored).await
                }
            }
        }))
        .await;
        let mut one_by_one: Vec<usize> = rows
            .iter()
            .enumerate()
            .filter(|(_, (_, row))| row.unreadable_since.is_some())
            .map(|(index, _)| index)
            .collect();
        for (index, answer) in together.into_iter().zip(answers) {
            match answer {
                Ok(data_key) => {
                    resolved.insert(rows[index].0.clone(), data_key);
                }
                Err(encryption::Error::ProviderChanged { .. }) => one_by_one.push(index),
                Err(error) => return Err(error.into()),
            }
        }
        one_by_one.sort_unstable();
        for index in one_by_one {
            let (subject, row) = &rows[index];
            let key = unwrap_row(db, &subject.0, service, row, locked).await?;
            resolved.insert(subject.clone(), key);
        }
    }

    // Phase 3: decrypt into the copies.
    for (event, payload) in decrypted.iter_mut().zip(parsed) {
        let Some(mut payload) = payload else {
            continue;
        };
        let unavailable = || crate::event_store::Error::SensitiveHistoryUnavailable {
            sequence: event.sequence,
            event_type: event.event_type.name.clone(),
        };
        for field in &event.event_type.sensitive_fields {
            let Some(leaf) = crate::event_store::payload_field_value(&payload, &field.field)
                .filter(|value| !value.is_null())
            else {
                continue;
            };
            let ciphertext = leaf.as_str().ok_or_else(unavailable)?.to_string();
            let subject_value =
                crate::event_store::payload_field_value(&payload, &field.subject_field)
                    .and_then(crate::event_store::json_scalar_to_string)
                    .ok_or_else(unavailable)?;
            let subject = (
                event.bounded_context.name.clone(),
                field.subject_key.clone(),
                subject_value,
            );
            let data_key = resolved.get(&subject).ok_or_else(unavailable)?;
            let plaintext =
                encryption::decrypt_leaf(data_key, &ciphertext).map_err(|_| unavailable())?;
            *crate::event_store::payload_field_value_mut(&mut payload, &field.field)
                .expect("the selected leaf exists") = serde_json::Value::String(plaintext);
        }
        event.payload = serde_json::to_string(&payload).expect("JSON value serializes");
    }
    Ok(Cow::Owned(decrypted))
}

/// How `row`'s data key is stored, for [`KeyService::unwrap`].
fn stored_wrap(row: &EncryptionKeyRow) -> encryption::StoredWrap<'_> {
    encryption::StoredWrap {
        provider: row.key_provider.as_deref(),
        version: row.master_key_version.and_then(|v| u32::try_from(v).ok()),
        ciphertext: row
            .wrapped_key
            .as_deref()
            .expect("an active encryption_keys row always still has its wrapped key"),
        nonce: row.wrap_nonce.as_deref(),
    }
}

#[cfg(test)]
mod tests;
