//! Decrypted, temporary event history for pure command decisions.

use super::*;
use std::borrow::Cow;

fn aliased_encryption_key_columns(alias: &str) -> String {
    ENCRYPTION_KEY_COLUMNS
        .split(',')
        .map(|col| format!("{alias}.{}", col.trim()))
        .collect::<Vec<_>>()
        .join(", ")
}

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

    // Phase 1a: parse protected payloads in history order and collect distinct
    // subjects per bounded context. On the first parse, non-string-leaf,
    // missing-subject, or reserved-key error, stop scanning without returning
    // immediately so an earlier event's or field's missing/erased DB key still
    // wins in history order.
    let mut parsed: Vec<Option<serde_json::Value>> = Vec::with_capacity(decrypted.len());
    let mut ordered_subjects: Vec<(Subject, crate::event_store::Error)> = Vec::new();
    let mut subjects_by_bc: std::collections::BTreeMap<String, Vec<(String, String)>> =
        std::collections::BTreeMap::new();
    let mut seen: std::collections::HashSet<Subject> = std::collections::HashSet::new();
    let mut first_parse_err: Option<crate::event_store::Error> = None;

    'scan: for event in &decrypted {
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
        let payload: serde_json::Value = match serde_json::from_str(&event.payload) {
            Ok(payload) => payload,
            Err(_) => {
                first_parse_err = Some(unavailable());
                break 'scan;
            }
        };
        for field in &event.event_type.sensitive_fields {
            let Some(leaf) = crate::event_store::payload_field_value(&payload, &field.field)
                .filter(|value| !value.is_null())
            else {
                continue;
            };
            if leaf.as_str().is_none() {
                first_parse_err = Some(unavailable());
                break 'scan;
            }
            let Some(subject_value) =
                crate::event_store::payload_field_value(&payload, &field.subject_field)
                    .and_then(crate::payload_json::json_scalar_to_string)
            else {
                first_parse_err = Some(unavailable());
                break 'scan;
            };
            let subject = (
                event.bounded_context.name.clone(),
                field.subject_key.clone(),
                subject_value.clone(),
            );
            if seen.contains(&subject) {
                continue;
            }
            if secrets::is_reserved_subject_key(&field.subject_key) {
                first_parse_err = Some(unavailable());
                break 'scan;
            }
            seen.insert(subject.clone());
            subjects_by_bc
                .entry(event.bounded_context.name.clone())
                .or_default()
                .push((field.subject_key.clone(), subject_value));
            ordered_subjects.push((subject, unavailable()));
        }
        parsed.push(Some(payload));
    }

    // Phase 1b: batch active key lookups per bounded context in deterministic
    // `(subject_key, subject_value)` order (docs/architecture.md §277).
    let mut db_rows: std::collections::HashMap<Subject, EncryptionKeyRow> =
        std::collections::HashMap::with_capacity(ordered_subjects.len());
    if !subjects_by_bc.is_empty() {
        let k_cols = aliased_encryption_key_columns("k");
        for (bc_name, mut pairs) in subjects_by_bc {
            pairs.sort_unstable();
            let schema = schema_ident(&bc_name);
            let fetched: Vec<EncryptionKeyRow> =
                if let [(subject_key, subject_value)] = pairs.as_slice() {
                    let lock = if locked { " FOR NO KEY UPDATE" } else { "" };
                    sqlx::query_as(sqlx::AssertSqlSafe(format!(
                        "SELECT {ENCRYPTION_KEY_COLUMNS} FROM {schema}.encryption_keys \
                     WHERE subject_key = $1 AND subject_value = $2 AND status = 'active'{lock}"
                    )))
                    .bind(subject_key)
                    .bind(subject_value)
                    .fetch_all(&mut *db.conn().await?)
                    .await?
                } else {
                    let lock = if locked {
                        " FOR NO KEY UPDATE OF k"
                    } else {
                        ""
                    };
                    let subject_keys: Vec<&str> = pairs.iter().map(|(k, _)| k.as_str()).collect();
                    let subject_values: Vec<&str> = pairs.iter().map(|(_, v)| v.as_str()).collect();
                    sqlx::query_as(sqlx::AssertSqlSafe(format!(
                        "SELECT {k_cols} \
                     FROM unnest($1::text[], $2::text[]) AS u(subject_key, subject_value) \
                     JOIN {schema}.encryption_keys k \
                       ON k.subject_key = u.subject_key \
                      AND k.subject_value = u.subject_value \
                      AND k.status = 'active' \
                     ORDER BY k.subject_key, k.subject_value{lock}"
                    )))
                    .bind(&subject_keys)
                    .bind(&subject_values)
                    .fetch_all(&mut *db.conn().await?)
                    .await?
                };
            for row in fetched {
                let key = (
                    bc_name.clone(),
                    row.subject_key.clone(),
                    row.subject_value.clone(),
                );
                db_rows.insert(key, row);
            }
        }
    }

    // Phase 1c: preserve exact history-order failure reporting.
    let mut rows: Vec<(Subject, EncryptionKeyRow)> = Vec::with_capacity(ordered_subjects.len());
    for (subject, err) in ordered_subjects {
        let Some(row) = db_rows.remove(&subject) else {
            return Err(err.into());
        };
        rows.push((subject, row));
    }
    if let Some(err) = first_parse_err {
        return Err(err.into());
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
        // One answer per row, in history order; `None` for a marked row.
        let answers = futures_util::future::join_all(rows.iter().map(|(_, row)| async move {
            if row.unreadable_since.is_some() {
                return None;
            }
            let stored = match stored_wrap(row) {
                Ok(stored) => stored,
                Err(error) => return Some(Err(error)),
            };
            Some(if locked {
                service.unwrap_holding_write_lock(stored).await
            } else {
                service.unwrap(stored).await
            })
        }))
        .await;
        for ((subject, row), answer) in rows.iter().zip(answers) {
            let data_key = match answer {
                Some(Ok(data_key)) => data_key,
                None | Some(Err(encryption::Error::ProviderChanged { .. })) => {
                    unwrap_row(db, &subject.0, service, row, locked).await?
                }
                Some(Err(error)) => return Err(error.into()),
            };
            resolved.insert(subject.clone(), data_key);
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
                    .and_then(crate::payload_json::json_scalar_to_string)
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

#[cfg(test)]
mod tests;
