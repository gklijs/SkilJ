//! Single-parse JSON payload helpers shared by `event_store` and the command
//! submission/persistence pipeline (issue #275).
//!
//! Kept outside `event_store/mod.rs` so that file remains a regular module
//! under its Atlas line-count ratchet without changing any public signature.

use crate::blind::BlindIndex;
use crate::encryption::DataKey;
use crate::event_store::{
    compiled_schema, json_scalar_to_string, payload_field_value, payload_field_value_mut,
    require_owner_scope, EncryptionKey, Error, ProtectedPayload,
};
use crate::shared::{QueryItem, QueryItemMapping, SensitiveField, Tag, TagMapping};
use serde_json::Value;

#[cfg(test)]
thread_local! {
    static DERIVE_QUERY_PARSE_COUNT: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

#[cfg(test)]
pub(crate) fn reset_derive_query_parse_count() {
    DERIVE_QUERY_PARSE_COUNT.with(|count| count.set(0));
}

#[cfg(test)]
pub(crate) fn derive_query_parse_count() -> usize {
    DERIVE_QUERY_PARSE_COUNT.with(std::cell::Cell::get)
}

#[inline]
fn parse_for_derive_query(payload: &str) -> Value {
    #[cfg(test)]
    DERIVE_QUERY_PARSE_COUNT.with(|count| count.set(count.get().saturating_add(1)));
    serde_json::from_str::<Value>(payload).unwrap_or(Value::Null)
}

/// Validates `payload` against `schema` and returns the parsed JSON value so
/// subsequent owner-scope, tag, query, and encryption steps do not re-parse.
pub(crate) fn validate_and_parse_payload(schema: &str, payload: &str) -> Option<Value> {
    let payload_value = serde_json::from_str::<Value>(payload).ok()?;
    let validator = compiled_schema(schema)?;
    validator.is_valid(&payload_value).then_some(payload_value)
}

/// Pushes `Tag { key, value }` onto `tags` unless an identical tag is
/// already present - `derive_tags`'s own "Set<Tag>" dedup, kept as a
/// small helper rather than inlined since it's needed at two call sites
/// (the per-mapping "absent" fallback, and each distinct list element).
fn push_unique_tag(tags: &mut Vec<Tag>, key: &str, value: Option<String>) {
    let tag = Tag {
        key: key.to_string(),
        value,
    };
    if !tags.contains(&tag) {
        tags.push(tag);
    }
}

pub(crate) fn derive_mapped_tags_from_value<'a>(
    tag_mappings: impl IntoIterator<Item = &'a TagMapping>,
    parsed: &Value,
    blind: &BlindIndex,
    bounded_context: &str,
) -> crate::error::Result<Vec<Tag>> {
    let mut tags = Vec::new();
    for mapping in tag_mappings {
        let blinded = mapping.blind || blind.declares(bounded_context, &mapping.key);
        let tag_value = |scalar: Option<String>| -> crate::error::Result<Option<String>> {
            match scalar {
                Some(value) if blinded => {
                    Ok(Some(blind.blind(bounded_context, &mapping.key, &value)?))
                }
                other => Ok(other),
            }
        };
        let value = payload_field_value(parsed, &mapping.field);
        match value.and_then(Value::as_array) {
            Some(elements) if !elements.is_empty() => {
                for element in elements {
                    if let Some(scalar) = json_scalar_to_string(element) {
                        push_unique_tag(&mut tags, &mapping.key, tag_value(Some(scalar))?);
                    }
                }
            }
            _ => {
                let scalar = value.and_then(json_scalar_to_string);
                push_unique_tag(&mut tags, &mapping.key, tag_value(scalar)?);
            }
        }
    }
    Ok(tags)
}

pub(crate) fn derive_mapped_tags<'a>(
    tag_mappings: impl IntoIterator<Item = &'a TagMapping>,
    payload: &str,
    blind: &BlindIndex,
    bounded_context: &str,
) -> crate::error::Result<Vec<Tag>> {
    let mut tag_mappings = tag_mappings.into_iter().peekable();
    if tag_mappings.peek().is_none() {
        return Ok(Vec::new());
    }
    let parsed: Value = serde_json::from_str(payload).unwrap_or(Value::Null);
    derive_mapped_tags_from_value(tag_mappings, &parsed, blind, bounded_context)
}

pub(crate) fn derive_tags_from_value(
    tag_mappings: &[TagMapping],
    parsed: &Value,
    blind: &BlindIndex,
    bounded_context: &str,
) -> crate::error::Result<Vec<Tag>> {
    if tag_mappings.is_empty() {
        return Ok(Vec::new());
    }
    derive_mapped_tags_from_value(tag_mappings, parsed, blind, bounded_context)
}

pub(crate) fn derive_plain_tags_from_value(
    tag_mappings: &[TagMapping],
    parsed: &Value,
) -> Vec<Tag> {
    derive_mapped_tags_from_value(
        tag_mappings.iter().filter(|m| !m.blind),
        parsed,
        &BlindIndex::default(),
        "",
    )
    .expect("deriving plain tag mappings never hashes, so never fails")
}

pub(crate) fn check_plain_owner_scope_value(
    tag_mappings: &[TagMapping],
    owner_tag_key: Option<&str>,
    scope: Option<&str>,
    parsed: &Value,
) -> crate::error::Result<()> {
    if scope.is_none() || owner_tag_key.is_none() {
        return Ok(());
    }
    let owner_tags = derive_plain_tags_from_value(tag_mappings, parsed);
    require_owner_scope(&owner_tags, owner_tag_key, scope)
}

/// Derives `mappings` from an already-parsed payload value, evaluating each
/// `TagMapping` once while preserving exact snapshot expansion, underived
/// empty-item semantics, blind-tag error ordering, and tag deduplication order.
pub(crate) fn derive_query_from_value(
    mappings: &[QueryItemMapping],
    parsed: &Value,
    blind: &BlindIndex,
    bounded_context: &str,
) -> crate::error::Result<Vec<QueryItem>> {
    let mut items = Vec::with_capacity(mappings.len());
    for mapping in mappings {
        if mapping.snapshot.is_some() {
            let tags: Vec<Tag> =
                derive_tags_from_value(&mapping.tag_mappings, parsed, blind, bounded_context)?
                    .into_iter()
                    .filter(|tag| tag.value.is_some())
                    .collect();
            if tags.is_empty() {
                items.push(QueryItem {
                    event_types: Vec::new(),
                    tags: Vec::new(),
                    latest: None,
                    snapshot: mapping.snapshot.clone(),
                });
            }
            items.extend(tags.into_iter().map(|tag| QueryItem {
                event_types: Vec::new(),
                tags: vec![tag],
                latest: None,
                snapshot: mapping.snapshot.clone(),
            }));
            continue;
        }
        let mut underived = false;
        let mut tags = Vec::new();
        for m in &mapping.tag_mappings {
            let derived = derive_mapped_tags_from_value(
                std::slice::from_ref(m),
                parsed,
                blind,
                bounded_context,
            )?;
            if derived.is_empty() {
                underived = true;
            } else if !underived {
                for tag in derived {
                    if !tags.contains(&tag) {
                        tags.push(tag);
                    }
                }
            }
        }
        if underived {
            items.push(QueryItem {
                event_types: Vec::new(),
                tags: Vec::new(),
                latest: mapping.latest,
                snapshot: None,
            });
            continue;
        }
        items.push(QueryItem {
            event_types: mapping.event_types.iter().map(|t| t.to_string()).collect(),
            tags,
            latest: mapping.latest,
            snapshot: None,
        });
    }
    Ok(items)
}

pub(crate) fn derive_query(
    mappings: &[QueryItemMapping],
    payload: &str,
    blind: &BlindIndex,
    bounded_context: &str,
) -> crate::error::Result<Vec<QueryItem>> {
    let needs_parse = mappings.iter().any(|m| !m.tag_mappings.is_empty());
    if !needs_parse {
        return derive_query_from_value(mappings, &Value::Null, blind, bounded_context);
    }
    let parsed = parse_for_derive_query(payload);
    derive_query_from_value(mappings, &parsed, blind, bounded_context)
}

/// Encrypts declared sensitive leaves from an already-parsed JSON value.
/// When `sensitive_fields` is empty, `original_raw` (when supplied) is
/// preserved verbatim without re-serialising.
pub(crate) fn try_protect_sensitive_fields_from_value(
    sensitive_fields: &[SensitiveField],
    parsed: &Value,
    original_raw: Option<&str>,
    resolve_key: impl Fn(&str, &str) -> (EncryptionKey, DataKey),
) -> crate::error::Result<ProtectedPayload> {
    if sensitive_fields.is_empty() {
        return Ok(ProtectedPayload {
            payload: match original_raw {
                Some(raw) => raw.to_string(),
                None => parsed.to_string(),
            },
            encryption_keys: Vec::new(),
        });
    }

    let mut parsed = parsed.clone();
    let mut used_keys: Vec<EncryptionKey> = Vec::new();

    for sf in sensitive_fields {
        let subject_value =
            payload_field_value(&parsed, &sf.subject_field).and_then(json_scalar_to_string);
        let Some(plaintext) = payload_field_value(&parsed, &sf.field).map(|v| {
            v.as_str()
                .map(str::to_string)
                .unwrap_or_else(|| v.to_string())
        }) else {
            continue;
        };
        let Some(subject_value) = subject_value else {
            return Err(Error::SensitiveFieldWithoutSubject.into());
        };

        let (key, data_key) = resolve_key(&sf.subject_key, &subject_value);
        let ciphertext = crate::encryption::try_encrypt_leaf(&data_key, &plaintext)?;

        if let Some(slot) = payload_field_value_mut(&mut parsed, &sf.field) {
            *slot = Value::String(ciphertext);
        }
        if !used_keys.contains(&key) {
            used_keys.push(key);
        }
    }

    Ok(ProtectedPayload {
        payload: parsed.to_string(),
        encryption_keys: used_keys,
    })
}
