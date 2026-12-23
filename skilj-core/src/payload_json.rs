//! Single-parse JSON payload helpers shared by `event_store` and the command
//! submission/persistence pipeline (issue #275).
//!
//! Kept outside `event_store/mod.rs` so that file remains a regular module
//! under its Atlas line-count ratchet without changing any public signature.

use crate::blind::BlindIndex;
use crate::encryption::DataKey;
use crate::event_store::{
    compiled_schema, payload_field_value, payload_field_value_mut, require_owner_scope,
    EncryptionKey, Error, ProtectedPayload,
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
///
/// A non-object payload with declared sensitive fields is refused
/// (`Error::SensitiveFieldUnresolvable`): the declared leaf cannot resolve,
/// so the sensitive data might be the whole payload in a different shape,
/// and storing it would leave it in plaintext (SEC-04). A declared nested
/// path whose outer segment exists but is not an object is refused for the
/// same reason. A field that is simply absent from an object payload is
/// skipped, the same as before - there is no value to encrypt.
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

    if !parsed.is_object() {
        return Err(Error::SensitiveFieldUnresolvable.into());
    }

    let mut parsed = parsed.clone();
    let mut used_keys: Vec<EncryptionKey> = Vec::new();

    // Snapshot subject_field values from the pre-mutation tree so the
    // in-place encryption loop reads the original plaintext subjects
    // regardless of declaration order - restoring the invariant the
    // pre-resolution pass was written against. The registration guard
    // (`SensitiveFieldSubjectAlias`) already rejects aliased declarations;
    // this is defense-in-depth so a pre-existing aliased type in the
    // database cannot panic the write path.
    let subject_values: Vec<Option<String>> = sensitive_fields
        .iter()
        .map(|sf| payload_field_value(&parsed, &sf.subject_field).and_then(json_scalar_to_string))
        .collect();

    for (sf, subject_value) in sensitive_fields.iter().zip(subject_values) {
        let Some(plaintext) = payload_field_value(&parsed, &sf.field).map(|v| {
            v.as_str()
                .map(str::to_string)
                .unwrap_or_else(|| v.to_string())
        }) else {
            if payload_outer_is_non_object(&parsed, &sf.field) {
                return Err(Error::SensitiveFieldUnresolvable.into());
            }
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

/// A payload field's own JSON value, as the plain string
/// `EncryptionKey.subject_value`/`protect_sensitive_fields`'s own
/// plaintext-to-encrypt both need, and a tag's value - a bare JSON string is
/// used as-is, a boolean is `true` or `false`, a number is
/// [`json_number_to_string`]. `None` for anything structured
/// (object/array/null), which has no sound single-string reading.
pub(crate) fn json_scalar_to_string(value: &serde_json::Value) -> Option<String> {
    match value {
        serde_json::Value::String(s) => Some(s.clone()),
        serde_json::Value::Bool(b) => Some(b.to_string()),
        serde_json::Value::Number(n) => Some(json_number_to_string(n)),
        _ => None,
    }
}

/// A JSON number as tag text, by the derive_tags number rule in
/// specs/skilj.allium, which every implementation sharing a database
/// follows: an integer within the 64-bit range is its digits; anything else
/// is a double, written with the fewest digits that read back as it (`1e2`
/// is `100.0`, `2e23` is `2e+23`). Formatted with zmij directly rather than
/// through `Number`'s `Display`, so the application's serde_json version
/// doesn't decide it.
pub(crate) fn json_number_to_string(n: &serde_json::Number) -> String {
    match n.as_f64() {
        Some(f) if n.is_f64() => zmij::Buffer::new().format_finite(f).to_owned(),
        _ => n.to_string(),
    }
}

/// Whether `field` is a nested path `outer.inner` whose `outer` segment
/// exists in `payload` but is neither an object nor null - a structural
/// mismatch where the declared leaf cannot resolve even though `outer`
/// holds a value. This is the shape a permissive schema (one without a
/// top-level `"type": "object"`) admits: a declared `address.street`
/// sensitive field against a payload `{"address": "Main 1"}` where
/// `address` is a string, not an object. Redaction and encryption both
/// fail closed on this rather than echoing the value (SEC-04) - the
/// sensitive data might be present in `outer` in a different shape than
/// the declared path expects. A bare field name (no dot) never matches:
/// on an object payload an absent bare field is simply absent, with no
/// value that could be the sensitive data in a different shape.
pub(crate) fn payload_outer_is_non_object(payload: &serde_json::Value, field: &str) -> bool {
    let Some((outer, _)) = field.split_once('.') else {
        return false;
    };
    matches!(payload.get(outer), Some(v) if !v.is_object() && !v.is_null())
}

/// The fail-closed fallback [`protect_sensitive_fields`] returns when
/// [`try_protect_sensitive_fields`] refuses a payload: every declared
/// sensitive leaf is set to null, so no value is left readable. A malformed
/// payload is replaced with JSON null because its leaves cannot be located.
/// A payload that parses as JSON but is not an object is also replaced with
/// JSON null - a declared sensitive leaf cannot resolve on a non-object
/// payload, so its value might be the whole payload in a different shape
/// (SEC-04, docs/architecture.md §273). The same nulling applies when a
/// declared nested path's outer segment exists but is not an object.
pub(crate) fn redact_every_sensitive_field(
    sensitive_fields: &[SensitiveField],
    payload: &str,
) -> ProtectedPayload {
    if sensitive_fields.is_empty() {
        return ProtectedPayload {
            payload: payload.to_string(),
            encryption_keys: Vec::new(),
        };
    }
    let mut parsed: serde_json::Value =
        serde_json::from_str(payload).unwrap_or(serde_json::Value::Null);
    if !parsed.is_object() {
        return ProtectedPayload {
            payload: serde_json::Value::Null.to_string(),
            encryption_keys: Vec::new(),
        };
    }
    for sf in sensitive_fields {
        if let Some(slot) = payload_field_value_mut(&mut parsed, &sf.field) {
            *slot = serde_json::Value::Null;
        } else if payload_outer_is_non_object(&parsed, &sf.field) {
            return ProtectedPayload {
                payload: serde_json::Value::Null.to_string(),
                encryption_keys: Vec::new(),
            };
        }
    }
    ProtectedPayload {
        payload: serde_json::to_string(&parsed)
            .expect("re-serialising a parsed JSON Value is infallible"),
        encryption_keys: Vec::new(),
    }
}

/// Adds to `subjects` each `(subject_key, subject_value)` pair the already
/// parsed `payload` names through `sensitive_fields` that it doesn't hold
/// yet - [`try_sensitive_field_subjects`](crate::event_store::try_sensitive_field_subjects) for a caller that has the
/// [`serde_json::Value`], so it isn't serialized and parsed again.
pub(crate) fn push_sensitive_field_subjects(
    sensitive_fields: &[SensitiveField],
    payload: &serde_json::Value,
    subjects: &mut Vec<(String, String)>,
) {
    for sf in sensitive_fields {
        if let Some(subject_value) =
            payload_field_value(payload, &sf.subject_field).and_then(json_scalar_to_string)
        {
            let pair = (sf.subject_key.clone(), subject_value);
            if !subjects.contains(&pair) {
                subjects.push(pair);
            }
        }
    }
}

#[cfg(test)]
mod number_text_tests {
    use super::json_scalar_to_string;

    /// The derive_tags number rule (specs/skilj.allium), pinned to its text
    /// rather than to whatever a JSON library writes: every implementation
    /// sharing a database derives these, and a dependency update that changed
    /// one would split consistency boundaries.
    #[test]
    fn numbers_become_the_specified_tag_text() {
        for (literal, text) in [
            ("0", "0"),
            ("-0", "-0.0"),
            ("42", "42"),
            ("-9223372036854775808", "-9223372036854775808"),
            ("18446744073709551615", "18446744073709551615"),
            ("18446744073709551616", "1.8446744073709552e+19"),
            ("1e2", "100.0"),
            ("1e15", "1000000000000000.0"),
            ("1e16", "1e+16"),
            ("1.5", "1.5"),
            ("0.0001", "0.0001"),
            ("0.00001", "0.00001"),
            ("1.5e-7", "1.5e-7"),
            ("5e-324", "5e-324"),
            // Exact parsing (float_roundtrip): without it this reads as ...69.
            ("123456789012345.67", "123456789012345.67"),
            // The fewest digits, where ryu - and PostgreSQL's float output -
            // give a longer form.
            ("2e23", "2e+23"),
            ("1e23", "1e+23"),
            ("2879208991438367700", "2879208991438367700"),
            ("2.8792089914383677e18", "2.879208991438368e+18"),
            // A power of two, whose shortest form lies in the wider gap above.
            ("7.1202363472230444e-307", "7.120236347223045e-307"),
        ] {
            let value: serde_json::Value = serde_json::from_str(literal).unwrap();
            assert_eq!(
                json_scalar_to_string(&value).as_deref(),
                Some(text),
                "{literal}"
            );
        }
    }
}
