//! What a tool shows of a payload (docs/architecture.md §262): every
//! declared sensitive field leaf as [`SENSITIVE_MARKER`] and every private
//! one as [`PRIVATE_MARKER`] - never the ciphertext a stored sensitive field
//! holds, never the plaintext a private field is stored in, and never a
//! decrypted value: no tool that reads a payload is given a key provider.
//! Blob references
//! stay as stored: they are metadata, as the inspector shows them.

use serde_json::Value;
use skilj_core::shared::{PrivateField, SensitiveField};

/// What a sensitive field's value is shown as.
pub const SENSITIVE_MARKER: &str = "[redacted: sensitive]";

/// What a private field's value is shown as.
pub const PRIVATE_MARKER: &str = "[redacted: private]";

/// `payload`, parsed, with each of `sensitive` and `private`'s fields that
/// holds a value replaced by its marker. A field the payload leaves out, or
/// holds `null` in, stays so. A payload that isn't JSON is shown as a
/// marker of its own rather than as text.
pub fn redact_payload(
    payload: &str,
    sensitive: &[SensitiveField],
    private: &[PrivateField],
) -> Value {
    let Ok(mut parsed) = serde_json::from_str::<Value>(payload) else {
        return Value::String("[redacted: a payload that isn't JSON]".to_string());
    };
    let fields = sensitive
        .iter()
        .map(|field| (field.field.as_str(), SENSITIVE_MARKER))
        .chain(
            private
                .iter()
                .map(|field| (field.field.as_str(), PRIVATE_MARKER)),
        );
    for (field, marker) in fields {
        if let Some(slot) = skilj_core::event_store::payload_field_value_mut(&mut parsed, field) {
            if !slot.is_null() {
                *slot = Value::String(marker.to_string());
            }
        }
    }
    parsed
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;
    use skilj_core::shared::PrivateFieldKind;

    fn private(field: &str) -> PrivateField {
        PrivateField {
            field: field.to_string(),
            kind: PrivateFieldKind::Own,
            capability: None,
            addressee_field: None,
        }
    }

    #[test]
    fn nested_and_top_level_leaves_get_their_markers() {
        let payload = json!({
            "email": "ciphertext-of-the-email",
            "customer_id": "c1",
            "address": { "street": "Main 1", "city": "Utrecht" },
            "note": "plain private note",
            "absent_is_kept": null,
            "blob": { "$blob": "abc" }
        })
        .to_string();
        let redacted = redact_payload(
            &payload,
            &[
                SensitiveField::new("email", "customer", "customer_id"),
                SensitiveField::new("address.street", "customer", "customer_id"),
                SensitiveField::new("absent_is_kept", "customer", "customer_id"),
                SensitiveField::new("missing", "customer", "customer_id"),
            ],
            &[private("note"), private("address.city")],
        );
        assert_eq!(
            redacted,
            json!({
                "email": SENSITIVE_MARKER,
                "customer_id": "c1",
                "address": { "street": SENSITIVE_MARKER, "city": PRIVATE_MARKER },
                "note": PRIVATE_MARKER,
                "absent_is_kept": null,
                "blob": { "$blob": "abc" }
            })
        );
        let text = redacted.to_string();
        for secret in [
            "ciphertext-of-the-email",
            "Main 1",
            "Utrecht",
            "plain private note",
        ] {
            assert!(!text.contains(secret), "{text}");
        }
    }

    #[test]
    fn a_payload_that_is_not_json_is_not_shown() {
        let redacted = redact_payload("not json: secret", &[], &[]);
        assert!(!redacted.to_string().contains("secret"));
    }
}
