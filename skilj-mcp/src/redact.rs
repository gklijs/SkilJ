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
/// marker of its own rather than as text. A payload that parses as JSON
/// but isn't an object is shown as a marker when there are declared
/// sensitive/private fields - a declared leaf cannot resolve on a
/// non-object payload, so its value might be the whole payload in a
/// different shape (SEC-04, docs/architecture.md §273). The same
/// fail-closed marker is returned when a declared nested path's outer
/// segment exists in the payload object but is itself not an object, for
/// the same reason. With no declared fields, a non-object payload is
/// returned as-is: there is nothing to redact.
pub fn redact_payload(
    payload: &str,
    sensitive: &[SensitiveField],
    private: &[PrivateField],
) -> Value {
    let Ok(mut parsed) = serde_json::from_str::<Value>(payload) else {
        return Value::String("[redacted: a payload that isn't JSON]".to_string());
    };
    if !parsed.is_object() {
        // A non-object payload with declared sensitive/private fields cannot
        // have its leaves resolved: the declared path is a no-op and the
        // value (the whole payload) might be the sensitive data in a
        // different shape. Fail closed (SEC-04). With no declared fields,
        // there is nothing to redact, so the payload is returned as-is.
        if !sensitive.is_empty() || !private.is_empty() {
            return Value::String("[redacted: a payload that isn't a JSON object]".to_string());
        }
        return parsed;
    }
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
        } else if outer_is_non_object(&parsed, field) {
            return Value::String(
                "[redacted: a payload whose declared field could not be resolved]".to_string(),
            );
        }
    }
    parsed
}

/// Whether `field` is a nested path `outer.inner` whose `outer` segment
/// holds a value that is neither an object nor null, so the declared leaf
/// cannot resolve although the data may be there in another shape. The
/// same rule as skilj-core's `payload_json::payload_outer_is_non_object`,
/// kept private here so skilj-core's public surface doesn't grow.
fn outer_is_non_object(payload: &Value, field: &str) -> bool {
    let Some((outer, _)) = field.split_once('.') else {
        return false;
    };
    matches!(payload.get(outer), Some(v) if !v.is_object() && !v.is_null())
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

    #[test]
    fn a_non_object_payload_with_declared_fields_is_not_shown() {
        let sensitive = vec![SensitiveField::new("email", "customer", "customer_id")];
        for payload in ["\"a@x.com\"", "42", "true", "[\"a@x.com\"]"] {
            let redacted = redact_payload(payload, &sensitive, &[]);
            assert!(
                !redacted.to_string().contains("a@x.com"),
                "payload {payload} leaked: {redacted}"
            );
            assert_eq!(
                redacted,
                Value::String("[redacted: a payload that isn't a JSON object]".to_string())
            );
        }
    }

    #[test]
    fn a_non_object_payload_with_declared_private_fields_is_not_shown() {
        for payload in ["\"secret note\"", "42", "true", "[\"secret\"]"] {
            let redacted = redact_payload(payload, &[], &[private("note")]);
            assert!(
                !redacted.to_string().contains("secret"),
                "payload {payload} leaked: {redacted}"
            );
        }
    }

    #[test]
    fn a_non_object_payload_without_declared_fields_is_shown() {
        assert_eq!(
            redact_payload("\"plain data\"", &[], &[]),
            Value::String("plain data".to_string())
        );
        assert_eq!(redact_payload("42", &[], &[]), json!(42));
    }

    #[test]
    fn a_nested_path_whose_outer_is_not_an_object_fails_closed() {
        let sensitive = vec![SensitiveField::new(
            "address.street",
            "customer",
            "customer_id",
        )];
        let private_fields = vec![private("address.city")];

        // `address` is a string, not an object with `street`/`city`.
        let payload = json!({ "address": "Main 1", "customer_id": "c1" }).to_string();
        let redacted = redact_payload(&payload, &sensitive, &[]);
        assert!(
            !redacted.to_string().contains("Main 1"),
            "sensitive nested outer leaked: {redacted}"
        );
        assert_eq!(
            redacted,
            Value::String(
                "[redacted: a payload whose declared field could not be resolved]".to_string()
            )
        );

        let redacted = redact_payload(&payload, &[], &private_fields);
        assert!(
            !redacted.to_string().contains("Main 1"),
            "private nested outer leaked: {redacted}"
        );
        assert_eq!(
            redacted,
            Value::String(
                "[redacted: a payload whose declared field could not be resolved]".to_string()
            )
        );
    }

    #[test]
    fn an_absent_nested_outer_is_not_a_failure() {
        // `address` is absent entirely - nothing to redact, no mismatch.
        let sensitive = vec![SensitiveField::new(
            "address.street",
            "customer",
            "customer_id",
        )];
        let payload = json!({ "customer_id": "c1", "other": "kept" }).to_string();
        let redacted = redact_payload(&payload, &sensitive, &[]);
        assert_eq!(redacted, json!({ "customer_id": "c1", "other": "kept" }));
    }
}
