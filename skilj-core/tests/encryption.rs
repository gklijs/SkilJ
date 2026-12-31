//! Tests for `skilj_core::encryption` and the newly-real branches of
//! `event_store::protect_sensitive_fields`/`sensitive_field_subjects`/
//! `render_event`/`render_command` (§SubjectErasure - see the plan at
//! `/home/gklijs/.claude/plans/serene-puzzling-pinwheel.md`). Pure logic
//! only, no DB - `skilj-core/tests/persistence.rs` covers the
//! `encryption_keys` table round-trip, `skilj/tests/subject_erasure.rs`
//! the real end-to-end GraphQL path.
#![expect(
    clippy::unwrap_used,
    reason = "integration test helpers; allow-unwrap-in-tests skips only #[test] fns and #[cfg(test)] modules"
)]

use jiff::Timestamp;
use skilj_core::access_control::{AccessLevel, Role, RoleAccessMapping, RoleStatus};
use skilj_core::bootstrap::ContextCreator;
use skilj_core::encryption::{
    self, EncryptionMasterKey, KeyFileProvider, KeyProvider, WrappedDataKey,
};
use skilj_core::error::SkiljRejection;
use skilj_core::event_store::{
    self, BoundedContext, BoundedContextStatus, Command, CommandType, EncryptionKey,
    EncryptionKeyStatus, Event, EventOrigin, EventType,
};
use skilj_core::shared::{Metadata, SensitiveField};

fn master_key(seed: u8) -> EncryptionMasterKey {
    EncryptionMasterKey::from_bytes([seed; 32])
}

fn bounded_context() -> BoundedContext {
    BoundedContext {
        name: "banking".into(),
        status: BoundedContextStatus::Active,
        created_at: Timestamp::now(),
        created_by: ContextCreator::SystemCreator,
        template: None,
    }
}

// --- skilj_core::encryption, in isolation ---

#[test]
fn generate_and_wrap_then_unwrap_recovers_the_same_data_key() {
    let master = master_key(1);
    let (data_key, wrapped, nonce) = encryption::generate_and_wrap_data_key(&master);
    let unwrapped = encryption::unwrap_data_key(&master, &wrapped, &nonce).unwrap();

    // `DataKey` has no `PartialEq`/`Debug` by design - proven equal
    // indirectly, by encrypting under one and decrypting under the other.
    let ciphertext = encryption::encrypt_leaf(&data_key, "hello");
    let plaintext = encryption::decrypt_leaf(&unwrapped, &ciphertext).unwrap();
    assert_eq!(plaintext, "hello");
}

#[test]
fn unwrap_data_key_fails_under_the_wrong_master_key() {
    let master = master_key(1);
    let other = master_key(2);
    let (_data_key, wrapped, nonce) = encryption::generate_and_wrap_data_key(&master);

    // `DataKey` deliberately has no `Debug` impl, so `Result::unwrap_err`
    // (which requires the `Ok` side to be `Debug`) can't be used here.
    match encryption::unwrap_data_key(&other, &wrapped, &nonce) {
        Err(e) => assert_eq!(e.to_string(), encryption::Error::DecryptFailed.to_string()),
        Ok(_) => panic!("unwrapping under the wrong master key must fail"),
    }
}

#[test]
fn encrypt_leaf_round_trips_through_decrypt_leaf() {
    let master = master_key(3);
    let (data_key, _, _) = encryption::generate_and_wrap_data_key(&master);

    let ciphertext = encryption::encrypt_leaf(&data_key, "secret-value");
    assert_ne!(ciphertext, "secret-value");
    let plaintext = encryption::decrypt_leaf(&data_key, &ciphertext).unwrap();
    assert_eq!(plaintext, "secret-value");
}

#[test]
fn encrypt_leaf_never_produces_the_same_ciphertext_twice() {
    // A fresh random nonce every call - the same plaintext under the same
    // key must still differ ciphertext-to-ciphertext.
    let master = master_key(4);
    let (data_key, _, _) = encryption::generate_and_wrap_data_key(&master);
    let a = encryption::encrypt_leaf(&data_key, "same-value");
    let b = encryption::encrypt_leaf(&data_key, "same-value");
    assert_ne!(a, b);
}

#[test]
fn decrypt_leaf_fails_on_tampered_ciphertext() {
    let master = master_key(5);
    let (data_key, _, _) = encryption::generate_and_wrap_data_key(&master);
    let mut ciphertext = encryption::encrypt_leaf(&data_key, "secret");
    ciphertext.push('A'); // corrupts the base64/AEAD tag
    assert!(encryption::decrypt_leaf(&data_key, &ciphertext).is_err());
}

// --- event_store::sensitive_field_subjects ---

#[test]
fn sensitive_field_subjects_finds_every_distinct_subject_once() {
    let sensitive_fields = vec![
        SensitiveField {
            field: "email".into(),
            subject_key: "user".into(),
            subject_field: "user_id".into(),
        },
        SensitiveField {
            field: "ssn".into(),
            subject_key: "user".into(),
            subject_field: "user_id".into(),
        },
    ];
    let payload = r#"{"email":"a@b.com","ssn":"123-45-6789","user_id":"42"}"#;

    let subjects = event_store::sensitive_field_subjects(&sensitive_fields, payload);
    assert_eq!(subjects, vec![("user".to_string(), "42".to_string())]);
}

#[test]
fn sensitive_field_subjects_is_empty_when_the_subject_field_is_absent() {
    let sensitive_fields = vec![SensitiveField {
        field: "email".into(),
        subject_key: "user".into(),
        subject_field: "user_id".into(),
    }];
    let payload = r#"{"email":"a@b.com"}"#;

    assert!(event_store::sensitive_field_subjects(&sensitive_fields, payload).is_empty());
}

// --- event_store::protect_sensitive_fields, the real non-empty branch ---

#[test]
fn protect_sensitive_fields_encrypts_the_declared_leaf_and_leaves_the_rest_untouched() {
    let master = master_key(6);
    let (data_key, _, _) = encryption::generate_and_wrap_data_key(&master);
    let key = EncryptionKey {
        bounded_context: bounded_context(),
        subject_key: "user".into(),
        subject_value: "42".into(),
        status: EncryptionKeyStatus::Active,
        created_at: Timestamp::now(),
        destroyed_at: None,
    };

    let sensitive_fields = vec![SensitiveField {
        field: "email".into(),
        subject_key: "user".into(),
        subject_field: "user_id".into(),
    }];
    let payload = r#"{"email":"person@example.com","user_id":"42","other":"unchanged"}"#;

    let protected = event_store::protect_sensitive_fields(&sensitive_fields, payload, |sk, sv| {
        assert_eq!(sk, "user");
        assert_eq!(sv, "42");
        (key.clone(), data_key.clone())
    });

    assert_eq!(protected.encryption_keys, vec![key]);
    let parsed: serde_json::Value = serde_json::from_str(&protected.payload).unwrap();
    assert_eq!(parsed["other"], "unchanged");
    assert_eq!(parsed["user_id"], "42"); // subject_field itself is read, never encrypted
    let ciphertext = parsed["email"].as_str().unwrap();
    assert_ne!(ciphertext, "person@example.com");
    assert_eq!(
        encryption::decrypt_leaf(&data_key, ciphertext).unwrap(),
        "person@example.com"
    );
    let revealed =
        event_store::reveal_sensitive_fields(&sensitive_fields, &protected.payload, |sk, sv| {
            assert_eq!(sk, "user");
            assert_eq!(sv, "42");
            Some(data_key.clone())
        })
        .unwrap();
    assert_eq!(
        serde_json::from_str::<serde_json::Value>(&revealed).unwrap(),
        serde_json::from_str::<serde_json::Value>(payload).unwrap()
    );
}

#[test]
fn protect_sensitive_fields_is_a_no_op_when_sensitive_fields_is_empty() {
    let protected = event_store::protect_sensitive_fields(&[], r#"{"a":1}"#, |_, _| {
        panic!("resolve_key must never be called when sensitive_fields is empty")
    });
    assert_eq!(protected.payload, r#"{"a":1}"#);
    assert!(protected.encryption_keys.is_empty());
}

#[test]
fn sensitive_field_result_apis_reject_malformed_json_before_resolving_keys() {
    let fields = [SensitiveField {
        field: "email".into(),
        subject_key: "user".into(),
        subject_field: "user_id".into(),
    }];
    for payload in ["", "not json", r#"{"email":"secret","user_id":"42""#] {
        let protect_error = event_store::try_protect_sensitive_fields(&fields, payload, |_, _| {
            panic!("invalid JSON must be rejected before resolving keys")
        })
        .unwrap_err();
        let reveal_error = event_store::reveal_sensitive_fields(&fields, payload, |_, _| {
            panic!("invalid JSON must be rejected before resolving keys")
        })
        .unwrap_err();
        for error in [protect_error, reveal_error] {
            assert!(matches!(
                error,
                skilj_core::error::Error::EventStore(event_store::Error::PayloadDecodeFailed(_))
            ));
            assert_eq!(error.code(), "payload_decode_failed");
        }
        let protected = event_store::protect_sensitive_fields(&fields, payload, |_, _| {
            panic!("invalid JSON must be rejected before resolving keys")
        });
        assert_eq!(protected.payload, "null");
        assert!(protected.encryption_keys.is_empty());
    }
}

#[test]
fn sensitive_field_result_apis_preserve_the_empty_declaration_no_op() {
    let payload = "not json";
    let protected = event_store::try_protect_sensitive_fields(&[], payload, |_, _| {
        panic!("empty declarations must not resolve keys")
    })
    .unwrap();
    assert_eq!(protected.payload, payload);
    assert!(protected.encryption_keys.is_empty());
    assert_eq!(
        event_store::reveal_sensitive_fields(&[], payload, |_, _| {
            panic!("empty declarations must not resolve keys")
        })
        .unwrap(),
        payload
    );
}

#[test]
fn try_protect_sensitive_fields_refuses_a_sensitive_value_without_its_subject() {
    let sensitive_fields = vec![SensitiveField {
        field: "email".into(),
        subject_key: "user".into(),
        subject_field: "user_id".into(),
    }];
    // The sensitive leaf is present; the subject field it would be keyed
    // by is not.
    let payload = r#"{"email":"person@example.com","other":"unchanged"}"#;

    let err = event_store::try_protect_sensitive_fields(&sensitive_fields, payload, |_, _| {
        panic!("resolve_key must never be called without a subject")
    })
    .unwrap_err();

    assert_eq!(
        err.code(),
        event_store::Error::SensitiveFieldWithoutSubject.code()
    );
}

#[test]
fn protect_sensitive_fields_fails_closed_when_a_sensitive_value_has_no_subject() {
    let sensitive_fields = vec![SensitiveField {
        field: "email".into(),
        subject_key: "user".into(),
        subject_field: "user_id".into(),
    }];
    let payload = r#"{"email":"person@example.com","other":"unchanged"}"#;

    let protected = event_store::protect_sensitive_fields(&sensitive_fields, payload, |_, _| {
        panic!("resolve_key must never be called without a subject")
    });

    let parsed: serde_json::Value = serde_json::from_str(&protected.payload).unwrap();
    assert_eq!(parsed["email"], serde_json::Value::Null);
    assert_eq!(parsed["other"], "unchanged");
    assert!(protected.encryption_keys.is_empty());
}

#[test]
fn try_protect_sensitive_fields_skips_a_declared_field_that_is_absent() {
    let sensitive_fields = vec![SensitiveField {
        field: "email".into(),
        subject_key: "user".into(),
        subject_field: "user_id".into(),
    }];
    let payload = r#"{"other":"unchanged"}"#;

    let protected =
        event_store::try_protect_sensitive_fields(&sensitive_fields, payload, |_, _| {
            panic!("resolve_key must never be called for an absent field")
        })
        .unwrap();

    assert_eq!(protected.payload, payload);
    assert!(protected.encryption_keys.is_empty());
}

#[test]
fn try_protect_sensitive_fields_refuses_a_non_object_payload() {
    let sensitive_fields = vec![SensitiveField {
        field: "email".into(),
        subject_key: "user".into(),
        subject_field: "user_id".into(),
    }];
    for payload in ["\"a@x.com\"", "42", "true", "[\"a@x.com\"]"] {
        let err = event_store::try_protect_sensitive_fields(&sensitive_fields, payload, |_, _| {
            panic!("resolve_key must never be called for a non-object payload")
        })
        .unwrap_err();
        assert_eq!(
            err.code(),
            event_store::Error::SensitiveFieldUnresolvable.code()
        );
    }
}

#[test]
fn try_protect_sensitive_fields_refuses_a_nested_path_whose_outer_is_not_an_object() {
    let sensitive_fields = vec![SensitiveField {
        field: "address.street".into(),
        subject_key: "user".into(),
        subject_field: "user_id".into(),
    }];
    // `address` is a string, not an object with `street`.
    let payload = r#"{"address":"Main 1","user_id":"u1"}"#;
    let err = event_store::try_protect_sensitive_fields(&sensitive_fields, payload, |_, _| {
        panic!("resolve_key must never be called when the nested outer is not an object")
    })
    .unwrap_err();
    assert_eq!(
        err.code(),
        event_store::Error::SensitiveFieldUnresolvable.code()
    );
}

#[test]
fn protect_sensitive_fields_fails_closed_for_a_non_object_payload() {
    let sensitive_fields = vec![SensitiveField {
        field: "email".into(),
        subject_key: "user".into(),
        subject_field: "user_id".into(),
    }];
    let protected =
        event_store::protect_sensitive_fields(&sensitive_fields, "\"a@x.com\"", |_, _| {
            panic!("resolve_key must never be called for a non-object payload")
        });
    assert_eq!(protected.payload, "null");
    assert!(protected.encryption_keys.is_empty());
}

#[test]
fn protect_sensitive_fields_fails_closed_for_a_nested_outer_that_is_not_an_object() {
    let sensitive_fields = vec![SensitiveField {
        field: "address.street".into(),
        subject_key: "user".into(),
        subject_field: "user_id".into(),
    }];
    let payload = r#"{"address":"Main 1","user_id":"u1"}"#;
    let protected = event_store::protect_sensitive_fields(&sensitive_fields, payload, |_, _| {
        panic!("resolve_key must never be called when the nested outer is not an object")
    });
    assert_eq!(protected.payload, "null");
    assert!(protected.encryption_keys.is_empty());
}

// --- render_event/render_command: the previously-panicking branch ---

fn event_type_with_sensitive_field() -> EventType {
    EventType {
        bounded_context: bounded_context(),
        name: "AccountOpened".into(),
        schema: r#"{"properties":{"email":{"type":"string"},"user_id":{"type":"string"}}}"#.into(),
        schema_version: 1,
        tag_mappings: Vec::new(),
        owner_tag_key: None,
        sensitive_fields: vec![SensitiveField {
            field: "email".into(),
            subject_key: "user".into(),
            subject_field: "user_id".into(),
        }],
        private_fields: Vec::new(),
        blob_fields: Vec::new(),
        external_creation_allowed: false,
        direct_creation_allowed: true,
        system_triggered_allowed: false,
        system_triggered_schedule: None,
        missed_occurrence_policy: None,
        schedule_position: None,
        last_fired_at: None,
        event_read_allowed: true,
    }
}

/// `can_read_sensitive`/`external_subject` are the two-grant test's own
/// two independent inputs - every test below picks them deliberately to
/// land on one specific branch (neither/either/both), rather than one
/// fixed fixture reused everywhere.
fn access_mapping(can_read_sensitive: bool, external_subject: &str) -> RoleAccessMapping {
    RoleAccessMapping {
        role: Role {
            identity_subject_key: None,
            id: "role-1".into(),
            external_subject: external_subject.into(),
            name: "Reader".into(),
            superadmin: false,
            status: RoleStatus::Active,
            created_at: Timestamp::now(),
            revoked_at: None,
        },
        bounded_context: bounded_context(),
        level: AccessLevel::Read,
        can_read_sensitive,
        scope: None,
        capabilities: Default::default(),
        delegable: Default::default(),
        status: RoleStatus::Active,
        created_at: Timestamp::now(),
        revoked_at: None,
    }
}

fn event_with_payload(payload: &str) -> Event {
    Event {
        bounded_context: bounded_context(),
        event_type: event_type_with_sensitive_field(),
        payload: payload.into(),
        metadata: Metadata {
            r#type: "AccountOpened".into(),
            version: 1,
            client_id: "someone".into(),
            created_at: Timestamp::now(),
            correlation_id: None,
            causation_id: None,
        },
        sequence: 0,
        tags: Vec::new(),
        encryption_keys: Vec::new(),
        origin: EventOrigin::DirectlyCreated,
    }
}

/// `subject_field` (`user_id`) is always `"42"` throughout this file's
/// fixtures - real ciphertext for the declared `email` sensitive field,
/// produced via the real `protect_sensitive_fields`, not a fake string -
/// so decrypting it back is a genuine round trip, not just "did the
/// function run."
fn event_with_real_ciphertext(data_key: &encryption::DataKey) -> Event {
    let ciphertext = encryption::encrypt_leaf(data_key, "person@example.com");
    event_with_payload(&format!(r#"{{"email":"{ciphertext}","user_id":"42"}}"#))
}

fn command_type_with_sensitive_field() -> CommandType {
    CommandType {
        bounded_context: bounded_context(),
        name: "OpenAccount".into(),
        schema: r#"{"properties":{"email":{"type":"string"},"user_id":{"type":"string"}}}"#.into(),
        schema_version: 1,
        tag_mappings: Vec::new(),
        owner_tag_key: None,
        sensitive_fields: vec![SensitiveField {
            field: "email".into(),
            subject_key: "user".into(),
            subject_field: "user_id".into(),
        }],
        private_fields: Vec::new(),
        blob_fields: Vec::new(),
        rest_trigger_allowed: false,
    }
}

fn command_with_real_ciphertext(data_key: &encryption::DataKey) -> Command {
    let ciphertext = encryption::encrypt_leaf(data_key, "person@example.com");
    Command {
        id: "cmd-1".into(),
        bounded_context: bounded_context(),
        command_type: command_type_with_sensitive_field(),
        payload: format!(r#"{{"email":"{ciphertext}","user_id":"42"}}"#),
        metadata: Metadata {
            r#type: "OpenAccount".into(),
            version: 1,
            client_id: "someone".into(),
            created_at: Timestamp::now(),
            correlation_id: None,
            causation_id: None,
        },
        encryption_keys: Vec::new(),
        consistency_tags: Vec::new(),
        consistency_query: Vec::new(),
        consistency_boundary: None,
    }
}

// --- event_store::sensitive_field_is_granted ---

#[test]
fn sensitive_field_is_granted_via_can_read_sensitive() {
    let mapping = access_mapping(true, "unrelated-subject");
    assert!(event_store::sensitive_field_is_granted(
        &mapping, "user", "42"
    ));
}

#[test]
fn sensitive_field_is_granted_via_matching_external_subject() {
    let mapping = access_mapping(false, "42");
    assert!(event_store::sensitive_field_is_granted(
        &mapping, "user", "42"
    ));
}

#[test]
fn sensitive_field_is_not_granted_with_neither() {
    let mapping = access_mapping(false, "someone-else");
    assert!(!event_store::sensitive_field_is_granted(
        &mapping, "user", "42"
    ));
}

/// Audit 2026-11-30: a role that says what kind of data subject its
/// identity is reads only that kind's fields, even where another kind of
/// subject shares its value.
#[test]
fn sensitive_field_is_granted_only_for_the_roles_identity_subject_key() {
    let mut mapping = access_mapping(false, "42");
    mapping.role.identity_subject_key = Some("user".into());
    assert!(event_store::sensitive_field_is_granted(
        &mapping, "user", "42"
    ));
    assert!(!event_store::sensitive_field_is_granted(
        &mapping, "order", "42"
    ));
    // Without one, the value alone decides, as before.
    mapping.role.identity_subject_key = None;
    assert!(event_store::sensitive_field_is_granted(
        &mapping, "order", "42"
    ));
    // `can_read_sensitive` reads every kind.
    let mut reader = access_mapping(true, "unrelated-subject");
    reader.role.identity_subject_key = Some("user".into());
    assert!(event_store::sensitive_field_is_granted(
        &reader, "order", "42"
    ));
}

// --- render_event/render_command: the previously-panicking branch, and
// now the real decrypt branch ---

/// The exact condition that used to panic: `render_event` called against
/// an `Event` whose type has a real, non-empty `sensitive_fields` - now
/// that `protect_sensitive_fields` actually produces one, this is
/// reachable in practice, not just in principle. Neither grant applies
/// here, so `resolve_data_key` must never be called - "left as stored
/// ciphertext, never decrypted and then redacted afterwards" per the
/// spec's own repeated wording.
#[test]
fn render_event_leaves_ciphertext_untouched_with_neither_grant() {
    let event = event_with_payload(r#"{"email":"ZmFrZS1jaXBoZXJ0ZXh0","user_id":"42"}"#);
    let mapping = access_mapping(false, "someone-else");

    let rendered = event_store::render_event(&event, &mapping, &|_, _| unreachable!(), &[]);
    assert_eq!(rendered, event.payload);
}

/// Grant (a): `can_read_sensitive = true` decrypts, regardless of who the
/// caller is.
#[test]
fn render_event_decrypts_under_can_read_sensitive() {
    let master = master_key(7);
    let (data_key, _, _) = encryption::generate_and_wrap_data_key(&master);
    let event = event_with_real_ciphertext(&data_key);
    let mapping = access_mapping(true, "not-the-subject");

    let rendered = event_store::render_event(
        &event,
        &mapping,
        &|sk, sv| {
            assert_eq!((sk, sv), ("user", "42"));
            Some(data_key.clone())
        },
        &[],
    );

    let parsed: serde_json::Value = serde_json::from_str(&rendered).unwrap();
    assert_eq!(parsed["email"], "person@example.com");
    assert_eq!(parsed["user_id"], "42");
}

/// Grant (b): the caller's own verified identity matching the field's
/// subject decrypts, with no `can_read_sensitive` at all - "a caller
/// reading their own data needs no separate grant."
#[test]
fn render_event_decrypts_under_matching_external_subject() {
    let master = master_key(8);
    let (data_key, _, _) = encryption::generate_and_wrap_data_key(&master);
    let event = event_with_real_ciphertext(&data_key);
    let mapping = access_mapping(false, "42");

    let rendered = event_store::render_event(&event, &mapping, &|_, _| Some(data_key.clone()), &[]);

    let parsed: serde_json::Value = serde_json::from_str(&rendered).unwrap();
    assert_eq!(parsed["email"], "person@example.com");
}

/// A granted caller whose `resolve_data_key` returns `None` (no active
/// key - destroyed by `ForgetSubject`, or never provisioned) still sees
/// ciphertext, not a panic or an error - correct crypto-shredding
/// behaviour, no special-casing needed.
#[test]
fn render_event_leaves_ciphertext_when_granted_but_no_active_key() {
    let master = master_key(9);
    let (data_key, _, _) = encryption::generate_and_wrap_data_key(&master);
    let event = event_with_real_ciphertext(&data_key);
    let mapping = access_mapping(true, "not-the-subject");

    let rendered = event_store::render_event(&event, &mapping, &|_, _| None, &[]);
    assert_eq!(rendered, event.payload);
}

/// A granted caller against a leaf that was never actually ciphertext -
/// the spec's own acknowledged "empty `encryption_keys` for a type that
/// now declares `sensitive_fields`" historical row. `decrypt_leaf` fails
/// (not valid base64/AEAD), and that failure is left untouched, not a
/// panic - one fallback covers both this and the destroyed-key case
/// above with no separate flag.
#[test]
fn render_event_leaves_a_historical_plaintext_leaf_untouched_even_when_granted() {
    let master = master_key(10);
    let (data_key, _, _) = encryption::generate_and_wrap_data_key(&master);
    let event = event_with_payload(r#"{"email":"person@example.com","user_id":"42"}"#);
    let mapping = access_mapping(true, "not-the-subject");

    let rendered = event_store::render_event(&event, &mapping, &|_, _| Some(data_key.clone()), &[]);
    assert_eq!(rendered, event.payload);
}

/// `render_command` shares the identical decrypt logic - one positive
/// test confirming the wiring on the `Command` side too, not just
/// `Event`.
#[test]
fn render_command_decrypts_under_can_read_sensitive() {
    let master = master_key(11);
    let (data_key, _, _) = encryption::generate_and_wrap_data_key(&master);
    let command = command_with_real_ciphertext(&data_key);
    let mapping = access_mapping(true, "not-the-subject");

    let rendered =
        event_store::render_command(&command, &mapping, &|_, _| Some(data_key.clone()), &[]);

    let parsed: serde_json::Value = serde_json::from_str(&rendered).unwrap();
    assert_eq!(parsed["email"], "person@example.com");
}

// --- encryption::decrypt_ciphertext_leaves: automatic Projection
// decrypt-on-read, no `Projection.sensitive_fields` declaration at all
// (§9's own "read_projection's own decrypt-on-read" pass) ---

#[test]
fn decrypt_ciphertext_leaves_decrypts_a_top_level_string_leaf() {
    let master = master_key(12);
    let (data_key, _, _) = encryption::generate_and_wrap_data_key(&master);
    let ciphertext = encryption::encrypt_leaf(&data_key, "person@example.com");
    let mut value = serde_json::json!({ "email": ciphertext, "total": 42 });

    encryption::decrypt_ciphertext_leaves(&mut value, &[data_key]);

    assert_eq!(value["email"], "person@example.com");
    assert_eq!(value["total"], 42); // never a decrypt candidate - not a string
}

#[test]
fn decrypt_ciphertext_leaves_decrypts_a_leaf_nested_inside_an_object() {
    let master = master_key(13);
    let (data_key, _, _) = encryption::generate_and_wrap_data_key(&master);
    let ciphertext = encryption::encrypt_leaf(&data_key, "555-1234");
    let mut value = serde_json::json!({ "contact": { "phone": ciphertext, "note": "unchanged" } });

    encryption::decrypt_ciphertext_leaves(&mut value, &[data_key]);

    assert_eq!(value["contact"]["phone"], "555-1234");
    assert_eq!(value["contact"]["note"], "unchanged");
}

#[test]
fn decrypt_ciphertext_leaves_decrypts_leaves_nested_inside_a_list_of_objects() {
    let master = master_key(14);
    let (data_key, _, _) = encryption::generate_and_wrap_data_key(&master);
    let a = encryption::encrypt_leaf(&data_key, "alice@example.com");
    let b = encryption::encrypt_leaf(&data_key, "bob@example.com");
    let mut value = serde_json::json!({
        "participants": [
            { "email": a },
            { "email": b, "grade": "A" },
        ]
    });

    encryption::decrypt_ciphertext_leaves(&mut value, &[data_key]);

    assert_eq!(value["participants"][0]["email"], "alice@example.com");
    assert_eq!(value["participants"][1]["email"], "bob@example.com");
    assert_eq!(value["participants"][1]["grade"], "A");
}

/// A leaf that isn't ciphertext under any candidate key - genuinely plain
/// data, or ciphertext for some other subject - is left completely
/// untouched, no panic.
#[test]
fn decrypt_ciphertext_leaves_leaves_a_non_matching_string_untouched() {
    let master = master_key(15);
    let (data_key, _, _) = encryption::generate_and_wrap_data_key(&master);
    let mut value = serde_json::json!({ "note": "just a plain string" });

    encryption::decrypt_ciphertext_leaves(&mut value, &[data_key]);

    assert_eq!(value["note"], "just a plain string");
}

/// The first candidate key that actually decrypts a leaf wins - a leaf
/// only ever matches the one key it was really encrypted under, the rest
/// are tried and fail harmlessly.
#[test]
fn decrypt_ciphertext_leaves_tries_every_candidate_key_until_one_matches() {
    let master = master_key(16);
    let (wrong_key, _, _) = encryption::generate_and_wrap_data_key(&master);
    let (right_key, _, _) = encryption::generate_and_wrap_data_key(&master);
    let ciphertext = encryption::encrypt_leaf(&right_key, "secret");
    let mut value = serde_json::json!({ "field": ciphertext });

    encryption::decrypt_ciphertext_leaves(&mut value, &[wrong_key, right_key]);

    assert_eq!(value["field"], "secret");
}

#[test]
fn decrypt_ciphertext_leaves_never_touches_non_string_leaves() {
    let master = master_key(17);
    let (data_key, _, _) = encryption::generate_and_wrap_data_key(&master);
    let mut value = serde_json::json!({ "count": 7, "active": true, "ratio": 1.5, "tag": null });

    encryption::decrypt_ciphertext_leaves(&mut value, &[data_key]);

    assert_eq!(value["count"], 7);
    assert_eq!(value["active"], true);
    assert_eq!(value["ratio"], 1.5);
    assert!(value["tag"].is_null());
}

// --- projections::read_projection ---

#[test]
fn read_projection_returns_state_verbatim_when_no_data_keys_were_resolved() {
    let state = skilj_core::projections::read_projection(r#"{"email":"ZmFrZQ=="}"#, &[]);
    assert_eq!(state, r#"{"email":"ZmFrZQ=="}"#);
}

#[test]
fn read_projection_decrypts_via_the_resolved_data_keys() {
    let master = master_key(18);
    let (data_key, _, _) = encryption::generate_and_wrap_data_key(&master);
    let ciphertext = encryption::encrypt_leaf(&data_key, "person@example.com");
    let state_json = format!(r#"{{"email":"{ciphertext}","total":3}}"#);

    let decrypted = skilj_core::projections::read_projection(&state_json, &[data_key]);

    let parsed: serde_json::Value = serde_json::from_str(&decrypted).unwrap();
    assert_eq!(parsed["email"], "person@example.com");
    assert_eq!(parsed["total"], 3);
}

#[test]
fn malformed_payloads_fail_closed_in_rendering_and_subject_extraction() {
    use skilj_core::shared::{PrivateField, PrivateFieldKind};
    for payload in ["", "not json", r#"{"email":"secret","user_id":"42""#] {
        let mut event = event_with_payload(payload);
        let fields = event.event_type.sensitive_fields.clone();
        assert_eq!(
            event_store::try_sensitive_field_subjects(&fields, payload)
                .unwrap_err()
                .code(),
            "payload_decode_failed"
        );
        assert!(event_store::sensitive_field_subjects(&fields, payload).is_empty());
        for sensitive in [true, false] {
            if !sensitive {
                event.event_type.sensitive_fields.clear();
                event.event_type.private_fields = vec![PrivateField {
                    field: "email".into(),
                    kind: PrivateFieldKind::Own,
                    capability: None,
                    addressee_field: None,
                }];
            }
            for granted in [true, false] {
                let mapping = access_mapping(granted, "42");
                let no_key = |_: &str, _: &str| -> Option<encryption::DataKey> {
                    panic!("malformed JSON must not resolve a key")
                };
                assert_eq!(
                    event_store::render_event(&event, &mapping, &no_key, &[]),
                    "null"
                );
                let would_be = event_store::WouldBeEvent {
                    event_type: event.event_type.clone(),
                    payload: payload.into(),
                    tags: Vec::new(),
                    client_id: "someone".into(),
                };
                assert_eq!(
                    event_store::render_would_be_event(&would_be, &mapping, &[]),
                    "null"
                );
                let mut command = command_with_real_ciphertext(
                    &encryption::generate_and_wrap_data_key(&master_key(1)).0,
                );
                command.payload = payload.into();
                command.command_type.sensitive_fields = event.event_type.sensitive_fields.clone();
                command.command_type.private_fields = event.event_type.private_fields.clone();
                assert_eq!(
                    event_store::render_command(&command, &mapping, &no_key, &[]),
                    "null"
                );
            }
            if !sensitive {
                assert_eq!(event_store::redact_private_fields(&event).payload, "null");
            }
        }
    }
    assert!(event_store::try_sensitive_field_subjects(&[], "not json")
        .unwrap()
        .is_empty());
    let fields = event_type_with_sensitive_field().sensitive_fields;
    assert_eq!(
        event_store::try_sensitive_field_subjects(&fields, r#"{"user_id":"42"}"#).unwrap(),
        vec![("user".into(), "42".into())]
    );
}

#[tokio::test]
async fn key_resolution_rejects_malformed_json_before_database_or_provider_access() {
    let pool = sqlx::PgPool::connect_lazy("postgres://localhost/unused").unwrap();
    let fields = event_type_with_sensitive_field().sensitive_fields;
    let error = skilj_core::db::resolve_encryption_keys(
        &pool,
        "banking",
        &fields,
        "not json",
        None,
        &mut Default::default(),
    )
    .await
    .unwrap_err();
    assert_eq!(error.code(), "payload_decode_failed");
    let error = skilj_core::db::resolve_data_keys_for_reading(
        &pool,
        "banking",
        &fields,
        "not json",
        &access_mapping(true, "42"),
        None,
        &mut Default::default(),
    )
    .await
    .unwrap_err();
    assert_eq!(error.code(), "payload_decode_failed");
}

// ---------------------------------------------------------------------
// Defense-in-depth: the in-place encryption loop snapshots subject
// values from the pre-mutation tree, so an aliased declaration (which
// the registration guard now rejects) cannot panic the write path
// even if a pre-existing type is in the database.
// ---------------------------------------------------------------------

/// The exact alias shape from the bug report: `note`'s `subject_field`
/// is `email`, which is also a sensitive `field` that precedes it in
/// declaration order. Before the fix, the encryption loop read `note`'s
/// subject from the already-encrypted `email` leaf, getting ciphertext
/// instead of the original plaintext, and the pre-resolved key lookup
/// panicked. The snapshot reads subjects from the pre-mutation tree,
/// so the lookup always hits.
#[test]
fn try_protect_sensitive_fields_does_not_panic_on_an_aliased_declaration() {
    let master = master_key(9);
    let (data_key, _, _) = encryption::generate_and_wrap_data_key(&master);
    let key_owner = EncryptionKey {
        bounded_context: bounded_context(),
        subject_key: "customer".into(),
        subject_value: "u1".into(),
        status: EncryptionKeyStatus::Active,
        created_at: Timestamp::now(),
        destroyed_at: None,
    };
    let key_email = EncryptionKey {
        subject_value: "alice@example.com".into(),
        ..key_owner.clone()
    };

    let sensitive_fields = vec![
        SensitiveField {
            field: "email".into(),
            subject_key: "customer".into(),
            subject_field: "owner_id".into(),
        },
        SensitiveField {
            field: "note".into(),
            subject_key: "customer".into(),
            subject_field: "email".into(), // aliases sf1.field
        },
    ];
    let payload = r#"{"email":"alice@example.com","note":"secret note","owner_id":"u1"}"#;

    // The pre-resolution pass collects ("customer","u1") for sf1 and
    // ("customer","alice@example.com") for sf2, both from the raw
    // pre-encryption payload. The snapshot ensures the encryption loop
    // asks for the same values, not ciphertext.
    let protected = event_store::try_protect_sensitive_fields(
        &sensitive_fields,
        payload,
        |subject_key, subject_value| {
            assert_eq!(subject_key, "customer");
            match subject_value {
                "u1" => (key_owner.clone(), data_key.clone()),
                "alice@example.com" => (key_email.clone(), data_key.clone()),
                other => panic!("unexpected subject_value: {other}"),
            }
        },
    )
    .unwrap();

    let parsed: serde_json::Value = serde_json::from_str(&protected.payload).unwrap();
    // Both sensitive leaves are now ciphertext, not plaintext.
    assert_ne!(parsed["email"].as_str().unwrap(), "alice@example.com");
    assert_ne!(parsed["note"].as_str().unwrap(), "secret note");
    // The non-sensitive subject field is untouched.
    assert_eq!(parsed["owner_id"], "u1");
}

/// The reversed alias order (`note` first, then `email`) used to write
/// without panicking but couldn't be read back. The snapshot fix keeps
/// the write path correct regardless of declaration order.
#[test]
fn try_protect_sensitive_fields_handles_aliased_declaration_in_reverse_order() {
    let master = master_key(10);
    let (data_key, _, _) = encryption::generate_and_wrap_data_key(&master);
    let key_owner = EncryptionKey {
        bounded_context: bounded_context(),
        subject_key: "customer".into(),
        subject_value: "u1".into(),
        status: EncryptionKeyStatus::Active,
        created_at: Timestamp::now(),
        destroyed_at: None,
    };
    let key_email = EncryptionKey {
        subject_value: "alice@example.com".into(),
        ..key_owner.clone()
    };

    let sensitive_fields = vec![
        SensitiveField {
            field: "note".into(),
            subject_key: "customer".into(),
            subject_field: "email".into(), // aliases sf2.field
        },
        SensitiveField {
            field: "email".into(),
            subject_key: "customer".into(),
            subject_field: "owner_id".into(),
        },
    ];
    let payload = r#"{"email":"alice@example.com","note":"secret note","owner_id":"u1"}"#;

    let protected = event_store::try_protect_sensitive_fields(
        &sensitive_fields,
        payload,
        |subject_key, subject_value| {
            assert_eq!(subject_key, "customer");
            match subject_value {
                "u1" => (key_owner.clone(), data_key.clone()),
                "alice@example.com" => (key_email.clone(), data_key.clone()),
                other => panic!("unexpected subject_value: {other}"),
            }
        },
    )
    .unwrap();

    let parsed: serde_json::Value = serde_json::from_str(&protected.payload).unwrap();
    assert_ne!(parsed["email"].as_str().unwrap(), "alice@example.com");
    assert_ne!(parsed["note"].as_str().unwrap(), "secret note");
    assert_eq!(parsed["owner_id"], "u1");
}

/// A valid multi-field declaration (no alias, no duplicate) still
/// encrypts correctly with the snapshot approach - no regression.
#[test]
fn try_protect_sensitive_fields_with_snapshot_encrypts_a_valid_multi_field_declaration() {
    let master = master_key(11);
    let (data_key, _, _) = encryption::generate_and_wrap_data_key(&master);
    let key = EncryptionKey {
        bounded_context: bounded_context(),
        subject_key: "user".into(),
        subject_value: "42".into(),
        status: EncryptionKeyStatus::Active,
        created_at: Timestamp::now(),
        destroyed_at: None,
    };

    let sensitive_fields = vec![
        SensitiveField {
            field: "email".into(),
            subject_key: "user".into(),
            subject_field: "user_id".into(),
        },
        SensitiveField {
            field: "ssn".into(),
            subject_key: "user".into(),
            subject_field: "user_id".into(),
        },
    ];
    let payload = r#"{"email":"a@b.com","ssn":"123-45-6789","user_id":"42"}"#;

    let protected = event_store::protect_sensitive_fields(&sensitive_fields, payload, |sk, sv| {
        assert_eq!(sk, "user");
        assert_eq!(sv, "42");
        (key.clone(), data_key.clone())
    });

    assert_eq!(protected.encryption_keys, vec![key]);
    let parsed: serde_json::Value = serde_json::from_str(&protected.payload).unwrap();
    assert_eq!(parsed["user_id"], "42");
    assert_ne!(parsed["email"].as_str().unwrap(), "a@b.com");
    assert_ne!(parsed["ssn"].as_str().unwrap(), "123-45-6789");
    assert_eq!(
        encryption::decrypt_leaf(&data_key, parsed["email"].as_str().unwrap()).unwrap(),
        "a@b.com"
    );
    assert_eq!(
        encryption::decrypt_leaf(&data_key, parsed["ssn"].as_str().unwrap()).unwrap(),
        "123-45-6789"
    );
}

// --- KeyFileProvider: malformed hex and version ceiling ---

struct TempKeyFile {
    dir: std::path::PathBuf,
    path: std::path::PathBuf,
}

impl TempKeyFile {
    fn write(contents: &str) -> Self {
        use std::sync::atomic::{AtomicU64, Ordering};
        static NEXT_ID: AtomicU64 = AtomicU64::new(0);
        let id = NEXT_ID.fetch_add(1, Ordering::Relaxed);
        let nanos = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|d| d.as_nanos())
            .unwrap_or(0);
        let dir = std::env::temp_dir().join(format!(
            "skilj-encryption-test-{}-{id}-{nanos}",
            std::process::id()
        ));
        std::fs::create_dir_all(&dir).unwrap();
        let path = dir.join("keys.json");
        std::fs::write(&path, contents).unwrap();
        Self { dir, path }
    }

    fn write_keyring(version: u32, key: &str) -> Self {
        let json = serde_json::json!({
            "versions": [{ "version": version, "key": key }],
            "min_decryption_version": version,
        });
        Self::write(&json.to_string())
    }
}

impl Drop for TempKeyFile {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.dir);
    }
}

#[tokio::test]
async fn key_file_provider_refuses_non_boundary_utf8_and_signed_hex_keys() {
    let utf8_start = format!("a€{}", "a".repeat(60));
    assert_eq!(utf8_start.len(), 64);
    let utf8_end = format!("{}a€", "a".repeat(60));
    assert_eq!(utf8_end.len(), 64);
    let plus_f = "+f".repeat(32);
    let minus_zero = "-0".repeat(32);
    let single_plus = format!("+f{}", "aa".repeat(31));
    let non_hex = "zz".repeat(32);
    let too_short = "aa".repeat(31);
    let too_long = "aa".repeat(33);
    let dummy_wrapped = WrappedDataKey {
        version: 1,
        ciphertext: vec![0u8; 32],
    };

    for (label, bad_hex) in [
        ("utf8 across byte 2", utf8_start.as_str()),
        ("utf8 across byte 62", utf8_end.as_str()),
        ("leading plus pairs", plus_f.as_str()),
        ("leading minus pairs", minus_zero.as_str()),
        ("single leading plus pair", single_plus.as_str()),
        ("non-hex ascii", non_hex.as_str()),
        ("62 hex chars", too_short.as_str()),
        ("66 hex chars", too_long.as_str()),
        ("empty key", ""),
    ] {
        let temp = TempKeyFile::write_keyring(1, bad_hex);
        let provider = KeyFileProvider::open(&temp.path).unwrap();

        let wrap_err = provider.wrap(&[0x42; 32]).await.unwrap_err();
        assert!(
            matches!(wrap_err, encryption::Error::ProviderRefused { .. }),
            "{label}: wrap returned {wrap_err:?}, expected ProviderRefused"
        );

        let unwrap_err = provider.unwrap(&dummy_wrapped).await.unwrap_err();
        assert!(
            matches!(unwrap_err, encryption::Error::ProviderRefused { .. }),
            "{label}: unwrap returned {unwrap_err:?}, expected ProviderRefused"
        );
    }

    // Valid 64-character mixed-case ASCII hex covering 0..=9, a..=f, and A..=F.
    let valid_hex = "0123456789abcdefABCDEF0123456789abcdefABCDEF0123456789abcdef0123";
    assert_eq!(valid_hex.len(), 64);
    let temp = TempKeyFile::write_keyring(1, valid_hex);
    let provider = KeyFileProvider::open(&temp.path).unwrap();
    let data_key = [0x5a; 32];
    let wrapped = provider.wrap(&data_key).await.unwrap();
    assert_eq!(wrapped.version, 1);
    assert_eq!(provider.unwrap(&wrapped).await.unwrap(), data_key);
}

#[tokio::test]
async fn key_file_provider_refuses_rotate_at_i32_max_and_u32_max() {
    let valid_hex = "0123456789abcdefABCDEF0123456789abcdefABCDEF0123456789abcdef0123";
    assert_eq!(valid_hex.len(), 64);

    let near_max = i32::MAX as u32 - 1;
    let temp = TempKeyFile::write_keyring(near_max, valid_hex);
    let provider = KeyFileProvider::open(&temp.path).unwrap();
    assert_eq!(provider.rotate().await.unwrap(), i32::MAX as u32);
    let data_key = [0x33; 32];
    let wrapped = provider.wrap(&data_key).await.unwrap();
    assert_eq!(wrapped.version, i32::MAX as u32);
    assert_eq!(provider.unwrap(&wrapped).await.unwrap(), data_key);

    let bytes_at_max = std::fs::read(&temp.path).unwrap();
    let err = provider.rotate().await.unwrap_err();
    assert!(
        matches!(err, encryption::Error::ProviderRefused { .. }),
        "rotate past i32::MAX returned {err:?}, expected ProviderRefused"
    );
    assert_eq!(std::fs::read(&temp.path).unwrap(), bytes_at_max);
    assert_eq!(provider.versions().await.unwrap().latest, i32::MAX as u32);

    let temp_u32_max = TempKeyFile::write_keyring(u32::MAX, valid_hex);
    let provider_u32_max = KeyFileProvider::open(&temp_u32_max.path).unwrap();
    let bytes_at_u32_max = std::fs::read(&temp_u32_max.path).unwrap();
    let err = provider_u32_max.rotate().await.unwrap_err();
    assert!(
        matches!(err, encryption::Error::ProviderRefused { .. }),
        "rotate past u32::MAX returned {err:?}, expected ProviderRefused"
    );
    assert_eq!(std::fs::read(&temp_u32_max.path).unwrap(), bytes_at_u32_max);
    assert_eq!(provider_u32_max.versions().await.unwrap().latest, u32::MAX);
}
