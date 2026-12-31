//! Tests for the `TypeRegistration` surface's two idempotent-upsert rules
//! (`specs/skilj.allium`) - propagated after the bounded context lifecycle
//! pass ([docs/architecture.md §9](../../docs/architecture.md#next-steps)): `RegisterEventType`/
//! `RegisterCommandType`, and the schema-validation black boxes both rely
//! on - `valid_tag_mappings`/`valid_sensitive_fields`/
//! `schema_is_backwards_compatible` - real for both a bare field name and
//! a two-segment dotted path into a named nested shape (see
//! `resolve_field`'s own doc comment) rather than the `todo!()` stubs
//! every earlier pass left them as.
//!
//! Obligations covered here (from `allium plan specs/skilj.allium`,
//! filtered to this pair of rules' 20 total obligations): 20 of 20 - both
//! are pure upsert functions with no actor/`when`-gated surface exposure
//! of their own to defer (unlike every other pass's `surface-actor`/
//! `surface-provides` gap; `TypeRegistration`'s own pair of those
//! obligations belongs to `RegisterProjection`/`RebuildProjection`/
//! `DiscardProjectionRebuild`, not yet propagated - see
//! `event_store`'s own doc comment).
#![expect(
    clippy::unwrap_used,
    reason = "integration test helpers; allow-unwrap-in-tests skips only #[test] fns and #[cfg(test)] modules"
)]

use jiff::Timestamp;
use skilj_core::access_control::{self, AccessLevel, Role, RoleAccessMapping, RoleStatus};
use skilj_core::error::SkiljRejection;
use skilj_core::event_store::{
    self, BoundedContext, BoundedContextStatus, CommandType, CommandTypeRegistration, EventType,
    EventTypeRegistration,
};
use skilj_core::shared::{SensitiveField, TagMapping};

// ---------------------------------------------------------------------
// Fixtures
// ---------------------------------------------------------------------

fn timestamp(secs: i64) -> jiff::Timestamp {
    Timestamp::new(secs, 0).unwrap()
}

fn bounded_context(status: BoundedContextStatus) -> BoundedContext {
    BoundedContext {
        name: "orders".into(),
        status,
        created_at: timestamp(0),
        created_by: skilj_core::bootstrap::ContextCreator::SystemCreator,
        template: None,
    }
}

fn access_mapping(status: RoleStatus, level: AccessLevel) -> RoleAccessMapping {
    RoleAccessMapping {
        role: Role {
            identity_subject_key: None,
            id: "role-1".into(),
            external_subject: "admin@example.com".into(),
            name: "Admin".into(),
            superadmin: false,
            status: RoleStatus::Active,
            created_at: timestamp(0),
            revoked_at: None,
        },
        bounded_context: bounded_context(BoundedContextStatus::Active),
        level,
        can_read_sensitive: false,
        scope: None,
        capabilities: Default::default(),
        delegable: Default::default(),
        status,
        created_at: timestamp(0),
        revoked_at: None,
    }
}

/// `amount` required, `currency` optional - the common flat shape every
/// test below builds on.
fn schema_v1() -> String {
    r#"{"type":"object","properties":{"amount":{"type":"integer"},"currency":{"type":"string"}},"required":["amount"]}"#.into()
}

/// Adds an optional field on top of `schema_v1` - compatible: a newly
/// added field, and it's optional.
fn schema_v2_added_optional_field() -> String {
    r#"{"type":"object","properties":{"amount":{"type":"integer"},"currency":{"type":"string"},"note":{"type":"string"}},"required":["amount"]}"#.into()
}

/// Loosens `amount` from required to optional on top of `schema_v1` -
/// compatible: loosening, not tightening.
fn schema_v2_loosened_amount() -> String {
    r#"{"type":"object","properties":{"amount":{"type":"integer"},"currency":{"type":"string"}},"required":[]}"#.into()
}

/// Drops `currency` entirely - incompatible: a declared field is
/// permanent.
fn schema_v2_dropped_currency() -> String {
    r#"{"type":"object","properties":{"amount":{"type":"integer"}},"required":["amount"]}"#.into()
}

/// Tightens `currency` from optional to required - incompatible.
fn schema_v2_tightened_currency() -> String {
    r#"{"type":"object","properties":{"amount":{"type":"integer"},"currency":{"type":"string"}},"required":["amount","currency"]}"#.into()
}

/// Retypes `amount` from integer to string - incompatible: a field's
/// declared type never changes.
fn schema_v2_retyped_amount() -> String {
    r#"{"type":"object","properties":{"amount":{"type":"string"},"currency":{"type":"string"}},"required":["amount"]}"#.into()
}

/// Adds a newly-required field - incompatible: a newly added field must
/// be optional.
fn schema_v2_added_required_field() -> String {
    r#"{"type":"object","properties":{"amount":{"type":"integer"},"currency":{"type":"string"},"note":{"type":"string"}},"required":["amount","note"]}"#.into()
}

fn tag_mapping(key: &str, field: &str) -> TagMapping {
    TagMapping {
        key: key.into(),
        field: field.into(),
        blind: false,
    }
}

fn sensitive_field(field: &str, subject_field: &str) -> SensitiveField {
    SensitiveField {
        field: field.into(),
        subject_key: "account".into(),
        subject_field: subject_field.into(),
    }
}

fn existing_event_type(schema: String, tag_mappings: Vec<TagMapping>) -> EventType {
    EventType {
        bounded_context: bounded_context(BoundedContextStatus::Active),
        name: "OrderPlaced".into(),
        schema,
        schema_version: 1,
        tag_mappings,
        owner_tag_key: None,
        sensitive_fields: Vec::new(),
        private_fields: Vec::new(),
        blob_fields: Vec::new(),
        external_creation_allowed: false,
        direct_creation_allowed: false,
        system_triggered_allowed: false,
        system_triggered_schedule: None,
        missed_occurrence_policy: None,
        schedule_position: None,
        last_fired_at: None,
        event_read_allowed: false,
    }
}

fn existing_command_type(schema: String, tag_mappings: Vec<TagMapping>) -> CommandType {
    CommandType {
        bounded_context: bounded_context(BoundedContextStatus::Active),
        name: "PlaceOrder".into(),
        schema,
        schema_version: 1,
        tag_mappings,
        owner_tag_key: None,
        sensitive_fields: Vec::new(),
        private_fields: Vec::new(),
        blob_fields: Vec::new(),
        rest_trigger_allowed: false,
    }
}

// ---------------------------------------------------------------------
// schema_is_backwards_compatible / valid_tag_mappings / valid_sensitive_fields
// - direct coverage of the new black-box logic itself, beyond what the
// register_* obligations below exercise
// ---------------------------------------------------------------------

#[test]
fn schema_is_backwards_compatible_for_an_identical_schema() {
    assert!(event_store::schema_is_backwards_compatible(
        &schema_v1(),
        &schema_v1()
    ));
}

#[test]
fn schema_is_backwards_compatible_when_adding_an_optional_field() {
    assert!(event_store::schema_is_backwards_compatible(
        &schema_v1(),
        &schema_v2_added_optional_field()
    ));
}

#[test]
fn schema_is_backwards_compatible_when_loosening_a_required_field_to_optional() {
    assert!(event_store::schema_is_backwards_compatible(
        &schema_v1(),
        &schema_v2_loosened_amount()
    ));
}

#[test]
fn schema_is_incompatible_when_dropping_a_declared_field() {
    assert!(!event_store::schema_is_backwards_compatible(
        &schema_v1(),
        &schema_v2_dropped_currency()
    ));
}

#[test]
fn schema_is_incompatible_when_tightening_an_optional_field_to_required() {
    assert!(!event_store::schema_is_backwards_compatible(
        &schema_v1(),
        &schema_v2_tightened_currency()
    ));
}

#[test]
fn schema_is_incompatible_when_retyping_a_declared_field() {
    assert!(!event_store::schema_is_backwards_compatible(
        &schema_v1(),
        &schema_v2_retyped_amount()
    ));
}

#[test]
fn schema_is_incompatible_when_a_newly_added_field_is_required() {
    assert!(!event_store::schema_is_backwards_compatible(
        &schema_v1(),
        &schema_v2_added_required_field()
    ));
}

/// `schema_incompatibilities` as `(field, reason)` pairs.
fn incompatibilities(
    existing: &str,
    schema: &str,
) -> Vec<(Option<String>, event_store::SchemaIncompatibilityReason)> {
    event_store::schema_incompatibilities(existing, schema)
        .into_iter()
        .map(|i| (i.field, i.reason))
        .collect()
}

#[test]
fn schema_incompatibilities_is_empty_for_every_compatible_change() {
    for schema in [
        schema_v1(),
        schema_v2_added_optional_field(),
        schema_v2_loosened_amount(),
    ] {
        assert_eq!(incompatibilities(&schema_v1(), &schema), []);
    }
}

#[test]
fn schema_incompatibilities_names_each_rule_with_its_field() {
    use event_store::SchemaIncompatibilityReason::*;
    let field = |name: &str| Some(name.to_string());
    for (schema, expected) in [
        (schema_v2_dropped_currency(), (field("currency"), Removed)),
        (schema_v2_retyped_amount(), (field("amount"), TypeChanged)),
        (
            schema_v2_tightened_currency(),
            (field("currency"), BecameRequired),
        ),
        (
            schema_v2_added_required_field(),
            (field("note"), NewRequiredField),
        ),
        ("{}".to_string(), (None, UnreadableSchema)),
    ] {
        assert_eq!(incompatibilities(&schema_v1(), &schema), [expected]);
    }
}

#[test]
fn schema_incompatibilities_reports_every_rule_a_schema_breaks_at_once() {
    use event_store::SchemaIncompatibilityReason::*;
    // `amount` retyped, `currency` gone, `note` added as required.
    let broken = r#"{"type":"object","properties":{"amount":{"type":"string"},"note":{"type":"string"}},"required":["amount","note"]}"#;
    assert_eq!(
        incompatibilities(&schema_v1(), broken),
        [
            (Some("amount".to_string()), TypeChanged),
            (Some("currency".to_string()), Removed),
            (Some("note".to_string()), NewRequiredField),
        ]
    );
    // `currency` retyped and made required: two problems with one field.
    let both = r#"{"type":"object","properties":{"amount":{"type":"integer"},"currency":{"type":"integer"}},"required":["amount","currency"]}"#;
    assert_eq!(
        incompatibilities(&schema_v1(), both),
        [
            (Some("currency".to_string()), TypeChanged),
            (Some("currency".to_string()), BecameRequired),
        ]
    );
    assert_eq!(
        event_store::schema_incompatibilities(&schema_v1(), broken)[1].to_string(),
        "field currency: removed"
    );
}

#[test]
fn valid_tag_mappings_accepts_a_field_the_schema_declares() {
    assert!(event_store::valid_tag_mappings(
        &schema_v1(),
        &[tag_mapping("currency", "currency")]
    ));
}

#[test]
fn valid_tag_mappings_rejects_a_field_the_schema_does_not_declare() {
    assert!(!event_store::valid_tag_mappings(
        &schema_v1(),
        &[tag_mapping("bogus", "no_such_field")]
    ));
}

#[test]
fn valid_sensitive_fields_accepts_fields_the_schema_declares() {
    assert!(event_store::valid_sensitive_fields(
        &schema_v1(),
        &[sensitive_field("currency", "amount")]
    ));
}

#[test]
fn valid_sensitive_fields_rejects_a_subject_field_the_schema_does_not_declare() {
    assert!(!event_store::valid_sensitive_fields(
        &schema_v1(),
        &[sensitive_field("currency", "no_such_field")]
    ));
}

/// Drift audit finding #2 (2026-08-20, see project memory
/// `skilj-drift-audit-2026-08-20`): a non-string `field` used to be
/// accepted, and `protect_sensitive_fields` would silently replace it
/// with a ciphertext *string*, corrupting the payload's own declared
/// type. `amount` is `schema_v1`'s own `integer` field.
#[test]
fn valid_sensitive_fields_rejects_an_integer_field() {
    assert!(!event_store::valid_sensitive_fields(
        &schema_v1(),
        &[sensitive_field("amount", "currency")]
    ));
}

/// Same finding, the `ListOfScalar` half - a whole list was accepted and
/// then silently collapsed into one ciphertext string wholesale
/// (`protect_sensitive_fields`'s own `v.to_string()` fallback serialising
/// the array first), not encrypted element-wise.
#[test]
fn valid_sensitive_fields_rejects_a_list_field() {
    let schema =
        r#"{"type":"object","properties":{"tags":{"type":"array","items":{"type":"string"}}}}"#;
    assert!(!event_store::valid_sensitive_fields(
        schema,
        &[sensitive_field("tags", "tags")]
    ));
}

// ---------------------------------------------------------------------
// valid_payload - see the "Payload schema shape" note above entity
// CommandType in specs/skilj.allium; checked directly here, at the
// object requires: valid_payload(...) calls it from - CreateExternalEvent.4,
// CreateDirectEvent.4, AuthoriseCommandSubmission.5, AuthoriseCommandTrigger.5
// each cover the caller-facing rejection shape only, not this function's
// own edge cases.
// ---------------------------------------------------------------------

#[test]
fn valid_payload_accepts_a_payload_matching_every_declared_field() {
    assert!(event_store::valid_payload(
        &schema_v1(),
        r#"{"amount":10,"currency":"EUR"}"#
    ));
}

#[test]
fn valid_payload_accepts_an_optional_field_being_absent() {
    // currency is not in schema_v1's own "required" - absent is fine.
    assert!(event_store::valid_payload(&schema_v1(), r#"{"amount":10}"#));
}

#[test]
fn valid_payload_rejects_a_missing_required_field() {
    assert!(!event_store::valid_payload(
        &schema_v1(),
        r#"{"currency":"EUR"}"#
    ));
}

#[test]
fn valid_payload_rejects_a_field_of_the_wrong_type() {
    assert!(!event_store::valid_payload(
        &schema_v1(),
        r#"{"amount":"not an integer"}"#
    ));
}

#[test]
fn valid_payload_rejects_a_malformed_payload() {
    assert!(!event_store::valid_payload(&schema_v1(), "not json at all"));
}

#[test]
fn valid_payload_rejects_a_malformed_schema() {
    assert!(!event_store::valid_payload(
        "not json at all",
        r#"{"amount":10}"#
    ));
}

/// No `additionalProperties: false` anywhere this spec's own payload
/// schema shape ever declares (see the "Payload schema shape" note) - an
/// extra field beyond what's declared is not itself a violation.
#[test]
fn valid_payload_allows_an_undeclared_extra_field() {
    assert!(event_store::valid_payload(
        &schema_v1(),
        r#"{"amount":10,"currency":"EUR","note":"unexpected but harmless"}"#
    ));
}

// ---------------------------------------------------------------------
// valid_schema - drift audit finding #16 (2026-08-20, see project memory
// skilj-drift-audit-2026-08-20)
// ---------------------------------------------------------------------

#[test]
fn valid_schema_accepts_a_real_schema() {
    assert!(event_store::valid_schema(&schema_v1()));
}

#[test]
fn valid_schema_rejects_malformed_json() {
    assert!(!event_store::valid_schema("not json at all"));
}

/// Well-formed JSON, but not a valid JSON Schema document - the case
/// `valid_tag_mappings`/`valid_sensitive_fields` alone never caught when
/// a type declared neither, since both short-circuit `true` on empty
/// input without ever calling `jsonschema::validator_for` at all.
#[test]
fn valid_schema_rejects_json_that_is_not_a_valid_json_schema() {
    assert!(!event_store::valid_schema(
        r#"{"type": "not_a_real_json_schema_type"}"#
    ));
}

// ---------------------------------------------------------------------
// rule-success.RegisterEventType (create path) / rule-failure.RegisterEventType.{1..9}
// ---------------------------------------------------------------------

#[test]
fn register_event_type_creates_a_new_type_when_none_exists() {
    let mapping = access_mapping(RoleStatus::Active, AccessLevel::Admin);
    let bc = bounded_context(BoundedContextStatus::Active);

    let result = event_store::register_event_type(
        &mapping,
        &bc,
        "OrderPlaced".into(),
        schema_v1(),
        vec![tag_mapping("currency", "currency")],
        None,
        Vec::new(),
        Vec::new(),
        Vec::new(),
        true,
        false,
        false,
        None,
        None,
        true,
        None, // no existing type
        timestamp(0),
    )
    .unwrap();

    match result {
        EventTypeRegistration::Created(et) => {
            assert_eq!(et.name, "OrderPlaced");
            assert_eq!(et.schema_version, 1);
            assert!(et.external_creation_allowed);
            assert!(et.event_read_allowed);
        }
        other => panic!("expected Created, got {other:?}"),
    }
}

/// rule-failure.RegisterEventType.1 - `requires: access_mapping.status = active`.
#[test]
fn register_event_type_rejects_a_revoked_mapping() {
    let mapping = access_mapping(RoleStatus::Revoked, AccessLevel::Admin);
    let bc = bounded_context(BoundedContextStatus::Active);

    let err = event_store::register_event_type(
        &mapping,
        &bc,
        "OrderPlaced".into(),
        schema_v1(),
        Vec::new(),
        None,
        Vec::new(),
        Vec::new(),
        Vec::new(),
        false,
        false,
        false,
        None,
        None,
        false,
        None,
        timestamp(0),
    )
    .unwrap_err();

    assert_eq!(err.code(), access_control::Error::GrantNotActive.code());
}

/// rule-failure.RegisterEventType.2 - `requires: access_mapping.level = admin`.
#[test]
fn register_event_type_rejects_a_write_level_mapping() {
    let mapping = access_mapping(RoleStatus::Active, AccessLevel::Write);
    let bc = bounded_context(BoundedContextStatus::Active);

    let err = event_store::register_event_type(
        &mapping,
        &bc,
        "OrderPlaced".into(),
        schema_v1(),
        Vec::new(),
        None,
        Vec::new(),
        Vec::new(),
        Vec::new(),
        false,
        false,
        false,
        None,
        None,
        false,
        None,
        timestamp(0),
    )
    .unwrap_err();

    assert_eq!(
        err.code(),
        access_control::Error::InsufficientAccessLevel.code()
    );
}

/// rule-failure.RegisterEventType.3 - `requires: access_mapping.bounded_context = bounded_context`.
#[test]
fn register_event_type_rejects_a_bounded_context_the_mapping_is_not_scoped_to() {
    let mapping = access_mapping(RoleStatus::Active, AccessLevel::Admin);
    let other = BoundedContext {
        name: "billing".into(),
        ..bounded_context(BoundedContextStatus::Active)
    };

    let err = event_store::register_event_type(
        &mapping,
        &other,
        "OrderPlaced".into(),
        schema_v1(),
        Vec::new(),
        None,
        Vec::new(),
        Vec::new(),
        Vec::new(),
        false,
        false,
        false,
        None,
        None,
        false,
        None,
        timestamp(0),
    )
    .unwrap_err();

    assert_eq!(
        err.code(),
        access_control::Error::GrantBoundedContextMismatch.code()
    );
}

/// rule-failure.RegisterEventType.4 - `requires: bounded_context.status = active`.
#[test]
fn register_event_type_rejects_an_archived_bounded_context() {
    let mapping = RoleAccessMapping {
        bounded_context: bounded_context(BoundedContextStatus::Archived),
        ..access_mapping(RoleStatus::Active, AccessLevel::Admin)
    };
    let bc = bounded_context(BoundedContextStatus::Archived);

    let err = event_store::register_event_type(
        &mapping,
        &bc,
        "OrderPlaced".into(),
        schema_v1(),
        Vec::new(),
        None,
        Vec::new(),
        Vec::new(),
        Vec::new(),
        false,
        false,
        false,
        None,
        None,
        false,
        None,
        timestamp(0),
    )
    .unwrap_err();

    assert_eq!(
        err.code(),
        event_store::Error::BoundedContextArchived.code()
    );
}

/// rule-failure.RegisterEventType.5 - `requires: valid_schema(schema)`.
/// Drift audit finding #16 (2026-08-20, see project memory
/// `skilj-drift-audit-2026-08-20`): the actual regression this closes -
/// no `tag_mappings` and no `sensitive_fields` at all, the one
/// combination that used to let a malformed schema through unrejected,
/// since both validators short-circuit `true` on empty input.
#[test]
fn register_event_type_rejects_a_malformed_schema_even_with_no_tag_mappings_or_sensitive_fields() {
    let mapping = access_mapping(RoleStatus::Active, AccessLevel::Admin);
    let bc = bounded_context(BoundedContextStatus::Active);

    let err = event_store::register_event_type(
        &mapping,
        &bc,
        "OrderPlaced".into(),
        "not json at all".into(),
        Vec::new(),
        None,
        Vec::new(),
        Vec::new(),
        Vec::new(),
        true,
        false,
        false,
        None,
        None,
        true,
        None,
        timestamp(0),
    )
    .unwrap_err();

    assert_eq!(err.code(), event_store::Error::InvalidSchema.code());
}

/// rule-failure.RegisterEventType.6 - `requires: valid_tag_mappings(schema, tag_mappings)`.
#[test]
fn register_event_type_rejects_a_tag_mapping_naming_an_undeclared_field() {
    let mapping = access_mapping(RoleStatus::Active, AccessLevel::Admin);
    let bc = bounded_context(BoundedContextStatus::Active);

    let err = event_store::register_event_type(
        &mapping,
        &bc,
        "OrderPlaced".into(),
        schema_v1(),
        vec![tag_mapping("bogus", "no_such_field")],
        None,
        Vec::new(),
        Vec::new(),
        Vec::new(),
        false,
        false,
        false,
        None,
        None,
        false,
        None,
        timestamp(0),
    )
    .unwrap_err();

    assert_eq!(err.code(), event_store::Error::InvalidTagMapping.code());
}

/// Cross-tenant read fix (docs/architecture.md's own write-up of these
/// passes) - `valid_owner_tag_key`: `owner_tag_key` naming a key not
/// present in `tag_mappings` is rejected, the same register as an
/// undeclared tag mapping field just above.
#[test]
fn register_event_type_rejects_an_owner_tag_key_naming_an_undeclared_tag_mapping_key() {
    let mapping = access_mapping(RoleStatus::Active, AccessLevel::Admin);
    let bc = bounded_context(BoundedContextStatus::Active);

    let err = event_store::register_event_type(
        &mapping,
        &bc,
        "TicketOpened".into(),
        schema_v1(),
        vec![tag_mapping("currency", "currency")],
        Some("company".into()), // never declared as a tag_mappings key
        Vec::new(),
        Vec::new(),
        Vec::new(),
        false,
        false,
        false,
        None,
        None,
        false,
        None,
        timestamp(0),
    )
    .unwrap_err();

    assert_eq!(err.code(), event_store::Error::InvalidOwnerTagKey.code());
}

/// `owner_tag_key` naming a real `tag_mappings` key succeeds and is
/// carried onto the registered `EventType`.
#[test]
fn register_event_type_accepts_an_owner_tag_key_naming_a_real_tag_mapping_key() {
    let mapping = access_mapping(RoleStatus::Active, AccessLevel::Admin);
    let bc = bounded_context(BoundedContextStatus::Active);

    let result = event_store::register_event_type(
        &mapping,
        &bc,
        "TicketOpened".into(),
        schema_v1(),
        vec![tag_mapping("currency", "currency")],
        Some("currency".into()),
        Vec::new(),
        Vec::new(),
        Vec::new(),
        false,
        false,
        false,
        None,
        None,
        false,
        None,
        timestamp(0),
    )
    .unwrap();

    assert_eq!(
        result.event_type().owner_tag_key.as_deref(),
        Some("currency")
    );
}

/// `owner_tag_key` is re-validated fresh on every registration, not
/// additive: a later registration is free to clear it even though
/// `tag_mappings` keys themselves are additive-only.
#[test]
fn register_event_type_allows_clearing_a_previously_set_owner_tag_key() {
    let mapping = access_mapping(RoleStatus::Active, AccessLevel::Admin);
    let bc = bounded_context(BoundedContextStatus::Active);
    let existing = EventType {
        owner_tag_key: Some("currency".into()),
        ..existing_event_type(schema_v1(), vec![tag_mapping("currency", "currency")])
    };

    let result = event_store::register_event_type(
        &mapping,
        &bc,
        "OrderPlaced".into(),
        schema_v1(),
        vec![tag_mapping("currency", "currency")],
        None,
        Vec::new(),
        Vec::new(),
        Vec::new(),
        false,
        false,
        false,
        None,
        None,
        false,
        Some(&existing),
        timestamp(0),
    )
    .unwrap();

    assert_eq!(result.event_type().owner_tag_key, None);
}

/// rule-failure.RegisterEventType.7 - `requires: valid_sensitive_fields(schema, sensitive_fields)`.
#[test]
fn register_event_type_rejects_a_sensitive_field_naming_an_undeclared_field() {
    let mapping = access_mapping(RoleStatus::Active, AccessLevel::Admin);
    let bc = bounded_context(BoundedContextStatus::Active);

    let err = event_store::register_event_type(
        &mapping,
        &bc,
        "OrderPlaced".into(),
        schema_v1(),
        Vec::new(),
        None,
        vec![sensitive_field("no_such_field", "amount")],
        Vec::new(),
        Vec::new(),
        false,
        false,
        false,
        None,
        None,
        false,
        None,
        timestamp(0),
    )
    .unwrap_err();

    assert_eq!(err.code(), event_store::Error::InvalidSensitiveField.code());
}

/// rule-failure.RegisterEventType.8 - a `TagMapping` and a `SensitiveField`
/// may not name the same field.
#[test]
fn register_event_type_rejects_a_tag_mapping_and_sensitive_field_overlap() {
    let mapping = access_mapping(RoleStatus::Active, AccessLevel::Admin);
    let bc = bounded_context(BoundedContextStatus::Active);

    let err = event_store::register_event_type(
        &mapping,
        &bc,
        "OrderPlaced".into(),
        schema_v1(),
        vec![tag_mapping("currency", "currency")],
        None,
        vec![sensitive_field("currency", "amount")],
        Vec::new(),
        Vec::new(),
        false,
        false,
        false,
        None,
        None,
        false,
        None,
        timestamp(0),
    )
    .unwrap_err();

    assert_eq!(
        err.code(),
        event_store::Error::SensitiveFieldTagOverlap.code()
    );
}

// ---------------------------------------------------------------------
// rule-success.RegisterEventType (update path) / rule-failure.RegisterEventType.{10,11}
// ---------------------------------------------------------------------

#[test]
fn register_event_type_updates_in_place_and_bumps_schema_version_when_schema_changed() {
    let mapping = access_mapping(RoleStatus::Active, AccessLevel::Admin);
    let bc = bounded_context(BoundedContextStatus::Active);
    let existing = existing_event_type(schema_v1(), vec![tag_mapping("amount", "amount")]);

    let result = event_store::register_event_type(
        &mapping,
        &bc,
        "OrderPlaced".into(),
        schema_v2_added_optional_field(),
        vec![tag_mapping("amount", "amount")],
        None,
        Vec::new(),
        Vec::new(),
        Vec::new(),
        true,
        false,
        false,
        None,
        None,
        false,
        Some(&existing),
        timestamp(0),
    )
    .unwrap();

    match result {
        EventTypeRegistration::Updated(et) => {
            assert_eq!(et.schema_version, 2); // schema_changed -> +1
            assert_eq!(et.schema, schema_v2_added_optional_field());
            assert!(et.external_creation_allowed); // reconciled to the given value
        }
        other => panic!("expected Updated, got {other:?}"),
    }
}

/// Re-registering an unchanged shape is a no-op on `schema_version` - the
/// idempotent-upsert property the reconciliation loop relies on (see the
/// note above the rule).
#[test]
fn register_event_type_leaves_schema_version_unchanged_when_schema_is_identical() {
    let mapping = access_mapping(RoleStatus::Active, AccessLevel::Admin);
    let bc = bounded_context(BoundedContextStatus::Active);
    let existing = existing_event_type(schema_v1(), Vec::new());

    let result = event_store::register_event_type(
        &mapping,
        &bc,
        "OrderPlaced".into(),
        schema_v1(),
        Vec::new(),
        None,
        Vec::new(),
        Vec::new(),
        Vec::new(),
        false,
        false,
        false,
        None,
        None,
        false,
        Some(&existing),
        timestamp(0),
    )
    .unwrap();

    assert_eq!(result.event_type().schema_version, 1);
}

/// rule-failure.RegisterEventType.10 - `not exists existing or
/// schema_is_backwards_compatible(existing.schema, schema)`.
#[test]
fn register_event_type_rejects_an_incompatible_schema_change() {
    let mapping = access_mapping(RoleStatus::Active, AccessLevel::Admin);
    let bc = bounded_context(BoundedContextStatus::Active);
    let existing = existing_event_type(schema_v1(), Vec::new());

    let err = event_store::register_event_type(
        &mapping,
        &bc,
        "OrderPlaced".into(),
        schema_v2_dropped_currency(),
        Vec::new(),
        None,
        Vec::new(),
        Vec::new(),
        Vec::new(),
        false,
        false,
        false,
        None,
        None,
        false,
        Some(&existing),
        timestamp(0),
    )
    .unwrap_err();

    assert_eq!(err.code(), event_store::Error::SchemaIncompatible.code());
}

/// rule-failure.RegisterEventType.11 - `not exists existing or
/// existing.tag_mappings.all(m => tag_mappings.any(n => n.key = m.key))`.
#[test]
fn register_event_type_rejects_dropping_an_existing_tag_mapping_key() {
    let mapping = access_mapping(RoleStatus::Active, AccessLevel::Admin);
    let bc = bounded_context(BoundedContextStatus::Active);
    let existing = existing_event_type(schema_v1(), vec![tag_mapping("amount", "amount")]);

    let err = event_store::register_event_type(
        &mapping,
        &bc,
        "OrderPlaced".into(),
        schema_v1(),
        Vec::new(), // dropped the "amount" key
        None,
        Vec::new(),
        Vec::new(),
        Vec::new(),
        false,
        false,
        false,
        None,
        None,
        false,
        Some(&existing),
        timestamp(0),
    )
    .unwrap_err();

    assert_eq!(err.code(), event_store::Error::TagMappingKeyDropped.code());
}

/// The field a key reads from may change freely - only the key itself is
/// pinned (see the note above the rule).
#[test]
fn register_event_type_allows_retargeting_a_tag_mapping_key_to_a_different_field() {
    let mapping = access_mapping(RoleStatus::Active, AccessLevel::Admin);
    let bc = bounded_context(BoundedContextStatus::Active);
    let existing = existing_event_type(schema_v1(), vec![tag_mapping("amount", "amount")]);

    let result = event_store::register_event_type(
        &mapping,
        &bc,
        "OrderPlaced".into(),
        schema_v1(),
        vec![tag_mapping("amount", "currency")], // same key, different field
        None,
        Vec::new(),
        Vec::new(),
        Vec::new(),
        false,
        false,
        false,
        None,
        None,
        false,
        Some(&existing),
        timestamp(0),
    )
    .unwrap();

    assert_eq!(result.event_type().tag_mappings[0].field, "currency");
}

// ---------------------------------------------------------------------
// RegisterEventType's scheduling opt-in: MissedOccurrencePolicy,
// schedule_position, last_fired_at (the missed-occurrence spec pass)
// ---------------------------------------------------------------------

/// rule-failure.RegisterEventType.9 - `requires: system_triggered_allowed
/// = true implies (system_triggered_schedule != null and
/// missed_occurrence_policy != null)`. Unlabeled until now - a
/// pre-existing gap in this file's own numbering, found and fixed while
/// relabeling around it for drift audit finding #16's own `valid_schema`
/// insertion (2026-08-20, see project memory
/// `skilj-drift-audit-2026-08-20`).
#[test]
fn register_event_type_rejects_system_triggered_allowed_with_no_schedule_or_policy() {
    let mapping = access_mapping(RoleStatus::Active, AccessLevel::Admin);
    let bc = bounded_context(BoundedContextStatus::Active);

    // Neither schedule nor policy.
    let err = event_store::register_event_type(
        &mapping,
        &bc,
        "DailyDigest".into(),
        schema_v1(),
        Vec::new(),
        None,
        Vec::new(),
        Vec::new(),
        Vec::new(),
        false,
        false,
        true,
        None,
        None,
        false,
        None,
        timestamp(0),
    )
    .unwrap_err();
    assert_eq!(
        err.code(),
        event_store::Error::MissingScheduleOrPolicy.code()
    );

    // Schedule but no policy.
    let err = event_store::register_event_type(
        &mapping,
        &bc,
        "DailyDigest".into(),
        schema_v1(),
        Vec::new(),
        None,
        Vec::new(),
        Vec::new(),
        Vec::new(),
        false,
        false,
        true,
        Some("0 0 3 * * * *".into()),
        None,
        false,
        None,
        timestamp(0),
    )
    .unwrap_err();
    assert_eq!(
        err.code(),
        event_store::Error::MissingScheduleOrPolicy.code()
    );

    // Policy but no schedule.
    let err = event_store::register_event_type(
        &mapping,
        &bc,
        "DailyDigest".into(),
        schema_v1(),
        Vec::new(),
        None,
        Vec::new(),
        Vec::new(),
        Vec::new(),
        false,
        false,
        true,
        None,
        Some(event_store::MissedOccurrencePolicy::Skip),
        false,
        None,
        timestamp(0),
    )
    .unwrap_err();
    assert_eq!(
        err.code(),
        event_store::Error::MissingScheduleOrPolicy.code()
    );
}

#[test]
fn register_event_type_anchors_schedule_position_on_first_opt_in() {
    let mapping = access_mapping(RoleStatus::Active, AccessLevel::Admin);
    let bc = bounded_context(BoundedContextStatus::Active);

    let result = event_store::register_event_type(
        &mapping,
        &bc,
        "DailyDigest".into(),
        schema_v1(),
        Vec::new(),
        None,
        Vec::new(),
        Vec::new(),
        Vec::new(),
        false,
        false,
        true,
        Some("0 0 3 * * * *".into()),
        Some(event_store::MissedOccurrencePolicy::ReplayBacklog),
        false,
        None,
        timestamp(1000),
    )
    .unwrap();

    let et = result.event_type();
    assert_eq!(
        et.missed_occurrence_policy,
        Some(event_store::MissedOccurrencePolicy::ReplayBacklog)
    );
    assert_eq!(et.schedule_position, Some(timestamp(1000)));
    assert_eq!(et.last_fired_at, None);
}

/// Re-registration with scheduling already on leaves both positions
/// exactly where the scheduler left them - a deploy is not a way to
/// re-fire (resetting back) or skip (resetting forward) a backlog.
#[test]
fn register_event_type_leaves_schedule_position_untouched_on_re_registration() {
    let mapping = access_mapping(RoleStatus::Active, AccessLevel::Admin);
    let bc = bounded_context(BoundedContextStatus::Active);
    let existing = EventType {
        system_triggered_allowed: true,
        system_triggered_schedule: Some("0 0 3 * * * *".into()),
        missed_occurrence_policy: Some(event_store::MissedOccurrencePolicy::Skip),
        schedule_position: Some(timestamp(500)),
        last_fired_at: Some(timestamp(400)),
        ..existing_event_type(schema_v1(), Vec::new())
    };

    let result = event_store::register_event_type(
        &mapping,
        &bc,
        "OrderPlaced".into(),
        schema_v1(),
        Vec::new(),
        None,
        Vec::new(),
        Vec::new(),
        Vec::new(),
        false,
        false,
        true,
        Some("0 0 4 * * * *".into()), // schedule string itself may change freely
        Some(event_store::MissedOccurrencePolicy::FireOnce), // policy may change too
        false,
        Some(&existing),
        timestamp(9999), // even a much later "now" doesn't move the position
    )
    .unwrap();

    let et = result.event_type();
    assert_eq!(et.schedule_position, Some(timestamp(500)));
    assert_eq!(et.last_fired_at, Some(timestamp(400)));
    assert_eq!(
        et.missed_occurrence_policy,
        Some(event_store::MissedOccurrencePolicy::FireOnce)
    );
}

/// Switching scheduling off and on again re-anchors the position - the
/// off period is not a backlog anybody is owed.
#[test]
fn register_event_type_re_anchors_schedule_position_when_switched_off_and_on_again() {
    let mapping = access_mapping(RoleStatus::Active, AccessLevel::Admin);
    let bc = bounded_context(BoundedContextStatus::Active);
    let existing = EventType {
        system_triggered_allowed: false, // was switched off
        system_triggered_schedule: None,
        missed_occurrence_policy: None,
        schedule_position: None,
        last_fired_at: Some(timestamp(400)), // what once fired stays a fact
        ..existing_event_type(schema_v1(), Vec::new())
    };

    let result = event_store::register_event_type(
        &mapping,
        &bc,
        "OrderPlaced".into(),
        schema_v1(),
        Vec::new(),
        None,
        Vec::new(),
        Vec::new(),
        Vec::new(),
        false,
        false,
        true, // switched back on
        Some("0 0 3 * * * *".into()),
        Some(event_store::MissedOccurrencePolicy::Skip),
        false,
        Some(&existing),
        timestamp(9999),
    )
    .unwrap();

    let et = result.event_type();
    assert_eq!(et.schedule_position, Some(timestamp(9999)));
    assert_eq!(et.last_fired_at, Some(timestamp(400))); // untouched
}

// ---------------------------------------------------------------------
// rule-success.RegisterCommandType (create + update paths) /
// rule-failure.RegisterCommandType.{1..10}
// ---------------------------------------------------------------------
//
// Same shape and requires-clauses as RegisterEventType above (see
// register_command_type's own doc comment) - full parallel coverage,
// since RegisterCommandType is separately obligated.

#[test]
fn register_command_type_creates_a_new_type_when_none_exists() {
    let mapping = access_mapping(RoleStatus::Active, AccessLevel::Admin);
    let bc = bounded_context(BoundedContextStatus::Active);

    let result = event_store::register_command_type(
        &mapping,
        &bc,
        "PlaceOrder".into(),
        schema_v1(),
        vec![tag_mapping("currency", "currency")],
        None,
        Vec::new(),
        Vec::new(),
        Vec::new(),
        true,
        None,
    )
    .unwrap();

    match result {
        CommandTypeRegistration::Created(ct) => {
            assert_eq!(ct.name, "PlaceOrder");
            assert_eq!(ct.schema_version, 1);
            assert!(ct.rest_trigger_allowed);
        }
        other => panic!("expected Created, got {other:?}"),
    }
}

/// rule-failure.RegisterCommandType.1
#[test]
fn register_command_type_rejects_a_revoked_mapping() {
    let mapping = access_mapping(RoleStatus::Revoked, AccessLevel::Admin);
    let bc = bounded_context(BoundedContextStatus::Active);

    let err = event_store::register_command_type(
        &mapping,
        &bc,
        "PlaceOrder".into(),
        schema_v1(),
        Vec::new(),
        None,
        Vec::new(),
        Vec::new(),
        Vec::new(),
        false,
        None,
    )
    .unwrap_err();

    assert_eq!(err.code(), access_control::Error::GrantNotActive.code());
}

/// rule-failure.RegisterCommandType.2
#[test]
fn register_command_type_rejects_a_write_level_mapping() {
    let mapping = access_mapping(RoleStatus::Active, AccessLevel::Write);
    let bc = bounded_context(BoundedContextStatus::Active);

    let err = event_store::register_command_type(
        &mapping,
        &bc,
        "PlaceOrder".into(),
        schema_v1(),
        Vec::new(),
        None,
        Vec::new(),
        Vec::new(),
        Vec::new(),
        false,
        None,
    )
    .unwrap_err();

    assert_eq!(
        err.code(),
        access_control::Error::InsufficientAccessLevel.code()
    );
}

/// rule-failure.RegisterCommandType.3
#[test]
fn register_command_type_rejects_a_bounded_context_the_mapping_is_not_scoped_to() {
    let mapping = access_mapping(RoleStatus::Active, AccessLevel::Admin);
    let other = BoundedContext {
        name: "billing".into(),
        ..bounded_context(BoundedContextStatus::Active)
    };

    let err = event_store::register_command_type(
        &mapping,
        &other,
        "PlaceOrder".into(),
        schema_v1(),
        Vec::new(),
        None,
        Vec::new(),
        Vec::new(),
        Vec::new(),
        false,
        None,
    )
    .unwrap_err();

    assert_eq!(
        err.code(),
        access_control::Error::GrantBoundedContextMismatch.code()
    );
}

/// rule-failure.RegisterCommandType.4
#[test]
fn register_command_type_rejects_an_archived_bounded_context() {
    let mapping = RoleAccessMapping {
        bounded_context: bounded_context(BoundedContextStatus::Archived),
        ..access_mapping(RoleStatus::Active, AccessLevel::Admin)
    };
    let bc = bounded_context(BoundedContextStatus::Archived);

    let err = event_store::register_command_type(
        &mapping,
        &bc,
        "PlaceOrder".into(),
        schema_v1(),
        Vec::new(),
        None,
        Vec::new(),
        Vec::new(),
        Vec::new(),
        false,
        None,
    )
    .unwrap_err();

    assert_eq!(
        err.code(),
        event_store::Error::BoundedContextArchived.code()
    );
}

/// rule-failure.RegisterCommandType.5 - `requires: valid_schema(schema)`.
/// Drift audit finding #16 (2026-08-20, see project memory
/// `skilj-drift-audit-2026-08-20`) - `register_command_type`'s own copy
/// of the same regression `register_event_type`'s equivalent test above
/// closes.
#[test]
fn register_command_type_rejects_a_malformed_schema_even_with_no_tag_mappings_or_sensitive_fields()
{
    let mapping = access_mapping(RoleStatus::Active, AccessLevel::Admin);
    let bc = bounded_context(BoundedContextStatus::Active);

    let err = event_store::register_command_type(
        &mapping,
        &bc,
        "PlaceOrder".into(),
        "not json at all".into(),
        Vec::new(),
        None,
        Vec::new(),
        Vec::new(),
        Vec::new(),
        false,
        None,
    )
    .unwrap_err();

    assert_eq!(err.code(), event_store::Error::InvalidSchema.code());
}

/// rule-failure.RegisterCommandType.6
#[test]
fn register_command_type_rejects_a_tag_mapping_naming_an_undeclared_field() {
    let mapping = access_mapping(RoleStatus::Active, AccessLevel::Admin);
    let bc = bounded_context(BoundedContextStatus::Active);

    let err = event_store::register_command_type(
        &mapping,
        &bc,
        "PlaceOrder".into(),
        schema_v1(),
        vec![tag_mapping("bogus", "no_such_field")],
        None,
        Vec::new(),
        Vec::new(),
        Vec::new(),
        false,
        None,
    )
    .unwrap_err();

    assert_eq!(err.code(), event_store::Error::InvalidTagMapping.code());
}

/// rule-failure.RegisterCommandType.7
#[test]
fn register_command_type_rejects_a_sensitive_field_naming_an_undeclared_field() {
    let mapping = access_mapping(RoleStatus::Active, AccessLevel::Admin);
    let bc = bounded_context(BoundedContextStatus::Active);

    let err = event_store::register_command_type(
        &mapping,
        &bc,
        "PlaceOrder".into(),
        schema_v1(),
        Vec::new(),
        None,
        vec![sensitive_field("no_such_field", "amount")],
        Vec::new(),
        Vec::new(),
        false,
        None,
    )
    .unwrap_err();

    assert_eq!(err.code(), event_store::Error::InvalidSensitiveField.code());
}

/// rule-failure.RegisterCommandType.8
#[test]
fn register_command_type_rejects_a_tag_mapping_and_sensitive_field_overlap() {
    let mapping = access_mapping(RoleStatus::Active, AccessLevel::Admin);
    let bc = bounded_context(BoundedContextStatus::Active);

    let err = event_store::register_command_type(
        &mapping,
        &bc,
        "PlaceOrder".into(),
        schema_v1(),
        vec![tag_mapping("currency", "currency")],
        None,
        vec![sensitive_field("currency", "amount")],
        Vec::new(),
        Vec::new(),
        false,
        None,
    )
    .unwrap_err();

    assert_eq!(
        err.code(),
        event_store::Error::SensitiveFieldTagOverlap.code()
    );
}

#[test]
fn register_command_type_updates_in_place_and_bumps_schema_version_when_schema_changed() {
    let mapping = access_mapping(RoleStatus::Active, AccessLevel::Admin);
    let bc = bounded_context(BoundedContextStatus::Active);
    let existing = existing_command_type(schema_v1(), vec![tag_mapping("amount", "amount")]);

    let result = event_store::register_command_type(
        &mapping,
        &bc,
        "PlaceOrder".into(),
        schema_v2_added_optional_field(),
        vec![tag_mapping("amount", "amount")],
        None,
        Vec::new(),
        Vec::new(),
        Vec::new(),
        true,
        Some(&existing),
    )
    .unwrap();

    match result {
        CommandTypeRegistration::Updated(ct) => {
            assert_eq!(ct.schema_version, 2);
            assert!(ct.rest_trigger_allowed);
        }
        other => panic!("expected Updated, got {other:?}"),
    }
}

/// rule-failure.RegisterCommandType.9
#[test]
fn register_command_type_rejects_an_incompatible_schema_change() {
    let mapping = access_mapping(RoleStatus::Active, AccessLevel::Admin);
    let bc = bounded_context(BoundedContextStatus::Active);
    let existing = existing_command_type(schema_v1(), Vec::new());

    let err = event_store::register_command_type(
        &mapping,
        &bc,
        "PlaceOrder".into(),
        schema_v2_dropped_currency(),
        Vec::new(),
        None,
        Vec::new(),
        Vec::new(),
        Vec::new(),
        false,
        Some(&existing),
    )
    .unwrap_err();

    assert_eq!(err.code(), event_store::Error::SchemaIncompatible.code());
}

/// rule-failure.RegisterCommandType.10
#[test]
fn register_command_type_rejects_dropping_an_existing_tag_mapping_key() {
    let mapping = access_mapping(RoleStatus::Active, AccessLevel::Admin);
    let bc = bounded_context(BoundedContextStatus::Active);
    let existing = existing_command_type(schema_v1(), vec![tag_mapping("amount", "amount")]);

    let err = event_store::register_command_type(
        &mapping,
        &bc,
        "PlaceOrder".into(),
        schema_v1(),
        Vec::new(),
        None,
        Vec::new(),
        Vec::new(),
        Vec::new(),
        false,
        Some(&existing),
    )
    .unwrap_err();

    assert_eq!(err.code(), event_store::Error::TagMappingKeyDropped.code());
}

/// Compiled schemas are cached by their text (docs/architecture.md §127):
/// a changed schema is another entry and never answered by the old one's
/// validator, more distinct schemas than the cache holds stay correct, and
/// a schema or payload that doesn't parse still never validates.
#[test]
fn valid_payload_caches_compiled_schemas_by_content() {
    let schema = |minimum: i64| {
        format!(
            r#"{{"type":"object","properties":{{"n":{{"type":"integer","minimum":{minimum}}}}},"required":["n"]}}"#
        )
    };
    let five = r#"{"n":5}"#;
    assert!(skilj_core::event_store::valid_payload(&schema(0), five));
    assert!(skilj_core::event_store::valid_payload(&schema(0), five));
    assert!(!skilj_core::event_store::valid_payload(&schema(10), five));
    assert!(skilj_core::event_store::valid_payload(&schema(0), five));

    for minimum in 0..600 {
        assert_eq!(
            skilj_core::event_store::valid_payload(&schema(minimum), five),
            minimum <= 5,
            "minimum {minimum}"
        );
    }

    assert!(!skilj_core::event_store::valid_payload("not json", five));
    assert!(!skilj_core::event_store::valid_payload(
        &schema(0),
        "not json"
    ));
    assert!(!skilj_core::event_store::valid_payload(
        r#"{"type":"no-such-type"}"#,
        five
    ));
}

/// docs/architecture.md §211 - a `SensitiveField` may not use the subject
/// key secrets reserve, so an application's payload can never provision or
/// share a secret version's `EncryptionKey`.
#[test]
fn register_event_type_rejects_a_sensitive_field_in_the_secrets_namespace() {
    let mapping = access_mapping(RoleStatus::Active, AccessLevel::Admin);
    let bc = bounded_context(BoundedContextStatus::Active);
    let reserved = SensitiveField {
        subject_key: skilj_core::secrets::SUBJECT_KEY.into(),
        ..sensitive_field("currency", "amount")
    };

    let err = event_store::register_event_type(
        &mapping,
        &bc,
        "OrderPlaced".into(),
        schema_v1(),
        Vec::new(),
        None,
        vec![reserved],
        Vec::new(),
        Vec::new(),
        false,
        false,
        false,
        None,
        None,
        false,
        None,
        timestamp(0),
    )
    .unwrap_err();

    assert_eq!(
        err.code(),
        skilj_core::secrets::Error::ReservedSubjectKey.code()
    );
}

/// The same reservation on the command side - a command's payload is
/// protected by the same `SensitiveField` mechanism.
#[test]
fn register_command_type_rejects_a_sensitive_field_in_the_secrets_namespace() {
    let mapping = access_mapping(RoleStatus::Active, AccessLevel::Admin);
    let bc = bounded_context(BoundedContextStatus::Active);
    let reserved = SensitiveField {
        subject_key: skilj_core::secrets::SUBJECT_KEY.into(),
        ..sensitive_field("currency", "amount")
    };

    let err = event_store::register_command_type(
        &mapping,
        &bc,
        "PlaceOrder".into(),
        schema_v1(),
        Vec::new(),
        None,
        vec![reserved],
        Vec::new(),
        Vec::new(),
        false,
        None,
    )
    .unwrap_err();

    assert_eq!(
        err.code(),
        skilj_core::secrets::Error::ReservedSubjectKey.code()
    );
}

#[test]
fn scoped_admin_cannot_remove_record_security_by_reregistering_types() {
    let mut mapping = access_mapping(RoleStatus::Active, AccessLevel::Admin);
    mapping.scope = Some("tenant-a".into());
    let bc = bounded_context(BoundedContextStatus::Active);
    let existing = EventType {
        owner_tag_key: Some("currency".into()),
        ..existing_event_type(schema_v1(), vec![tag_mapping("currency", "currency")])
    };
    let err = event_store::register_event_type(
        &mapping,
        &bc,
        existing.name.clone(),
        existing.schema.clone(),
        existing.tag_mappings.clone(),
        None,
        vec![],
        vec![],
        vec![],
        false,
        false,
        false,
        None,
        None,
        false,
        Some(&existing),
        timestamp(0),
    )
    .unwrap_err();
    assert_eq!(err.code(), "unscoped_admin_required");
    let existing = existing_command_type(schema_v1(), vec![]);
    let err = event_store::register_command_type(
        &mapping,
        &bc,
        existing.name.clone(),
        existing.schema.clone(),
        vec![],
        None,
        vec![],
        vec![],
        vec![],
        false,
        Some(&existing),
    )
    .unwrap_err();
    assert_eq!(err.code(), "unscoped_admin_required");
}

// ---------------------------------------------------------------------
// SensitiveFieldSubjectAlias: cross-entry alias and duplicate checks
// (the panic fixed by snapshotting subject values before the in-place
// encryption loop, and the registration guard that prevents the
// unsupported declaration shape)
// ---------------------------------------------------------------------

/// A schema with three string fields so an alias (`note`'s subject_field
/// is `currency`, which is itself a sensitive field) can be declared.
fn schema_with_three_string_fields() -> String {
    r#"{"type":"object","properties":{"amount":{"type":"integer"},"currency":{"type":"string"},"note":{"type":"string"},"owner_id":{"type":"string"}},"required":["amount"]}"#.into()
}

/// The exact shape from the bug report: `note`'s `subject_field` is
/// `email`-equivalent (`currency`), which is also a sensitive `field`.
/// Registration must reject this rather than panicking on every write.
#[test]
fn register_event_type_rejects_a_sensitive_field_subject_aliasing_another_field() {
    let mapping = access_mapping(RoleStatus::Active, AccessLevel::Admin);
    let bc = bounded_context(BoundedContextStatus::Active);

    let err = event_store::register_event_type(
        &mapping,
        &bc,
        "OrderPlaced".into(),
        schema_with_three_string_fields(),
        Vec::new(),
        None,
        vec![
            sensitive_field("currency", "owner_id"),
            sensitive_field("note", "currency"), // subject_field aliases sf1.field
        ],
        Vec::new(),
        Vec::new(),
        false,
        false,
        false,
        None,
        None,
        false,
        None,
        timestamp(0),
    )
    .unwrap_err();

    assert_eq!(
        err.code(),
        event_store::Error::SensitiveFieldSubjectAlias.code()
    );
}

/// The reversed declaration order - still an alias (`currency`'s
/// `subject_field` is `note`, which is also a sensitive `field`).
#[test]
fn register_event_type_rejects_a_sensitive_field_subject_alias_in_reverse_order() {
    let mapping = access_mapping(RoleStatus::Active, AccessLevel::Admin);
    let bc = bounded_context(BoundedContextStatus::Active);

    let err = event_store::register_event_type(
        &mapping,
        &bc,
        "OrderPlaced".into(),
        schema_with_three_string_fields(),
        Vec::new(),
        None,
        vec![
            sensitive_field("note", "owner_id"),
            sensitive_field("currency", "note"), // subject_field aliases sf1.field
        ],
        Vec::new(),
        Vec::new(),
        false,
        false,
        false,
        None,
        None,
        false,
        None,
        timestamp(0),
    )
    .unwrap_err();

    assert_eq!(
        err.code(),
        event_store::Error::SensitiveFieldSubjectAlias.code()
    );
}

/// A sensitive field whose `subject_field` is its own `field` - a
/// self-alias that breaks the read path (the stored ciphertext is read
/// as the subject value, so the key lookup misses).
#[test]
fn register_event_type_rejects_a_self_aliasing_sensitive_field() {
    let mapping = access_mapping(RoleStatus::Active, AccessLevel::Admin);
    let bc = bounded_context(BoundedContextStatus::Active);

    let err = event_store::register_event_type(
        &mapping,
        &bc,
        "OrderPlaced".into(),
        schema_with_three_string_fields(),
        Vec::new(),
        None,
        vec![sensitive_field("currency", "currency")], // subject_field == field
        Vec::new(),
        Vec::new(),
        false,
        false,
        false,
        None,
        None,
        false,
        None,
        timestamp(0),
    )
    .unwrap_err();

    assert_eq!(
        err.code(),
        event_store::Error::SensitiveFieldSubjectAlias.code()
    );
}

/// Duplicate `field` entries double-encrypt (the second pass encrypts
/// the first's ciphertext), and the read path cannot undo that.
#[test]
fn register_event_type_rejects_duplicate_sensitive_field_entries() {
    let mapping = access_mapping(RoleStatus::Active, AccessLevel::Admin);
    let bc = bounded_context(BoundedContextStatus::Active);

    let err = event_store::register_event_type(
        &mapping,
        &bc,
        "OrderPlaced".into(),
        schema_with_three_string_fields(),
        Vec::new(),
        None,
        vec![
            sensitive_field("currency", "owner_id"),
            sensitive_field("currency", "note"), // duplicate field
        ],
        Vec::new(),
        Vec::new(),
        false,
        false,
        false,
        None,
        None,
        false,
        None,
        timestamp(0),
    )
    .unwrap_err();

    assert_eq!(
        err.code(),
        event_store::Error::SensitiveFieldSubjectAlias.code()
    );
}

/// Two sensitive fields sharing the same non-sensitive `subject_field`
/// is fine - neither aliases the other's `field`, and the fields are
/// distinct. This is the normal multi-field declaration.
#[test]
fn register_event_type_accepts_two_sensitive_fields_sharing_a_subject_field() {
    let mapping = access_mapping(RoleStatus::Active, AccessLevel::Admin);
    let bc = bounded_context(BoundedContextStatus::Active);

    let result = event_store::register_event_type(
        &mapping,
        &bc,
        "OrderPlaced".into(),
        schema_with_three_string_fields(),
        Vec::new(),
        None,
        vec![
            sensitive_field("currency", "owner_id"),
            sensitive_field("note", "owner_id"), // same subject_field, different field
        ],
        Vec::new(),
        Vec::new(),
        false,
        false,
        false,
        None,
        None,
        false,
        None,
        timestamp(0),
    )
    .unwrap();

    assert_eq!(result.event_type().sensitive_fields.len(), 2);
}

/// The alias check for command types - same reasoning as for event types.
#[test]
fn register_command_type_rejects_a_sensitive_field_subject_aliasing_another_field() {
    let mapping = access_mapping(RoleStatus::Active, AccessLevel::Admin);
    let bc = bounded_context(BoundedContextStatus::Active);

    let err = event_store::register_command_type(
        &mapping,
        &bc,
        "PlaceOrder".into(),
        schema_with_three_string_fields(),
        Vec::new(),
        None,
        vec![
            sensitive_field("currency", "owner_id"),
            sensitive_field("note", "currency"), // subject_field aliases sf1.field
        ],
        Vec::new(),
        Vec::new(),
        false,
        None,
    )
    .unwrap_err();

    assert_eq!(
        err.code(),
        event_store::Error::SensitiveFieldSubjectAlias.code()
    );
}

/// The alias check for command types - duplicate field.
#[test]
fn register_command_type_rejects_duplicate_sensitive_field_entries() {
    let mapping = access_mapping(RoleStatus::Active, AccessLevel::Admin);
    let bc = bounded_context(BoundedContextStatus::Active);

    let err = event_store::register_command_type(
        &mapping,
        &bc,
        "PlaceOrder".into(),
        schema_with_three_string_fields(),
        Vec::new(),
        None,
        vec![
            sensitive_field("currency", "owner_id"),
            sensitive_field("currency", "note"), // duplicate field
        ],
        Vec::new(),
        Vec::new(),
        false,
        None,
    )
    .unwrap_err();

    assert_eq!(
        err.code(),
        event_store::Error::SensitiveFieldSubjectAlias.code()
    );
}

/// `event_type_declaration_problems` reports the alias so the `doctor`
/// command can surface it for types already in the database.
#[test]
fn declaration_problems_reports_a_sensitive_field_subject_alias() {
    let mut declared = existing_event_type(schema_with_three_string_fields(), Vec::new());
    declared.sensitive_fields = vec![
        sensitive_field("currency", "owner_id"),
        sensitive_field("note", "currency"), // subject_field aliases sf1.field
    ];

    let problems = event_store::event_type_declaration_problems(&declared, None);

    assert!(problems
        .iter()
        .any(|p| { p.error.code() == event_store::Error::SensitiveFieldSubjectAlias.code() }));
}

/// `event_type_declaration_problems` reports duplicate field entries.
#[test]
fn declaration_problems_reports_duplicate_sensitive_field_entries() {
    let mut declared = existing_event_type(schema_with_three_string_fields(), Vec::new());
    declared.sensitive_fields = vec![
        sensitive_field("currency", "owner_id"),
        sensitive_field("currency", "note"), // duplicate field
    ];

    let problems = event_store::event_type_declaration_problems(&declared, None);

    assert!(problems
        .iter()
        .any(|p| { p.error.code() == event_store::Error::SensitiveFieldSubjectAlias.code() }));
}

/// `event_type_declaration_problems` does NOT report a problem for a
/// clean multi-field declaration with no alias or duplicate.
#[test]
fn declaration_problems_accepts_two_sensitive_fields_sharing_a_subject_field() {
    let mut declared = existing_event_type(schema_with_three_string_fields(), Vec::new());
    declared.sensitive_fields = vec![
        sensitive_field("currency", "owner_id"),
        sensitive_field("note", "owner_id"), // same subject_field, different field
    ];

    let problems = event_store::event_type_declaration_problems(&declared, None);

    assert!(!problems
        .iter()
        .any(|p| { p.error.code() == event_store::Error::SensitiveFieldSubjectAlias.code() }));
}

/// Re-registering an `EventType` with an evolved backwards-compatible schema
/// when `schema_version` is already `i64::MAX` must return
/// `schema_version_overflow` instead of overflowing.
#[test]
fn register_event_type_rejects_schema_version_overflow() {
    let mapping = access_mapping(RoleStatus::Active, AccessLevel::Admin);
    let bc = bounded_context(BoundedContextStatus::Active);
    let existing = EventType {
        schema_version: i64::MAX,
        ..existing_event_type(schema_v1(), Vec::new())
    };

    match event_store::register_event_type(
        &mapping,
        &bc,
        "OrderPlaced".into(),
        schema_v2_added_optional_field(),
        Vec::new(),
        None,
        Vec::new(),
        Vec::new(),
        Vec::new(),
        false,
        false,
        false,
        None,
        None,
        false,
        Some(&existing),
        timestamp(0),
    ) {
        Err(err) => assert_eq!(SkiljRejection::code(&err), "schema_version_overflow"),
        Ok(other) => panic!("expected schema_version_overflow error, got {other:?}"),
    }

    match event_store::register_event_type(
        &mapping,
        &bc,
        "OrderPlaced".into(),
        schema_v1(),
        Vec::new(),
        None,
        Vec::new(),
        Vec::new(),
        Vec::new(),
        false,
        false,
        false,
        None,
        None,
        false,
        Some(&existing),
        timestamp(0),
    ) {
        Ok(registration) => assert_eq!(registration.event_type().schema_version, i64::MAX),
        Err(err) => panic!("unchanged schema at i64::MAX should succeed, got {err:?}"),
    }
}

/// Re-registering a `CommandType` with an evolved backwards-compatible schema
/// when `schema_version` is already `i64::MAX` must return
/// `schema_version_overflow` instead of overflowing.
#[test]
fn register_command_type_rejects_schema_version_overflow() {
    let mapping = access_mapping(RoleStatus::Active, AccessLevel::Admin);
    let bc = bounded_context(BoundedContextStatus::Active);
    let existing = CommandType {
        schema_version: i64::MAX,
        ..existing_command_type(schema_v1(), Vec::new())
    };

    match event_store::register_command_type(
        &mapping,
        &bc,
        "PlaceOrder".into(),
        schema_v2_added_optional_field(),
        Vec::new(),
        None,
        Vec::new(),
        Vec::new(),
        Vec::new(),
        false,
        Some(&existing),
    ) {
        Err(err) => assert_eq!(SkiljRejection::code(&err), "schema_version_overflow"),
        Ok(other) => panic!("expected schema_version_overflow error, got {other:?}"),
    }

    match event_store::register_command_type(
        &mapping,
        &bc,
        "PlaceOrder".into(),
        schema_v1(),
        Vec::new(),
        None,
        Vec::new(),
        Vec::new(),
        Vec::new(),
        false,
        Some(&existing),
    ) {
        Ok(registration) => assert_eq!(registration.command_type().schema_version, i64::MAX),
        Err(err) => panic!("unchanged schema at i64::MAX should succeed, got {err:?}"),
    }
}
