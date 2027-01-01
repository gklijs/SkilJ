//! Tests for the private-field mechanism (docs/architecture.md's own
//! write-up of this pass) - a third field-level protection, alongside
//! `sensitive_fields` (crypto-shredding-shaped PII protection, subject
//! named by the payload) and the owner-tag `scope` cross-tenant series
//! ([§23](../../docs/architecture.md#cross-tenant-projection-read-fix-owner-tag)-30). Unlike both of those, this is a plain read-time redaction
//! rule with no encryption anywhere behind it: a private field is always
//! stored in plaintext, and `own`/`capability`/`addressed` each name a
//! different default reader for it (see `value PrivateField` in the
//! spec).
//!
//! Every function this pass touches (`valid_private_fields`,
//! `is_default_private_reader`, `render_event`/`render_command`'s own
//! redaction pass, `redact_private_fields`,
//! `grant_private_field_access_for_event`/`_for_command`,
//! `revoke_private_field_access`, `list_private_field_grants`) is pure -
//! no Postgres - the same "test the layer in isolation" shape
//! `event_owner_scoping.rs`/`command_owner_scoping.rs` already use. The
//! DB round-trip of `EventType.private_fields`/`CommandType.private_fields`/
//! `PrivateFieldGrant` itself is covered by `persistence.rs`'s existing
//! whole-struct `assert_eq!` round-trip convention.
#![expect(
    clippy::unwrap_used,
    reason = "integration test helpers; allow-unwrap-in-tests skips only #[test] fns and #[cfg(test)] modules"
)]

use jiff::Timestamp;
use skilj_core::access_control::{
    self, AccessLevel, PrivateFieldGrant, Role, RoleAccessMapping, RoleStatus, TokenStatus,
};
use skilj_core::error::SkiljRejection;
use skilj_core::event_store::{
    self, BoundedContext, BoundedContextStatus, Command, CommandType, Event, EventOrigin, EventType,
};
use skilj_core::shared::{Metadata, PrivateField, PrivateFieldKind, TagMapping};

// ---------------------------------------------------------------------
// Fixtures
// ---------------------------------------------------------------------

fn timestamp(secs: i64) -> jiff::Timestamp {
    Timestamp::new(secs, 0).unwrap()
}

fn bounded_context() -> BoundedContext {
    BoundedContext {
        name: "helpdesk".into(),
        status: BoundedContextStatus::Active,
        created_at: timestamp(0),
        created_by: skilj_core::bootstrap::ContextCreator::SystemCreator,
        template: None,
    }
}

fn role(id: &str, name: &str, external_subject: &str) -> Role {
    Role {
        identity_subject_key: None,
        id: id.into(),
        external_subject: external_subject.into(),
        name: name.into(),
        superadmin: false,
        status: RoleStatus::Active,
        created_at: timestamp(0),
        revoked_at: None,
    }
}

fn access_mapping(role: Role, level: AccessLevel) -> RoleAccessMapping {
    RoleAccessMapping {
        role,
        bounded_context: bounded_context(),
        level,
        can_read_sensitive: false,
        scope: None,
        capabilities: Default::default(),
        delegable: Default::default(),
        status: RoleStatus::Active,
        created_at: timestamp(0),
        revoked_at: None,
    }
}

fn own_field() -> PrivateField {
    PrivateField {
        field: "note".into(),
        kind: PrivateFieldKind::Own,
        capability: None,
        addressee_field: None,
    }
}

fn capability_field(capability: &str) -> PrivateField {
    PrivateField {
        field: "note".into(),
        kind: PrivateFieldKind::Capability,
        capability: Some(capability.into()),
        addressee_field: None,
    }
}

fn addressed_field() -> PrivateField {
    PrivateField {
        field: "note".into(),
        kind: PrivateFieldKind::Addressed,
        capability: None,
        addressee_field: Some("addressee_id".into()),
    }
}

/// A second addressed field, on the same type as an own field, so a test
/// can prove entitlement is per field rather than per record.
fn addressed_message_field() -> PrivateField {
    PrivateField {
        field: "message".into(),
        ..addressed_field()
    }
}

/// A schema real enough for `valid_private_fields` to resolve `note`,
/// `message` and `addressee_id` as real leaves.
fn schema() -> String {
    r#"{"properties":{"note":{"type":"string"},"message":{"type":"string"},"addressee_id":{"type":"string"}}}"#.into()
}

fn event_type(private_fields: Vec<PrivateField>) -> EventType {
    EventType {
        bounded_context: bounded_context(),
        name: "TicketNoteAdded".into(),
        schema: schema(),
        schema_version: 1,
        tag_mappings: Vec::new(),
        owner_tag_key: None,
        sensitive_fields: Vec::new(),
        private_fields,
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

fn command_type(private_fields: Vec<PrivateField>) -> CommandType {
    CommandType {
        bounded_context: bounded_context(),
        name: "AddTicketNote".into(),
        schema: schema(),
        schema_version: 1,
        tag_mappings: Vec::new(),
        owner_tag_key: None,
        sensitive_fields: Vec::new(),
        private_fields,
        blob_fields: Vec::new(),
        rest_trigger_allowed: false,
    }
}

fn event(et: &EventType, sequence: i64, client_id: &str, payload: &str) -> Event {
    Event {
        bounded_context: bounded_context(),
        event_type: et.clone(),
        payload: payload.into(),
        metadata: Metadata {
            r#type: et.name.clone(),
            version: 1,
            client_id: client_id.into(),
            created_at: timestamp(0),
            correlation_id: None,
            causation_id: None,
        },
        sequence,
        tags: Vec::new(),
        encryption_keys: Vec::new(),
        origin: EventOrigin::DirectlyCreated,
    }
}

fn command(ct: &CommandType, id: &str, client_id: &str, payload: &str) -> Command {
    Command {
        id: id.into(),
        bounded_context: bounded_context(),
        command_type: ct.clone(),
        payload: payload.into(),
        metadata: Metadata {
            r#type: ct.name.clone(),
            version: 1,
            client_id: client_id.into(),
            created_at: timestamp(0),
            correlation_id: None,
            causation_id: None,
        },
        encryption_keys: Vec::new(),
        consistency_tags: Vec::new(),
        consistency_query: Vec::new(),
        consistency_boundary: None,
    }
}

fn no_key(_: &str, _: &str) -> Option<skilj_core::encryption::DataKey> {
    unreachable!("no sensitive fields in these tests")
}

fn blanket_grant(grantor: Role, grantee: Role) -> PrivateFieldGrant {
    PrivateFieldGrant {
        id: "grant-1".into(),
        bounded_context: bounded_context(),
        grantor,
        grantee,
        event_sequence: None,
        command_id: None,
        field: None,
        status: TokenStatus::Active,
        created_at: timestamp(0),
        revoked_at: None,
    }
}

// ---------------------------------------------------------------------
// valid_private_fields
// ---------------------------------------------------------------------

#[test]
fn valid_private_fields_accepts_a_real_own_field() {
    assert!(event_store::valid_private_fields(&schema(), &[own_field()]));
}

#[test]
fn valid_private_fields_accepts_a_real_capability_field() {
    assert!(event_store::valid_private_fields(
        &schema(),
        &[capability_field("staff")]
    ));
}

#[test]
fn valid_private_fields_accepts_a_real_addressed_field() {
    assert!(event_store::valid_private_fields(
        &schema(),
        &[addressed_field()]
    ));
}

#[test]
fn valid_private_fields_rejects_a_field_the_schema_does_not_declare() {
    let mut f = own_field();
    f.field = "no_such_field".into();
    assert!(!event_store::valid_private_fields(&schema(), &[f]));
}

#[test]
fn valid_private_fields_rejects_a_capability_field_missing_its_capability() {
    let mut f = capability_field("staff");
    f.capability = None;
    assert!(!event_store::valid_private_fields(&schema(), &[f]));
}

#[test]
fn valid_private_fields_rejects_an_own_field_carrying_a_capability() {
    let mut f = own_field();
    f.capability = Some("staff".into());
    assert!(!event_store::valid_private_fields(&schema(), &[f]));
}

#[test]
fn valid_private_fields_rejects_an_addressed_field_missing_its_addressee_field() {
    let mut f = addressed_field();
    f.addressee_field = None;
    assert!(!event_store::valid_private_fields(&schema(), &[f]));
}

#[test]
fn valid_private_fields_rejects_an_addressed_field_whose_addressee_field_is_undeclared() {
    let mut f = addressed_field();
    f.addressee_field = Some("no_such_field".into());
    assert!(!event_store::valid_private_fields(&schema(), &[f]));
}

#[test]
fn valid_private_fields_is_vacuously_true_when_empty() {
    assert!(event_store::valid_private_fields(&schema(), &[]));
}

// ---------------------------------------------------------------------
// RegisterEventType/RegisterCommandType - the two new requires clauses
// ---------------------------------------------------------------------

#[test]
fn register_event_type_rejects_a_private_field_naming_an_undeclared_field() {
    let mapping = access_mapping(role("admin", "Admin", "admin@x"), AccessLevel::Admin);
    let mut f = own_field();
    f.field = "no_such_field".into();

    let err = event_store::register_event_type(
        &mapping,
        &bounded_context(),
        "TicketNoteAdded".into(),
        schema(),
        Vec::new(),
        None,
        Vec::new(),
        vec![f],
        Vec::new(),
        false,
        true,
        false,
        None,
        None,
        true,
        None,
        timestamp(0),
    )
    .unwrap_err();

    assert_eq!(err.code(), event_store::Error::InvalidPrivateField.code());
}

#[test]
fn register_event_type_rejects_a_private_field_that_is_also_a_tag_mapping() {
    let mapping = access_mapping(role("admin", "Admin", "admin@x"), AccessLevel::Admin);
    let mut f = own_field();
    f.field = "note".into();

    let err = event_store::register_event_type(
        &mapping,
        &bounded_context(),
        "TicketNoteAdded".into(),
        schema(),
        vec![TagMapping {
            key: "note".into(),
            field: "note".into(),
            blind: false,
        }],
        None,
        Vec::new(),
        vec![f],
        Vec::new(),
        false,
        true,
        false,
        None,
        None,
        true,
        None,
        timestamp(0),
    )
    .unwrap_err();

    assert_eq!(err.code(), event_store::Error::PrivateFieldOverlap.code());
}

#[test]
fn register_event_type_rejects_a_private_field_that_is_also_sensitive() {
    let mapping = access_mapping(role("admin", "Admin", "admin@x"), AccessLevel::Admin);

    let err = event_store::register_event_type(
        &mapping,
        &bounded_context(),
        "TicketNoteAdded".into(),
        schema(),
        Vec::new(),
        None,
        vec![skilj_core::shared::SensitiveField {
            field: "note".into(),
            subject_key: "user".into(),
            subject_field: "addressee_id".into(),
        }],
        vec![own_field()],
        Vec::new(),
        false,
        true,
        false,
        None,
        None,
        true,
        None,
        timestamp(0),
    )
    .unwrap_err();

    assert_eq!(err.code(), event_store::Error::PrivateFieldOverlap.code());
}

#[test]
fn register_event_type_accepts_a_real_private_field() {
    let mapping = access_mapping(role("admin", "Admin", "admin@x"), AccessLevel::Admin);

    let registration = event_store::register_event_type(
        &mapping,
        &bounded_context(),
        "TicketNoteAdded".into(),
        schema(),
        Vec::new(),
        None,
        Vec::new(),
        vec![own_field()],
        Vec::new(),
        false,
        true,
        false,
        None,
        None,
        true,
        None,
        timestamp(0),
    )
    .unwrap();

    assert_eq!(registration.event_type().private_fields, vec![own_field()]);
}

// ---------------------------------------------------------------------
// is_default_private_reader
// ---------------------------------------------------------------------

#[test]
fn is_default_private_reader_holds_for_the_events_own_creator() {
    let et = event_type(vec![own_field()]);
    let e = event(&et, 0, "role-1", r#"{"note":"private"}"#);
    let creator = role("role-1", "Agent", "agent@x");

    assert!(event_store::is_default_private_reader(&e, &creator));
}

#[test]
fn is_default_private_reader_fails_for_a_different_role() {
    let et = event_type(vec![own_field()]);
    let e = event(&et, 0, "role-1", r#"{"note":"private"}"#);
    let someone_else = role("role-2", "Other Agent", "other@x");

    assert!(!event_store::is_default_private_reader(&e, &someone_else));
}

#[test]
fn is_default_private_reader_holds_for_the_payloads_own_addressee() {
    let et = event_type(vec![addressed_field()]);
    let e = event(
        &et,
        0,
        "creator-role",
        r#"{"note":"for you","addressee_id":"customer@x"}"#,
    );
    let addressee = role("cust-role", "Customer", "customer@x");

    assert!(event_store::is_default_private_reader(&e, &addressee));
}

#[test]
fn is_default_private_reader_fails_closed_when_the_addressee_field_is_absent() {
    let et = event_type(vec![addressed_field()]);
    let e = event(&et, 0, "creator-role", r#"{"note":"for you"}"#);
    let someone = role("cust-role", "Customer", "customer@x");

    assert!(!event_store::is_default_private_reader(&e, &someone));
}

#[test]
fn is_default_private_reader_fails_for_a_type_declaring_only_capability_kind_fields() {
    let et = event_type(vec![capability_field("staff")]);
    let e = event(&et, 0, "role-1", r#"{"note":"internal"}"#);
    let creator = role("role-1", "Agent", "agent@x");

    // Even the creator is not the "default reader" of a capability-kind field -
    // there is no default reader to be, see enum PrivateFieldKind.
    assert!(!event_store::is_default_private_reader(&e, &creator));
}

#[test]
fn is_default_private_reader_works_identically_for_commands() {
    let ct = command_type(vec![own_field()]);
    let c = command(&ct, "cmd-1", "role-1", r#"{"note":"private"}"#);
    let creator = role("role-1", "Agent", "agent@x");
    let someone_else = role("role-2", "Other", "other@x");

    assert!(event_store::is_default_private_reader(&c, &creator));
    assert!(!event_store::is_default_private_reader(&c, &someone_else));
}

// ---------------------------------------------------------------------
// render_event's third redaction pass
// ---------------------------------------------------------------------

#[test]
fn render_event_leaves_an_own_field_visible_to_its_creator() {
    let et = event_type(vec![own_field()]);
    let e = event(&et, 0, "role-1", r#"{"note":"private"}"#);
    let mapping = access_mapping(role("role-1", "Agent", "agent@x"), AccessLevel::Admin);

    let rendered = event_store::render_event(&e, &mapping, &no_key, &[]);

    assert_eq!(rendered, r#"{"note":"private"}"#);
}

#[test]
fn render_event_redacts_an_own_field_from_a_non_creator_to_null() {
    let et = event_type(vec![own_field()]);
    let e = event(&et, 0, "role-1", r#"{"note":"private"}"#);
    let mapping = access_mapping(role("role-2", "Other Agent", "other@x"), AccessLevel::Admin);

    let rendered = event_store::render_event(&e, &mapping, &no_key, &[]);

    assert_eq!(rendered, r#"{"note":null}"#);
}

fn staff_mapping(role: Role, level: AccessLevel, capabilities: &[&str]) -> RoleAccessMapping {
    let mut mapping = access_mapping(role, level);
    mapping.capabilities = capabilities.iter().map(|c| c.to_string()).collect();
    mapping
}

#[test]
fn render_event_leaves_a_capability_field_visible_to_a_grant_holding_it() {
    let et = event_type(vec![capability_field("staff")]);
    let e = event(&et, 0, "someone", r#"{"note":"internal"}"#);
    let mapping = staff_mapping(
        role("role-9", "anything", "a@x"),
        AccessLevel::Read,
        &["staff"],
    );

    let rendered = event_store::render_event(&e, &mapping, &no_key, &[]);

    assert_eq!(rendered, r#"{"note":"internal"}"#);
}

#[test]
fn render_event_redacts_a_capability_field_from_a_grant_without_it() {
    let et = event_type(vec![capability_field("staff")]);
    let e = event(&et, 0, "someone", r#"{"note":"internal"}"#);
    let mapping = staff_mapping(
        role("role-9", "customer", "cust@x"),
        AccessLevel::Admin,
        &["other"],
    );

    let rendered = event_store::render_event(&e, &mapping, &no_key, &[]);

    assert_eq!(rendered, r#"{"note":null}"#);
}

/// The regression this whole change exists for: a Role merely *named*
/// `staff`, at admin level, and even a superadmin, opens nothing - only
/// the capability does.
#[test]
fn render_event_ignores_role_name_level_and_superadmin() {
    let et = event_type(vec![capability_field("staff")]);
    let e = event(&et, 0, "someone", r#"{"note":"internal"}"#);
    let mut named = role("role-9", "staff", "staff@x");
    named.superadmin = true;
    let mapping = staff_mapping(named, AccessLevel::Admin, &[]);

    let rendered = event_store::render_event(&e, &mapping, &no_key, &[]);

    assert_eq!(rendered, r#"{"note":null}"#);
}

#[test]
fn render_event_leaves_an_addressed_field_visible_to_the_addressee() {
    let et = event_type(vec![addressed_field()]);
    let e = event(
        &et,
        0,
        "creator-role",
        r#"{"note":"for you","addressee_id":"customer@x"}"#,
    );
    let mapping = access_mapping(
        role("cust-role", "Customer", "customer@x"),
        AccessLevel::Admin,
    );

    let rendered = event_store::render_event(&e, &mapping, &no_key, &[]);

    assert_eq!(
        rendered,
        r#"{"addressee_id":"customer@x","note":"for you"}"#
    );
}

#[test]
fn render_event_redacts_an_addressed_field_from_anyone_else() {
    let et = event_type(vec![addressed_field()]);
    let e = event(
        &et,
        0,
        "creator-role",
        r#"{"note":"for you","addressee_id":"customer@x"}"#,
    );
    let mapping = access_mapping(
        role("other-role", "Someone Else", "else@x"),
        AccessLevel::Admin,
    );

    let rendered = event_store::render_event(&e, &mapping, &no_key, &[]);

    assert_eq!(rendered, r#"{"addressee_id":"customer@x","note":null}"#);
}

/// #136: a type may declare both kinds on one record. Each field has its
/// own default reader, so the creator does not thereby read what was
/// addressed to the customer, and the customer does not thereby read the
/// creator's own note.
#[test]
fn render_event_decides_each_fields_default_reader_separately() {
    let et = event_type(vec![own_field(), addressed_message_field()]);
    let e = event(
        &et,
        0,
        "role-1",
        r#"{"note":"creator only","message":"for the customer","addressee_id":"customer@x"}"#,
    );
    let creator = access_mapping(role("role-1", "Agent", "agent@x"), AccessLevel::Admin);
    let customer = access_mapping(
        role("cust-role", "Customer", "customer@x"),
        AccessLevel::Admin,
    );

    assert_eq!(
        event_store::render_event(&e, &creator, &no_key, &[]),
        r#"{"addressee_id":"customer@x","message":null,"note":"creator only"}"#
    );
    assert_eq!(
        event_store::render_event(&e, &customer, &no_key, &[]),
        r#"{"addressee_id":"customer@x","message":"for the customer","note":null}"#
    );
}

#[test]
fn render_event_a_per_record_grant_opens_an_own_field_to_its_grantee() {
    let et = event_type(vec![own_field()]);
    let e = event(&et, 0, "role-1", r#"{"note":"private"}"#);
    let grantee = role("role-2", "Colleague", "colleague@x");
    let mapping = access_mapping(grantee.clone(), AccessLevel::Admin);
    let grant = PrivateFieldGrant {
        id: "grant-1".into(),
        bounded_context: bounded_context(),
        grantor: role("role-1", "Agent", "agent@x"),
        grantee,
        event_sequence: Some(0),
        command_id: None,
        field: None,
        status: TokenStatus::Active,
        created_at: timestamp(0),
        revoked_at: None,
    };

    let rendered = event_store::render_event(&e, &mapping, &no_key, &[grant]);

    assert_eq!(rendered, r#"{"note":"private"}"#);
}

#[test]
fn render_event_a_per_record_grant_does_not_open_a_different_record() {
    let et = event_type(vec![own_field()]);
    let e = event(&et, 5, "role-1", r#"{"note":"private"}"#); // sequence 5, not 0
    let grantee = role("role-2", "Colleague", "colleague@x");
    let mapping = access_mapping(grantee.clone(), AccessLevel::Admin);
    let grant = PrivateFieldGrant {
        id: "grant-1".into(),
        bounded_context: bounded_context(),
        grantor: role("role-1", "Agent", "agent@x"),
        grantee,
        event_sequence: Some(0), // names a different event
        command_id: None,
        field: None,
        status: TokenStatus::Active,
        created_at: timestamp(0),
        revoked_at: None,
    };

    let rendered = event_store::render_event(&e, &mapping, &no_key, &[grant]);

    assert_eq!(rendered, r#"{"note":null}"#);
}

#[test]
fn render_event_a_blanket_grant_opens_every_record_the_grantor_is_the_default_reader_of() {
    let et = event_type(vec![own_field()]);
    let e1 = event(&et, 0, "role-1", r#"{"note":"first"}"#);
    let e2 = event(&et, 1, "role-1", r#"{"note":"second"}"#);
    let grantor = role("role-1", "Agent", "agent@x");
    let grantee = role("role-2", "Colleague", "colleague@x");
    let mapping = access_mapping(grantee.clone(), AccessLevel::Admin);
    let grant = blanket_grant(grantor, grantee);

    assert_eq!(
        event_store::render_event(&e1, &mapping, &no_key, std::slice::from_ref(&grant)),
        r#"{"note":"first"}"#
    );
    assert_eq!(
        event_store::render_event(&e2, &mapping, &no_key, &[grant]),
        r#"{"note":"second"}"#
    );
}

#[test]
fn render_event_a_blanket_grant_never_reaches_past_what_its_own_grantor_could_reach() {
    let et = event_type(vec![own_field()]);
    // Created by someone other than the grantor - the grantor is not this
    // record's own default reader, so the blanket grant re-derived
    // against it fails, exactly as a per-record grant would.
    let e = event(&et, 0, "someone-else", r#"{"note":"not the grantors"}"#);
    let grantor = role("role-1", "Agent", "agent@x");
    let grantee = role("role-2", "Colleague", "colleague@x");
    let mapping = access_mapping(grantee.clone(), AccessLevel::Admin);
    let grant = blanket_grant(grantor, grantee);

    let rendered = event_store::render_event(&e, &mapping, &no_key, &[grant]);

    assert_eq!(rendered, r#"{"note":null}"#);
}

#[test]
fn render_event_a_revoked_grant_no_longer_opens_the_field() {
    let et = event_type(vec![own_field()]);
    let e = event(&et, 0, "role-1", r#"{"note":"private"}"#);
    let grantee = role("role-2", "Colleague", "colleague@x");
    let mapping = access_mapping(grantee.clone(), AccessLevel::Admin);
    let grant = PrivateFieldGrant {
        status: TokenStatus::Revoked,
        revoked_at: Some(timestamp(1)),
        ..blanket_grant(role("role-1", "Agent", "agent@x"), grantee)
    };

    let rendered = event_store::render_event(&e, &mapping, &no_key, &[grant]);

    assert_eq!(rendered, r#"{"note":null}"#);
}

/// #135: a grant whose own grantor has been revoked stops reaching its
/// grantee, even though the grant row is still `active`.
#[test]
fn render_event_a_blanket_grant_from_a_revoked_grantor_no_longer_opens_the_field() {
    let et = event_type(vec![own_field()]);
    let e = event(&et, 0, "role-1", r#"{"note":"private"}"#);
    let grantee = role("role-2", "Colleague", "colleague@x");
    let mapping = access_mapping(grantee.clone(), AccessLevel::Admin);
    let revoked_grantor = Role {
        status: RoleStatus::Revoked,
        revoked_at: Some(timestamp(1)),
        ..role("role-1", "Agent", "agent@x")
    };
    let grant = blanket_grant(revoked_grantor, grantee);

    let rendered = event_store::render_event(&e, &mapping, &no_key, &[grant]);

    assert_eq!(rendered, r#"{"note":null}"#);
}

#[test]
fn render_event_a_per_record_grant_from_a_revoked_grantor_no_longer_opens_the_field() {
    let et = event_type(vec![own_field()]);
    let e = event(&et, 0, "role-1", r#"{"note":"private"}"#);
    let grantee = role("role-2", "Colleague", "colleague@x");
    let mapping = access_mapping(grantee.clone(), AccessLevel::Admin);
    let revoked_grantor = Role {
        status: RoleStatus::Revoked,
        revoked_at: Some(timestamp(1)),
        ..role("role-1", "Agent", "agent@x")
    };
    let grant = PrivateFieldGrant {
        event_sequence: Some(0),
        ..blanket_grant(revoked_grantor, grantee)
    };

    let rendered = event_store::render_event(&e, &mapping, &no_key, &[grant]);

    assert_eq!(rendered, r#"{"note":null}"#);
}

#[test]
fn render_command_redacts_the_same_way_render_event_does() {
    let ct = command_type(vec![own_field()]);
    let c = command(&ct, "cmd-1", "role-1", r#"{"note":"private"}"#);
    let creator = access_mapping(role("role-1", "Agent", "agent@x"), AccessLevel::Admin);
    let stranger = access_mapping(role("role-2", "Other", "other@x"), AccessLevel::Admin);

    assert_eq!(
        event_store::render_command(&c, &creator, &no_key, &[]),
        r#"{"note":"private"}"#
    );
    assert_eq!(
        event_store::render_command(&c, &stranger, &no_key, &[]),
        r#"{"note":null}"#
    );
}

// ---------------------------------------------------------------------
// redact_private_fields - the REST track's unconditional counterpart
// ---------------------------------------------------------------------

#[test]
fn redact_private_fields_nulls_an_own_field_unconditionally() {
    let et = event_type(vec![own_field()]);
    let e = event(&et, 0, "role-1", r#"{"note":"private"}"#);

    let redacted = event_store::redact_private_fields(&e);

    assert_eq!(redacted.payload, r#"{"note":null}"#);
}

#[test]
fn redact_private_fields_nulls_a_capability_field_unconditionally() {
    let et = event_type(vec![capability_field("staff")]);
    let e = event(&et, 0, "role-1", r#"{"note":"internal"}"#);

    let redacted = event_store::redact_private_fields(&e);

    assert_eq!(redacted.payload, r#"{"note":null}"#);
}

#[test]
fn redact_private_fields_is_a_no_op_when_the_type_declares_none() {
    let et = event_type(Vec::new());
    let e = event(&et, 0, "role-1", r#"{"note":"plain"}"#);

    let redacted = event_store::redact_private_fields(&e);

    assert_eq!(redacted.payload, r#"{"note":"plain"}"#);
}

// ---------------------------------------------------------------------
// A grant naming one field (issue #155)
// ---------------------------------------------------------------------

/// An event with an `own` note and a `message` addressed to the customer.
const MIXED_PAYLOAD: &str = r#"{"note":"mine","message":"yours","addressee_id":"customer@x"}"#;

fn mixed_event(sequence: i64) -> Event {
    let et = event_type(vec![own_field(), addressed_message_field()]);
    event(&et, sequence, "role-1", MIXED_PAYLOAD)
}

fn field_grant(
    grantor: Role,
    grantee: Role,
    event_sequence: Option<i64>,
    field: &str,
) -> PrivateFieldGrant {
    PrivateFieldGrant {
        event_sequence,
        field: Some(field.into()),
        ..blanket_grant(grantor, grantee)
    }
}

fn agent() -> Role {
    role("role-1", "Agent", "agent@x")
}

fn colleague() -> Role {
    role("role-2", "Colleague", "colleague@x")
}

fn customer() -> Role {
    role("role-3", "Customer", "customer@x")
}

fn rendered_for_colleague(e: &Event, grant: PrivateFieldGrant) -> serde_json::Value {
    let mapping = access_mapping(colleague(), AccessLevel::Read);
    let rendered = event_store::render_event(e, &mapping, &no_key, &[grant]);
    serde_json::from_str(&rendered).unwrap()
}

#[test]
fn a_per_record_grant_naming_a_field_opens_that_field_alone() {
    let grant = field_grant(agent(), colleague(), Some(0), "note");
    let rendered = rendered_for_colleague(&mixed_event(0), grant);
    assert_eq!(rendered["note"], "mine");
    assert_eq!(rendered["message"], serde_json::Value::Null);
}

#[test]
fn a_per_record_grant_naming_a_field_does_not_open_another_record() {
    let grant = field_grant(agent(), colleague(), Some(0), "note");
    let rendered = rendered_for_colleague(&mixed_event(5), grant);
    assert_eq!(rendered["note"], serde_json::Value::Null);
}

#[test]
fn a_blanket_grant_naming_a_field_opens_that_field_where_the_grantor_reads_it() {
    let grant = field_grant(agent(), colleague(), None, "note");
    let rendered = rendered_for_colleague(&mixed_event(7), grant);
    assert_eq!(rendered["note"], "mine");
    assert_eq!(rendered["message"], serde_json::Value::Null);
}

#[test]
fn a_blanket_grant_is_re_derived_per_field_not_per_record() {
    // The addressee is a default reader of this record, but not of `note`,
    // so its blanket grant opens `message` and not `note`, named or not.
    let named = field_grant(customer(), colleague(), None, "note");
    assert_eq!(
        rendered_for_colleague(&mixed_event(7), named)["note"],
        serde_json::Value::Null
    );
    let rendered = rendered_for_colleague(&mixed_event(7), blanket_grant(customer(), colleague()));
    assert_eq!(rendered["note"], serde_json::Value::Null);
    assert_eq!(rendered["message"], "yours");
}

#[test]
fn a_record_wide_grant_opens_only_what_its_grantor_reads() {
    // Neither party can hand over the other's field, even naming the record
    // and no field.
    let per_record = |grantor| PrivateFieldGrant {
        event_sequence: Some(7),
        ..blanket_grant(grantor, colleague())
    };
    let from_addressee = rendered_for_colleague(&mixed_event(7), per_record(customer()));
    assert_eq!(from_addressee["note"], serde_json::Value::Null);
    assert_eq!(from_addressee["message"], "yours");

    let from_creator = rendered_for_colleague(&mixed_event(7), per_record(agent()));
    assert_eq!(from_creator["note"], "mine");
    assert_eq!(from_creator["message"], serde_json::Value::Null);
}

#[test]
fn a_record_wide_grant_stops_when_its_grantor_no_longer_reads_the_field() {
    let et = event_type(vec![addressed_field()]);
    let e = event(
        &et,
        0,
        "role-1",
        r#"{"note":"mine","addressee_id":"customer@x"}"#,
    );
    let grant = PrivateFieldGrant {
        event_sequence: Some(0),
        ..blanket_grant(agent(), colleague())
    };
    assert_eq!(
        rendered_for_colleague(&e, grant)["note"],
        serde_json::Value::Null
    );
}

#[test]
fn a_grant_naming_a_field_stops_when_the_grantor_no_longer_reads_it() {
    // Made while `note` was own, read after a registration addressed it to
    // someone else: the creator can no longer read it, so can't share it.
    let et = event_type(vec![addressed_field()]);
    let e = event(
        &et,
        0,
        "role-1",
        r#"{"note":"mine","addressee_id":"customer@x"}"#,
    );
    let grant = field_grant(agent(), colleague(), Some(0), "note");
    assert_eq!(
        rendered_for_colleague(&e, grant)["note"],
        serde_json::Value::Null
    );
}

#[test]
fn a_grant_naming_a_field_gets_nothing_from_a_capability_field() {
    let et = event_type(vec![capability_field("support")]);
    let e = event(&et, 0, "role-1", r#"{"note":"mine"}"#);
    let grant = field_grant(agent(), colleague(), Some(0), "note");
    assert_eq!(
        rendered_for_colleague(&e, grant)["note"],
        serde_json::Value::Null
    );
}

#[test]
fn a_grant_naming_a_field_declared_only_later_opens_it_where_it_is_present() {
    // A blanket grant can name a field no type declares yet. It opens
    // nothing until a registration declares it; then it opens the field on
    // records of the grantor's that carry it, old ones included.
    let grant = field_grant(agent(), colleague(), None, "note");
    let before = event_type(vec![]);
    let e = event(&before, 0, "role-1", r#"{"message":"public"}"#);
    assert_eq!(
        rendered_for_colleague(&e, grant.clone())["message"],
        "public"
    );

    let after = event_type(vec![own_field()]);
    let carrying = event(&after, 1, "role-1", r#"{"note":"mine"}"#);
    assert_eq!(rendered_for_colleague(&carrying, grant)["note"], "mine");
}

#[test]
fn granting_a_field_needs_that_fields_own_default_reader() {
    let e = mixed_event(0);
    let grant_as = |r: Role, field: &str| {
        access_control::grant_private_field_access_for_event(
            &access_mapping(r, AccessLevel::Read),
            &colleague(),
            Some(&e),
            Some(field),
            "grant-1".into(),
            timestamp(0),
        )
    };

    let grant = grant_as(agent(), "note").unwrap();
    assert_eq!(grant.field.as_deref(), Some("note"));
    assert!(grant_as(customer(), "message").is_ok());
    // Each is a default reader of the record, but not of the other's field.
    for err in [
        grant_as(agent(), "message").unwrap_err(),
        grant_as(customer(), "note").unwrap_err(),
    ] {
        assert_eq!(
            err.code(),
            access_control::Error::NotDefaultPrivateReader.code()
        );
    }
}

#[test]
fn granting_a_field_the_type_does_not_declare_private_is_refused() {
    let e = mixed_event(0);
    let err = access_control::grant_private_field_access_for_event(
        &access_mapping(agent(), AccessLevel::Read),
        &colleague(),
        Some(&e),
        Some("addressee_id"),
        "grant-1".into(),
        timestamp(0),
    )
    .unwrap_err();
    assert_eq!(err.code(), "private_field_not_declared");
}

#[test]
fn granting_a_capability_field_by_name_is_refused() {
    let et = event_type(vec![capability_field("support")]);
    let e = event(&et, 0, "role-1", r#"{"note":"mine"}"#);
    let err = access_control::grant_private_field_access_for_event(
        &access_mapping(agent(), AccessLevel::Read),
        &colleague(),
        Some(&e),
        Some("note"),
        "grant-1".into(),
        timestamp(0),
    )
    .unwrap_err();
    assert_eq!(
        err.code(),
        access_control::Error::NotDefaultPrivateReader.code()
    );
}

#[test]
fn granting_a_command_field_checks_the_same_way() {
    let ct = command_type(vec![own_field(), addressed_message_field()]);
    let c = command(&ct, "cmd-1", "role-1", MIXED_PAYLOAD);
    let grant_as = |field: &str| {
        access_control::grant_private_field_access_for_command(
            &access_mapping(agent(), AccessLevel::Read),
            &colleague(),
            Some(&c),
            Some(field),
            "grant-1".into(),
            timestamp(0),
        )
    };
    let grant = grant_as("note").unwrap();
    assert_eq!(grant.command_id.as_deref(), Some("cmd-1"));
    assert_eq!(grant.field.as_deref(), Some("note"));
    assert_eq!(
        grant_as("message").unwrap_err().code(),
        access_control::Error::NotDefaultPrivateReader.code()
    );
    assert_eq!(
        grant_as("missing").unwrap_err().code(),
        "private_field_not_declared"
    );

    let rendered = event_store::render_command(
        &c,
        &access_mapping(colleague(), AccessLevel::Admin),
        &no_key,
        &[grant],
    );
    let rendered: serde_json::Value = serde_json::from_str(&rendered).unwrap();
    assert_eq!(rendered["note"], "mine");
    assert_eq!(rendered["message"], serde_json::Value::Null);
}

#[test]
fn a_blanket_grant_may_name_a_field_but_not_an_empty_one() {
    let grant = |field| {
        access_control::grant_private_field_access_for_event(
            &access_mapping(agent(), AccessLevel::Read),
            &colleague(),
            None,
            Some(field),
            "grant-1".into(),
            timestamp(0),
        )
    };
    assert_eq!(grant("note").unwrap().field.as_deref(), Some("note"));
    assert_eq!(grant("").unwrap_err().code(), "private_field_not_declared");
}

// ---------------------------------------------------------------------
// grant_private_field_access_for_event / _for_command
// ---------------------------------------------------------------------

#[test]
fn grant_private_field_access_for_event_succeeds_for_the_events_own_creator() {
    let et = event_type(vec![own_field()]);
    let e = event(&et, 0, "role-1", r#"{"note":"private"}"#);
    let mapping = access_mapping(role("role-1", "Agent", "agent@x"), AccessLevel::Write);
    let grantee = role("role-2", "Colleague", "colleague@x");

    let grant = access_control::grant_private_field_access_for_event(
        &mapping,
        &grantee,
        Some(&e),
        None,
        "grant-1".into(),
        timestamp(0),
    )
    .unwrap();

    assert_eq!(grant.grantor, mapping.role);
    assert_eq!(grant.grantee, grantee);
    assert_eq!(grant.event_sequence, Some(0));
}

#[test]
fn grant_private_field_access_for_event_rejects_a_caller_who_is_not_the_default_reader() {
    let et = event_type(vec![own_field()]);
    let e = event(&et, 0, "role-1", r#"{"note":"private"}"#);
    let mapping = access_mapping(role("role-2", "Not The Creator", "x@x"), AccessLevel::Write);
    let grantee = role("role-3", "Colleague", "colleague@x");

    let err = access_control::grant_private_field_access_for_event(
        &mapping,
        &grantee,
        Some(&e),
        None,
        "grant-1".into(),
        timestamp(0),
    )
    .unwrap_err();

    assert_eq!(
        err.code(),
        access_control::Error::NotDefaultPrivateReader.code()
    );
}

#[test]
fn grant_private_field_access_for_event_rejects_a_record_from_another_bounded_context() {
    let et = event_type(vec![own_field()]);
    let mut e = event(&et, 0, "role-1", r#"{"note":"private"}"#);
    e.bounded_context = BoundedContext {
        name: "other".into(),
        ..bounded_context()
    };
    let mapping = access_mapping(role("role-1", "Agent", "agent@x"), AccessLevel::Write);
    let grantee = role("role-2", "Colleague", "colleague@x");

    let err = access_control::grant_private_field_access_for_event(
        &mapping,
        &grantee,
        Some(&e),
        None,
        "grant-1".into(),
        timestamp(0),
    )
    .unwrap_err();

    assert_eq!(
        err.code(),
        access_control::Error::PrivateFieldRecordWrongBoundedContext.code()
    );
}

#[test]
fn grant_private_field_access_for_event_a_blanket_grant_needs_no_record_at_all() {
    let mapping = access_mapping(role("role-1", "Agent", "agent@x"), AccessLevel::Write);
    let grantee = role("role-2", "Colleague", "colleague@x");

    let grant = access_control::grant_private_field_access_for_event(
        &mapping,
        &grantee,
        None,
        None,
        "grant-1".into(),
        timestamp(0),
    )
    .unwrap();

    assert_eq!(grant.event_sequence, None);
    assert_eq!(grant.command_id, None);
}

#[test]
fn grant_private_field_access_for_command_succeeds_for_the_commands_own_creator() {
    let ct = command_type(vec![own_field()]);
    let c = command(&ct, "cmd-1", "role-1", r#"{"note":"private"}"#);
    let mapping = access_mapping(role("role-1", "Agent", "agent@x"), AccessLevel::Write);
    let grantee = role("role-2", "Colleague", "colleague@x");

    let grant = access_control::grant_private_field_access_for_command(
        &mapping,
        &grantee,
        Some(&c),
        None,
        "grant-1".into(),
        timestamp(0),
    )
    .unwrap();

    assert_eq!(grant.command_id, Some("cmd-1".to_string()));
}

#[test]
fn grant_private_field_access_rejects_an_inactive_grantee() {
    let et = event_type(vec![own_field()]);
    let e = event(&et, 0, "role-1", r#"{"note":"private"}"#);
    let mapping = access_mapping(role("role-1", "Agent", "agent@x"), AccessLevel::Write);
    let grantee = Role {
        status: RoleStatus::Revoked,
        ..role("role-2", "Colleague", "colleague@x")
    };

    let err = access_control::grant_private_field_access_for_event(
        &mapping,
        &grantee,
        Some(&e),
        None,
        "grant-1".into(),
        timestamp(0),
    )
    .unwrap_err();

    assert_eq!(err.code(), access_control::Error::RoleNotActive.code());
}

// ---------------------------------------------------------------------
// revoke_private_field_access
// ---------------------------------------------------------------------

#[test]
fn revoke_private_field_access_succeeds_for_the_grants_own_grantor() {
    let grantor = role("role-1", "Agent", "agent@x");
    let grantee = role("role-2", "Colleague", "colleague@x");
    let grant = blanket_grant(grantor.clone(), grantee);
    let mapping = access_mapping(grantor, AccessLevel::Write);

    let revoked =
        access_control::revoke_private_field_access(&mapping, &grant, timestamp(500)).unwrap();

    assert_eq!(revoked.status, TokenStatus::Revoked);
    assert_eq!(revoked.revoked_at, Some(timestamp(500)));
}

#[test]
fn revoke_private_field_access_rejects_the_grantee() {
    let grantor = role("role-1", "Agent", "agent@x");
    let grantee = role("role-2", "Colleague", "colleague@x");
    let grant = blanket_grant(grantor, grantee.clone());
    let mapping = access_mapping(grantee, AccessLevel::Write);

    let err =
        access_control::revoke_private_field_access(&mapping, &grant, timestamp(500)).unwrap_err();

    assert_eq!(err.code(), access_control::Error::NotGrantor.code());
}

#[test]
fn revoke_private_field_access_rejects_an_already_revoked_grant() {
    let grantor = role("role-1", "Agent", "agent@x");
    let grantee = role("role-2", "Colleague", "colleague@x");
    let grant = PrivateFieldGrant {
        status: TokenStatus::Revoked,
        revoked_at: Some(timestamp(1)),
        ..blanket_grant(grantor.clone(), grantee)
    };
    let mapping = access_mapping(grantor, AccessLevel::Write);

    let err =
        access_control::revoke_private_field_access(&mapping, &grant, timestamp(500)).unwrap_err();

    assert_eq!(
        err.code(),
        access_control::Error::PrivateFieldGrantNotActive.code()
    );
}

// ---------------------------------------------------------------------
// list_private_field_grants
// ---------------------------------------------------------------------

#[test]
fn list_private_field_grants_defaults_to_the_callers_own_outgoing_grants() {
    let me = role("role-1", "Agent", "agent@x");
    let someone_else = role("role-2", "Other", "other@x");
    let grantee = role("role-3", "Colleague", "colleague@x");
    let mine = blanket_grant(me.clone(), grantee.clone());
    let theirs = PrivateFieldGrant {
        id: "grant-2".into(),
        ..blanket_grant(someone_else, grantee)
    };
    let mapping = access_mapping(me, AccessLevel::Write);

    let grants =
        access_control::list_private_field_grants(&mapping, None, &[mine.clone(), theirs]).unwrap();

    assert_eq!(grants, vec![mine]);
}

#[test]
fn list_private_field_grants_lets_an_admin_list_someone_elses() {
    let admin = role("admin", "Admin", "admin@x");
    let someone_else = role("role-2", "Other", "other@x");
    let grantee = role("role-3", "Colleague", "colleague@x");
    let theirs = blanket_grant(someone_else.clone(), grantee);
    let mapping = access_mapping(admin, AccessLevel::Admin);

    let grants = access_control::list_private_field_grants(
        &mapping,
        Some(&someone_else),
        std::slice::from_ref(&theirs),
    )
    .unwrap();

    assert_eq!(grants, vec![theirs]);
}

#[test]
fn list_private_field_grants_rejects_a_non_admin_listing_someone_elses() {
    let me = role("role-1", "Agent", "agent@x");
    let someone_else = role("role-2", "Other", "other@x");
    let mapping = access_mapping(me, AccessLevel::Write);

    let err =
        access_control::list_private_field_grants(&mapping, Some(&someone_else), &[]).unwrap_err();

    assert_eq!(
        err.code(),
        access_control::Error::InsufficientAccessLevel.code()
    );
}

#[test]
fn list_private_field_grants_includes_revoked_grants_too() {
    let me = role("role-1", "Agent", "agent@x");
    let grantee = role("role-2", "Colleague", "colleague@x");
    let revoked = PrivateFieldGrant {
        status: TokenStatus::Revoked,
        revoked_at: Some(timestamp(1)),
        ..blanket_grant(me.clone(), grantee)
    };
    let mapping = access_mapping(me, AccessLevel::Write);

    let grants =
        access_control::list_private_field_grants(&mapping, None, std::slice::from_ref(&revoked))
            .unwrap();

    assert_eq!(grants, vec![revoked]);
}

// ---------------------------------------------------------------------
// Owner-scope enforcement on private-field grants and oversight listing
// ---------------------------------------------------------------------

fn scoped_access_mapping(role: Role, level: AccessLevel, scope: Option<&str>) -> RoleAccessMapping {
    RoleAccessMapping {
        scope: scope.map(str::to_string),
        ..access_mapping(role, level)
    }
}

fn company_tag_mappings() -> Vec<TagMapping> {
    vec![TagMapping {
        key: "company".into(),
        field: "company_id".into(),
        blind: false,
    }]
}

fn company_tags(company: Option<&str>, present: bool) -> Vec<skilj_core::shared::Tag> {
    if present {
        vec![skilj_core::shared::Tag {
            key: "company".into(),
            value: company.map(str::to_string),
        }]
    } else {
        Vec::new()
    }
}

fn owned_event_type(private_fields: Vec<PrivateField>) -> EventType {
    EventType {
        tag_mappings: company_tag_mappings(),
        owner_tag_key: Some("company".into()),
        ..event_type(private_fields)
    }
}

fn owned_command_type(private_fields: Vec<PrivateField>) -> CommandType {
    CommandType {
        tag_mappings: company_tag_mappings(),
        owner_tag_key: Some("company".into()),
        ..command_type(private_fields)
    }
}

fn owned_event(
    et: &EventType,
    sequence: i64,
    client_id: &str,
    payload: &str,
    company: Option<&str>,
    present: bool,
) -> Event {
    Event {
        tags: company_tags(company, present),
        ..event(et, sequence, client_id, payload)
    }
}

fn owned_command(
    ct: &CommandType,
    id: &str,
    client_id: &str,
    payload: &str,
    company: Option<&str>,
    present: bool,
) -> Command {
    Command {
        consistency_tags: company_tags(company, present),
        ..command(ct, id, client_id, payload)
    }
}

#[test]
fn private_field_event_grants_respect_owner_scope() {
    let creator = role("role-1", "Agent", "agent@x");
    let grantee = role("role-2", "Colleague", "colleague@x");
    let scoped = scoped_access_mapping(creator.clone(), AccessLevel::Write, Some("acme"));
    let unscoped = scoped_access_mapping(creator.clone(), AccessLevel::Write, None);

    let et = owned_event_type(vec![own_field()]);
    let acme = owned_event(
        &et,
        1,
        "role-1",
        r#"{"note":"private"}"#,
        Some("acme"),
        true,
    );
    let globex = owned_event(
        &et,
        2,
        "role-1",
        r#"{"note":"private"}"#,
        Some("globex"),
        true,
    );
    let missing_tag = owned_event(&et, 3, "role-1", r#"{"note":"private"}"#, None, false);
    let null_tag = owned_event(&et, 4, "role-1", r#"{"note":"private"}"#, None, true);

    for field in [None, Some("note")] {
        let grant = access_control::grant_private_field_access_for_event(
            &scoped,
            &grantee,
            Some(&acme),
            field,
            format!("grant-ok-{field:?}"),
            timestamp(0),
        )
        .unwrap();
        assert_eq!(grant.event_sequence, Some(1));
        assert_eq!(grant.field.as_deref(), field);

        for out_of_scope in [&globex, &missing_tag, &null_tag] {
            let err = access_control::grant_private_field_access_for_event(
                &scoped,
                &grantee,
                Some(out_of_scope),
                field,
                "grant-denied".into(),
                timestamp(0),
            )
            .unwrap_err();
            assert_eq!(err.code(), access_control::Error::GrantScopeMismatch.code());
        }
    }

    // Addressed default reader on a mismatched owner record is still refused.
    let addressed_et = owned_event_type(vec![addressed_field()]);
    let addressed_globex = owned_event(
        &addressed_et,
        5,
        "other-creator",
        r#"{"note":"private","addressee_id":"role-1"}"#,
        Some("globex"),
        true,
    );
    let err = access_control::grant_private_field_access_for_event(
        &scoped_access_mapping(creator.clone(), AccessLevel::Read, Some("acme")),
        &grantee,
        Some(&addressed_globex),
        Some("note"),
        "grant-addr".into(),
        timestamp(0),
    )
    .unwrap_err();
    assert_eq!(err.code(), access_control::Error::GrantScopeMismatch.code());

    // Ownerless event types remain shareable by scoped callers.
    let ownerless_et = event_type(vec![own_field()]);
    let ownerless = event(&ownerless_et, 6, "role-1", r#"{"note":"private"}"#);
    for field in [None, Some("note")] {
        access_control::grant_private_field_access_for_event(
            &scoped,
            &grantee,
            Some(&ownerless),
            field,
            format!("grant-ownerless-{field:?}"),
            timestamp(0),
        )
        .unwrap();
    }

    // Unscoped callers can still share events regardless of owner tag.
    for ev in [&globex, &missing_tag, &null_tag] {
        access_control::grant_private_field_access_for_event(
            &unscoped,
            &grantee,
            Some(ev),
            None,
            format!("grant-unscoped-{}", ev.sequence),
            timestamp(0),
        )
        .unwrap();
    }

    // Bounded-context mismatch still takes precedence over owner scope mismatch.
    let other_bc = Event {
        bounded_context: BoundedContext {
            name: "other".into(),
            ..bounded_context()
        },
        ..globex
    };
    let err = access_control::grant_private_field_access_for_event(
        &scoped,
        &grantee,
        Some(&other_bc),
        None,
        "grant-wrong-bc".into(),
        timestamp(0),
    )
    .unwrap_err();
    assert_eq!(
        err.code(),
        access_control::Error::PrivateFieldRecordWrongBoundedContext.code()
    );
}

#[test]
fn private_field_command_grants_respect_owner_scope() {
    let creator = role("role-1", "Agent", "agent@x");
    let grantee = role("role-2", "Colleague", "colleague@x");
    let scoped = scoped_access_mapping(creator.clone(), AccessLevel::Write, Some("acme"));
    let unscoped = scoped_access_mapping(creator.clone(), AccessLevel::Write, None);

    let ct = owned_command_type(vec![own_field()]);
    let acme = owned_command(
        &ct,
        "cmd-acme",
        "role-1",
        r#"{"note":"private"}"#,
        Some("acme"),
        true,
    );
    let globex = owned_command(
        &ct,
        "cmd-globex",
        "role-1",
        r#"{"note":"private"}"#,
        Some("globex"),
        true,
    );
    let missing_tag = owned_command(
        &ct,
        "cmd-missing",
        "role-1",
        r#"{"note":"private"}"#,
        None,
        false,
    );
    let null_tag = owned_command(
        &ct,
        "cmd-null",
        "role-1",
        r#"{"note":"private"}"#,
        None,
        true,
    );

    for field in [None, Some("note")] {
        let grant = access_control::grant_private_field_access_for_command(
            &scoped,
            &grantee,
            Some(&acme),
            field,
            format!("grant-cmd-ok-{field:?}"),
            timestamp(0),
        )
        .unwrap();
        assert_eq!(grant.command_id.as_deref(), Some("cmd-acme"));
        assert_eq!(grant.field.as_deref(), field);

        for out_of_scope in [&globex, &missing_tag, &null_tag] {
            let err = access_control::grant_private_field_access_for_command(
                &scoped,
                &grantee,
                Some(out_of_scope),
                field,
                "grant-cmd-denied".into(),
                timestamp(0),
            )
            .unwrap_err();
            assert_eq!(err.code(), access_control::Error::GrantScopeMismatch.code());
        }
    }

    let addressed_ct = owned_command_type(vec![addressed_field()]);
    let addressed_globex = owned_command(
        &addressed_ct,
        "cmd-addr",
        "other-creator",
        r#"{"note":"private","addressee_id":"role-1"}"#,
        Some("globex"),
        true,
    );
    let err = access_control::grant_private_field_access_for_command(
        &scoped_access_mapping(creator.clone(), AccessLevel::Read, Some("acme")),
        &grantee,
        Some(&addressed_globex),
        Some("note"),
        "grant-cmd-addr".into(),
        timestamp(0),
    )
    .unwrap_err();
    assert_eq!(err.code(), access_control::Error::GrantScopeMismatch.code());

    let ownerless_ct = command_type(vec![own_field()]);
    let ownerless = command(
        &ownerless_ct,
        "cmd-ownerless",
        "role-1",
        r#"{"note":"private"}"#,
    );
    for field in [None, Some("note")] {
        access_control::grant_private_field_access_for_command(
            &scoped,
            &grantee,
            Some(&ownerless),
            field,
            format!("grant-cmd-ownerless-{field:?}"),
            timestamp(0),
        )
        .unwrap();
    }

    for cmd in [&globex, &missing_tag, &null_tag] {
        access_control::grant_private_field_access_for_command(
            &unscoped,
            &grantee,
            Some(cmd),
            None,
            format!("grant-cmd-unscoped-{}", cmd.id),
            timestamp(0),
        )
        .unwrap();
    }

    let other_bc = Command {
        bounded_context: BoundedContext {
            name: "other".into(),
            ..bounded_context()
        },
        ..globex
    };
    let err = access_control::grant_private_field_access_for_command(
        &scoped,
        &grantee,
        Some(&other_bc),
        None,
        "grant-cmd-wrong-bc".into(),
        timestamp(0),
    )
    .unwrap_err();
    assert_eq!(
        err.code(),
        access_control::Error::PrivateFieldRecordWrongBoundedContext.code()
    );
}

#[test]
fn scoped_callers_cannot_make_blanket_private_field_grants() {
    let grantor = role("role-1", "Agent", "agent@x");
    let grantee = role("role-2", "Colleague", "colleague@x");

    for level in [AccessLevel::Read, AccessLevel::Write, AccessLevel::Admin] {
        let scoped = scoped_access_mapping(grantor.clone(), level, Some("acme"));
        for field in [None, Some("note")] {
            let ev_err = access_control::grant_private_field_access_for_event(
                &scoped,
                &grantee,
                None,
                field,
                "grant-ev-blanket".into(),
                timestamp(0),
            )
            .unwrap_err();
            assert_eq!(
                ev_err.code(),
                access_control::Error::GrantScopeMismatch.code(),
                "level={level:?} field={field:?}"
            );

            let cmd_err = access_control::grant_private_field_access_for_command(
                &scoped,
                &grantee,
                None,
                field,
                "grant-cmd-blanket".into(),
                timestamp(0),
            )
            .unwrap_err();
            assert_eq!(
                cmd_err.code(),
                access_control::Error::GrantScopeMismatch.code(),
                "level={level:?} field={field:?}"
            );
        }
    }

    // Unscoped callers keep blanket sharing for both events and commands.
    for level in [AccessLevel::Read, AccessLevel::Write] {
        let unscoped = scoped_access_mapping(grantor.clone(), level, None);
        for field in [None, Some("note")] {
            let ev_grant = access_control::grant_private_field_access_for_event(
                &unscoped,
                &grantee,
                None,
                field,
                format!("grant-ev-ok-{level:?}-{field:?}"),
                timestamp(0),
            )
            .unwrap();
            assert_eq!(ev_grant.event_sequence, None);
            assert_eq!(ev_grant.field.as_deref(), field);

            let cmd_grant = access_control::grant_private_field_access_for_command(
                &unscoped,
                &grantee,
                None,
                field,
                format!("grant-cmd-ok-{level:?}-{field:?}"),
                timestamp(0),
            )
            .unwrap();
            assert_eq!(cmd_grant.command_id, None);
            assert_eq!(cmd_grant.field.as_deref(), field);
        }
    }
}

#[test]
fn cross_grantor_listing_requires_unscoped_admin() {
    let me = role("role-1", "Agent", "agent@x");
    let other = role("role-2", "Other", "other@x");
    let grantee = role("role-3", "Colleague", "colleague@x");
    let mine = blanket_grant(me.clone(), grantee.clone());
    let theirs = PrivateFieldGrant {
        id: "grant-2".into(),
        ..blanket_grant(other.clone(), grantee)
    };
    let all = [mine.clone(), theirs.clone()];

    // Self-listing (omitted or explicit own id) stays open to every active caller.
    for level in [AccessLevel::Read, AccessLevel::Write, AccessLevel::Admin] {
        for scope in [None, Some("acme")] {
            let mapping = scoped_access_mapping(me.clone(), level, scope);
            assert_eq!(
                access_control::list_private_field_grants(&mapping, None, &all).unwrap(),
                vec![mine.clone()]
            );
            assert_eq!(
                access_control::list_private_field_grants(&mapping, Some(&me), &all).unwrap(),
                vec![mine.clone()]
            );
        }
    }

    // Scoped admin cannot list another grantor's outgoing grants.
    let scoped_admin = scoped_access_mapping(me.clone(), AccessLevel::Admin, Some("acme"));
    let err =
        access_control::list_private_field_grants(&scoped_admin, Some(&other), &all).unwrap_err();
    assert_eq!(
        err.code(),
        access_control::Error::UnscopedAdminRequired.code()
    );

    // Unscoped admin retains bounded-context-wide grantor oversight.
    let unscoped_admin = scoped_access_mapping(me.clone(), AccessLevel::Admin, None);
    assert_eq!(
        access_control::list_private_field_grants(&unscoped_admin, Some(&other), &all).unwrap(),
        vec![theirs]
    );

    // Non-admins still get InsufficientAccessLevel for another grantor.
    for level in [AccessLevel::Read, AccessLevel::Write] {
        for scope in [None, Some("acme")] {
            let mapping = scoped_access_mapping(me.clone(), level, scope);
            let err = access_control::list_private_field_grants(&mapping, Some(&other), &all)
                .unwrap_err();
            assert_eq!(
                err.code(),
                access_control::Error::InsufficientAccessLevel.code()
            );
        }
    }

    // Inactive mapping still fails closed with GrantNotActive.
    for scope in [None, Some("acme")] {
        let inactive = RoleAccessMapping {
            status: RoleStatus::Revoked,
            ..scoped_access_mapping(me.clone(), AccessLevel::Admin, scope)
        };
        for grantor in [None, Some(&other)] {
            let err =
                access_control::list_private_field_grants(&inactive, grantor, &all).unwrap_err();
            assert_eq!(err.code(), access_control::Error::GrantNotActive.code());
        }
    }
}
