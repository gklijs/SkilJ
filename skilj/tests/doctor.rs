//! docs/architecture.md §259: `SkiljBuilder::doctor` and `skilj::doctor::run`.
//!
//! Every breakage `build()` refuses or skips is checked twice: `build()`
//! refuses (or skips) it with a code, and doctor reports it with the same
//! code - with the database, and, where it needs none, without. Each test
//! uses bounded contexts of its own, in this binary's one database.
#![expect(
    clippy::unwrap_used,
    reason = "integration test helpers; allow-unwrap-in-tests skips only #[test] fns and #[cfg(test)] modules"
)]

use schemars::JsonSchema;
use serde::{Deserialize, Serialize};
use skilj::doctor::{DatabaseCheck, Options, Report, Severity};
use skilj::{
    BlindIndexKey, BlindTag, CommandType, EventType, Projection, Skilj, SkiljBuilder, Snapshot,
};
use skilj_core::blob::BlobField;
use skilj_core::error::SkiljRejection;
use skilj_core::event_store::Event;
use skilj_core::plugin::{BlindErasure, BoundedContextEvent};
use skilj_core::shared::{
    CommandDecision, PrivateField, PrivateFieldKind, QueryItemMapping, SensitiveField, TagMapping,
};

// --- payloads ---

#[derive(Debug, Serialize, Deserialize, JsonSchema)]
struct Item {
    id: String,
    email: String,
    owner: String,
    amount: i64,
}

/// [`Item`] with `amount` retyped: an incompatible change.
#[derive(Debug, Serialize, Deserialize, JsonSchema)]
struct ItemRetyped {
    id: String,
    email: String,
    owner: String,
    amount: String,
}

/// [`Item`] with an optional field more: a compatible change.
#[derive(Debug, Serialize, Deserialize, JsonSchema)]
struct ItemGrown {
    id: String,
    email: String,
    owner: String,
    amount: i64,
    note: Option<String>,
}

#[derive(Debug, Serialize, Deserialize, JsonSchema)]
struct Doc {
    id: String,
    customer: String,
    doc: Option<String>,
    other: Option<String>,
}

/// A payload whose JSON Schema is no valid JSON Schema.
#[derive(Debug, Serialize, Deserialize)]
struct Broken {
    id: String,
}

impl JsonSchema for Broken {
    fn schema_name() -> std::borrow::Cow<'static, str> {
        "Broken".into()
    }
    fn json_schema(_: &mut schemars::SchemaGenerator) -> schemars::Schema {
        schemars::json_schema!({ "type": "no such type", "properties": { "id": { "type": "string" } } })
    }
}

#[derive(Debug, Default, Serialize, Deserialize, JsonSchema)]
struct Total {
    total: i64,
}

#[derive(Debug, Default, Serialize, Deserialize, JsonSchema)]
struct TotalRetyped {
    total: String,
}

#[derive(Debug, Default, Serialize, Deserialize, JsonSchema)]
struct TotalGrown {
    total: i64,
    count: Option<i64>,
}

#[derive(Debug, Default, Serialize, Deserialize)]
struct BrokenState {
    total: i64,
}

impl JsonSchema for BrokenState {
    fn schema_name() -> std::borrow::Cow<'static, str> {
        "BrokenState".into()
    }
    fn json_schema(_: &mut schemars::SchemaGenerator) -> schemars::Schema {
        schemars::json_schema!({ "type": "no such type" })
    }
}

#[derive(Debug, Default, Deserialize)]
struct UnserializableDefaultState {
    total: i64,
}

impl Serialize for UnserializableDefaultState {
    fn serialize<S: serde::Serializer>(&self, _: S) -> Result<S::Ok, S::Error> {
        Err(serde::ser::Error::custom(format!(
            "default state cannot serialize: {}",
            self.total
        )))
    }
}

impl JsonSchema for UnserializableDefaultState {
    fn schema_name() -> std::borrow::Cow<'static, str> {
        "UnserializableDefaultState".into()
    }
    fn json_schema(_: &mut schemars::SchemaGenerator) -> schemars::Schema {
        schemars::json_schema!({
            "type": "object",
            "properties": { "total": { "type": "integer" } }
        })
    }
}

#[derive(Debug, Default, Deserialize)]
struct FailWhenNonEmpty {
    count: i64,
}

impl Serialize for FailWhenNonEmpty {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        use serde::ser::SerializeStruct;
        if self.count > 0 {
            return Err(serde::ser::Error::custom(
                "state cannot serialize once non-empty",
            ));
        }
        let mut s = serializer.serialize_struct("FailWhenNonEmpty", 1)?;
        s.serialize_field("count", &self.count)?;
        s.end()
    }
}

impl JsonSchema for FailWhenNonEmpty {
    fn schema_name() -> std::borrow::Cow<'static, str> {
        "FailWhenNonEmpty".into()
    }
    fn json_schema(_: &mut schemars::SchemaGenerator) -> schemars::Schema {
        schemars::json_schema!({
            "type": "object",
            "properties": { "count": { "type": "integer" } }
        })
    }
}

#[derive(Debug, Deserialize)]
struct UnserializablePayload {
    id: String,
}

impl Serialize for UnserializablePayload {
    fn serialize<S: serde::Serializer>(&self, _: S) -> Result<S::Ok, S::Error> {
        Err(serde::ser::Error::custom(format!(
            "scheduled payload cannot serialize: {}",
            self.id
        )))
    }
}

impl JsonSchema for UnserializablePayload {
    fn schema_name() -> std::borrow::Cow<'static, str> {
        "UnserializablePayload".into()
    }
    fn json_schema(_: &mut schemars::SchemaGenerator) -> schemars::Schema {
        schemars::json_schema!({
            "type": "object",
            "properties": { "id": { "type": "string" } }
        })
    }
}

/// The events no test's decide or fold reads.
struct NoEvent;

impl BoundedContextEvent for NoEvent {
    fn try_from_event(_: &Event) -> Option<Result<Self, serde_json::Error>> {
        None
    }
}

macro_rules! event_type {
    ($ty:ident, $name:expr, $payload:ty, { $($item:tt)* }) => {
        struct $ty;
        impl EventType for $ty {
            type Payload = $payload;
            const NAME: &'static str = $name;
            $($item)*
        }
    };
}

macro_rules! command_type {
    ($ty:ident, $name:expr, $payload:ty, { $($item:tt)* }) => {
        struct $ty;
        impl CommandType for $ty {
            type Payload = $payload;
            type Event = NoEvent;
            const NAME: &'static str = $name;
            $($item)*
            fn decide(_: &Self::Payload, _: &[Self::Event]) -> CommandDecision {
                CommandDecision::Accepted { events: Vec::new() }
            }
        }
    };
}

macro_rules! projection {
    ($ty:ident, $name:expr, $state:ty, { $($item:tt)* }) => {
        struct $ty;
        impl Projection for $ty {
            type State = $state;
            type Event = NoEvent;
            const NAME: &'static str = $name;
            $($item)*
            fn project(_: &mut Self::State, _: &Self::Event, _: &str) {}
        }
    };
}

fn tags(pairs: &[(&str, &str)]) -> Vec<TagMapping> {
    pairs.iter().map(|(k, f)| TagMapping::new(*k, *f)).collect()
}

// --- the types ---

event_type!(Created, "Created", Item, {
    fn tag_mappings() -> Vec<TagMapping> {
        tags(&[("item", "id"), ("owner", "owner")])
    }
});
event_type!(CreatedRetyped, "Created", ItemRetyped, {
    fn tag_mappings() -> Vec<TagMapping> {
        tags(&[("item", "id"), ("owner", "owner")])
    }
});
event_type!(CreatedGrown, "Created", ItemGrown, {
    fn tag_mappings() -> Vec<TagMapping> {
        tags(&[("item", "id"), ("owner", "owner"), ("email", "email")])
    }
});
// Drops the owner key and adds one: no older shape of the stored type.
event_type!(CreatedDroppingOwner, "Created", Item, {
    fn tag_mappings() -> Vec<TagMapping> {
        tags(&[("item", "id"), ("email", "email")])
    }
});
// A second Rust type under [`Created`]'s name, and broken.
event_type!(CreatedTwin, "Created", Item, {
    fn tag_mappings() -> Vec<TagMapping> {
        tags(&[("item", "nope")])
    }
});
event_type!(Archived, "Archived", Item, {
    fn tag_mappings() -> Vec<TagMapping> {
        tags(&[("item", "id")])
    }
});

command_type!(Create, "Create", Item, {
    fn tag_mappings() -> Vec<TagMapping> {
        tags(&[("item", "id"), ("owner", "owner")])
    }
});
command_type!(CreateRetyped, "Create", ItemRetyped, {
    fn tag_mappings() -> Vec<TagMapping> {
        tags(&[("item", "id"), ("owner", "owner")])
    }
});
command_type!(CreateDroppingOwner, "Create", Item, {
    fn tag_mappings() -> Vec<TagMapping> {
        tags(&[("item", "id"), ("email", "email")])
    }
});

projection!(Totals, "Totals", Total, {
    fn consumed_event_types() -> Vec<&'static str> {
        vec!["Created"]
    }
});
projection!(TotalsRetyped, "Totals", TotalRetyped, {
    fn consumed_event_types() -> Vec<&'static str> {
        vec!["Created"]
    }
});
projection!(TotalsGrown, "Totals", TotalGrown, {
    fn consumed_event_types() -> Vec<&'static str> {
        vec!["Created"]
    }
});
projection!(TotalsOfMissing, "TotalsOfMissing", Total, {
    fn consumed_event_types() -> Vec<&'static str> {
        vec!["Craeted"]
    }
});

// Declarations build() refuses.
event_type!(BadSchema, "BadSchema", Broken, {});
command_type!(BadSchemaCommand, "BadSchemaCommand", Broken, {});
event_type!(Impostor, "EventRetracted", Item, {});
event_type!(BadTag, "BadTag", Item, {
    fn tag_mappings() -> Vec<TagMapping> {
        tags(&[("item", "nope")])
    }
});
command_type!(BadTagCommand, "BadTagCommand", Item, {
    fn tag_mappings() -> Vec<TagMapping> {
        tags(&[("item", "nope")])
    }
});
event_type!(BadOwner, "BadOwner", Item, {
    fn tag_mappings() -> Vec<TagMapping> {
        tags(&[("item", "id")])
    }
    fn owner_tag_key() -> Option<&'static str> {
        Some("owner")
    }
});
command_type!(BadOwnerCommand, "BadOwnerCommand", Item, {
    fn tag_mappings() -> Vec<TagMapping> {
        tags(&[("item", "id")])
    }
    fn owner_tag_key() -> Option<&'static str> {
        Some("owner")
    }
});
event_type!(BadSensitive, "BadSensitive", Item, {
    fn sensitive_fields() -> Vec<SensitiveField> {
        vec![SensitiveField::new("amount", "customer", "owner")]
    }
});
command_type!(BadSensitiveCommand, "BadSensitiveCommand", Item, {
    fn sensitive_fields() -> Vec<SensitiveField> {
        vec![SensitiveField::new("amount", "customer", "owner")]
    }
});
event_type!(ReservedSubject, "ReservedSubject", Item, {
    fn sensitive_fields() -> Vec<SensitiveField> {
        vec![SensitiveField::new("email", "secret", "owner")]
    }
});
command_type!(ReservedSubjectCommand, "ReservedSubjectCommand", Item, {
    fn sensitive_fields() -> Vec<SensitiveField> {
        vec![SensitiveField::new("email", "secret", "owner")]
    }
});

fn own(field: &str) -> PrivateField {
    PrivateField {
        field: field.to_string(),
        kind: PrivateFieldKind::Own,
        capability: None,
        addressee_field: None,
    }
}

event_type!(BadPrivate, "BadPrivate", Item, {
    fn private_fields() -> Vec<PrivateField> {
        vec![own("nope")]
    }
});
command_type!(BadPrivateCommand, "BadPrivateCommand", Item, {
    fn private_fields() -> Vec<PrivateField> {
        vec![own("nope")]
    }
});
event_type!(SensitiveTagged, "SensitiveTagged", Item, {
    fn tag_mappings() -> Vec<TagMapping> {
        tags(&[("email", "email")])
    }
    fn sensitive_fields() -> Vec<SensitiveField> {
        vec![SensitiveField::new("email", "customer", "owner")]
    }
});
command_type!(SensitiveTaggedCommand, "SensitiveTaggedCommand", Item, {
    fn tag_mappings() -> Vec<TagMapping> {
        tags(&[("email", "email")])
    }
    fn sensitive_fields() -> Vec<SensitiveField> {
        vec![SensitiveField::new("email", "customer", "owner")]
    }
});
event_type!(PrivateTagged, "PrivateTagged", Item, {
    fn tag_mappings() -> Vec<TagMapping> {
        tags(&[("email", "email")])
    }
    fn private_fields() -> Vec<PrivateField> {
        vec![own("email")]
    }
});
event_type!(PrivateSensitive, "PrivateSensitive", Item, {
    fn sensitive_fields() -> Vec<SensitiveField> {
        vec![SensitiveField::new("email", "customer", "owner")]
    }
    fn private_fields() -> Vec<PrivateField> {
        vec![own("email")]
    }
});
command_type!(PrivateTaggedCommand, "PrivateTaggedCommand", Item, {
    fn tag_mappings() -> Vec<TagMapping> {
        tags(&[("email", "email")])
    }
    fn private_fields() -> Vec<PrivateField> {
        vec![own("email")]
    }
});
event_type!(NoSchedule, "NoSchedule", Item, {
    fn system_triggered_allowed() -> bool {
        true
    }
    fn missed_occurrence_policy() -> Option<skilj_core::event_store::MissedOccurrencePolicy> {
        Some(skilj_core::event_store::MissedOccurrencePolicy::Skip)
    }
    fn scheduled_payload() -> Self::Payload {
        Item {
            id: "i".into(),
            email: "e".into(),
            owner: "o".into(),
            amount: 0,
        }
    }
});
event_type!(NoPolicy, "NoPolicy", Item, {
    fn system_triggered_allowed() -> bool {
        true
    }
    fn system_triggered_schedule() -> Option<String> {
        Some("0 * * * * *".into())
    }
    fn scheduled_payload() -> Self::Payload {
        Item {
            id: "i".into(),
            email: "e".into(),
            owner: "o".into(),
            amount: 0,
        }
    }
});
event_type!(ScheduledWithoutPayload, "ScheduledWithoutPayload", Item, {
    fn system_triggered_allowed() -> bool {
        true
    }
    fn system_triggered_schedule() -> Option<String> {
        Some("0 * * * * *".into())
    }
    fn missed_occurrence_policy() -> Option<skilj_core::event_store::MissedOccurrencePolicy> {
        Some(skilj_core::event_store::MissedOccurrencePolicy::Skip)
    }
});
event_type!(
    ScheduledBadSerializer,
    "ScheduledBadSerializer",
    UnserializablePayload,
    {
        fn system_triggered_allowed() -> bool {
            true
        }
        fn system_triggered_schedule() -> Option<String> {
            Some("0 * * * * *".into())
        }
        fn missed_occurrence_policy() -> Option<skilj_core::event_store::MissedOccurrencePolicy> {
            Some(skilj_core::event_store::MissedOccurrencePolicy::Skip)
        }
        fn scheduled_payload() -> Self::Payload {
            UnserializablePayload { id: "i".into() }
        }
    }
);
event_type!(UnscheduledNoPayload, "UnscheduledNoPayload", Item, {});
projection!(
    BadDefaultProjection,
    "BadDefaultProjection",
    UnserializableDefaultState,
    {
        fn consumed_event_types() -> Vec<&'static str> {
            vec!["Created"]
        }
    }
);
struct BadDefaultSnapshot;
impl Snapshot for BadDefaultSnapshot {
    type State = UnserializableDefaultState;
    type Event = NoEvent;
    const NAME: &'static str = "BadDefaultSnapshot";
    const TAG_KEY: &'static str = "item";
    const VERSION: u64 = 1;
}

struct Email;
impl BlindTag for Email {
    const TAG_KEY: &'static str = "email";
    const ERASURE: BlindErasure = BlindErasure::Keep;
}

/// [`Email`] with a changed normalizer.
struct EmailRenormalized;
impl BlindTag for EmailRenormalized {
    const TAG_KEY: &'static str = "email";
    const NORMALIZER_VERSION: u32 = 2;
    const ERASURE: BlindErasure = BlindErasure::Keep;
}

/// An address erased with its customer.
struct ErasedEmail;
impl BlindTag for ErasedEmail {
    const TAG_KEY: &'static str = "email";
    const ERASURE: BlindErasure = BlindErasure::with_subject("owner");
}

/// A blind tag on the subject tag of [`ErasedEmail`].
struct BlindOwner;
impl BlindTag for BlindOwner {
    const TAG_KEY: &'static str = "owner";
    const ERASURE: BlindErasure = BlindErasure::Keep;
}

event_type!(BlindOwnerKey, "BlindOwnerKey", Item, {
    fn tag_mappings() -> Vec<TagMapping> {
        vec![TagMapping::blind::<Email>("email")]
    }
    fn owner_tag_key() -> Option<&'static str> {
        Some("email")
    }
});
event_type!(BlindScheduled, "BlindScheduled", Item, {
    fn tag_mappings() -> Vec<TagMapping> {
        vec![TagMapping::blind::<Email>("email")]
    }
    fn system_triggered_allowed() -> bool {
        true
    }
    fn system_triggered_schedule() -> Option<String> {
        Some("0 * * * * *".into())
    }
    fn missed_occurrence_policy() -> Option<skilj_core::event_store::MissedOccurrencePolicy> {
        Some(skilj_core::event_store::MissedOccurrencePolicy::Skip)
    }
    fn scheduled_payload() -> Self::Payload {
        Item {
            id: "i".into(),
            email: "e".into(),
            owner: "o".into(),
            amount: 0,
        }
    }
});
event_type!(BlindMapped, "BlindMapped", Item, {
    fn tag_mappings() -> Vec<TagMapping> {
        vec![TagMapping::blind::<Email>("email")]
    }
});
event_type!(PlainEmail, "PlainEmail", Item, {
    fn tag_mappings() -> Vec<TagMapping> {
        tags(&[("email", "email")])
    }
});
event_type!(ErasedWithoutOwner, "ErasedWithoutOwner", Item, {
    fn tag_mappings() -> Vec<TagMapping> {
        vec![TagMapping::blind::<ErasedEmail>("email")]
    }
});
// The blindness of [`BlindMapped`]'s key, then changed.
event_type!(BlindMappedPlain, "BlindMapped", Item, {
    fn tag_mappings() -> Vec<TagMapping> {
        tags(&[("email", "email")])
    }
});
event_type!(ClaimedErased, "ClaimedErased", Item, {
    fn tag_mappings() -> Vec<TagMapping> {
        vec![
            TagMapping::blind::<ErasedEmail>("email"),
            TagMapping::new("owner", "owner"),
        ]
    }
});

struct ByEmail;
impl Snapshot for ByEmail {
    type State = Total;
    type Event = NoEvent;
    const NAME: &'static str = "ByEmail";
    const TAG_KEY: &'static str = "email";
    const VERSION: u64 = 1;
}

struct ByItem;
impl Snapshot for ByItem {
    type State = Total;
    type Event = NoEvent;
    const NAME: &'static str = "ByItem";
    const TAG_KEY: &'static str = "item";
    const VERSION: u64 = 1;
}

event_type!(Owned, "Owned", Item, {
    fn tag_mappings() -> Vec<TagMapping> {
        tags(&[("owner", "owner")])
    }
    fn owner_tag_key() -> Option<&'static str> {
        Some("owner")
    }
});
command_type!(FromSnapshot, "FromSnapshot", Item, {
    fn tag_mappings() -> Vec<TagMapping> {
        tags(&[("item", "id")])
    }
    fn snapshot() -> Option<&'static str> {
        Some("ByItem")
    }
});

// Consistency queries build() refuses.
command_type!(QueryAndSnapshot, "QueryAndSnapshot", Item, {
    fn tag_mappings() -> Vec<TagMapping> {
        tags(&[("item", "id")])
    }
    fn snapshot() -> Option<&'static str> {
        Some("ByItem")
    }
    fn consistency_query() -> Vec<QueryItemMapping> {
        vec![QueryItemMapping::types(&["Created"])]
    }
});
command_type!(QueryUnknownSnapshot, "QueryUnknownSnapshot", Item, {
    fn tag_mappings() -> Vec<TagMapping> {
        tags(&[("item", "id")])
    }
    fn consistency_query() -> Vec<QueryItemMapping> {
        let mut item = QueryItemMapping::tags(tags(&[("item", "id")]));
        item.snapshot = Some("Missing".into());
        vec![item]
    }
});
command_type!(QuerySnapshotTwoTags, "QuerySnapshotTwoTags", Item, {
    fn tag_mappings() -> Vec<TagMapping> {
        tags(&[("item", "id"), ("owner", "owner")])
    }
    fn consistency_query() -> Vec<QueryItemMapping> {
        let mut item = QueryItemMapping::tags(tags(&[("item", "id"), ("owner", "owner")]));
        item.snapshot = Some("ByItem".into());
        vec![item]
    }
});
command_type!(QuerySnapshotWrongKey, "QuerySnapshotWrongKey", Item, {
    fn tag_mappings() -> Vec<TagMapping> {
        tags(&[("owner", "owner")])
    }
    fn consistency_query() -> Vec<QueryItemMapping> {
        let mut item = QueryItemMapping::tags(tags(&[("owner", "owner")]));
        item.snapshot = Some("ByItem".into());
        vec![item]
    }
});
command_type!(QuerySnapshotTypes, "QuerySnapshotTypes", Item, {
    fn tag_mappings() -> Vec<TagMapping> {
        tags(&[("item", "id")])
    }
    fn consistency_query() -> Vec<QueryItemMapping> {
        vec![QueryItemMapping::snapshot::<ByItem>("id").latest()]
    }
});
command_type!(QuerySnapshotForeignTag, "QuerySnapshotForeignTag", Item, {
    fn tag_mappings() -> Vec<TagMapping> {
        tags(&[("owner", "owner")])
    }
    fn consistency_query() -> Vec<QueryItemMapping> {
        vec![QueryItemMapping::snapshot::<ByItem>("id")]
    }
});
command_type!(QueryNothingNotAlone, "QueryNothingNotAlone", Item, {
    fn tag_mappings() -> Vec<TagMapping> {
        tags(&[("item", "id")])
    }
    fn consistency_query() -> Vec<QueryItemMapping> {
        vec![
            QueryItemMapping::nothing(),
            QueryItemMapping::types(&["Created"]),
        ]
    }
});
command_type!(QueryNothingLatest, "QueryNothingLatest", Item, {
    fn consistency_query() -> Vec<QueryItemMapping> {
        vec![QueryItemMapping::nothing().latest()]
    }
});
command_type!(QueryLatestZero, "QueryLatestZero", Item, {
    fn tag_mappings() -> Vec<TagMapping> {
        tags(&[("item", "id")])
    }
    fn consistency_query() -> Vec<QueryItemMapping> {
        vec![QueryItemMapping::types(&["Created"]).last(0)]
    }
});
command_type!(QueryUnknownType, "QueryUnknownType", Item, {
    fn tag_mappings() -> Vec<TagMapping> {
        tags(&[("item", "id")])
    }
    fn consistency_query() -> Vec<QueryItemMapping> {
        vec![QueryItemMapping::types(&["Craeted"])]
    }
});
command_type!(QueryForeignTag, "QueryForeignTag", Item, {
    fn tag_mappings() -> Vec<TagMapping> {
        tags(&[("item", "id")])
    }
    fn consistency_query() -> Vec<QueryItemMapping> {
        vec![QueryItemMapping::tags(tags(&[("owner", "owner")]))]
    }
});
// Two problems of one code in one query.
command_type!(QueryTwice, "QueryTwice", Item, {
    fn tag_mappings() -> Vec<TagMapping> {
        tags(&[("item", "id")])
    }
    fn consistency_query() -> Vec<QueryItemMapping> {
        vec![
            QueryItemMapping::types(&["Craeted"]),
            QueryItemMapping::types(&["Creatd"]),
        ]
    }
});

// Blob declarations build() refuses.
event_type!(BlobReserved, "BlobReserved", Doc, {
    fn blob_fields() -> Vec<BlobField> {
        vec![BlobField::with_subject("doc", "secret", "customer")]
    }
});
event_type!(BlobTwice, "BlobTwice", Doc, {
    fn blob_fields() -> Vec<BlobField> {
        vec![BlobField::new("doc"), BlobField::new("doc")]
    }
});
event_type!(BlobHalfSubject, "BlobHalfSubject", Doc, {
    fn blob_fields() -> Vec<BlobField> {
        let mut field = BlobField::new("doc");
        field.subject_key = Some("customer".into());
        vec![field]
    }
});
event_type!(BlobMissingSubjectField, "BlobMissingSubjectField", Doc, {
    fn blob_fields() -> Vec<BlobField> {
        vec![BlobField::with_subject("doc", "customer", "nope")]
    }
});
event_type!(BlobSensitive, "BlobSensitive", Doc, {
    fn sensitive_fields() -> Vec<SensitiveField> {
        vec![SensitiveField::new("doc", "customer", "customer")]
    }
    fn blob_fields() -> Vec<BlobField> {
        vec![BlobField::new("doc")]
    }
});
command_type!(BlobTwiceCommand, "BlobTwiceCommand", Doc, {
    fn blob_fields() -> Vec<BlobField> {
        vec![BlobField::new("doc"), BlobField::new("doc")]
    }
});
// Two bad blob fields on one type.
event_type!(TwoBadBlobs, "TwoBadBlobs", Doc, {
    fn blob_fields() -> Vec<BlobField> {
        vec![BlobField::new("nope"), BlobField::new("gone")]
    }
});
// Two rules one blob field breaks.
event_type!(BlobTwoRules, "BlobTwoRules", Doc, {
    fn blob_fields() -> Vec<BlobField> {
        vec![BlobField::with_subject("nope", "customer", "gone")]
    }
});
event_type!(Attached, "Attached", Doc, {
    fn blob_fields() -> Vec<BlobField> {
        vec![BlobField::with_subject("doc", "customer", "customer")]
    }
});
event_type!(AttachedOtherSubject, "Attached", Doc, {
    fn blob_fields() -> Vec<BlobField> {
        vec![BlobField::with_subject("doc", "account", "customer")]
    }
});

// Three problems at once: an invalid schema (which hides the schema
// checks), an owner key it doesn't map, a schedule without one.
event_type!(ThreeProblems, "ThreeProblems", Broken, {
    fn owner_tag_key() -> Option<&'static str> {
        Some("owner")
    }
    fn system_triggered_allowed() -> bool {
        true
    }
    fn scheduled_payload() -> Self::Payload {
        Broken { id: "i".into() }
    }
});

command_type!(Unapproved, "Unapproved", Item, {
    fn tag_mappings() -> Vec<TagMapping> {
        tags(&[("item", "id")])
    }
    fn requires_approval() -> bool {
        true
    }
    fn approval_deadline_seconds() -> Option<i64> {
        Some(0)
    }
});

// A deadline so large that `now + deadline` overflows `jiff::Timestamp`
// (which panics in jiff 0.2). The same `invalid_approval_policy` code as a
// non-positive deadline, but for the upper half of the domain the original
// positivity-only validation missed.
command_type!(UnapprovedHuge, "UnapprovedHuge", Item, {
    fn tag_mappings() -> Vec<TagMapping> {
        tags(&[("item", "id")])
    }
    fn requires_approval() -> bool {
        true
    }
    fn approval_deadline_seconds() -> Option<i64> {
        Some(i64::MAX)
    }
});

// A deadline at exactly the cap: accepted, not refused.
command_type!(UnapprovedAtCap, "UnapprovedAtCap", Item, {
    fn tag_mappings() -> Vec<TagMapping> {
        tags(&[("item", "id")])
    }
    fn requires_approval() -> bool {
        true
    }
    fn approval_deadline_seconds() -> Option<i64> {
        Some(skilj_core::approvals::MAX_APPROVAL_DEADLINE_SECONDS)
    }
});

// One second past the cap: refused, the upper-bound mirror of `Unapproved`.
command_type!(UnapprovedOverCap, "UnapprovedOverCap", Item, {
    fn tag_mappings() -> Vec<TagMapping> {
        tags(&[("item", "id")])
    }
    fn requires_approval() -> bool {
        true
    }
    fn approval_deadline_seconds() -> Option<i64> {
        Some(skilj_core::approvals::MAX_APPROVAL_DEADLINE_SECONDS + 1)
    }
});

projection!(BadState, "BadState", BrokenState, {
    fn consumed_event_types() -> Vec<&'static str> {
        vec!["Created"]
    }
});
projection!(BadCapability, "BadCapability", Total, {
    fn consumed_event_types() -> Vec<&'static str> {
        vec!["Created"]
    }
    const REQUIRES_CAPABILITY: Option<&'static str> = Some("Not A Capability!");
});
projection!(ConsumedTwice, "ConsumedTwice", Total, {
    fn consumed_event_types() -> Vec<&'static str> {
        vec!["Created", "Created"]
    }
});

// Warnings.
command_type!(ReadsNothing, "ReadsNothing", Item, {});
command_type!(ReadsNothingOnPurpose, "ReadsNothingOnPurpose", Item, {
    fn consistency_query() -> Vec<QueryItemMapping> {
        vec![QueryItemMapping::nothing()]
    }
});
command_type!(TagsUnmatched, "TagsUnmatched", Item, {
    fn tag_mappings() -> Vec<TagMapping> {
        tags(&[("item", "id"), ("itme", "id")])
    }
});
command_type!(TagsByEmail, "TagsByEmail", Item, {
    fn tag_mappings() -> Vec<TagMapping> {
        tags(&[("email", "email")])
    }
});
event_type!(Secret, "Secret", Item, {
    fn sensitive_fields() -> Vec<SensitiveField> {
        vec![SensitiveField::new("email", "customer", "owner")]
    }
});

// --- harness ---

fn runtime() -> &'static tokio::runtime::Runtime {
    static RUNTIME: std::sync::OnceLock<tokio::runtime::Runtime> = std::sync::OnceLock::new();
    RUNTIME.get_or_init(|| tokio::runtime::Runtime::new().unwrap())
}

static TEST_DB: tokio::sync::OnceCell<Option<String>> = tokio::sync::OnceCell::const_new();

/// Held by the tests that compare what the server holds before and after,
/// or create databases: no other of them changes it meanwhile.
static QUIET: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

/// This binary's database, migrated, provisioned once per process.
async fn database() -> Option<String> {
    TEST_DB
        .get_or_init(|| async {
            let url = skilj_test_support::database_url("skilj_doctor_test").await?;
            let pool = match skilj_core::db::connect(&url).await {
                Ok(pool) => pool,
                Err(e) => {
                    eprintln!("skipping: connecting to PostgreSQL failed: {e}");
                    return None;
                }
            };
            skilj_core::db::migrate(&pool)
                .await
                .expect("a migration failing is the code under test failing, never a skip");
            pool.close().await;
            Some(url)
        })
        .await
        .clone()
}

/// A bounded context name of a test's own.
fn context() -> String {
    let id = skilj_core::shared::generate_token_id();
    format!("doc_{}", id.get(..12).unwrap())
}

/// A small builder in `bc`, as every test builds.
fn base(url: &str, bc: &str) -> SkiljBuilder {
    Skilj::builder(url.to_string())
        .pool_options(skilj::default_pool_options().max_connections(2))
        .concurrent_index_interval(None)
        .bounded_context(bc.to_string())
}

/// A role with an Admin grant on each of `bcs`, which creates them.
async fn admin(url: &str, bcs: &[&str]) -> String {
    let admin = skilj::dev::seed_admin(url, "doctor test", bcs)
        .await
        .unwrap();
    let subject = admin.external_subject().to_string();
    admin.close().await;
    subject
}

/// What `build()` did: `Ok` with the registrations it skipped, or the
/// code it refused with.
async fn build(builder: SkiljBuilder) -> Result<Vec<String>, String> {
    match builder.build().await {
        Ok((skilj, report)) => {
            skilj.shutdown(std::time::Duration::from_secs(5)).await;
            Ok(report.skipped_no_access)
        }
        Err(err) => Err(err.code().to_string()),
    }
}

async fn offline(builder: SkiljBuilder) -> Report {
    builder.doctor(&Options::new().check_database(false)).await
}

async fn online(builder: SkiljBuilder) -> Report {
    builder.doctor(&Options::new()).await
}

fn has(report: &Report, severity: Severity, code: &str) -> bool {
    report
        .findings
        .iter()
        .any(|f| f.severity == severity && f.code == code)
}

#[track_caller]
fn assert_has(report: &Report, severity: Severity, code: &str) {
    assert!(
        has(report, severity, code),
        "no {severity:?} {code} in:\n{report}"
    );
}

#[track_caller]
fn assert_no_errors(report: &Report) {
    assert!(!report.has_errors(), "errors in:\n{report}");
}

type Make = fn(SkiljBuilder) -> SkiljBuilder;

/// Every breakage `build()` refuses before anything is stored, with the
/// code it refuses with: configuration, consistency queries, blob fields,
/// declarations and projections (docs/architecture.md §259, Q8).
fn static_breakages() -> Vec<(&'static str, &'static str, Make)> {
    let key = || BlindIndexKey::from_bytes([3; 32]);
    let _ = key;
    vec![
        ("pool too small", "invalid_pool_size", |b| {
            b.event_type::<Created>()
                .pool_options(skilj::PgPoolOptions::new().max_connections(1))
        }),
        ("BlindTag without key", "blind_index_key_missing", |b| {
            b.blind_tag::<Email>().event_type::<BlindMapped>()
        }),
        (
            "previous keys without key",
            "blind_index_key_missing",
            |b| {
                b.event_type::<Created>()
                    .previous_blind_index_keys([BlindIndexKey::from_bytes([1; 32])])
            },
        ),
        (
            "legacy key without provider",
            "invalid_master_key_configuration",
            |b| {
                b.event_type::<Created>()
                    .legacy_encryption_master_key(skilj::EncryptionMasterKey::from_bytes([2; 32]))
            },
        ),
        (
            "zero check_interval",
            "invalid_master_key_configuration",
            |b| {
                b.event_type::<Created>().master_key_rotation(
                    skilj::MasterKeyRotation::new().check_interval(std::time::Duration::ZERO),
                )
            },
        ),
        ("zero every", "invalid_master_key_configuration", |b| {
            b.event_type::<Created>().master_key_rotation(
                skilj::MasterKeyRotation::new().every(std::time::Duration::ZERO),
            )
        }),
        ("blind mapping undeclared", "blind_tag_not_declared", |b| {
            b.event_type::<BlindMapped>()
                .blind_index_key(BlindIndexKey::from_bytes([3; 32]))
        }),
        ("declared key mapped plainly", "blind_tag_mismatch", |b| {
            b.blind_tag::<Email>()
                .event_type::<PlainEmail>()
                .blind_index_key(BlindIndexKey::from_bytes([3; 32]))
        }),
        ("subject_tag not mapped", "blind_subject_tag_missing", |b| {
            b.blind_tag::<ErasedEmail>()
                .event_type::<ErasedWithoutOwner>()
                .blind_index_key(BlindIndexKey::from_bytes([3; 32]))
        }),
        ("subject_tag blind", "blind_subject_tag_is_blind", |b| {
            b.blind_tag::<ErasedEmail>()
                .blind_tag::<BlindOwner>()
                .blind_index_key(BlindIndexKey::from_bytes([3; 32]))
        }),
        (
            "snapshot keyed by an erased blind tag",
            "blind_snapshot_conflict",
            |b| {
                b.blind_tag::<ErasedEmail>()
                    .snapshot::<ByEmail>()
                    .event_type::<ClaimedErased>()
                    .blind_index_key(BlindIndexKey::from_bytes([3; 32]))
            },
        ),
        ("snapshot() with retractions", "retraction_conflict", |b| {
            b.retractions()
                .snapshot::<ByItem>()
                .command_type::<FromSnapshot>()
        }),
        ("snapshot() with doubts", "retraction_conflict", |b| {
            b.doubts()
                .snapshot::<ByItem>()
                .command_type::<FromSnapshot>()
        }),
        (
            "owner-scoped events, unowned retractions",
            "retraction_conflict",
            |b| b.event_type::<Owned>().retractions(),
        ),
        (
            "owner-scoped events, unowned doubts",
            "retraction_conflict",
            |b| b.event_type::<Owned>().doubts(),
        ),
        ("query with snapshot()", "invalid_consistency_query", |b| {
            b.event_type::<Created>()
                .snapshot::<ByItem>()
                .command_type::<QueryAndSnapshot>()
        }),
        (
            "query names an unregistered snapshot",
            "invalid_consistency_query",
            |b| b.command_type::<QueryUnknownSnapshot>(),
        ),
        (
            "snapshot item with two mappings",
            "invalid_consistency_query",
            |b| {
                b.snapshot::<ByItem>()
                    .command_type::<QuerySnapshotTwoTags>()
            },
        ),
        (
            "snapshot item with the wrong key",
            "invalid_consistency_query",
            |b| {
                b.snapshot::<ByItem>()
                    .command_type::<QuerySnapshotWrongKey>()
            },
        ),
        (
            "snapshot item with latest",
            "invalid_consistency_query",
            |b| b.snapshot::<ByItem>().command_type::<QuerySnapshotTypes>(),
        ),
        (
            "snapshot item mapping not a tag of the command",
            "invalid_consistency_query",
            |b| {
                b.snapshot::<ByItem>()
                    .command_type::<QuerySnapshotForeignTag>()
            },
        ),
        ("nothing() not alone", "invalid_consistency_query", |b| {
            b.event_type::<Created>()
                .command_type::<QueryNothingNotAlone>()
        }),
        ("nothing() with latest", "invalid_consistency_query", |b| {
            b.command_type::<QueryNothingLatest>()
        }),
        ("latest 0", "invalid_consistency_query", |b| {
            b.event_type::<Created>().command_type::<QueryLatestZero>()
        }),
        (
            "query names an unregistered event type",
            "invalid_consistency_query",
            |b| b.command_type::<QueryUnknownType>(),
        ),
        (
            "query mapping not a tag of the command",
            "invalid_consistency_query",
            |b| b.command_type::<QueryForeignTag>(),
        ),
        (
            "invalid federation options",
            "invalid_federation_options",
            |b| {
                b.event_type::<Created>()
                    .graphql_federation(skilj::FederationOptions::new().prefix("not a prefix!"))
            },
        ),
        (
            "zero websocket_ping_interval",
            "invalid_graphql_limits",
            |b| {
                b.event_type::<Created>()
                    .graphql_limits(skilj::GraphqlLimits {
                        websocket_ping_interval: Some(std::time::Duration::ZERO),
                        ..Default::default()
                    })
            },
        ),
        (
            "websocket_ping_interval over 1 day",
            "invalid_graphql_limits",
            |b| {
                b.event_type::<Created>()
                    .graphql_limits(skilj::GraphqlLimits {
                        websocket_ping_interval: Some(std::time::Duration::from_secs(86_401)),
                        ..Default::default()
                    })
            },
        ),
        (
            "projection_query_wait_timeout over 1 day",
            "invalid_graphql_limits",
            |b| {
                b.event_type::<Created>()
                    .projection_query_wait_timeout(std::time::Duration::from_secs(86_401))
            },
        ),
        ("blob: reserved subject", "invalid_blob_field", |b| {
            b.event_type::<BlobReserved>()
        }),
        ("blob: duplicate path", "invalid_blob_field", |b| {
            b.event_type::<BlobTwice>()
        }),
        ("blob: duplicate path, command", "invalid_blob_field", |b| {
            b.command_type::<BlobTwiceCommand>()
        }),
        ("blob: half a subject", "invalid_blob_field", |b| {
            b.event_type::<BlobHalfSubject>()
        }),
        ("blob: missing subject field", "invalid_blob_field", |b| {
            b.event_type::<BlobMissingSubjectField>()
        }),
        ("blob: sensitive overlap", "invalid_blob_field", |b| {
            b.event_type::<BlobSensitive>()
        }),
        ("invalid schema", "invalid_schema", |b| {
            b.event_type::<BadSchema>()
        }),
        ("invalid schema, command", "invalid_schema", |b| {
            b.command_type::<BadSchemaCommand>()
        }),
        (
            "reserved event type name",
            "reserved_event_type_name",
            |b| b.event_type::<Impostor>(),
        ),
        ("invalid tag mapping", "invalid_tag_mapping", |b| {
            b.event_type::<BadTag>()
        }),
        ("invalid tag mapping, command", "invalid_tag_mapping", |b| {
            b.command_type::<BadTagCommand>()
        }),
        ("invalid owner tag key", "invalid_owner_tag_key", |b| {
            b.event_type::<BadOwner>()
        }),
        (
            "invalid owner tag key, command",
            "invalid_owner_tag_key",
            |b| b.command_type::<BadOwnerCommand>(),
        ),
        ("invalid sensitive field", "invalid_sensitive_field", |b| {
            b.event_type::<BadSensitive>()
        }),
        (
            "invalid sensitive field, command",
            "invalid_sensitive_field",
            |b| b.command_type::<BadSensitiveCommand>(),
        ),
        ("reserved subject key", "subject_key_reserved", |b| {
            b.event_type::<ReservedSubject>()
        }),
        (
            "reserved subject key, command",
            "subject_key_reserved",
            |b| b.command_type::<ReservedSubjectCommand>(),
        ),
        ("invalid private field", "invalid_private_field", |b| {
            b.event_type::<BadPrivate>()
        }),
        (
            "invalid private field, command",
            "invalid_private_field",
            |b| b.command_type::<BadPrivateCommand>(),
        ),
        (
            "sensitive field tagged",
            "sensitive_field_tag_overlap",
            |b| b.event_type::<SensitiveTagged>(),
        ),
        (
            "sensitive field tagged, command",
            "sensitive_field_tag_overlap",
            |b| b.command_type::<SensitiveTaggedCommand>(),
        ),
        ("private field tagged", "private_field_overlap", |b| {
            b.event_type::<PrivateTagged>()
        }),
        ("private field sensitive", "private_field_overlap", |b| {
            b.event_type::<PrivateSensitive>()
        }),
        (
            "private field tagged, command",
            "private_field_overlap",
            |b| b.command_type::<PrivateTaggedCommand>(),
        ),
        ("no schedule", "missing_schedule_or_policy", |b| {
            b.event_type::<NoSchedule>()
        }),
        (
            "no missed-occurrence policy",
            "missing_schedule_or_policy",
            |b| b.event_type::<NoPolicy>(),
        ),
        (
            "scheduled payload missing",
            "scheduled_payload_missing",
            |b| b.event_type::<ScheduledWithoutPayload>(),
        ),
        (
            "projection: unserializable default state",
            "invalid_default_state",
            |b| {
                b.event_type::<Created>()
                    .projection::<BadDefaultProjection>()
            },
        ),
        (
            "snapshot: unserializable default state",
            "invalid_default_state",
            |b| b.event_type::<Created>().snapshot::<BadDefaultSnapshot>(),
        ),
        ("blind owner key", "invalid_blind_tag_mapping", |b| {
            b.blind_tag::<Email>()
                .event_type::<BlindOwnerKey>()
                .blind_index_key(BlindIndexKey::from_bytes([3; 32]))
        }),
        (
            "blind mapping on a scheduled type",
            "invalid_blind_tag_mapping",
            |b| {
                b.blind_tag::<Email>()
                    .event_type::<BlindScheduled>()
                    .blind_index_key(BlindIndexKey::from_bytes([3; 32]))
            },
        ),
        ("approval deadline 0", "invalid_approval_policy", |b| {
            b.command_type::<Unapproved>()
        }),
        (
            "approval deadline too large",
            "invalid_approval_policy",
            |b| b.command_type::<UnapprovedHuge>(),
        ),
        (
            "approval deadline over the cap",
            "invalid_approval_policy",
            |b| b.command_type::<UnapprovedOverCap>(),
        ),
        ("projection: invalid schema", "invalid_schema", |b| {
            b.event_type::<Created>().projection::<BadState>()
        }),
        (
            "projection: invalid capability",
            "invalid_capability_name",
            |b| b.event_type::<Created>().projection::<BadCapability>(),
        ),
        (
            "projection: event type consumed twice",
            "duplicate_consumed_event_type",
            |b| b.event_type::<Created>().projection::<ConsumedTwice>(),
        ),
    ]
}

/// Q8: each breakage `build()` refuses, doctor reports with the same code,
/// with the database and without.
#[test]
fn every_breakage_build_refuses_doctor_reports_with_its_code() {
    runtime().block_on(async {
        let Some(url) = database().await else {
            return;
        };
        let mut failures = Vec::new();
        for (label, code, make) in static_breakages() {
            let bc = context();
            let role = admin(&url, &[&bc]).await;
            match build(make(base(&url, &bc).reconciliation_role(&role))).await {
                Err(refused) if refused == code => {}
                other => failures.push(format!("{label}: build() gave {other:?}, not {code}")),
            }
            let report = online(make(base(&url, &bc).reconciliation_role(&role))).await;
            if !has(&report, Severity::Error, code) {
                failures.push(format!("{label}: doctor with the database:\n{report}"));
            }
            let report = offline(make(base("", &bc))).await;
            if !has(&report, Severity::Error, code) {
                failures.push(format!("{label}: doctor without a database:\n{report}"));
            }
        }
        assert!(failures.is_empty(), "{}", failures.join("\n\n"));
    });
}

/// A deadline at exactly [`MAX_APPROVAL_DEADLINE_SECONDS`] is the boundary:
/// accepted (no `invalid_approval_policy` finding), where one second over is
/// refused. The original positivity-only validation had no upper bound, so an
/// `i64::MAX` deadline passed every gate and later panicked `write_proposal`.
#[test]
fn approval_deadline_upper_bound_is_enforced_at_the_cap() {
    runtime().block_on(async {
        let bc = context();
        let at_cap = offline(base("", &bc).command_type::<UnapprovedAtCap>()).await;
        assert_no_errors(&at_cap);
        assert!(
            !has(&at_cap, Severity::Error, "invalid_approval_policy"),
            "a deadline at the cap should be accepted:\n{at_cap}"
        );
        let over_cap = offline(base("", &bc).command_type::<UnapprovedOverCap>()).await;
        assert_has(&over_cap, Severity::Error, "invalid_approval_policy");
        let huge = offline(base("", &bc).command_type::<UnapprovedHuge>()).await;
        assert_has(&huge, Severity::Error, "invalid_approval_policy");
    });
}

#[test]
fn graphql_limits_boundaries_are_enforced_at_one_day() {
    runtime().block_on(async {
        let bc = context();
        let one_day = std::time::Duration::from_secs(86_400);

        let disabled = offline(base("", &bc).graphql_limits(skilj::GraphqlLimits {
            websocket_ping_interval: None,
            ..Default::default()
        }))
        .await;
        assert_no_errors(&disabled);

        let at_cap = offline(
            base("", &bc)
                .graphql_limits(skilj::GraphqlLimits {
                    websocket_ping_interval: Some(one_day),
                    ..Default::default()
                })
                .projection_query_wait_timeout(one_day),
        )
        .await;
        assert_no_errors(&at_cap);

        let over_ping_max = offline(base("", &bc).graphql_limits(skilj::GraphqlLimits {
            websocket_ping_interval: Some(std::time::Duration::MAX),
            ..Default::default()
        }))
        .await;
        assert_has(&over_ping_max, Severity::Error, "invalid_graphql_limits");

        let over_wait_max =
            offline(base("", &bc).projection_query_wait_timeout(std::time::Duration::MAX)).await;
        assert_has(&over_wait_max, Severity::Error, "invalid_graphql_limits");
    });
}

/// B: one run reports every problem, each once.
#[test]
fn every_problem_is_reported_in_one_run_each_once() {
    runtime().block_on(async {
        let bc = context();
        let report = offline(
            base("", &bc)
                .event_type::<BadTag>()
                .event_type::<BadOwner>()
                .event_type::<Impostor>()
                .command_type::<QueryTwice>()
                .event_type::<TwoBadBlobs>()
                .event_type::<BlobTwoRules>()
                .event_type::<ThreeProblems>()
                .projection::<BadCapability>(),
        )
        .await;
        let mut seen = std::collections::HashSet::new();
        for finding in &report.findings {
            assert!(
                seen.insert(format!("{finding}")),
                "reported twice:\n{report}"
            );
        }
        for code in [
            "invalid_tag_mapping",
            "invalid_owner_tag_key",
            "reserved_event_type_name",
            "invalid_capability_name",
        ] {
            assert_has(&report, Severity::Error, code);
        }
        let named = |name: &str, code: &str| {
            report
                .findings
                .iter()
                .filter(|f| f.name.as_deref() == Some(name) && f.code == code)
                .count()
        };
        // Two problems of one code in one query, two bad blob fields, two
        // rules one blob field breaks.
        assert_eq!(
            named("QueryTwice", "invalid_consistency_query"),
            2,
            "{report}"
        );
        assert_eq!(named("TwoBadBlobs", "invalid_blob_field"), 2, "{report}");
        assert_eq!(named("BlobTwoRules", "invalid_blob_field"), 2, "{report}");
        // An invalid schema, an owner key it doesn't map and a schedule
        // without one: three.
        let three: Vec<&str> = report
            .findings
            .iter()
            .filter(|f| f.name.as_deref() == Some("ThreeProblems"))
            .map(|f| f.code.as_str())
            .collect();
        assert_eq!(
            three,
            [
                "invalid_schema",
                "invalid_owner_tag_key",
                "missing_schedule_or_policy"
            ],
            "{report}"
        );
        assert!(report.has_errors());
        assert_eq!(report.database, DatabaseCheck::NotChecked);
    });
}

/// Q6: two Rust types under one name are reported, and the broken one is
/// checked whichever of the two came last; one type twice is silent.
#[test]
fn a_name_two_types_register_is_reported_in_either_order() {
    runtime().block_on(async {
        let bc = context();
        for builder in [
            base("", &bc)
                .event_type::<CreatedTwin>()
                .event_type::<Created>(),
            base("", &bc)
                .event_type::<Created>()
                .event_type::<CreatedTwin>(),
        ] {
            let report = offline(builder).await;
            assert_has(&report, Severity::Error, "duplicate_registration");
            assert_has(&report, Severity::Error, "invalid_tag_mapping");
            let duplicate = report.with_code("duplicate_registration").next().unwrap();
            assert_eq!(duplicate.name.as_deref(), Some("Created"));
            assert!(duplicate.message.contains("CreatedTwin"), "{report}");
        }
        let report = offline(
            base("", &bc)
                .event_type::<Created>()
                .event_type::<Created>(),
        )
        .await;
        assert!(
            !has(&report, Severity::Error, "duplicate_registration"),
            "{report}"
        );
        assert_no_errors(&report);
        // build() keeps the last one, as before.
    });
}

/// CODEX-4: a displaced command is checked as the builder and startup
/// check the one kept - its approval policy and its consistency query too -
/// whichever of the two came last.
#[test]
fn a_displaced_command_is_checked_like_the_one_kept() {
    command_type!(CreateUnapproved, "Create", Item, {
        fn tag_mappings() -> Vec<TagMapping> {
            tags(&[("item", "id"), ("owner", "owner")])
        }
        fn requires_approval() -> bool {
            true
        }
        fn approval_deadline_seconds() -> Option<i64> {
            Some(0)
        }
    });
    command_type!(CreateLatestZero, "Create", Item, {
        fn tag_mappings() -> Vec<TagMapping> {
            tags(&[("item", "id"), ("owner", "owner")])
        }
        fn consistency_query() -> Vec<QueryItemMapping> {
            vec![QueryItemMapping::types(&["Created"]).last(0)]
        }
    });
    runtime().block_on(async {
        let bc = context();
        let cases: [(&str, Make, Make); 2] = [
            (
                "invalid_approval_policy",
                |b| b.command_type::<CreateUnapproved>(),
                |b| b.command_type::<Create>(),
            ),
            (
                "invalid_consistency_query",
                |b| b.command_type::<CreateLatestZero>(),
                |b| b.command_type::<Create>(),
            ),
        ];
        for (code, broken, valid) in cases {
            for builder in [
                valid(broken(base("", &bc).event_type::<Created>())),
                broken(valid(base("", &bc).event_type::<Created>())),
            ] {
                let report = offline(builder).await;
                assert_has(&report, Severity::Error, "duplicate_registration");
                let found: Vec<_> = report.with_code(code).collect();
                assert_eq!(found.len(), 1, "{report}");
                assert_eq!(found[0].name.as_deref(), Some("Create"), "{report}");
            }
        }
    });
}

/// CODE-1: doctor connects with the builder's own pool options, as
/// `preflight()` and `build()` do: a connection hook runs.
#[test]
fn doctor_connects_with_the_builders_pool_options() {
    static CONNECTED: std::sync::atomic::AtomicUsize = std::sync::atomic::AtomicUsize::new(0);
    runtime().block_on(async {
        let Some(url) = database().await else {
            return;
        };
        let bc = context();
        let report = base(&url, &bc)
            .pool_options(
                skilj::default_pool_options()
                    .max_connections(2)
                    .after_connect(|_, _| {
                        Box::pin(async {
                            CONNECTED.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                            Ok(())
                        })
                    }),
            )
            .event_type::<Created>()
            .doctor(&Options::new())
            .await;
        assert_eq!(report.database, DatabaseCheck::Checked, "{report}");
        assert!(
            CONNECTED.load(std::sync::atomic::Ordering::SeqCst) > 0,
            "the builder's after_connect never ran:\n{report}"
        );
    });
}

/// CODE-10: a database that can't be reached still gives the warnings
/// about what a command reads; and a type the declarations alone show
/// mapping a blind key plainly is reported once against a database.
#[test]
fn a_problem_is_reported_once_and_warnings_without_a_reachable_database() {
    runtime().block_on(async {
        let bc = context();
        let report =
            online(base("postgres://nobody@127.0.0.1:1/none", &bc).command_type::<ReadsNothing>())
                .await;
        assert_has(&report, Severity::Error, "database_error");
        assert_has(&report, Severity::Warning, "command_reads_nothing");

        let Some(url) = database().await else {
            return;
        };
        let role = admin(&url, &[&bc]).await;
        let report = online(
            base(&url, &bc)
                .reconciliation_role(&role)
                .blind_tag::<Email>()
                .event_type::<BlindMappedPlain>()
                .blind_index_key(BlindIndexKey::from_bytes([13; 32])),
        )
        .await;
        assert_eq!(
            report.with_code("blind_tag_mismatch").count(),
            1,
            "{report}"
        );
    });
}

/// Q5: the two warnings, and what silences them; and a type needing a key
/// provider (userDecision 5, OP-24: a blob field with a subject too).
#[test]
fn warnings_leave_the_exit_status_zero() {
    runtime().block_on(async {
        let bc = context();
        let other = context();
        let report = offline(
            base("", &bc)
                .event_type::<Created>()
                .command_type::<ReadsNothing>()
                .command_type::<ReadsNothingOnPurpose>()
                .command_type::<TagsUnmatched>()
                .command_type::<TagsByEmail>()
                .event_type::<Secret>()
                .event_type::<Attached>()
                .bounded_context(other.clone())
                .event_type::<PlainEmail>(),
        )
        .await;
        assert_no_errors(&report);
        let warned = |code: &str| -> Vec<String> {
            report
                .with_code(code)
                .filter(|f| f.severity == Severity::Warning)
                .map(|f| f.name.clone().unwrap_or_default())
                .collect()
        };
        assert_eq!(
            warned("command_reads_nothing"),
            ["ReadsNothing"],
            "{report}"
        );
        // `itme` matches no event type; `email` only one of another
        // bounded context.
        assert_eq!(
            warned("command_tag_unmatched"),
            ["TagsByEmail", "TagsUnmatched"],
            "{report}"
        );
        let unmatched = report
            .with_code("command_tag_unmatched")
            .find(|f| f.name.as_deref() == Some("TagsUnmatched"))
            .unwrap();
        assert_eq!(unmatched.fields, ["itme"]);
        assert_eq!(
            warned("encryption_master_key_not_configured"),
            ["Attached", "Secret"],
            "{report}"
        );
        let hinted = report.with_code("command_reads_nothing").next().unwrap();
        assert_eq!(hinted.guide.as_deref(), Some("skilj#doctor"));
        assert!(hinted.hint.is_some());

        // A key provider silences the last.
        let report = offline(
            base("", &bc)
                .event_type::<Secret>()
                .key_provider(skilj::InMemoryKeyProvider::new()),
        )
        .await;
        assert!(!has(
            &report,
            Severity::Warning,
            "encryption_master_key_not_configured"
        ));
    });
}

/// Q5: a tag key only an event type stored in the database maps satisfies
/// the command.
#[test]
fn a_tag_key_a_stored_event_type_maps_matches() {
    runtime().block_on(async {
        let Some(url) = database().await else {
            return;
        };
        let bc = context();
        let role = admin(&url, &[&bc]).await;
        build(
            base(&url, &bc)
                .reconciliation_role(&role)
                .event_type::<PlainEmail>(),
        )
        .await
        .unwrap();
        let report = online(base(&url, &bc).command_type::<TagsByEmail>()).await;
        assert!(
            !has(&report, Severity::Warning, "command_tag_unmatched"),
            "{report}"
        );
    });
}

/// C: against the database every incompatible type is reported, naming
/// the bounded context, the type and the field; a projection consuming a
/// misspelled type too.
#[test]
fn every_incompatibility_is_named() {
    runtime().block_on(async {
        let Some(url) = database().await else {
            return;
        };
        let bc = context();
        let role = admin(&url, &[&bc]).await;
        build(
            base(&url, &bc)
                .reconciliation_role(&role)
                .event_type::<Created>()
                .command_type::<Create>()
                .projection::<Totals>(),
        )
        .await
        .unwrap();
        let changed = || {
            base(&url, &bc)
                .reconciliation_role(&role)
                .event_type::<CreatedRetyped>()
                .command_type::<CreateRetyped>()
                .projection::<TotalsRetyped>()
                .projection::<TotalsOfMissing>()
        };
        assert_eq!(build(changed()).await, Err("schema_incompatible".into()));
        let report = online(changed()).await;
        let incompatible: Vec<(String, String, Vec<String>)> = report
            .with_code("schema_incompatible")
            .map(|f| {
                (
                    f.kind.clone().unwrap(),
                    f.name.clone().unwrap(),
                    f.fields.clone(),
                )
            })
            .collect();
        assert_eq!(
            incompatible,
            [
                (
                    "event_type".into(),
                    "Created".into(),
                    vec!["amount".to_string()]
                ),
                (
                    "command_type".into(),
                    "Create".into(),
                    vec!["amount".to_string()]
                ),
                (
                    "projection".into(),
                    "Totals".into(),
                    vec!["total".to_string()]
                ),
            ],
            "{report}"
        );
        let finding = report.with_code("schema_incompatible").next().unwrap();
        assert_eq!(finding.bounded_context.as_deref(), Some(bc.as_str()));
        assert!(finding.message.contains("type changed"), "{report}");
        let missing = report
            .with_code("skipped_no_access")
            .find(|f| f.name.as_deref() == Some("TotalsOfMissing"))
            .unwrap_or_else(|| panic!("{report}"));
        assert_eq!(missing.fields, ["Craeted"]);
        assert_eq!(report.database, DatabaseCheck::Checked);
        // The embedded preflight report is preflight()'s own.
        let preflight = changed().preflight().await.unwrap();
        let mut embedded = report.preflight.clone().unwrap();
        let mut own = preflight;
        embedded.registrations.sort_by(|a, b| a.name.cmp(&b.name));
        own.registrations.sort_by(|a, b| a.name.cmp(&b.name));
        assert_eq!(embedded.verdict, own.verdict);
        assert_eq!(embedded.refusals, own.refusals);
        assert_eq!(embedded.registrations, own.registrations);

        // PLAN-3, CODEX-7: without the grant on that bounded context,
        // doctor keeps its field-level findings, adds the skips, and still
        // embeds preflight()'s own report.
        let pool = skilj_core::db::connect(&url).await.unwrap();
        sqlx::query(
            "UPDATE role_access_mappings SET status = 'revoked', revoked_at = now() \
             WHERE bounded_context = $1 \
               AND role_id = (SELECT id FROM roles WHERE external_subject = $2)",
        )
        .bind(&bc)
        .bind(&role)
        .execute(&pool)
        .await
        .unwrap();
        pool.close().await;
        let report = online(changed()).await;
        let fields: Vec<(&str, &Vec<String>)> = report
            .with_code("schema_incompatible")
            .map(|f| (f.name.as_deref().unwrap(), &f.fields))
            .collect();
        assert_eq!(fields.len(), 3, "{report}");
        assert!(fields.contains(&("Created", &vec!["amount".to_string()])));
        assert!(
            report
                .with_code("skipped_no_access")
                .any(|f| f.name.as_deref() == Some("Created")),
            "{report}"
        );
        let mut embedded = report.preflight.clone().unwrap();
        let mut own = changed().preflight().await.unwrap();
        embedded.registrations.sort_by(|a, b| a.name.cmp(&b.name));
        own.registrations.sort_by(|a, b| a.name.cmp(&b.name));
        assert_eq!(embedded.verdict, own.verdict);
        assert_eq!(embedded.refusals, own.refusals);
        assert_eq!(embedded.registrations, own.registrations);
    });
}

/// C: §104 (an older application version) and §101/§103 (an older shape)
/// keep the stored registration: information, not an error.
#[test]
fn an_older_registration_is_kept_not_refused() {
    runtime().block_on(async {
        let Some(url) = database().await else {
            return;
        };
        let bc = context();
        let role = admin(&url, &[&bc]).await;
        build(
            base(&url, &bc)
                .reconciliation_role(&role)
                .application_version(2)
                .event_type::<CreatedGrown>()
                .projection::<TotalsGrown>(),
        )
        .await
        .unwrap();
        // §104: version 1 against what version 2 registered, even a shape
        // that is incompatible.
        let older = || {
            base(&url, &bc)
                .reconciliation_role(&role)
                .application_version(1)
                .event_type::<CreatedRetyped>()
                .projection::<TotalsRetyped>()
        };
        assert_eq!(build(older()).await, Ok(Vec::new()));
        let report = online(older()).await;
        assert_no_errors(&report);
        assert_eq!(
            report.with_code("registration_kept_newer").count(),
            2,
            "{report}"
        );

        // §101/§103: no version, the older shape.
        let shape = || {
            base(&url, &bc)
                .reconciliation_role(&role)
                .event_type::<Created>()
                .projection::<Totals>()
        };
        assert_eq!(build(shape()).await, Ok(Vec::new()));
        let report = online(shape()).await;
        assert_no_errors(&report);
        assert_eq!(
            report.with_code("registration_kept_newer").count(),
            2,
            "{report}"
        );
    });
}

/// Stored state build() refuses: a dropped tag key, a blob subject changed,
/// a key's blindness changed, a key another application stored blind, a
/// protection startup keeps (§102), the same broken type with a stored row
/// once.
#[test]
fn what_is_stored_refuses_alike() {
    runtime().block_on(async {
        let Some(url) = database().await else {
            return;
        };
        let key = || BlindIndexKey::from_bytes([5; 32]);
        let cases: Vec<(&str, &str, Make, Make)> = vec![
            (
                "tag key dropped",
                "tag_mapping_key_dropped",
                |b| b.event_type::<Created>(),
                |b| b.event_type::<CreatedDroppingOwner>(),
            ),
            (
                "tag key dropped, command",
                "tag_mapping_key_dropped",
                |b| b.command_type::<Create>(),
                |b| b.command_type::<CreateDroppingOwner>(),
            ),
            (
                "blob subject changed",
                "invalid_blob_field",
                |b| b.event_type::<Attached>(),
                |b| b.event_type::<AttachedOtherSubject>(),
            ),
            (
                "blindness changed",
                "blind_tag_mismatch",
                |b| {
                    b.blind_tag::<Email>()
                        .event_type::<BlindMapped>()
                        .blind_index_key(BlindIndexKey::from_bytes([5; 32]))
                },
                |b| b.event_type::<BlindMappedPlain>(),
            ),
            (
                "key stored blind by another application",
                "blind_tag_mismatch",
                |b| {
                    b.blind_tag::<Email>()
                        .event_type::<BlindMapped>()
                        .blind_index_key(BlindIndexKey::from_bytes([5; 32]))
                },
                |b| b.event_type::<PlainEmail>(),
            ),
            (
                "blind key already mapped in the clear",
                "blind_tag_key_in_use",
                |b| b.event_type::<PlainEmail>(),
                |b| {
                    b.blind_tag::<Email>()
                        .event_type::<BlindMapped>()
                        .blind_index_key(BlindIndexKey::from_bytes([5; 32]))
                },
            ),
            (
                "normalizer changed",
                "blind_normalizer_changed",
                |b| {
                    b.blind_tag::<Email>()
                        .event_type::<BlindMapped>()
                        .blind_index_key(BlindIndexKey::from_bytes([5; 32]))
                },
                |b| {
                    b.blind_tag::<EmailRenormalized>()
                        .event_type::<BlindMapped>()
                        .blind_index_key(BlindIndexKey::from_bytes([5; 32]))
                },
            ),
            (
                "blind index key changed",
                "blind_index_key_changed",
                |b| {
                    b.blind_tag::<Email>()
                        .event_type::<BlindMapped>()
                        .blind_index_key(BlindIndexKey::from_bytes([5; 32]))
                },
                |b| {
                    b.blind_tag::<Email>()
                        .event_type::<BlindMapped>()
                        .blind_index_key(BlindIndexKey::from_bytes([6; 32]))
                },
            ),
            (
                "blind index key not configured",
                "blind_index_key_not_configured",
                |b| {
                    b.blind_tag::<Email>()
                        .event_type::<BlindMapped>()
                        .blind_index_key(BlindIndexKey::from_bytes([6; 32]))
                        .previous_blind_index_keys([BlindIndexKey::from_bytes([5; 32])])
                },
                |b| {
                    b.blind_tag::<Email>()
                        .event_type::<BlindMapped>()
                        .blind_index_key(BlindIndexKey::from_bytes([5; 32]))
                },
            ),
        ];
        let _ = key;
        let mut failures = Vec::new();
        for (label, code, first, second) in cases {
            let bc = context();
            let role = admin(&url, &[&bc]).await;
            if let Err(refused) = build(first(base(&url, &bc).reconciliation_role(&role))).await {
                failures.push(format!("{label}: the first build() refused with {refused}"));
                continue;
            }
            match build(second(base(&url, &bc).reconciliation_role(&role))).await {
                Err(refused) if refused == code => {}
                other => failures.push(format!("{label}: build() gave {other:?}, not {code}")),
            }
            let report = online(second(base(&url, &bc).reconciliation_role(&role))).await;
            if !has(&report, Severity::Error, code) {
                failures.push(format!("{label}:\n{report}"));
            }
        }
        assert!(failures.is_empty(), "{}", failures.join("\n\n"));
    });
}

/// §102: a protection startup keeps - a stored sensitive field the new
/// declaration tags in the clear - is refused for the effective
/// declaration, event and command alike; a statically broken type with a
/// stored row is reported once.
#[test]
fn a_kept_protection_is_checked_with_the_new_declaration() {
    runtime().block_on(async {
        let Some(url) = database().await else {
            return;
        };
        event_type!(Contact, "Contact", Item, {
            fn sensitive_fields() -> Vec<SensitiveField> {
                vec![SensitiveField::new("email", "customer", "owner")]
            }
        });
        event_type!(ContactTagged, "Contact", Item, {
            fn tag_mappings() -> Vec<TagMapping> {
                tags(&[("email", "email")])
            }
        });
        command_type!(Contacted, "Contacted", Item, {
            fn sensitive_fields() -> Vec<SensitiveField> {
                vec![SensitiveField::new("email", "customer", "owner")]
            }
        });
        command_type!(ContactedTagged, "Contacted", Item, {
            fn tag_mappings() -> Vec<TagMapping> {
                tags(&[("email", "email")])
            }
        });
        let bc = context();
        let role = admin(&url, &[&bc]).await;
        build(
            base(&url, &bc)
                .reconciliation_role(&role)
                .key_provider(skilj::InMemoryKeyProvider::new())
                .event_type::<Contact>()
                .command_type::<Contacted>()
                .event_type::<Created>(),
        )
        .await
        .unwrap();
        let changed = || {
            base(&url, &bc)
                .reconciliation_role(&role)
                .event_type::<ContactTagged>()
                .command_type::<ContactedTagged>()
                .event_type::<CreatedTwin>()
        };
        assert!(build(changed()).await.is_err());
        let report = online(changed()).await;
        let overlaps: Vec<&str> = report
            .with_code("sensitive_field_tag_overlap")
            .map(|f| f.name.as_deref().unwrap())
            .collect();
        assert_eq!(overlaps, ["Contact", "Contacted"], "{report}");
        assert_eq!(
            report.with_code("invalid_tag_mapping").count(),
            1,
            "{report}"
        );
    });
}

/// PLAN-21: an archived bounded context with a surviving grant refuses
/// every type startup would register, a projection unchanged or older in
/// shape too; a registration kept as newer (§104) is no error there.
#[test]
fn an_archived_bounded_context_refuses_what_startup_would_register() {
    runtime().block_on(async {
        let Some(url) = database().await else {
            return;
        };
        let bc = context();
        let role = admin(&url, &[&bc]).await;
        build(
            base(&url, &bc)
                .reconciliation_role(&role)
                .application_version(2)
                .event_type::<CreatedGrown>()
                .event_type::<Archived>()
                .projection::<TotalsGrown>(),
        )
        .await
        .unwrap();
        let pool = skilj_core::db::connect(&url).await.unwrap();
        let context_row = skilj_core::db::get_bounded_context(&pool, &bc)
            .await
            .unwrap()
            .unwrap();
        let roles = skilj_core::db::list_roles(&pool).await.unwrap();
        let role_row = skilj_core::access_control::resolve_role_by_external_subject(&role, &roles)
            .unwrap()
            .clone();
        let mapping = skilj_core::db::get_active_role_access_mapping(&pool, &role_row.id, &bc)
            .await
            .unwrap()
            .unwrap();
        let archived =
            skilj_core::bootstrap::archive_bounded_context(&mapping, &context_row).unwrap();
        skilj_core::db::update_bounded_context_status(&pool, &bc, archived.status)
            .await
            .unwrap();
        pool.close().await;

        // Unchanged, and older in shape (§103): both refused as archived.
        for make in [
            (|b: SkiljBuilder| b.projection::<TotalsGrown>().event_type::<Archived>()) as Make,
            |b| b.projection::<Totals>(),
        ] {
            let builder = || make(base(&url, &bc).reconciliation_role(&role));
            assert_eq!(
                build(builder()).await,
                Err("bounded_context_archived".into())
            );
            let report = online(builder()).await;
            assert_has(&report, Severity::Error, "bounded_context_archived");
            assert!(
                !has(&report, Severity::Info, "registration_kept_newer"),
                "{report}"
            );
        }
        // §104: kept, not refused.
        let older = || {
            base(&url, &bc)
                .reconciliation_role(&role)
                .application_version(1)
                .event_type::<CreatedRetyped>()
        };
        assert_eq!(build(older()).await, Ok(Vec::new()));
        let report = online(older()).await;
        assert_no_errors(&report);
        assert_has(&report, Severity::Info, "registration_kept_newer");
    });
}

/// D and skips: a role without a grant skips every kind of registration; an
/// unknown role is refused; without a role, the list of bounded contexts
/// stands in, and grants are reported as not checked.
#[test]
fn grants_and_skips() {
    runtime().block_on(async {
        let Some(url) = database().await else {
            return;
        };
        let bc = context();
        let granted = context();
        let role = admin(&url, &[&granted]).await;
        // `bc` exists, but the role has no grant on it.
        admin(&url, &[&bc]).await;
        let ungranted = || {
            base(&url, &bc)
                .reconciliation_role(&role)
                .event_type::<Created>()
                .command_type::<Create>()
                .projection::<Totals>()
                .blind_tag::<Email>()
                .event_type::<BlindMapped>()
                .blind_index_key(BlindIndexKey::from_bytes([7; 32]))
        };
        let skipped = build(ungranted()).await.unwrap();
        assert_eq!(skipped.len(), 5, "{skipped:?}");
        let report = online(ungranted()).await;
        let kinds: std::collections::BTreeSet<&str> = report
            .with_code("skipped_no_access")
            .map(|f| f.kind.as_deref().unwrap())
            .collect();
        assert_eq!(
            kinds,
            ["blind_tag", "command_type", "event_type", "projection"].into(),
            "{report}"
        );
        assert_eq!(report.with_code("skipped_no_access").count(), 5, "{report}");

        // A projection over an event type nothing registers is skipped.
        let other = context();
        let other_role = admin(&url, &[&other]).await;
        let skipped = build(
            base(&url, &other)
                .reconciliation_role(&other_role)
                .projection::<TotalsOfMissing>(),
        )
        .await
        .unwrap();
        assert_eq!(skipped, [format!("{other}/TotalsOfMissing")]);
        let report = online(base(&url, &other).projection::<TotalsOfMissing>()).await;
        assert_has(&report, Severity::Error, "skipped_no_access");
        // Offline, startup might find it registered by another application.
        let report = offline(base("", &other).projection::<TotalsOfMissing>()).await;
        assert_no_errors(&report);
        assert!(report
            .with_code("not_checked")
            .any(|f| f.name.as_deref() == Some("TotalsOfMissing")));
        // Stored by another application: clean.
        build(
            base(&url, &other)
                .reconciliation_role(&other_role)
                .event_type::<Created>(),
        )
        .await
        .unwrap();
        let report = online(base(&url, &other).projection::<Totals>()).await;
        assert_no_errors(&report);

        // An unknown role.
        let unknown = || {
            base(&url, &bc)
                .reconciliation_role("nobody")
                .event_type::<Created>()
        };
        assert_eq!(build(unknown()).await, Err("unrecognised_subject".into()));
        assert_has(
            &online(unknown()).await,
            Severity::Error,
            "unrecognised_subject",
        );

        // No role: the list, and grants not checked.
        let report = base(&url, &bc)
            .event_type::<Created>()
            .bounded_context(other.clone())
            .event_type::<Created>()
            .doctor(&Options::new().bounded_contexts([bc.clone()]))
            .await;
        let skipped: Vec<&str> = report
            .with_code("skipped_no_access")
            .map(|f| f.bounded_context.as_deref().unwrap())
            .collect();
        assert_eq!(skipped, [other.as_str()], "{report}");
        assert!(report
            .with_code("not_checked")
            .any(|f| f.message.contains("grants not checked")));
        // A role, but no database: not checked.
        let report = offline(
            base("", &bc)
                .reconciliation_role(&role)
                .event_type::<Created>(),
        )
        .await;
        assert!(report
            .with_code("not_checked")
            .any(|f| f.message.contains("grants not checked")));
        // Options' role is used when the builder has none.
        let report = base(&url, &bc)
            .event_type::<Created>()
            .doctor(&Options::new().reconciliation_role(role.clone()))
            .await;
        assert_has(&report, Severity::Error, "skipped_no_access");
        let report = base(&url, &granted)
            .reconciliation_role(&role)
            .event_type::<Created>()
            .doctor(&Options::new().reconciliation_role("nobody"))
            .await;
        assert!(
            !has(&report, Severity::Error, "unrecognised_subject"),
            "{report}"
        );
    });
}

/// D, PLAN-20 (CODEX-8): one run reports every stored blind tag startup
/// refuses, and every rotation a missing grant skips - a tenant's, which
/// a grant on it or on its template allows.
#[test]
fn stored_blind_tags_and_skipped_rotations_are_reported_in_one_run() {
    runtime().block_on(async {
        let Some(url) = database().await else {
            return;
        };
        let (first, second, template, tenant) = (context(), context(), context(), context());
        let old_key = || BlindIndexKey::from_bytes([11; 32]);
        let owner = admin(&url, &[&first, &second, &template]).await;
        build(
            base(&url, &first)
                .reconciliation_role(&owner)
                .blind_tag::<Email>()
                .event_type::<BlindMapped>()
                .bounded_context(second.clone())
                .blind_tag::<Email>()
                .event_type::<BlindMapped>()
                .bounded_context(template.clone())
                .blind_tag::<Email>()
                .event_type::<BlindMapped>()
                .blind_index_key(old_key()),
        )
        .await
        .unwrap();
        // A tenant of `template`, its blind tag behind the key too, with
        // no fingerprint of its own recorded yet.
        let pool = skilj_core::db::connect(&url).await.unwrap();
        let template_row = skilj_core::db::get_bounded_context(&pool, &template)
            .await
            .unwrap()
            .unwrap();
        skilj_core::db::insert_bounded_context(
            &pool,
            &skilj_core::event_store::BoundedContext {
                name: tenant.clone(),
                status: skilj_core::event_store::BoundedContextStatus::Active,
                created_at: template_row.created_at,
                created_by: skilj_core::bootstrap::ContextCreator::SystemCreator,
                template: Some(Box::new(template_row)),
            },
        )
        .await
        .unwrap();
        skilj_core::db::set_dispatch_template(&pool, &tenant, &template)
            .await
            .unwrap();
        sqlx::raw_sql(sqlx::AssertSqlSafe(format!(
            "INSERT INTO \"bc_{tenant}\".blind_tags SELECT * FROM \"bc_{template}\".blind_tags;
             UPDATE \"bc_{tenant}\".blind_tags SET key_fingerprint = NULL"
        )))
        .execute(&pool)
        .await
        .unwrap();
        pool.close().await;

        // Two normalizers changed, and the key rotated.
        let changed = |role: &str| {
            base(&url, &first)
                .reconciliation_role(role)
                .blind_tag::<EmailRenormalized>()
                .event_type::<BlindMapped>()
                .bounded_context(second.clone())
                .blind_tag::<EmailRenormalized>()
                .event_type::<BlindMapped>()
                .bounded_context(template.clone())
                .blind_tag::<Email>()
                .event_type::<BlindMapped>()
                .blind_index_key(BlindIndexKey::from_bytes([12; 32]))
                .previous_blind_index_keys([old_key()])
        };
        let rotations_skipped = |report: &Report| -> Vec<String> {
            let mut skipped: Vec<String> = report
                .with_code("skipped_no_access")
                .filter(|f| f.message.contains("blind-index key"))
                .map(|f| f.bounded_context.clone().unwrap())
                .collect();
            skipped.sort();
            skipped
        };
        let unrelated = context();
        let nobody = admin(&url, &[&unrelated]).await;
        assert_eq!(
            build(changed(&nobody)).await,
            Err("blind_normalizer_changed".into())
        );
        let report = online(changed(&nobody)).await;
        let mut renormalized: Vec<&str> = report
            .with_code("blind_normalizer_changed")
            .map(|f| f.bounded_context.as_deref().unwrap())
            .collect();
        renormalized.sort();
        let mut expected = vec![first.as_str(), second.as_str()];
        expected.sort();
        assert_eq!(renormalized, expected, "{report}");
        let mut both = vec![template.clone(), tenant.clone()];
        both.sort();
        assert_eq!(rotations_skipped(&report), both, "{report}");

        // A grant on the template covers its tenant; one on the tenant
        // only the tenant.
        let on_template = admin(&url, &[&template]).await;
        let report = online(changed(&on_template)).await;
        assert_eq!(rotations_skipped(&report), Vec::<String>::new(), "{report}");
        let on_tenant = admin(&url, &[&tenant]).await;
        let report = online(changed(&on_tenant)).await;
        assert_eq!(rotations_skipped(&report), [template], "{report}");
    });
}

/// CODE-2: a role that may not read skilj's tables is a `database_error`.
#[test]
fn a_role_that_cannot_read_the_tables_is_a_database_error() {
    runtime().block_on(async {
        let Some(url) = database().await else {
            return;
        };
        let bc = context();
        let id = skilj_core::shared::generate_token_id();
        let role = format!("doctor_reader_{}", id.get(..8).unwrap()).to_lowercase();
        let pool = skilj_core::db::connect(&url).await.unwrap();
        sqlx::raw_sql(sqlx::AssertSqlSafe(format!(
            "CREATE ROLE \"{role}\" LOGIN PASSWORD 'doctor-reader'"
        )))
        .execute(&pool)
        .await
        .unwrap();
        let (scheme, rest) = url.split_once("://").unwrap();
        let host = rest.rsplit_once('@').map_or(rest, |(_, host)| host);
        let as_role = format!("{scheme}://{role}:doctor-reader@{host}");
        let report = online(
            base(&as_role, &bc)
                .event_type::<Created>()
                .command_type::<TagsByEmail>(),
        )
        .await;
        sqlx::raw_sql(sqlx::AssertSqlSafe(format!("DROP ROLE \"{role}\"")))
            .execute(&pool)
            .await
            .unwrap();
        pool.close().await;
        assert_eq!(report.database, DatabaseCheck::Checked, "{report}");
        assert_has(&report, Severity::Error, "database_error");
        // CODE-15: the stored event types weren't read, so no tag key is
        // reported unmatched for want of them.
        assert!(
            !has(&report, Severity::Warning, "command_tag_unmatched"),
            "{report}"
        );
    });
}

/// CODE-8: startup still refuses with the first stored blind tag problem,
/// even when reading a later bounded context fails.
#[test]
fn startup_refuses_with_the_first_stored_blind_tag_problem() {
    runtime().block_on(async {
        let Some(_) = database().await else {
            return;
        };
        let _quiet = QUIET.lock().await;
        // A database of its own: a bounded context is broken below.
        let Some(url) = skilj_test_support::database_url("skilj_doctor_first_test").await else {
            return;
        };
        let first = context();
        let later = format!("{first}_z");
        let role = admin(&url, &[&first, &later]).await;
        let key = || BlindIndexKey::from_bytes([14; 32]);
        build(
            base(&url, &first)
                .reconciliation_role(&role)
                .blind_tag::<Email>()
                .bounded_context(later.clone())
                .blind_tag::<Email>()
                .blind_index_key(key()),
        )
        .await
        .unwrap();
        let pool = skilj_core::db::connect(&url).await.unwrap();
        sqlx::raw_sql(sqlx::AssertSqlSafe(format!(
            "ALTER TABLE \"bc_{later}\".blind_tags DROP COLUMN erasure"
        )))
        .execute(&pool)
        .await
        .unwrap();
        pool.close().await;
        assert_eq!(
            build(
                base(&url, &first)
                    .reconciliation_role(&role)
                    .blind_tag::<EmailRenormalized>()
                    .bounded_context(later.clone())
                    .blind_tag::<Email>()
                    .blind_index_key(key()),
            )
            .await,
            Err("blind_normalizer_changed".into())
        );
    });
}

/// CODE-5: grants a database from before migration 0007 can't show are
/// not checked, not a `database_error`.
#[test]
fn grants_an_older_database_cannot_show_are_not_checked() {
    runtime().block_on(async {
        let Some(_) = database().await else {
            return;
        };
        let _quiet = QUIET.lock().await;
        let Some(url) = skilj_test_support::database_url("skilj_doctor_old_grants_test").await
        else {
            return;
        };
        let bc = context();
        let role = admin(&url, &[&bc]).await;
        let pool = skilj_core::db::connect(&url).await.unwrap();
        sqlx::raw_sql("ALTER TABLE role_access_mappings DROP COLUMN capabilities CASCADE")
            .execute(&pool)
            .await
            .unwrap();
        pool.close().await;
        let report = online(
            base(&url, &bc)
                .reconciliation_role(&role)
                .event_type::<Created>(),
        )
        .await;
        assert!(!has(&report, Severity::Error, "database_error"), "{report}");
        assert!(
            report
                .with_code("not_checked")
                .any(|f| f.message.contains("grants on bounded context")),
            "{report}"
        );
    });
}

/// A doctor run writes nothing: the databases, schemas, tables and rows
/// are the same before and after, on an empty and a populated database.
#[test]
fn doctor_writes_nothing() {
    runtime().block_on(async {
        let Some(url) = database().await else {
            return;
        };
        let _quiet = QUIET.lock().await;
        // Databases of its own: the other tests write to this binary's.
        let Some(populated) = skilj_test_support::database_url("skilj_doctor_quiet_test").await
        else {
            return;
        };
        let bc = context();
        let role = admin(&populated, &[&bc]).await;
        build(
            base(&populated, &bc)
                .reconciliation_role(&role)
                .event_type::<Created>(),
        )
        .await
        .unwrap();
        let fresh = skilj_test_support::database_url("skilj_doctor_fresh_test")
            .await
            .unwrap();
        let _ = url;
        for target in [&populated, &fresh] {
            let before = snapshot(target).await;
            let report = base(target, &bc)
                .reconciliation_role(&role)
                .event_type::<CreatedRetyped>()
                .command_type::<Create>()
                .blind_tag::<Email>()
                .event_type::<BlindMapped>()
                .blind_index_key(BlindIndexKey::from_bytes([8; 32]))
                .key_provider(
                    skilj::KeyFileProvider::open_without_creating(
                        std::env::temp_dir().join(format!("doctor-{}.json", context())),
                    )
                    .unwrap(),
                )
                .doctor(&Options::new())
                .await;
            assert_eq!(report.database, DatabaseCheck::Checked, "{report}");
            assert_eq!(snapshot(target).await, before, "doctor changed {target}");
        }
    });
}

/// Every schema, table and row count, and every database.
async fn snapshot(url: &str) -> Vec<String> {
    let pool = skilj_core::db::connect(url).await.unwrap();
    let mut state: Vec<String> =
        sqlx::query_scalar("SELECT datname::text FROM pg_database ORDER BY 1")
            .fetch_all(&pool)
            .await
            .unwrap();
    let tables: Vec<(String, String)> = sqlx::query_as(
        "SELECT table_schema::text, table_name::text FROM information_schema.tables \
         WHERE table_schema NOT IN ('pg_catalog', 'information_schema') ORDER BY 1, 2",
    )
    .fetch_all(&pool)
    .await
    .unwrap();
    for (schema, table) in tables {
        let rows: Option<String> = sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
            "SELECT md5(string_agg(t::text, ',' ORDER BY t::text)) FROM \"{schema}\".\"{table}\" t"
        )))
        .fetch_one(&pool)
        .await
        .unwrap();
        state.push(format!("{schema}.{table} {}", rows.unwrap_or_default()));
    }
    pool.close().await;
    state
}

/// OP-23: on a database no instance has started on, the unchanged
/// template's types exit 0, with the upgrade pending as information.
#[test]
fn a_database_nothing_started_on_is_clean_with_the_upgrade_pending() {
    runtime().block_on(async {
        let Some(_) = database().await else {
            return;
        };
        let _quiet = QUIET.lock().await;
        let Some(fresh) = skilj_test_support::database_url("skilj_doctor_new_test").await else {
            return;
        };
        let report = base(&fresh, "wallet")
            .event_type::<Created>()
            .command_type::<Create>()
            .projection::<Totals>()
            .doctor(&Options::new().bounded_contexts(["wallet"]))
            .await;
        assert_no_errors(&report);
        assert_has(&report, Severity::Info, "schema_upgrade_pending");
        // With a role, startup would refuse it: no role exists yet.
        let report = online(
            base(&fresh, "wallet")
                .reconciliation_role("someone")
                .event_type::<Created>(),
        )
        .await;
        assert_has(&report, Severity::Error, "unrecognised_subject");
    });
}

/// Findings from a database doctor can't read are `database_error`
/// errors, with the password kept out of the message.
#[test]
fn a_database_that_cannot_be_read_is_an_error() {
    runtime().block_on(async {
        let Some(url) = database().await else {
            return;
        };
        // A login the server refuses: a user it doesn't have, since one
        // that trusts its connections (CI's does) accepts any password.
        let refused_login = || -> Option<String> {
            let (scheme, rest) = url.split_once("://")?;
            let (_, host) = rest.split_once('@')?;
            Some(format!(
                "{scheme}://skilj_doctor_nobody:wrong-password-for-doctor@{host}"
            ))
        };
        let mut targets =
            vec!["postgres://nobody:not-a-real-password@127.0.0.1:1/none".to_string()];
        if let Some(refused) = refused_login() {
            targets.push(refused);
        }
        targets.push(format!("{}_missing", url.trim_end_matches('/')));
        for target in targets {
            let report = online(base(&target, "x").event_type::<Created>()).await;
            assert_has(&report, Severity::Error, "database_error");
            assert!(report.has_errors());
            for finding in &report.findings {
                assert!(!finding.message.contains("not-a-real-password"), "{report}");
                assert!(
                    !finding.message.contains("wrong-password-for-doctor"),
                    "{report}"
                );
            }
        }
    });
}

/// A configuration preflight() refuses gets no embedded preflight report,
/// and says why.
#[test]
fn a_refused_configuration_runs_no_preflight() {
    runtime().block_on(async {
        let Some(url) = database().await else {
            return;
        };
        let bc = context();
        let report = online(
            base(&url, &bc)
                .event_type::<Created>()
                .master_key_rotation(
                    skilj::MasterKeyRotation::new()
                        .check_interval(std::time::Duration::ZERO)
                        .every(std::time::Duration::ZERO),
                )
                .legacy_encryption_master_key(skilj::EncryptionMasterKey::from_bytes([1; 32])),
        )
        .await;
        assert!(report.preflight.is_none());
        assert_eq!(
            report.with_code("invalid_master_key_configuration").count(),
            3,
            "{report}"
        );
        assert!(report
            .with_code("not_checked")
            .any(|f| f.message.contains("preflight not run")));
        // A configuration preflight() accepts embeds its report.
        let report = online(base(&url, &bc).event_type::<Created>()).await;
        assert!(report.preflight.is_some(), "{report}");
    });
}

/// Encryption: stored data keys the configured provider can't read.
#[test]
fn stored_data_keys_are_checked_against_the_key_provider() {
    runtime().block_on(async {
        let Some(_) = database().await else {
            return;
        };
        let _quiet = QUIET.lock().await;
        // A database of its own (CODE-9): build() checks every bounded
        // context's data keys, and the ones written here are wrapped by a
        // provider no other test configures.
        let Some(url) = skilj_test_support::database_url("skilj_doctor_keys_test").await else {
            return;
        };
        let bc = context();
        let role = admin(&url, &[&bc]).await;
        let dir = std::env::temp_dir().join(format!("skilj-doctor-keys-{}", context()));
        std::fs::create_dir_all(&dir).unwrap();
        let file = dir.join("keys.json");
        let keys = skilj::KeyService::new(skilj::KeyFileProvider::open(&file).unwrap());
        build(
            base(&url, &bc)
                .reconciliation_role(&role)
                .key_service(keys.clone())
                .event_type::<Secret>(),
        )
        .await
        .unwrap();
        let pool = skilj_core::db::connect(&url).await.unwrap();
        skilj_core::db::get_or_create_encryption_key(&pool, &bc, "customer", "c1", &keys)
            .await
            .unwrap();

        // Another provider; a key file with another key: through
        // open_without_creating with no file, as doctor configures one.
        let other_provider = || {
            base(&url, &bc)
                .reconciliation_role(&role)
                .key_provider(skilj::InMemoryKeyProvider::new())
                .event_type::<Secret>()
        };
        assert_eq!(build(other_provider()).await, Err("encryption_key_provider_changed".into()));
        assert_has(&online(other_provider()).await, Severity::Error, "encryption_key_provider_changed");
        let missing = dir.join("never-made.json");
        let other_key = || {
            base(&url, &bc)
                .reconciliation_role(&role)
                .key_provider(skilj::KeyFileProvider::open_without_creating(&missing).unwrap())
                .event_type::<Secret>()
        };
        assert_eq!(build(other_key()).await, Err("encryption_key_material_changed".into()));
        assert_has(&online(other_key()).await, Severity::Error, "encryption_key_material_changed");
        assert!(!missing.exists());

        // Legacy data keys: required, and the wrong one.
        let legacy = context();
        let legacy_role = admin(&url, &[&legacy]).await;
        skilj_core::db::get_or_create_encryption_key(&pool, &legacy, "customer", "c1", &keys)
            .await
            .unwrap();
        sqlx::query(sqlx::AssertSqlSafe(format!(
            "UPDATE \"bc_{legacy}\".encryption_keys SET key_provider = NULL, master_key_version = NULL"
        )))
        .execute(&pool)
        .await
        .unwrap();
        // Only the legacy context's data keys are checked below.
        let without = || {
            base(&url, &legacy)
                .reconciliation_role(&legacy_role)
                .key_service(keys.clone())
                .event_type::<Secret>()
        };
        let refused = build(without()).await;
        assert!(
            matches!(&refused, Err(code) if code == "encryption_legacy_master_key_required" || code == "encryption_legacy_master_key_changed"),
            "{refused:?}"
        );
        assert_has(&online(without()).await, Severity::Error, refused.as_ref().unwrap_err());
        let wrong = || {
            without().legacy_encryption_master_key(skilj::EncryptionMasterKey::from_bytes([9; 32]))
        };
        assert_eq!(build(wrong()).await, Err("encryption_legacy_master_key_changed".into()));
        assert_has(&online(wrong()).await, Severity::Error, "encryption_legacy_master_key_changed");
        sqlx::query(sqlx::AssertSqlSafe(format!(
            "UPDATE \"bc_{legacy}\".encryption_keys SET status = 'destroyed'"
        )))
        .execute(&pool)
        .await
        .ok();
        pool.close().await;
        let _ = std::fs::remove_dir_all(&dir);
    });
}

/// The text and JSON reports.
#[test]
fn the_report_reads_as_text_and_json() {
    runtime().block_on(async {
        let bc = context();
        let report = offline(
            base("", &bc)
                .event_type::<BadTag>()
                .command_type::<ReadsNothing>(),
        )
        .await;
        let text = report.to_string();
        assert!(
            text.contains(&format!(
                "error[invalid_tag_mapping] {bc}: event_type BadTag (nope)"
            )),
            "{text}"
        );
        assert!(text.contains("  hint: "), "{text}");
        assert!(text.contains("  guide: skilj#if-a-registration"), "{text}");
        assert!(text.ends_with("database not checked"), "{text}");
        let json: serde_json::Value = serde_json::from_str(&report.to_json()).unwrap();
        assert_eq!(json["version"], 1);
        assert_eq!(json["database"], "not_checked");
        let finding = json["findings"]
            .as_array()
            .unwrap()
            .iter()
            .find(|f| f["code"] == "invalid_tag_mapping")
            .unwrap();
        assert_eq!(finding["severity"], "error");
        assert_eq!(finding["kind"], "event_type");
        assert_eq!(finding["fields"][0], "nope");
        assert!(json["preflight"].is_null());
    });
}

fn register(builder: SkiljBuilder) -> SkiljBuilder {
    builder
        .bounded_context("wallet")
        .event_type::<Created>()
        .command_type::<Create>()
}

fn configure(
    _: &skilj::dev::Setup,
    builder: SkiljBuilder,
) -> Result<SkiljBuilder, Box<dyn std::error::Error>> {
    Ok(builder)
}

fn failing_configure(
    setup: &skilj::dev::Setup,
    _: SkiljBuilder,
) -> Result<SkiljBuilder, Box<dyn std::error::Error>> {
    assert!(!setup.create_key_files);
    Err("no key file at /nowhere".into())
}

/// An application's `configure`.
type Configure =
    fn(&skilj::dev::Setup, SkiljBuilder) -> Result<SkiljBuilder, Box<dyn std::error::Error>>;

/// `run`, through `run_with`: what it answers and prints.
async fn run(
    args: &[&str],
    vars: &[(&str, &str)],
    register: fn(SkiljBuilder) -> SkiljBuilder,
    configure: Configure,
) -> (u8, String, String) {
    let vars: std::collections::HashMap<String, String> = vars
        .iter()
        .map(|(k, v)| (k.to_string(), v.to_string()))
        .collect();
    let mut out = Vec::new();
    let mut err = Vec::new();
    let status = skilj::doctor::run_with(
        args.iter().map(|a| a.to_string()),
        |name| vars.get(name).map(std::ffi::OsString::from),
        &["wallet"],
        register,
        configure,
        &mut out,
        &mut err,
    )
    .await;
    (
        status,
        String::from_utf8(out).unwrap(),
        String::from_utf8(err).unwrap(),
    )
}

/// E, F: the runner exits 0, 1 and 2; a failing configure is an error and
/// doctor goes on with the types; SKILJ_RECONCILIATION_ROLE is used.
#[test]
fn the_runner_answers_zero_one_or_two() {
    runtime().block_on(async {
        let (status, out, _) = run(&[], &[], register, configure).await;
        assert_eq!(status, 0, "{out}");
        assert!(out.contains("DATABASE_URL is not set"), "{out}");
        let (status, out, _) = run(&["--format", "json"], &[], register, configure).await;
        assert_eq!(status, 0);
        let json: serde_json::Value = serde_json::from_str(&out).unwrap();
        assert_eq!(json["database"], "not_checked");
        let (status, out, _) = run(
            &["--format=json"],
            &[],
            |b| b.event_type::<BadTag>(),
            configure,
        )
        .await;
        assert_eq!(status, 1, "{out}");
        for args in [&["--format", "xml"][..], &["--bogus"], &["--format"]] {
            let (status, _, err) = run(args, &[], register, configure).await;
            assert_eq!(status, 2, "{args:?}");
            assert!(err.contains("usage: doctor"), "{err}");
        }
        let (status, _, err) = run(
            &["--local"],
            &[("DATABASE_URL", "postgres://x/y")],
            register,
            configure,
        )
        .await;
        assert_eq!(status, 2, "{err}");
        let (status, out, _) = run(&["--help"], &[], register, configure).await;
        assert_eq!((status, out.contains("usage: doctor")), (0, true));

        // A failing configure: an error, and the duplicate registration
        // still found.
        let (status, out, _) = run(
            &[],
            &[],
            |b| b.event_type::<Created>().event_type::<CreatedTwin>(),
            failing_configure,
        )
        .await;
        assert_eq!(status, 1, "{out}");
        assert!(out.contains("error[configuration_failed]"), "{out}");
        assert!(out.contains("error[duplicate_registration]"), "{out}");

        let Some(url) = database().await else {
            return;
        };
        let (status, out, _) =
            run(&[], &[("DATABASE_URL", &url)], register, failing_configure).await;
        assert_eq!(status, 1, "{out}");
        assert!(out.contains("preflight not run"), "{out}");
        let (status, out, _) = run(&[], &[("DATABASE_URL", &url)], register, configure).await;
        assert_eq!(status, 0, "{out}");
        assert!(out.contains("database checked"), "{out}");
        // SKILJ_RECONCILIATION_ROLE: an unknown one is refused.
        let (status, out, _) = run(
            &[],
            &[
                ("DATABASE_URL", &url),
                ("SKILJ_RECONCILIATION_ROLE", "nobody"),
            ],
            register,
            configure,
        )
        .await;
        assert_eq!(status, 1, "{out}");
        assert!(out.contains("error[unrecognised_subject]"), "{out}");
        // ... and ignored when the application configures one.
        let role = admin(&url, &["wallet"]).await;
        RUNNER_ROLE.set(role).unwrap();
        let (status, out, _) = run(
            &[],
            &[
                ("DATABASE_URL", &url),
                ("SKILJ_RECONCILIATION_ROLE", "nobody"),
            ],
            register,
            |_, b| Ok(b.reconciliation_role(RUNNER_ROLE.get().unwrap().clone())),
        )
        .await;
        assert_eq!(status, 0, "{out}");
        assert!(!out.contains("unrecognised_subject"), "{out}");
    });
}

/// An application's `configure` that fails quoting the database URL it was
/// given, as written and percent-decoded.
fn configure_quoting_the_url(
    setup: &skilj::dev::Setup,
    _: SkiljBuilder,
) -> Result<SkiljBuilder, Box<dyn std::error::Error>> {
    let url = setup.database_url.clone().unwrap_or_default();
    Err(format!("cannot reach {url} ({})", url.replace("%40", "@")).into())
}

/// CODEX-5, CODE-7: the runner's own findings - a failing configure that
/// quotes the URL - keep the password out too, in text and JSON, wherever
/// the URL gives it.
#[test]
fn the_runner_keeps_the_password_out_of_every_message() {
    runtime().block_on(async {
        for (url, secrets) in [
            (
                "postgres://doctor:long-secret-password@127.0.0.1:1/none",
                &["long-secret-password"][..],
            ),
            (
                "postgres://doctor@127.0.0.1:1/none?password=short1",
                &["short1"][..],
            ),
            (
                "postgres://doctor:p%40ss-word-long@127.0.0.1:1/none",
                &["p%40ss-word-long", "p@ss-word-long"][..],
            ),
            // CODEX-5: SQLx decodes the parameter's name too.
            (
                "postgres://doctor@127.0.0.1:1/none?pass%77ord=long-secret-password",
                &["long-secret-password"][..],
            ),
            (
                "postgres://doctor@127.0.0.1:1/none?sslmode=disable&p%61ss%77ord=short2",
                &["short2"][..],
            ),
            (
                "postgres://doctor@127.0.0.1:1/none?pass%77ord=long+secret+value",
                &["long+secret+value"][..],
            ),
        ] {
            for format in ["text", "json"] {
                let (status, out, _) = run(
                    &["--format", format],
                    &[("DATABASE_URL", url)],
                    register,
                    configure_quoting_the_url,
                )
                .await;
                assert_eq!(status, 1, "{out}");
                assert!(out.contains("configuration_failed"), "{out}");
                for secret in secrets {
                    assert!(!out.contains(secret), "{secret} in:\n{out}");
                }
            }
        }
    });
}

/// The role [`the_runner_answers_zero_one_or_two`]'s application configures.
static RUNNER_ROLE: std::sync::OnceLock<String> = std::sync::OnceLock::new();

/// docs/architecture.md §159, OP-27: on a bounded context from an older
/// release, a retyped field is reported before the upgrade, and an older
/// shape than the stored one is kept as newer.
#[test]
fn an_old_bounded_context_is_compared_before_its_upgrade() {
    runtime().block_on(async {
        let Some(_) = database().await else {
            return;
        };
        let _quiet = QUIET.lock().await;
        // A database of its own: the other tests' preflights would see the
        // schema swapped under them.
        let Some(url) = skilj_test_support::database_url("skilj_doctor_old_test").await else {
            return;
        };
        let bc = context();
        let role = admin(&url, &[&bc]).await;
        let pool = skilj_core::db::connect(&url).await.unwrap();
        let schema = format!("\"bc_{bc}\"");
        sqlx::query(sqlx::AssertSqlSafe(format!("DROP SCHEMA {schema} CASCADE")))
            .execute(&pool)
            .await
            .unwrap();
        let v0_0_1 = include_str!("fixtures/v0_0_1_bounded_context.sql").replace("{schema}", &schema);
        sqlx::raw_sql(sqlx::AssertSqlSafe(v0_0_1)).execute(&pool).await.unwrap();
        let grown = serde_json::to_string(&schemars::schema_for!(ItemGrown)).unwrap();
        sqlx::query(sqlx::AssertSqlSafe(format!(
            "INSERT INTO {schema}.event_types (name, schema, schema_version, tag_mappings, \
             external_creation_allowed, direct_creation_allowed, system_triggered_allowed, \
             event_read_allowed) VALUES ('Created', $1, 1, $2, false, false, false, false)"
        )))
        .bind(&grown)
        .bind(serde_json::json!([{ "key": "item", "field": "id" }, { "key": "owner", "field": "owner" }]))
        .execute(&pool)
        .await
        .unwrap();
        pool.close().await;

        let report = online(base(&url, &bc).event_type::<CreatedRetyped>()).await;
        let incompatible: Vec<&Vec<String>> =
            report.with_code("schema_incompatible").map(|f| &f.fields).collect();
        assert!(incompatible.contains(&&vec!["amount".to_string()]), "{report}");
        // CODEX-11: compared whole, as the upgrade will leave it.
        assert!(
            !report
                .with_code("not_checked")
                .any(|f| f.name.as_deref() == Some("Created")),
            "{report}"
        );
        // An older shape than the stored one: kept, as startup keeps it.
        let report = online(base(&url, &bc).event_type::<Created>()).await;
        assert_no_errors(&report);
        assert_has(&report, Severity::Info, "registration_kept_newer");

        // CODE-5: data keys and the event types' tag keys the old schema
        // can't give are not checked - no database_error, and no command
        // tag key reported unmatched for want of reading them.
        let report = online(
            base(&url, &bc)
                .key_provider(skilj::InMemoryKeyProvider::new())
                .command_type::<Create>(),
        )
        .await;
        assert_no_errors(&report);
        assert!(
            !has(&report, Severity::Warning, "command_tag_unmatched"),
            "{report}"
        );
        assert!(
            report
                .with_code("not_checked")
                .any(|f| f.message.contains("data keys")),
            "{report}"
        );

        // CODE-5: an older shape whose blindness the stored one doesn't
        // evolve is no newer registration.
        event_type!(CreatedBlindOwner, "Created", Item, {
            fn tag_mappings() -> Vec<TagMapping> {
                vec![
                    TagMapping::new("item", "id"),
                    TagMapping::blind::<BlindOwner>("owner"),
                ]
            }
        });
        let report = online(
            base(&url, &bc)
                .blind_tag::<BlindOwner>()
                .event_type::<CreatedBlindOwner>()
                .blind_index_key(BlindIndexKey::from_bytes([15; 32])),
        )
        .await;
        assert!(
            !has(&report, Severity::Info, "registration_kept_newer"),
            "{report}"
        );
        assert!(
            report
                .with_code("blind_tag_mismatch")
                .any(|f| f.name.as_deref() == Some("Created")),
            "{report}"
        );

        // CODE-5: §104 before the comparison, once the old schema has the
        // version column: a newer application's registration is kept.
        let pool = skilj_core::db::connect(&url).await.unwrap();
        let schema = format!("\"bc_{bc}\"");
        sqlx::raw_sql(sqlx::AssertSqlSafe(format!(
            "ALTER TABLE {schema}.event_types ADD COLUMN registered_by_version BIGINT;
             UPDATE {schema}.event_types SET registered_by_version = 2"
        )))
        .execute(&pool)
        .await
        .unwrap();
        let report = online(
            base(&url, &bc)
                .application_version(1)
                .event_type::<CreatedRetyped>(),
        )
        .await;
        assert_no_errors(&report);
        assert_has(&report, Severity::Info, "registration_kept_newer");
        sqlx::raw_sql(sqlx::AssertSqlSafe(format!(
            "ALTER TABLE {schema}.event_types DROP COLUMN registered_by_version"
        )))
        .execute(&pool)
        .await
        .unwrap();

        // CODEX-3: archived, an unchanged type is refused as startup refuses
        // it once it has upgraded the schema.
        sqlx::query("UPDATE bounded_contexts SET status = 'archived' WHERE name = $1")
            .bind(&bc)
            .execute(&pool)
            .await
            .unwrap();
        pool.close().await;
        let report = online(base(&url, &bc).event_type::<CreatedGrown>()).await;
        assert_has(&report, Severity::Error, "bounded_context_archived");
        // Last: build() upgrades the schema, and refuses alike.
        assert_eq!(
            build(
                base(&url, &bc)
                    .reconciliation_role(&role)
                    .event_type::<CreatedGrown>()
            )
            .await,
            Err("bounded_context_archived".into())
        );
    });
}

/// CODEX-11: on a bounded context from an older release, the protections
/// its schema already stores are kept, as startup keeps them once it has
/// upgraded the schema: a stored sensitive field the new declaration tags
/// in the clear is refused, event and command alike. What doctor reads is
/// the registration the upgrade leaves.
#[test]
fn an_old_bounded_context_keeps_its_stored_protections() {
    runtime().block_on(async {
        let Some(_) = database().await else {
            return;
        };
        let _quiet = QUIET.lock().await;
        // A database of its own, as in the test above.
        let Some(url) = skilj_test_support::database_url("skilj_doctor_old_protected_test").await
        else {
            return;
        };
        event_type!(ContactTagged, "Contact", Item, {
            fn tag_mappings() -> Vec<TagMapping> {
                tags(&[("email", "email")])
            }
        });
        command_type!(ContactedTagged, "Contacted", Item, {
            fn tag_mappings() -> Vec<TagMapping> {
                tags(&[("email", "email")])
            }
        });
        let bc = context();
        let role = admin(&url, &[&bc]).await;
        let pool = skilj_core::db::connect(&url).await.unwrap();
        let schema = format!("\"bc_{bc}\"");
        sqlx::query(sqlx::AssertSqlSafe(format!("DROP SCHEMA {schema} CASCADE")))
            .execute(&pool)
            .await
            .unwrap();
        let v0_0_1 =
            include_str!("fixtures/v0_0_1_bounded_context.sql").replace("{schema}", &schema);
        sqlx::raw_sql(sqlx::AssertSqlSafe(v0_0_1))
            .execute(&pool)
            .await
            .unwrap();
        let item = serde_json::to_string(&schemars::schema_for!(Item)).unwrap();
        let sensitive = serde_json::json!([
            { "field": "email", "subject_key": "customer", "subject_field": "owner" }
        ]);
        sqlx::query(sqlx::AssertSqlSafe(format!(
            "INSERT INTO {schema}.event_types (name, schema, schema_version, tag_mappings, \
             sensitive_fields, external_creation_allowed, direct_creation_allowed, \
             system_triggered_allowed, event_read_allowed) \
             VALUES ('Contact', $1, 1, '[]', $2, false, false, false, false)"
        )))
        .bind(&item)
        .bind(&sensitive)
        .execute(&pool)
        .await
        .unwrap();
        sqlx::query(sqlx::AssertSqlSafe(format!(
            "INSERT INTO {schema}.command_types (name, schema, schema_version, tag_mappings, \
             sensitive_fields, rest_trigger_allowed) VALUES ('Contacted', $1, 1, '[]', $2, false)"
        )))
        .bind(&item)
        .bind(&sensitive)
        .execute(&pool)
        .await
        .unwrap();
        let stored = skilj_core::db::get_bounded_context(&pool, &bc)
            .await
            .unwrap()
            .unwrap();
        let event_before = skilj_core::db::get_event_type_before_upgrade(&pool, &stored, "Contact")
            .await
            .unwrap()
            .unwrap();
        let command_before =
            skilj_core::db::get_command_type_before_upgrade(&pool, &stored, "Contacted")
                .await
                .unwrap()
                .unwrap();
        pool.close().await;

        let changed = || {
            base(&url, &bc)
                .reconciliation_role(&role)
                .event_type::<ContactTagged>()
                .command_type::<ContactedTagged>()
        };
        let report = online(changed()).await;
        let mut overlaps: Vec<&str> = report
            .with_code("sensitive_field_tag_overlap")
            .map(|f| f.name.as_deref().unwrap())
            .collect();
        overlaps.sort();
        assert_eq!(overlaps, ["Contact", "Contacted"], "{report}");
        // Last: build() upgrades the schema, and refuses alike.
        assert_eq!(
            build(changed()).await,
            Err("sensitive_field_tag_overlap".into())
        );
        let pool = skilj_core::db::connect(&url).await.unwrap();
        let mut event_after = skilj_core::db::get_event_type(&pool, &bc, "Contact")
            .await
            .unwrap()
            .unwrap();
        let mut command_after = skilj_core::db::get_command_type(&pool, &bc, "Contacted")
            .await
            .unwrap()
            .unwrap();
        pool.close().await;
        event_after.bounded_context = event_before.bounded_context.clone();
        command_after.bounded_context = command_before.bounded_context.clone();
        assert_eq!(event_after, event_before);
        assert_eq!(command_after, command_before);
    });
}

/// Preflight's refusals, as `build()` and doctor give them: shared codes
/// alike (`schema_too_new`, `schema_upgrade_required`), and doctor's own
/// where startup fails with a more general one (docs/architecture.md §259).
#[test]
fn preflight_refusals_are_reported_with_their_codes() {
    runtime().block_on(async {
        let Some(_) = database().await else {
            return;
        };
        let _quiet = QUIET.lock().await;
        let Some(url) = skilj_test_support::database_url("skilj_doctor_preflight_test").await
        else {
            return;
        };
        let builder = || base(&url, "wallet").event_type::<Created>();
        // Nothing started here yet: an upgrade is pending, which Refuse
        // refuses.
        let refusing = || builder().schema_changes(skilj::SchemaChanges::Refuse);
        assert_eq!(build(refusing()).await, Err("schema_upgrade_required".into()));
        assert_has(&online(refusing()).await, Severity::Error, "schema_upgrade_required");
        build(builder()).await.unwrap();
        assert_no_errors(&online(refusing()).await);

        let pool = skilj_core::db::connect(&url).await.unwrap();
        let run = |statement: String| {
            let pool = pool.clone();
            async move {
                sqlx::raw_sql(sqlx::AssertSqlSafe(statement))
                    .execute(&pool)
                    .await
                    .unwrap();
            }
        };
        let latest: i64 = sqlx::query_scalar("SELECT max(version) FROM _sqlx_migrations")
            .fetch_one(&pool)
            .await
            .unwrap();

        // A global migration recorded as failed; one that differs.
        run(format!("UPDATE _sqlx_migrations SET success = false WHERE version = {latest}")).await;
        assert_eq!(build(builder()).await, Err("migration_error".into()));
        assert_has(&online(builder()).await, Severity::Error, "migration_failed");
        run(format!("UPDATE _sqlx_migrations SET success = true WHERE version = {latest}")).await;
        run(format!(
            "UPDATE _sqlx_migrations SET checksum = '\\x00'::bytea || checksum WHERE version = {latest}"
        ))
        .await;
        assert_eq!(build(builder()).await, Err("migration_error".into()));
        assert_has(&online(builder()).await, Severity::Error, "migration_checksum_mismatch");
        run(format!(
            "UPDATE _sqlx_migrations SET checksum = substring(checksum from 2) WHERE version = {latest}"
        ))
        .await;
        assert_no_errors(&online(builder()).await);

        // A newer release upgraded the database.
        let (level, min): (i64, i64) = sqlx::query_as(
            "SELECT level, min_compatible_level FROM skilj_schema_compatibility",
        )
        .fetch_one(&pool)
        .await
        .unwrap();
        run(format!(
            "UPDATE skilj_schema_compatibility SET level = {}, min_compatible_level = {}",
            level + 50,
            level + 50
        ))
        .await;
        assert_eq!(build(builder()).await, Err("schema_too_new".into()));
        assert_has(&online(builder()).await, Severity::Error, "schema_too_new");
        run(format!(
            "UPDATE skilj_schema_compatibility SET level = {level}, min_compatible_level = {min}"
        ))
        .await;

        // A bounded context whose schema is gone.
        let gone = context();
        admin(&url, &[&gone]).await;
        run(format!("DROP SCHEMA \"bc_{gone}\" CASCADE")).await;
        assert!(build(builder()).await.is_err());
        assert_has(&online(builder()).await, Severity::Error, "bounded_context_schema_missing");
        run(format!("DELETE FROM role_access_mappings WHERE bounded_context = '{gone}'")).await;
        run(format!("DELETE FROM bounded_contexts WHERE name = '{gone}'")).await;

        // The approvals index under a name this release builds, but not
        // this release's.
        let foreign = context();
        admin(&url, &[&foreign]).await;
        let open = "command_proposals_open_idempotency";
        run(format!(
            "DROP INDEX \"bc_{foreign}\".{open};
             CREATE UNIQUE INDEX {open} ON \"bc_{foreign}\".command_proposals
                 (command_type_name, metadata_client_id, idempotency_key)
              WHERE status = 'pending' AND idempotency_key IS NOT NULL"
        ))
        .await;
        assert!(build(builder()).await.is_err());
        assert_has(&online(builder()).await, Severity::Error, "approval_index_foreign");
        run(format!("DROP SCHEMA \"bc_{foreign}\" CASCADE")).await;
        run(format!("DELETE FROM role_access_mappings WHERE bounded_context = '{foreign}'")).await;
        run(format!("DELETE FROM bounded_contexts WHERE name = '{foreign}'")).await;
        assert_no_errors(&online(builder()).await);

        // CODEX-9: two open proposals for one idempotency tuple, and the
        // index that would refuse them missing: startup's refusal, and
        // doctor's own code for it.
        let duplicated = context();
        admin(&url, &[&duplicated]).await;
        let schema = format!("\"bc_{duplicated}\"");
        run(format!(
            "DROP INDEX {schema}.{open};
             INSERT INTO {schema}.command_types (name, schema, schema_version, rest_trigger_allowed)
              VALUES ('Transfer', '{{}}', 1, true);
             INSERT INTO {schema}.command_proposals
              (id, command_type_name, payload, metadata_version, metadata_client_id, metadata_created_at,
               status, idempotency_key, created_at)
              VALUES ('first', 'Transfer', '{{}}', 1, 'caller', now(), 'approving', 'shared', now()),
                     ('second', 'Transfer', '{{}}', 1, 'caller', now(), 'pending', 'shared', now())"
        ))
        .await;
        let refused = build(builder()).await;
        let report = online(builder()).await;
        assert_has(&report, Severity::Error, "duplicate_open_proposals");
        assert_eq!(refused, Err("schema_upgrade_required".into()), "{report}");
        pool.close().await;
    });
}

#[test]
fn non_scheduled_event_type_skips_scheduled_payload_probe() {
    runtime().block_on(async {
        let bc = context();
        let report = offline(base("", &bc).event_type::<UnscheduledNoPayload>()).await;
        assert_no_errors(&report);

        let Some(url) = database().await else {
            return;
        };
        let role = admin(&url, &[&bc]).await;
        let built = build(
            base(&url, &bc)
                .reconciliation_role(&role)
                .event_type::<UnscheduledNoPayload>(),
        )
        .await;
        assert!(built.is_ok(), "unexpected refusal: {built:?}");
    });
}

#[test]
fn panicking_scheduled_payload_serializer_is_refused() {
    runtime().block_on(async {
        let bc = context();
        let report = offline(base("", &bc).event_type::<ScheduledBadSerializer>()).await;
        assert_has(&report, Severity::Error, "scheduled_payload_missing");

        let Some(url) = database().await else {
            return;
        };
        let role = admin(&url, &[&bc]).await;
        let refused = build(
            base(&url, &bc)
                .reconciliation_role(&role)
                .event_type::<ScheduledBadSerializer>(),
        )
        .await;
        assert_eq!(refused, Err("scheduled_payload_missing".into()));
        let report = online(
            base(&url, &bc)
                .reconciliation_role(&role)
                .event_type::<ScheduledBadSerializer>(),
        )
        .await;
        assert_has(&report, Severity::Error, "scheduled_payload_missing");
    });
}

#[test]
fn project_and_fold_map_state_serialization_errors_to_err() {
    enum OneEvent {
        Created(Item),
    }

    impl BoundedContextEvent for OneEvent {
        fn try_from_event(event: &Event) -> Option<Result<Self, serde_json::Error>> {
            match event.event_type.name.as_str() {
                "Created" => Some(serde_json::from_str(&event.payload).map(Self::Created)),
                _ => None,
            }
        }
    }

    struct FailAfterEventProjection;
    impl Projection for FailAfterEventProjection {
        type State = FailWhenNonEmpty;
        type Event = OneEvent;
        const NAME: &'static str = "FailAfterEventProjection";

        fn consumed_event_types() -> Vec<&'static str> {
            vec!["Created"]
        }

        fn project(state: &mut Self::State, event: &Self::Event, _: &str) {
            let OneEvent::Created(item) = event;
            state.count += item.amount;
        }
    }

    struct FailAfterEventSnapshot;
    impl Snapshot for FailAfterEventSnapshot {
        type State = FailWhenNonEmpty;
        type Event = OneEvent;
        const NAME: &'static str = "FailAfterEventSnapshot";
        const TAG_KEY: &'static str = "item";
        const VERSION: u64 = 1;

        fn fold(state: &mut Self::State, event: &Self::Event) {
            let OneEvent::Created(item) = event;
            state.count += item.amount;
        }
    }

    runtime().block_on(async {
        let Some(url) = database().await else {
            return;
        };
        let bc = context();
        let role = admin(&url, &[&bc]).await;
        let (skilj, _) = base(&url, &bc)
            .reconciliation_role(&role)
            .event_type::<Created>()
            .projection::<FailAfterEventProjection>()
            .snapshot::<FailAfterEventSnapshot>()
            .build()
            .await
            .expect("empty FailWhenNonEmpty state should build cleanly");

        let now = jiff::Timestamp::now();
        let bounded_context = skilj_core::event_store::BoundedContext {
            name: bc.clone(),
            status: skilj_core::event_store::BoundedContextStatus::Active,
            created_at: now,
            created_by: skilj_core::bootstrap::ContextCreator::SystemCreator,
            template: None,
        };
        let event = Event {
            bounded_context: bounded_context.clone(),
            event_type: skilj_core::event_store::EventType {
                bounded_context,
                name: "Created".into(),
                schema: "{}".into(),
                schema_version: 1,
                tag_mappings: Vec::new(),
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
            },
            payload: r#"{"id":"i1","email":"e@example.com","owner":"o1","amount":10}"#.into(),
            metadata: skilj_core::shared::Metadata {
                r#type: "Created".into(),
                version: 1,
                client_id: "doctor-test".into(),
                created_at: now,
                correlation_id: None,
                causation_id: None,
            },
            sequence: 1,
            tags: Vec::new(),
            encryption_keys: Vec::new(),
            origin: skilj_core::event_store::EventOrigin::DirectlyCreated,
        };

        assert_eq!(
            skilj
                .projection_dispatcher()
                .default_state(&bc, "FailAfterEventProjection")
                .as_deref(),
            Some(r#"{"count":0}"#)
        );
        assert_eq!(
            skilj
                .snapshot_dispatcher()
                .default_state(&bc, "FailAfterEventSnapshot")
                .as_deref(),
            Some(r#"{"count":0}"#)
        );

        let proj_result = skilj.projection_dispatcher().project(
            &bc,
            "FailAfterEventProjection",
            r#"{"count":0}"#,
            &event,
            "i1",
        );
        match proj_result {
            Some(Err(err)) => assert_eq!(SkiljRejection::code(&err), "payload_decode_failed"),
            other => panic!("expected Some(Err(payload_decode_failed)), got {other:?}"),
        }

        let snap_result = skilj.snapshot_dispatcher().fold(
            &bc,
            "FailAfterEventSnapshot",
            r#"{"count":0}"#,
            &event,
        );
        match snap_result {
            Some(Err(err)) => assert_eq!(SkiljRejection::code(&err), "payload_decode_failed"),
            other => panic!("expected Some(Err(payload_decode_failed)), got {other:?}"),
        }

        skilj.shutdown(std::time::Duration::from_secs(5)).await;
    });
}

#[test]
fn scheduled_payload_refusal_reports_panic_reason() {
    event_type!(ScheduledStrPanic, "ScheduledStrPanic", Item, {
        fn system_triggered_allowed() -> bool {
            true
        }
        fn system_triggered_schedule() -> Option<String> {
            Some("0 * * * * *".into())
        }
        fn missed_occurrence_policy() -> Option<skilj_core::event_store::MissedOccurrencePolicy> {
            Some(skilj_core::event_store::MissedOccurrencePolicy::Skip)
        }
        fn scheduled_payload() -> Self::Payload {
            panic!("static str panic reason")
        }
    });
    event_type!(ScheduledNonStringPanic, "ScheduledNonStringPanic", Item, {
        fn system_triggered_allowed() -> bool {
            true
        }
        fn system_triggered_schedule() -> Option<String> {
            Some("0 * * * * *".into())
        }
        fn missed_occurrence_policy() -> Option<skilj_core::event_store::MissedOccurrencePolicy> {
            Some(skilj_core::event_store::MissedOccurrencePolicy::Skip)
        }
        fn scheduled_payload() -> Self::Payload {
            std::panic::panic_any(42_u32)
        }
    });

    fn refusal_message(report: &Report, name: &str) -> String {
        report
            .findings
            .iter()
            .find(|f| {
                f.severity == Severity::Error
                    && f.code == "scheduled_payload_missing"
                    && f.name.as_deref() == Some(name)
            })
            .unwrap_or_else(|| {
                panic!("no Error scheduled_payload_missing for {name} in:\n{report}")
            })
            .message
            .clone()
    }

    runtime().block_on(async {
        let bc = context();
        let default_report = offline(base("", &bc).event_type::<ScheduledWithoutPayload>()).await;
        let default_msg = refusal_message(&default_report, "ScheduledWithoutPayload");
        assert!(
            default_msg.contains("not implemented"),
            "expected 'not implemented' in: {default_msg}"
        );

        let serializer_report = offline(base("", &bc).event_type::<ScheduledBadSerializer>()).await;
        let serializer_msg = refusal_message(&serializer_report, "ScheduledBadSerializer");
        assert!(
            serializer_msg.contains("scheduled payload cannot serialize"),
            "expected 'scheduled payload cannot serialize' in: {serializer_msg}"
        );

        let str_report = offline(base("", &bc).event_type::<ScheduledStrPanic>()).await;
        let str_msg = refusal_message(&str_report, "ScheduledStrPanic");
        assert!(
            str_msg.contains("static str panic reason"),
            "expected 'static str panic reason' in: {str_msg}"
        );

        let non_string_report =
            offline(base("", &bc).event_type::<ScheduledNonStringPanic>()).await;
        let non_string_msg = refusal_message(&non_string_report, "ScheduledNonStringPanic");
        assert!(
            non_string_msg.contains("non-string panic payload"),
            "expected 'non-string panic payload' in: {non_string_msg}"
        );
    });
}
