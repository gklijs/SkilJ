//! What registration refuses about a declared event or command type: the
//! schema compatibility contract and every other problem, each reported
//! (docs/architecture.md §259). Re-exported by [`crate::event_store`].

use crate::event_store::*;
use crate::shared::{PrivateField, SensitiveField, TagMapping};

/// Black box (see the note above rule `RegisterEventType`): the four-
/// bullet contract stated there, in full - a declared field is
/// permanent, requiredness may only loosen, a newly added field must be
/// optional, and a field's declared `type` never changes. Real, not
/// deferred: unlike `valid_tag_mappings`/`valid_sensitive_fields`, this
/// contract governs the top-level schema only by its own text ("a nested
/// shape's own internal evolution... is not tracked, validated or
/// enforced here at all" - see the note above `entity CommandType`), so
/// there is no dotted-path elaboration left to defer.
pub fn schema_is_backwards_compatible(existing_schema: &str, schema: &str) -> bool {
    existing_schema == schema || schema_incompatibilities(existing_schema, schema).is_empty()
}

/// Why a schema change is not backwards compatible - one of the four
/// bullets [`schema_is_backwards_compatible`] holds a change to, or a
/// schema whose `properties` can't be read at all.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum SchemaIncompatibilityReason {
    /// A declared field is gone (a declared field is permanent).
    Removed,
    /// A field's declared `type` changed.
    TypeChanged,
    /// An optional field became required.
    BecameRequired,
    /// A newly added field is required.
    NewRequiredField,
    /// One of the two schemas has no readable `properties`.
    UnreadableSchema,
}

impl SchemaIncompatibilityReason {
    /// The reason in a few words, e.g. `removed`.
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Removed => "removed",
            Self::TypeChanged => "type changed",
            Self::BecameRequired => "became required",
            Self::NewRequiredField => "new required field",
            Self::UnreadableSchema => "unreadable schema",
        }
    }
}

impl std::fmt::Display for SchemaIncompatibilityReason {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.as_str())
    }
}

/// One way a schema change breaks [`schema_is_backwards_compatible`]'s
/// contract (docs/architecture.md §259).
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub struct SchemaIncompatibility {
    /// The top-level field it concerns; `None` for an unreadable schema.
    pub field: Option<String>,
    /// What changed.
    pub reason: SchemaIncompatibilityReason,
}

impl std::fmt::Display for SchemaIncompatibility {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match &self.field {
            Some(field) => write!(f, "field {field}: {}", self.reason),
            None => write!(f, "{}", self.reason),
        }
    }
}

/// Every way `schema` breaks the contract of
/// [`schema_is_backwards_compatible`] against `existing_schema`, the
/// existing schema's fields first, in its order: empty exactly when that
/// function answers `true`, the one source of truth for both
/// (docs/architecture.md §259).
pub fn schema_incompatibilities(existing_schema: &str, schema: &str) -> Vec<SchemaIncompatibility> {
    if existing_schema == schema {
        return Vec::new();
    }
    let (Some(existing_properties), Some(new_properties)) = (
        schema_properties(existing_schema),
        schema_properties(schema),
    ) else {
        return vec![SchemaIncompatibility {
            field: None,
            reason: SchemaIncompatibilityReason::UnreadableSchema,
        }];
    };
    let existing_required = schema_required(existing_schema);
    let new_required = schema_required(schema);
    let mut found = Vec::new();
    let mut push = |field: &str, reason| {
        found.push(SchemaIncompatibility {
            field: Some(field.to_string()),
            reason,
        })
    };

    for (field, existing_def) in &existing_properties {
        // Bullet 1: a declared field is permanent.
        let Some(new_def) = new_properties.get(field) else {
            push(field, SchemaIncompatibilityReason::Removed);
            continue;
        };
        // Bullet 4: a field's declared type never changes.
        if existing_def.get("type") != new_def.get("type") {
            push(field, SchemaIncompatibilityReason::TypeChanged);
        }
        // Bullet 2: optional -> required is tightening, forbidden.
        let was_required = existing_required.iter().any(|f| f == field);
        let now_required = new_required.iter().any(|f| f == field);
        if !was_required && now_required {
            push(field, SchemaIncompatibilityReason::BecameRequired);
        }
    }
    // Bullet 3: a newly added field must be optional.
    for field in new_properties.keys() {
        if !existing_properties.contains_key(field) && new_required.iter().any(|f| f == field) {
            push(field, SchemaIncompatibilityReason::NewRequiredField);
        }
    }
    found
}

/// One thing registration refuses about a declaration: the error
/// `register_event_type`/`register_command_type` (or, for a projection,
/// `projections::register_projection`) would give for it, and the fields
/// it names (docs/architecture.md §259).
#[derive(Debug)]
#[non_exhaustive]
pub struct DeclarationProblem {
    /// The error registration gives.
    pub error: crate::error::Error,
    /// The fields (a tag mapping's key where the rule is about keys) it
    /// names; empty for a problem with the declaration as a whole.
    pub fields: Vec<String>,
    /// What exactly, where the error alone doesn't say: a schema
    /// incompatibility's field and reason.
    pub detail: Option<String>,
    /// Found by [`crate::blob::blob_field_problems`]: `SkiljBuilder::build`
    /// refuses it before registering anything, as `invalid_blob_field`.
    pub blob: bool,
}

impl DeclarationProblem {
    pub(crate) fn new(error: impl Into<crate::error::Error>, fields: Vec<String>) -> Self {
        Self {
            error: error.into(),
            fields,
            detail: None,
            blob: false,
        }
    }
}

/// What the declaration checks read of a type, event or command alike.
struct DeclaredShape<'a> {
    name: &'a str,
    schema: &'a str,
    tag_mappings: &'a [TagMapping],
    owner_tag_key: Option<&'a str>,
    sensitive_fields: &'a [SensitiveField],
    private_fields: &'a [PrivateField],
    blob_fields: &'a [crate::blob::BlobField],
    /// An event type's `system_triggered_allowed`, and whether its schedule
    /// or missed-occurrence policy is missing; `None` for a command type.
    scheduling: Option<(bool, bool)>,
}

/// What the declaration checks compare against in a stored type.
struct StoredShape<'a> {
    schema: &'a str,
    tag_mappings: &'a [TagMapping],
    blob_fields: &'a [crate::blob::BlobField],
}

/// Every problem `register_event_type` would refuse `declared` for after
/// its grant and bounded-context checks, against the stored `existing`,
/// in that function's order: the first is the error it returns, and an
/// empty list means it accepts the declaration (docs/architecture.md
/// §259). `declared.bounded_context` and the fields registration doesn't
/// check are not read. An invalid schema suppresses only the checks that
/// read the schema.
pub fn event_type_declaration_problems(
    declared: &EventType,
    existing: Option<&EventType>,
) -> Vec<DeclarationProblem> {
    declaration_problems(
        &DeclaredShape {
            name: &declared.name,
            schema: &declared.schema,
            tag_mappings: &declared.tag_mappings,
            owner_tag_key: declared.owner_tag_key.as_deref(),
            sensitive_fields: &declared.sensitive_fields,
            private_fields: &declared.private_fields,
            blob_fields: &declared.blob_fields,
            scheduling: Some((
                declared.system_triggered_allowed,
                declared.system_triggered_schedule.is_none()
                    || declared.missed_occurrence_policy.is_none(),
            )),
        },
        existing.map(|e| StoredShape {
            schema: &e.schema,
            tag_mappings: &e.tag_mappings,
            blob_fields: &e.blob_fields,
        }),
    )
}

/// [`event_type_declaration_problems`] for `register_command_type`.
pub fn command_type_declaration_problems(
    declared: &CommandType,
    existing: Option<&CommandType>,
) -> Vec<DeclarationProblem> {
    declaration_problems(
        &DeclaredShape {
            name: &declared.name,
            schema: &declared.schema,
            tag_mappings: &declared.tag_mappings,
            owner_tag_key: declared.owner_tag_key.as_deref(),
            sensitive_fields: &declared.sensitive_fields,
            private_fields: &declared.private_fields,
            blob_fields: &declared.blob_fields,
            scheduling: None,
        },
        existing.map(|e| StoredShape {
            schema: &e.schema,
            tag_mappings: &e.tag_mappings,
            blob_fields: &e.blob_fields,
        }),
    )
}

/// Cross-entry check `valid_sensitive_fields` can't catch on its own
/// (it runs per-entry via `std::slice::from_ref`): a sensitive field
/// whose `subject_field` names the same payload path as any sensitive
/// field's `field` (an alias), or a duplicate `field` entry. Both
/// break the in-place encryption/decryption loop that reads each
/// `subject_field` from the same parsed payload it mutates - an alias
/// reads ciphertext instead of plaintext, panicking the pre-resolved
/// key lookup; a duplicate double-encrypts, and the read path can't
/// undo that. Used by `register_event_type`/`register_command_type`
/// and `declaration_problems` alike.
pub(crate) fn sensitive_sensitive_field_conflict(sensitive_fields: &[SensitiveField]) -> bool {
    sensitive_fields.iter().any(|s| {
        // Alias: subject_field points at any sensitive field's field
        // (including its own - self-aliasing breaks the read path).
        sensitive_fields
            .iter()
            .any(|other| other.field == s.subject_field)
            // Duplicate: another entry shares this field.
            || sensitive_fields
                .iter()
                .filter(|other| other.field == s.field)
                .count()
                > 1
    })
}

/// The schema problems of a type re-registered over `stored`: one
/// `schema_incompatible` per incompatibility, then the dropped tag keys,
/// then the keys whose blindness changed.
fn stored_problems(
    problems: &mut Vec<DeclarationProblem>,
    schema: &str,
    tag_mappings: &[TagMapping],
    stored: &StoredShape<'_>,
) {
    for incompatibility in schema_incompatibilities(stored.schema, schema) {
        problems.push(DeclarationProblem {
            detail: Some(incompatibility.to_string()),
            ..DeclarationProblem::new(
                Error::SchemaIncompatible,
                incompatibility.field.into_iter().collect(),
            )
        });
    }
    let dropped: Vec<String> = stored
        .tag_mappings
        .iter()
        .filter(|m| !tag_mappings.iter().any(|n| n.key == m.key))
        .map(|m| m.key.clone())
        .collect();
    if !dropped.is_empty() {
        problems.push(DeclarationProblem::new(
            Error::TagMappingKeyDropped,
            dropped,
        ));
    }
    let changed: Vec<String> = stored
        .tag_mappings
        .iter()
        .filter(|m| !blind_unchanged(std::slice::from_ref(m), tag_mappings))
        .map(|m| m.key.clone())
        .collect();
    if !changed.is_empty() {
        problems.push(DeclarationProblem::new(Error::BlindTagMismatch, changed));
    }
}

fn declaration_problems(
    declared: &DeclaredShape<'_>,
    stored: Option<StoredShape<'_>>,
) -> Vec<DeclarationProblem> {
    let mut problems = Vec::new();
    let schema = declared.schema;
    let schema_ok = valid_schema(schema);
    if !schema_ok {
        problems.push(DeclarationProblem::new(Error::InvalidSchema, Vec::new()));
    }
    if schema_ok && declared.scheduling.is_some() {
        if let Some(reserved) = crate::retraction::reserved_event_type_schema(declared.name) {
            if serde_json::from_str::<serde_json::Value>(schema).ok() != Some(reserved) {
                problems.push(DeclarationProblem::new(
                    Error::ReservedEventTypeName,
                    Vec::new(),
                ));
            }
        }
    }
    if schema_ok {
        let bad: Vec<String> = declared
            .tag_mappings
            .iter()
            .filter(|m| !valid_tag_mappings(schema, std::slice::from_ref(m)))
            .map(|m| m.field.clone())
            .collect();
        if !bad.is_empty() {
            problems.push(DeclarationProblem::new(Error::InvalidTagMapping, bad));
        }
    }
    if !valid_owner_tag_key(declared.tag_mappings, declared.owner_tag_key) {
        problems.push(DeclarationProblem::new(
            Error::InvalidOwnerTagKey,
            declared
                .owner_tag_key
                .map(str::to_string)
                .into_iter()
                .collect(),
        ));
    }
    if schema_ok {
        let bad: Vec<String> = declared
            .sensitive_fields
            .iter()
            .filter(|s| !valid_sensitive_fields(schema, std::slice::from_ref(s)))
            .map(|s| s.field.clone())
            .collect();
        if !bad.is_empty() {
            problems.push(DeclarationProblem::new(Error::InvalidSensitiveField, bad));
        }
    }
    // Cross-entry check `valid_sensitive_fields` can't catch per-entry:
    // a sensitive field whose `subject_field` aliases any sensitive
    // field's `field`, or a duplicate `field` entry. Both break the
    // in-place encryption/decryption loop (see
    // `sensitive_sensitive_field_conflict`'s doc comment).
    let conflicting: Vec<String> = declared
        .sensitive_fields
        .iter()
        .filter(|s| {
            declared
                .sensitive_fields
                .iter()
                .any(|other| other.field == s.subject_field)
                || declared
                    .sensitive_fields
                    .iter()
                    .filter(|other| other.field == s.field)
                    .count()
                    > 1
        })
        .map(|s| s.field.clone())
        .collect();
    if !conflicting.is_empty() {
        problems.push(DeclarationProblem::new(
            Error::SensitiveFieldSubjectAlias,
            conflicting,
        ));
    }
    let reserved: Vec<String> = declared
        .sensitive_fields
        .iter()
        .filter(|s| crate::secrets::is_reserved_subject_key(&s.subject_key))
        .map(|s| s.field.clone())
        .collect();
    if !reserved.is_empty() {
        problems.push(DeclarationProblem::new(
            crate::secrets::Error::ReservedSubjectKey,
            reserved,
        ));
    }
    if schema_ok {
        let bad: Vec<String> = declared
            .private_fields
            .iter()
            .filter(|p| {
                !valid_private_fields_with_blobs(
                    schema,
                    std::slice::from_ref(p),
                    declared.blob_fields,
                )
            })
            .map(|p| p.field.clone())
            .collect();
        if !bad.is_empty() {
            problems.push(DeclarationProblem::new(Error::InvalidPrivateField, bad));
        }
    }
    for (error, fields) in crate::blob::blob_field_problems(
        schema_ok.then_some(schema),
        declared.blob_fields,
        declared.sensitive_fields,
    ) {
        problems.push(DeclarationProblem {
            blob: true,
            ..DeclarationProblem::new(error, fields)
        });
    }
    if let Some(stored) = &stored {
        let changed: Vec<String> = stored
            .blob_fields
            .iter()
            .filter(|old| {
                !crate::blob::blob_subjects_unchanged(
                    std::slice::from_ref(old),
                    declared.blob_fields,
                )
            })
            .map(|old| old.field.clone())
            .collect();
        if !changed.is_empty() {
            problems.push(DeclarationProblem::new(
                Error::InvalidBlobField(
                    "a blob field's subject can't change or be removed".to_string(),
                ),
                changed,
            ));
        }
    }
    let overlapping: Vec<String> = declared
        .tag_mappings
        .iter()
        .filter(|m| !m.blind && declared.sensitive_fields.iter().any(|s| s.field == m.field))
        .map(|m| m.field.clone())
        .collect();
    if !overlapping.is_empty() {
        problems.push(DeclarationProblem::new(
            Error::SensitiveFieldTagOverlap,
            overlapping,
        ));
    }
    let mut overlapping: Vec<String> = declared
        .tag_mappings
        .iter()
        .filter(|m| !m.blind && declared.private_fields.iter().any(|p| p.field == m.field))
        .map(|m| m.field.clone())
        .collect();
    overlapping.extend(
        declared
            .sensitive_fields
            .iter()
            .filter(|s| declared.private_fields.iter().any(|p| p.field == s.field))
            .map(|s| s.field.clone()),
    );
    if !overlapping.is_empty() {
        problems.push(DeclarationProblem::new(
            Error::PrivateFieldOverlap,
            overlapping,
        ));
    }
    let system_triggered = match declared.scheduling {
        Some((system_triggered, incomplete)) => {
            if system_triggered && incomplete {
                problems.push(DeclarationProblem::new(
                    Error::MissingScheduleOrPolicy,
                    Vec::new(),
                ));
            }
            system_triggered
        }
        None => false,
    };
    if !valid_blind_tag_mappings(
        declared.tag_mappings,
        declared.owner_tag_key,
        system_triggered,
    ) {
        let keys: Vec<String> = declared
            .tag_mappings
            .iter()
            .filter(|m| {
                m.blind
                    && !valid_blind_tag_mappings(
                        &declared
                            .tag_mappings
                            .iter()
                            .filter(|n| n.key == m.key)
                            .cloned()
                            .collect::<Vec<_>>(),
                        declared.owner_tag_key,
                        system_triggered,
                    )
            })
            .map(|m| m.key.clone())
            .collect::<std::collections::BTreeSet<_>>()
            .into_iter()
            .collect();
        problems.push(DeclarationProblem::new(Error::InvalidBlindTagMapping, keys));
    }
    if let Some(stored) = &stored {
        if schema_ok {
            stored_problems(&mut problems, schema, declared.tag_mappings, stored);
        } else {
            // The tag-key checks read no schema: against the stored schema
            // itself, the schema check finds nothing.
            stored_problems(&mut problems, stored.schema, declared.tag_mappings, stored);
        }
    }
    problems
}

/// Black box (see the note above rule `RegisterEventType`) - cross-tenant
/// read fix (docs/architecture.md's own write-up of these passes):
/// `owner_tag_key` is `null` (no owner dimension declared - every type
/// registered before this field existed), or names a key present in
/// `tag_mappings`. Unlike `valid_tag_mappings`'/`valid_sensitive_fields`'
/// additive-only re-registration treatment (`RegisterEventType`'s own
/// `existing.tag_mappings.all(...)` check), `owner_tag_key` is re-validated
/// fresh on every registration rather than accumulated: it is a pointer
/// *into* `tag_mappings`, not itself additive state, so a later
/// registration is free to change or clear it as long as it still points
/// at a real key (or is null).
pub fn valid_owner_tag_key(tag_mappings: &[TagMapping], owner_tag_key: Option<&str>) -> bool {
    match owner_tag_key {
        None => true,
        Some(key) => tag_mappings.iter().any(|m| m.key == key),
    }
}

/// docs/architecture.md §205: a blind mapping is never the
/// `owner_tag_key` - a grant's scope is a plain value, compared against a
/// plain tag - and never on a scheduled event type, whose payload is the
/// same fixed value every occurrence. Every mapping of one key is blind
/// or none is: one key is one constraint.
pub fn valid_blind_tag_mappings(
    tag_mappings: &[TagMapping],
    owner_tag_key: Option<&str>,
    system_triggered: bool,
) -> bool {
    tag_mappings.iter().filter(|m| m.blind).all(|m| {
        !system_triggered
            && owner_tag_key != Some(m.key.as_str())
            && tag_mappings.iter().all(|n| n.key != m.key || n.blind)
    })
}

/// Whether every key `existing` maps keeps its blindness in `new` - a
/// re-registration can't make a hashed key plain, or a plain one hashed
/// (docs/architecture.md §205).
pub fn blind_unchanged(existing: &[TagMapping], new: &[TagMapping]) -> bool {
    existing.iter().all(|m| {
        new.iter()
            .filter(|n| n.key == m.key)
            .all(|n| n.blind == m.blind)
    })
}

/// Cross-entry check `valid_sensitive_fields` can't catch on its own
/// (it runs per-entry via `std::slice::from_ref`): a sensitive field
/// whose `subject_field` names the same payload path as any sensitive
/// field's `field` (an alias), or a duplicate `field` entry. Both
/// break the in-place encryption/decryption loop that reads each
/// `subject_field` from the same parsed payload it mutates - an alias
/// reads ciphertext instead of plaintext, panicking the pre-resolved
/// key lookup; a duplicate double-encrypts, and the read path can't
/// undo that. Used by `register_event_type`/`register_command_type`
/// and `declaration_problems` alike.
pub(crate) fn sensitive_sensitive_field_conflict(sensitive_fields: &[SensitiveField]) -> bool {
    sensitive_fields.iter().any(|s| {
        // Alias: subject_field points at any sensitive field's field
        // (including its own - self-aliasing breaks the read path).
        sensitive_fields
            .iter()
            .any(|other| other.field == s.subject_field)
            // Duplicate: another entry shares this field.
            || sensitive_fields
                .iter()
                .filter(|other| other.field == s.field)
                .count()
                > 1
    })
}
