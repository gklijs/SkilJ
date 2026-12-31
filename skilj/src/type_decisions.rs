//! What startup decides for each declared type against its stored
//! registration, shared with [`SkiljBuilder::doctor`]
//! (docs/architecture.md §101-§104, §259).

use super::*;

/// What startup decides for one event or command type, given its stored
/// registration - shared by reconciliation and [`SkiljBuilder::doctor`],
/// so both decide alike (docs/architecture.md §259).
pub(crate) enum TypeDecision<R, T> {
    /// A newer application version registered it: §104 (`stamped` - its
    /// `application_version` is newer) or §101 (the stored shape is an
    /// evolution of this process's). The stored registration is kept.
    KeptNewer { stamped: bool },
    /// Registered, or re-registered. `kept_protections`: the stored
    /// registration's protections this process lacks are kept (§102).
    Register {
        registration: R,
        kept_protections: bool,
    },
    /// Refused with `error`, for `effective`: this process's declaration
    /// with the stored protections and blob subjects merged in, as
    /// registration checked it.
    Refused {
        error: skilj_core::Error,
        effective: T,
    },
}

pub(crate) type EventTypeDecision = TypeDecision<
    skilj_core::event_store::EventTypeRegistration,
    skilj_core::event_store::EventType,
>;

pub(crate) type CommandTypeDecision = TypeDecision<
    skilj_core::event_store::CommandTypeRegistration,
    skilj_core::event_store::CommandType,
>;

/// The declaration `registered` makes as an `EventType`, with the given
/// protections and blob fields, in `bc`.
pub(crate) fn declared_event_type(
    bc: &skilj_core::event_store::BoundedContext,
    name: &str,
    registered: &RegisteredEventType,
    protections: (
        Vec<skilj_core::shared::SensitiveField>,
        Vec<skilj_core::shared::PrivateField>,
        Option<String>,
    ),
    blob_fields: Vec<skilj_core::blob::BlobField>,
) -> skilj_core::event_store::EventType {
    let (sensitive_fields, private_fields, owner_tag_key) = protections;
    skilj_core::event_store::EventType {
        bounded_context: bc.clone(),
        name: name.to_string(),
        schema: registered.schema.clone(),
        schema_version: 1,
        tag_mappings: registered.tag_mappings.clone(),
        owner_tag_key,
        sensitive_fields,
        private_fields,
        blob_fields,
        external_creation_allowed: registered.external_creation_allowed,
        direct_creation_allowed: registered.direct_creation_allowed,
        system_triggered_allowed: registered.system_triggered_allowed,
        system_triggered_schedule: registered.system_triggered_schedule.clone(),
        missed_occurrence_policy: registered.missed_occurrence_policy,
        schedule_position: None,
        last_fired_at: None,
        event_read_allowed: registered.event_read_allowed,
    }
}

/// The declaration `registered` makes as a `CommandType`; see
/// [`declared_event_type`].
pub(crate) fn declared_command_type(
    bc: &skilj_core::event_store::BoundedContext,
    name: &str,
    registered: &RegisteredCommandType,
    protections: (
        Vec<skilj_core::shared::SensitiveField>,
        Vec<skilj_core::shared::PrivateField>,
        Option<String>,
    ),
    blob_fields: Vec<skilj_core::blob::BlobField>,
) -> skilj_core::event_store::CommandType {
    let (sensitive_fields, private_fields, owner_tag_key) = protections;
    skilj_core::event_store::CommandType {
        bounded_context: bc.clone(),
        name: name.to_string(),
        schema: registered.schema.clone(),
        schema_version: 1,
        tag_mappings: registered.tag_mappings.clone(),
        owner_tag_key,
        sensitive_fields,
        private_fields,
        blob_fields,
        rest_trigger_allowed: registered.rest_trigger_allowed,
    }
}

/// Startup's decision for event type `name` of `bc` (docs/architecture.md
/// §101-§104): `older_than_stored` is §104's answer, read by the caller.
pub(crate) fn decide_event_type(
    mapping: &skilj_core::access_control::RoleAccessMapping,
    bc: &skilj_core::event_store::BoundedContext,
    name: &str,
    registered: &RegisteredEventType,
    existing: Option<&skilj_core::event_store::EventType>,
    older_than_stored: bool,
    now: jiff::Timestamp,
) -> EventTypeDecision {
    if existing.is_some() && older_than_stored {
        return TypeDecision::KeptNewer { stamped: true };
    }
    let (sensitive_fields, private_fields, owner_tag_key, kept_protections) = match existing {
        Some(stored) => keep_stored_protections(
            &registered.sensitive_fields,
            &registered.private_fields,
            &registered.owner_tag_key,
            &stored.sensitive_fields,
            &stored.private_fields,
            &stored.owner_tag_key,
        ),
        None => (
            registered.sensitive_fields.clone(),
            registered.private_fields.clone(),
            registered.owner_tag_key.clone(),
            false,
        ),
    };
    let blob_fields = keep_stored_blob_subjects(
        &registered.blob_fields,
        existing.map(|e| e.blob_fields.as_slice()),
    );
    let effective = declared_event_type(
        bc,
        name,
        registered,
        (sensitive_fields, private_fields, owner_tag_key),
        blob_fields,
    );
    let register = |declared: &skilj_core::event_store::EventType,
                    existing: Option<&skilj_core::event_store::EventType>| {
        skilj_core::event_store::register_event_type(
            mapping,
            bc,
            name.to_string(),
            declared.schema.clone(),
            declared.tag_mappings.clone(),
            declared.owner_tag_key.clone(),
            declared.sensitive_fields.clone(),
            declared.private_fields.clone(),
            declared.blob_fields.clone(),
            declared.external_creation_allowed,
            declared.direct_creation_allowed,
            declared.system_triggered_allowed,
            declared.system_triggered_schedule.clone(),
            declared.missed_occurrence_policy,
            declared.event_read_allowed,
            existing,
            now,
        )
    };
    match (register(&effective, existing), existing) {
        (Ok(registration), _) => TypeDecision::Register {
            registration,
            kept_protections,
        },
        // docs/architecture.md §101: refused as a narrowing - but if the
        // stored registration is itself a valid evolution of this
        // process's, this process is simply older. Keep the newer one.
        (Err(e), Some(stored)) if is_older_than_stored_rejection(&e) => {
            let ours = match register(&effective, None) {
                Ok(ours) => ours,
                Err(error) => return TypeDecision::Refused { error, effective },
            };
            if register(stored, Some(ours.event_type())).is_ok() {
                TypeDecision::KeptNewer { stamped: false }
            } else {
                TypeDecision::Refused {
                    error: e,
                    effective,
                }
            }
        }
        (Err(error), _) => TypeDecision::Refused { error, effective },
    }
}

/// [`decide_event_type`] for a command type.
pub(crate) fn decide_command_type(
    mapping: &skilj_core::access_control::RoleAccessMapping,
    bc: &skilj_core::event_store::BoundedContext,
    name: &str,
    registered: &RegisteredCommandType,
    existing: Option<&skilj_core::event_store::CommandType>,
    older_than_stored: bool,
) -> CommandTypeDecision {
    if existing.is_some() && older_than_stored {
        return TypeDecision::KeptNewer { stamped: true };
    }
    let (sensitive_fields, private_fields, owner_tag_key, kept_protections) = match existing {
        Some(stored) => keep_stored_protections(
            &registered.sensitive_fields,
            &registered.private_fields,
            &registered.owner_tag_key,
            &stored.sensitive_fields,
            &stored.private_fields,
            &stored.owner_tag_key,
        ),
        None => (
            registered.sensitive_fields.clone(),
            registered.private_fields.clone(),
            registered.owner_tag_key.clone(),
            false,
        ),
    };
    let blob_fields = keep_stored_blob_subjects(
        &registered.blob_fields,
        existing.map(|e| e.blob_fields.as_slice()),
    );
    let effective = declared_command_type(
        bc,
        name,
        registered,
        (sensitive_fields, private_fields, owner_tag_key),
        blob_fields,
    );
    let register = |declared: &skilj_core::event_store::CommandType,
                    existing: Option<&skilj_core::event_store::CommandType>| {
        skilj_core::event_store::register_command_type(
            mapping,
            bc,
            name.to_string(),
            declared.schema.clone(),
            declared.tag_mappings.clone(),
            declared.owner_tag_key.clone(),
            declared.sensitive_fields.clone(),
            declared.private_fields.clone(),
            declared.blob_fields.clone(),
            declared.rest_trigger_allowed,
            existing,
        )
    };
    match (register(&effective, existing), existing) {
        (Ok(registration), _) => TypeDecision::Register {
            registration,
            kept_protections,
        },
        // docs/architecture.md §101 - see `decide_event_type`.
        (Err(e), Some(stored)) if is_older_than_stored_rejection(&e) => {
            let ours = match register(&effective, None) {
                Ok(ours) => ours,
                Err(error) => return TypeDecision::Refused { error, effective },
            };
            if register(stored, Some(ours.command_type())).is_ok() {
                TypeDecision::KeptNewer { stamped: false }
            } else {
                TypeDecision::Refused {
                    error: e,
                    effective,
                }
            }
        }
        (Err(error), _) => TypeDecision::Refused { error, effective },
    }
}

/// The protections a type's registration declares, with any the stored
/// registration has and `ours` lacks added back - docs/architecture.md
/// §102: startup never weakens a type. A sensitive or private field
/// counts as present when `ours` declares any entry for the same field
/// path (a changed declaration is a change, not a removal); the owner tag
/// key when `ours` names one at all. Returns whether anything was added.
pub(crate) fn keep_stored_protections(
    ours_sensitive: &[skilj_core::shared::SensitiveField],
    ours_private: &[skilj_core::shared::PrivateField],
    ours_owner_tag_key: &Option<String>,
    stored_sensitive: &[skilj_core::shared::SensitiveField],
    stored_private: &[skilj_core::shared::PrivateField],
    stored_owner_tag_key: &Option<String>,
) -> (
    Vec<skilj_core::shared::SensitiveField>,
    Vec<skilj_core::shared::PrivateField>,
    Option<String>,
    bool,
) {
    let mut sensitive = ours_sensitive.to_vec();
    for kept in stored_sensitive {
        if !sensitive.iter().any(|s| s.field == kept.field) {
            sensitive.push(kept.clone());
        }
    }
    let mut private = ours_private.to_vec();
    for kept in stored_private {
        if !private.iter().any(|p| p.field == kept.field) {
            private.push(kept.clone());
        }
    }
    let owner_tag_key = ours_owner_tag_key
        .clone()
        .or_else(|| stored_owner_tag_key.clone());
    let added = sensitive.len() != ours_sensitive.len()
        || private.len() != ours_private.len()
        || owner_tag_key != *ours_owner_tag_key;
    (sensitive, private, owner_tag_key, added)
}

/// The protections a projection declares, with any stored
/// `requires_capability` or `owner_tag_key` that `ours` omits preserved
/// (docs/architecture.md §102). An explicit different value in `ours`
/// replaces the stored value. Returns whether anything was kept.
pub(crate) fn keep_stored_projection_protections(
    ours_requires_capability: Option<&str>,
    ours_owner_tag_key: Option<&str>,
    stored_requires_capability: Option<&str>,
    stored_owner_tag_key: Option<&str>,
) -> (Option<String>, Option<String>, bool) {
    let requires_capability = ours_requires_capability
        .or(stored_requires_capability)
        .map(str::to_owned);
    let owner_tag_key = ours_owner_tag_key
        .or(stored_owner_tag_key)
        .map(str::to_owned);
    let kept = (ours_requires_capability.is_none() && stored_requires_capability.is_some())
        || (ours_owner_tag_key.is_none() && stored_owner_tag_key.is_some());
    (requires_capability, owner_tag_key, kept)
}

/// This process's blob fields plus any stored one with a subject it doesn't
/// declare. Startup never weakens a protection (docs/architecture.md §102):
/// dropping it would store new bytes in plaintext.
pub(crate) fn keep_stored_blob_subjects(
    ours: &[skilj_core::blob::BlobField],
    stored: Option<&[skilj_core::blob::BlobField]>,
) -> Vec<skilj_core::blob::BlobField> {
    let mut kept = ours.to_vec();
    for field in stored.unwrap_or_default() {
        if field.subject_key.is_some() && !kept.iter().any(|f| f.field == field.field) {
            kept.push(field.clone());
        }
    }
    kept
}

/// `registered`, `unchanged` or `updated`: what registering `new` does to
/// the stored `existing`.
pub(crate) fn registration_outcome<T: PartialEq>(existing: Option<&T>, new: &T) -> &'static str {
    match existing {
        None => "registered",
        Some(existing) if existing == new => "unchanged",
        Some(_) => "updated",
    }
}

/// docs/architecture.md §103: §101 for projections - whether a refused
/// projection is only older than the stored one: refused as a narrowing,
/// with a stored state schema that is a compatible evolution of ours.
pub(crate) fn projection_is_older_than_stored(
    error: &skilj_core::Error,
    schema: &str,
    stored_schema: Option<&str>,
) -> bool {
    is_older_than_stored_rejection(error)
        && stored_schema.is_some_and(|stored| {
            skilj_core::event_store::schema_is_backwards_compatible(schema, stored)
        })
}
