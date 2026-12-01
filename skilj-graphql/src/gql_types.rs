//! The static GraphQL types Phase 1's admin-console surfaces share -
//! `Role`, `BoundedContext` (+ its nested `ContextCreator`/
//! `RoleAccessMapping`), the three enums, and `CreatedSuperadmin` (the
//! deliberately narrower payload `createSuperadmin` itself returns - see
//! its own doc comment). Every one of these is built against
//! `async_graphql::dynamic`'s own `Object`/`Field`/`Enum` API (§5.1) -
//! there is no bridge from `#[derive(SimpleObject)]`-style static types
//! into a `dynamic::Schema` in this version of `async-graphql`, so this
//! module can't use *that* derive macro the way `skilj-core::plugin`'s
//! own `schemars`-derived payload schemas do. Most `Object` builders
//! below use `skilj_macros::gql_object!` instead (docs/architecture.md
//! §1.3.2) - a bespoke local macro filling the gap that missing bridge
//! leaves, not a reimplementation of it; a few with a field shape it
//! doesn't cover (a nullable list of plain scalars, say) stay hand-built
//! against `scalar_field`/`object_field`/`list_field` directly, or a raw
//! `Field::new(...)` for the rare field neither covers.
//!
//! Every object's fields resolve synchronously off an already-loaded
//! Rust value (`ctx.parent_value.try_downcast_ref::<T>()`) rather than
//! making their own database calls - the query/mutation resolvers in
//! `resolvers/` load everything a response needs up front (including,
//! for `BoundedContext.accessMappings`, a second query resolved before
//! construction - see `BoundedContextWithMappings`), so no nested field
//! here ever needs `ctx.data::<Pool>()` for itself.

use crate::naming::Naming;
use crate::resolvers::capability_management::{
    CapabilityDelegation, CapabilityOverviewEntry, DelegationGrant,
};
use async_graphql::dynamic::{
    Enum, Field, FieldFuture, FieldValue, InputObject, InputValue, Object, ResolverContext,
    TypeRef, Union,
};
use async_graphql::Value;
use skilj_core::access_control::{
    AccessLevel, CommandToken, DirectCreationToken, EventReadStartPosition, EventReadToken,
    ExternalEventToken, PrivateFieldGrant, Role, RoleAccessMapping, RoleStatus, TokenStatus,
};
use skilj_core::approvals::{CommandApprovalPolicy, CommandProposal, CommandProposalStatus};
use skilj_core::bootstrap::ContextCreator;
use skilj_core::event_store::{
    BoundedContext, BoundedContextStatus, CommandType, EncryptionKey, EncryptionKeyStatus,
    EventType, MissedOccurrencePolicy,
};
use skilj_core::projections::{Projection, ProjectionRebuild, ProjectionRebuildStatus};
use skilj_core::shared::{
    PrivateField, PrivateFieldKind, QueryItemMapping, SensitiveField, Tag, TagMapping,
};
use skilj_macros::gql_object;

/// A scalar (or nullable-scalar) field resolved synchronously from the
/// parent value alone - the common case for every leaf field below.
fn scalar_field<T, F>(name: &'static str, ty: TypeRef, resolve: F) -> Field
where
    T: Send + Sync + 'static,
    F: Fn(&T) -> Value + Clone + Send + Sync + 'static,
{
    Field::new(name, ty, move |ctx: ResolverContext| {
        let resolve = resolve.clone();
        FieldFuture::new(async move {
            let parent = ctx.parent_value.try_downcast_ref::<T>()?;
            Ok(Some(resolve(parent)))
        })
    })
}

/// A field resolving to a nested object type - `resolve` produces the
/// child object's own backing Rust value, boxed via `FieldValue::owned_any`
/// exactly as `object.rs`'s own doc example does.
fn object_field<T, R, F>(name: &'static str, ty: TypeRef, resolve: F) -> Field
where
    T: Send + Sync + 'static,
    R: Send + Sync + 'static,
    F: Fn(&T) -> Option<R> + Clone + Send + Sync + 'static,
{
    Field::new(name, ty, move |ctx: ResolverContext| {
        let resolve = resolve.clone();
        FieldFuture::new(async move {
            let parent = ctx.parent_value.try_downcast_ref::<T>()?;
            Ok(resolve(parent).map(FieldValue::owned_any))
        })
    })
}

/// A field resolving to a non-null list of nested objects.
fn list_field<T, R, F>(name: &'static str, ty: TypeRef, resolve: F) -> Field
where
    T: Send + Sync + 'static,
    R: Send + Sync + 'static,
    F: Fn(&T) -> Vec<R> + Clone + Send + Sync + 'static,
{
    Field::new(name, ty, move |ctx: ResolverContext| {
        let resolve = resolve.clone();
        FieldFuture::new(async move {
            let parent = ctx.parent_value.try_downcast_ref::<T>()?;
            let items: Vec<FieldValue> = resolve(parent)
                .into_iter()
                .map(FieldValue::owned_any)
                .collect();
            Ok(Some(FieldValue::list(items)))
        })
    })
}

/// What the `*_name` functions answer for a value of a
/// `#[non_exhaustive]` `skilj-core` enum this build doesn't know - only
/// possible when `skilj-core` is a newer patch release than this crate
/// (docs/architecture.md §219). It is no GraphQL enum's item, so an
/// enum-typed field serving it fails with a field error instead of a
/// wrong value; a `kind: String` field shows it as is.
pub const UNSUPPORTED_VALUE: &str = "UNSUPPORTED";

/// A timestamp as this schema has always rendered it: RFC 3339 with a
/// `+00:00` offset (docs/architecture.md §254).
pub(crate) fn rfc3339(t: jiff::Timestamp) -> String {
    skilj_core::wire_time::rfc3339(t)
}

fn optional_timestamp(t: Option<jiff::Timestamp>) -> Value {
    match t {
        Some(t) => Value::from(rfc3339(t)),
        None => Value::Null,
    }
}

/// `status`'s value in GraphQL's `enum RoleStatus`;
/// [`UNSUPPORTED_VALUE`] for a variant this surface predates.
pub fn role_status_name(status: RoleStatus) -> &'static str {
    match status {
        RoleStatus::Active => "ACTIVE",
        RoleStatus::Revoked => "REVOKED",
        _ => UNSUPPORTED_VALUE,
    }
}

/// `level`'s value in GraphQL's `enum AccessLevel`;
/// [`UNSUPPORTED_VALUE`] for a variant this surface predates.
pub fn access_level_name(level: AccessLevel) -> &'static str {
    match level {
        AccessLevel::Read => "READ",
        AccessLevel::Write => "WRITE",
        AccessLevel::Admin => "ADMIN",
        _ => UNSUPPORTED_VALUE,
    }
}

/// `status`'s value in GraphQL's `enum BoundedContextStatus`;
/// [`UNSUPPORTED_VALUE`] for a variant this surface predates.
pub fn bounded_context_status_name(status: BoundedContextStatus) -> &'static str {
    match status {
        BoundedContextStatus::Active => "ACTIVE",
        BoundedContextStatus::Archived => "ARCHIVED",
        _ => UNSUPPORTED_VALUE,
    }
}

/// `enum RoleStatus`. `parse_role_status`/etc. below have no counterpart
/// yet - Phase 1 never takes a status as a mutation argument, only ever
/// returns one.
pub fn role_status_enum(n: &Naming) -> async_graphql::dynamic::Enum {
    async_graphql::dynamic::Enum::new(n.ty("RoleStatus"))
        .item("ACTIVE")
        .item("REVOKED")
}

/// `enum AccessLevel`.
pub fn access_level_enum(n: &Naming) -> async_graphql::dynamic::Enum {
    async_graphql::dynamic::Enum::new(n.ty("AccessLevel"))
        .item("READ")
        .item("WRITE")
        .item("ADMIN")
}

/// `enum BoundedContextStatus`.
pub fn bounded_context_status_enum(n: &Naming) -> async_graphql::dynamic::Enum {
    async_graphql::dynamic::Enum::new(n.ty("BoundedContextStatus"))
        .item("ACTIVE")
        .item("ARCHIVED")
}

/// `enum MissedOccurrencePolicy` - `registerEventType`'s own
/// `missedOccurrencePolicy` argument type, and `EventType.
/// missedOccurrencePolicy`'s own output type below. See
/// `resolvers::parse_missed_occurrence_policy` for the input-side
/// mapping and `missed_occurrence_policy_name` for the output-side one.
pub fn missed_occurrence_policy_enum(n: &Naming) -> async_graphql::dynamic::Enum {
    async_graphql::dynamic::Enum::new(n.ty("MissedOccurrencePolicy"))
        .item("SKIP")
        .item("FIRE_ONCE")
        .item("REPLAY_BACKLOG")
}

/// `policy`'s value in GraphQL's `enum MissedOccurrencePolicy`;
/// [`UNSUPPORTED_VALUE`] for a variant this surface predates.
pub fn missed_occurrence_policy_name(policy: MissedOccurrencePolicy) -> &'static str {
    match policy {
        MissedOccurrencePolicy::Skip => "SKIP",
        MissedOccurrencePolicy::FireOnce => "FIRE_ONCE",
        MissedOccurrencePolicy::ReplayBacklog => "REPLAY_BACKLOG",
        _ => UNSUPPORTED_VALUE,
    }
}

/// `enum EventReadStartPosition` - `createEventReadToken`'s own
/// `startFrom` argument type, and `EventReadToken.startFrom`'s own
/// output type below (docs/architecture.md's own write-up of this
/// pass). See `resolvers::parse_event_read_start_position` for the
/// input-side mapping and `event_read_start_position_name` for the
/// output-side one.
pub fn event_read_start_position_enum(n: &Naming) -> Enum {
    Enum::new(n.ty("EventReadStartPosition"))
        .item("BEGINNING")
        .item("LATEST")
        .item("AT_SEQUENCE")
        .item("AT_TIME")
}

/// `position`'s value in GraphQL's `enum EventReadStartPosition`;
/// [`UNSUPPORTED_VALUE`] for a variant this surface predates.
pub fn event_read_start_position_name(position: EventReadStartPosition) -> &'static str {
    match position {
        EventReadStartPosition::Beginning => "BEGINNING",
        EventReadStartPosition::Latest => "LATEST",
        EventReadStartPosition::AtSequence => "AT_SEQUENCE",
        EventReadStartPosition::AtTime => "AT_TIME",
        _ => UNSUPPORTED_VALUE,
    }
}

/// `entity Role`, minus the relationship projection `access_mappings`
/// (resolved separately, per surface, the same "caller resolves it, not
/// a stored field" treatment every relationship projection gets
/// elsewhere in this codebase).
pub fn role_object(n: &Naming) -> Object {
    gql_object!(Role => n.ty("Role") {
        scalar "id": TypeRef::named_nn(TypeRef::ID) => |r| Value::from(r.id.clone()),
        scalar "externalSubject": TypeRef::named_nn(TypeRef::STRING) => |r| Value::from(r.external_subject.clone()),
        scalar "name": TypeRef::named_nn(TypeRef::STRING) => |r| Value::from(r.name.clone()),
        scalar "superadmin": TypeRef::named_nn(TypeRef::BOOLEAN) => |r| Value::from(r.superadmin),
        scalar "status": TypeRef::named_nn(n.ty("RoleStatus")) => |r| Value::from(role_status_name(r.status)),
        scalar "createdAt": TypeRef::named_nn(TypeRef::STRING) => |r| Value::from(rfc3339(r.created_at)),
        scalar "revokedAt": TypeRef::named(TypeRef::STRING) => |r| optional_timestamp(r.revoked_at),
        scalar "identitySubjectKey": TypeRef::named(TypeRef::STRING) => |r| r.identity_subject_key.clone().map(Value::from).unwrap_or(Value::Null),
    })
}

/// `createSuperadmin`'s own deliberately narrow return type -
/// `NoCredentialIssued` (`surface SuperadminBootstrap`): "hands back only
/// the created Role's own id, name and external_subject". A dedicated
/// type rather than reusing `Role` so that guarantee is structural, not
/// a convention a resolver could accidentally violate by returning more.
pub fn created_superadmin_object(n: &Naming) -> Object {
    gql_object!(Role => n.ty("CreatedSuperadmin") {
        scalar "id": TypeRef::named_nn(TypeRef::ID) => |r| Value::from(r.id.clone()),
        scalar "name": TypeRef::named_nn(TypeRef::STRING) => |r| Value::from(r.name.clone()),
        scalar "externalSubject": TypeRef::named_nn(TypeRef::STRING) => |r| Value::from(r.external_subject.clone()),
    })
}

/// `entity RoleAccessMapping`, minus `bounded_context` - every place
/// this object appears it's already nested under the bounded context it
/// belongs to (see `surface BoundedContextDirectory`'s own `exposes`
/// list, which never repeats it either).
pub fn role_access_mapping_object(n: &Naming) -> Object {
    gql_object!(RoleAccessMapping => n.ty("RoleAccessMapping") {
        object "role": TypeRef::named_nn(n.ty("Role")) => |m| Some(m.role.clone()),
        scalar "level": TypeRef::named_nn(n.ty("AccessLevel")) => |m| Value::from(access_level_name(m.level)),
        scalar "canReadSensitive": TypeRef::named_nn(TypeRef::BOOLEAN) => |m| Value::from(m.can_read_sensitive),
        scalar "scope": TypeRef::named(TypeRef::STRING) => |m| optional_string(m.scope.clone()),
        scalar "capabilities": TypeRef::named_nn_list_nn(TypeRef::STRING) => |m| string_list(m.capabilities.iter().cloned()),
        scalar "delegable": TypeRef::named_nn_list_nn(TypeRef::STRING) => |m| string_list(m.delegable.iter().cloned()),
        scalar "status": TypeRef::named_nn(n.ty("RoleStatus")) => |m| Value::from(role_status_name(m.status)),
    })
}

fn string_list(items: impl IntoIterator<Item = String>) -> Value {
    Value::List(items.into_iter().map(Value::from).collect())
}

/// One grant as a context admin sees it in `surface CapabilityDelegation`
/// (`RoleAccessMapping.capabilities`/`delegable` themselves are on
/// `RoleAccessMapping`).
pub fn capability_grant_object(n: &Naming) -> Object {
    gql_object!(DelegationGrant => n.ty("CapabilityGrant") {
        scalar "roleId": TypeRef::named_nn(TypeRef::ID) => |g| Value::from(g.role_id.clone()),
        scalar "roleName": TypeRef::named_nn(TypeRef::STRING) => |g| Value::from(g.role_name.clone()),
        scalar "capabilities": TypeRef::named_nn_list_nn(TypeRef::STRING) => |g| string_list(g.capabilities.iter().cloned()),
    })
}

/// `surface CapabilityDelegation`.
pub fn capability_delegation_object(n: &Naming) -> Object {
    gql_object!(CapabilityDelegation => n.ty("CapabilityDelegation") {
        scalar "delegable": TypeRef::named_nn_list_nn(TypeRef::STRING) => |d| string_list(d.delegable.iter().cloned()),
        list "grants": TypeRef::named_nn_list_nn(n.ty("CapabilityGrant")) => |d| d.grants.clone(),
    })
}

/// `surface CapabilityOverview`: per bounded context, what is required
/// and held, and the two differences - the lists to read for a typo.
pub fn capability_overview_entry_object(n: &Naming) -> Object {
    gql_object!(CapabilityOverviewEntry => n.ty("CapabilityOverviewEntry") {
        scalar "boundedContext": TypeRef::named_nn(TypeRef::STRING) => |e| Value::from(e.bounded_context.clone()),
        scalar "required": TypeRef::named_nn_list_nn(TypeRef::STRING) => |e| string_list(e.required.iter().cloned()),
        scalar "held": TypeRef::named_nn_list_nn(TypeRef::STRING) => |e| string_list(e.held.iter().cloned()),
        scalar "requiredButNotHeld": TypeRef::named_nn_list_nn(TypeRef::STRING) => |e| string_list(e.required.difference(&e.held).cloned()),
        scalar "heldButNotRequired": TypeRef::named_nn_list_nn(TypeRef::STRING) => |e| string_list(e.held.difference(&e.required).cloned()),
        list "projections": TypeRef::named_nn_list_nn(n.ty("Projection")) => |e| e.projections.clone(),
    })
}

/// `rule CapabilityHistory`'s answer: what one grant held at a past
/// instant (`known: false` when the trail had not begun by then).
pub fn capability_history_object(n: &Naming) -> Object {
    gql_object!(skilj_core::access_trail::AccessHistory => n.ty("CapabilityHistory") {
        scalar "known": TypeRef::named_nn(TypeRef::BOOLEAN) => |h| Value::from(h.known),
        scalar "held": TypeRef::named_nn(TypeRef::BOOLEAN) => |h| Value::from(h.held),
        scalar "level": TypeRef::named(TypeRef::STRING) => |h| optional_string(h.level.clone()),
        scalar "canReadSensitive": TypeRef::named_nn(TypeRef::BOOLEAN) => |h| Value::from(h.can_read_sensitive),
        scalar "scope": TypeRef::named(TypeRef::STRING) => |h| optional_string(h.scope.clone()),
        scalar "capabilities": TypeRef::named_nn_list_nn(TypeRef::STRING) => |h| string_list(h.capabilities.iter().cloned()),
        scalar "delegable": TypeRef::named_nn_list_nn(TypeRef::STRING) => |h| string_list(h.delegable.iter().cloned()),
    })
}

/// One encryption master key and the bounded contexts using it
/// (docs/architecture.md §230).
pub struct MasterKeyOverview {
    /// The key's state.
    pub state: skilj_core::db::MasterKeyState,
    /// The bounded contexts whose new data keys it wraps.
    pub bounded_contexts: Vec<String>,
}

/// An encryption master key - the default key or a bounded context's own -
/// and where its rotation stands (docs/architecture.md §230). Names the
/// provider and versions, never a key.
pub fn master_key_object(n: &Naming) -> Object {
    gql_object!(MasterKeyOverview => n.ty("MasterKey") {
        scalar "provider": TypeRef::named_nn(TypeRef::STRING) => |k| Value::from(k.state.provider.clone()),
        scalar "key": TypeRef::named(TypeRef::STRING) => |k| optional_string(k.state.key.clone()),
        scalar "version": TypeRef::named_nn(TypeRef::INT) => |k| Value::from(k.state.version),
        scalar "rotatedAt": TypeRef::named_nn(TypeRef::STRING) => |k| Value::from(rfc3339(k.state.rotated_at)),
        scalar "rewrapPending": TypeRef::named_nn(TypeRef::BOOLEAN) => |k| Value::from(k.state.rewrapped_at.is_none()),
        scalar "rewrappedAt": TypeRef::named(TypeRef::STRING) => |k| optional_timestamp(k.state.rewrapped_at),
        scalar "retireImmediately": TypeRef::named_nn(TypeRef::BOOLEAN) => |k| Value::from(k.state.retire_immediately),
        scalar "retiredBelow": TypeRef::named_nn(TypeRef::INT) => |k| Value::from(k.state.retired_below),
        scalar "createdBySkilj": TypeRef::named_nn(TypeRef::BOOLEAN) => |k| Value::from(k.state.created_by_skilj),
        scalar "deleteAfter": TypeRef::named(TypeRef::STRING) => |k| optional_timestamp(k.state.delete_after),
        scalar "boundedContexts": TypeRef::named_nn_list_nn(TypeRef::STRING) => |k| string_list(k.bounded_contexts.iter().cloned()),
    })
}

/// `BlobField` (docs/architecture.md §239).
pub fn blob_field_object(n: &Naming) -> Object {
    gql_object!(skilj_core::blob::BlobField => n.ty("BlobField") {
        scalar "field": TypeRef::named_nn(TypeRef::STRING) => |f| Value::from(f.field.clone()),
        scalar "subjectKey": TypeRef::named(TypeRef::STRING) => |f| f.subject_key.clone().map_or(Value::Null, Value::from),
        scalar "subjectField": TypeRef::named(TypeRef::STRING) => |f| f.subject_field.clone().map_or(Value::Null, Value::from),
    })
}

/// One reference a rendered payload shows - redaction has already run, so
/// a private blob field the reader isn't entitled to isn't here.
#[derive(Clone)]
pub struct BlobReference {
    /// The payload field holding it.
    pub field: String,
    /// The reference.
    pub reference: skilj_core::blob::BlobRef,
}

/// The well-formed references in a rendered payload.
pub fn blob_references(payload: &str) -> Vec<BlobReference> {
    skilj_core::blob::find_blob_refs(payload)
        .unwrap_or_default()
        .into_iter()
        .filter_map(|found| {
            found.reference.ok().map(|reference| BlobReference {
                field: found.field,
                reference,
            })
        })
        .collect()
}

/// `BlobReference`: what a payload says about a blob. Its bytes are at
/// `GET /v1/blobs/{boundedContext}/{id}`; GraphQL carries no bytes.
pub fn blob_reference_object(n: &Naming) -> Object {
    gql_object!(BlobReference => n.ty("BlobReference") {
        scalar "field": TypeRef::named_nn(TypeRef::STRING) => |b| Value::from(b.field.clone()),
        scalar "id": TypeRef::named_nn(TypeRef::STRING) => |b| Value::from(b.reference.id.clone()),
        scalar "sha256": TypeRef::named_nn(TypeRef::STRING) => |b| Value::from(b.reference.sha256.clone()),
        scalar "size": TypeRef::named_nn(TypeRef::STRING) => |b| Value::from(b.reference.size.to_string()),
        scalar "mediaType": TypeRef::named_nn(TypeRef::STRING) => |b| Value::from(b.reference.media_type.clone()),
    })
}

/// `BlobFieldInput`, the argument of the registration mutations.
pub fn blob_field_input(n: &Naming) -> InputObject {
    InputObject::new(n.ty("BlobFieldInput"))
        .field(InputValue::new("field", TypeRef::named_nn(TypeRef::STRING)))
        .field(InputValue::new(
            "subjectKey",
            TypeRef::named(TypeRef::STRING),
        ))
        .field(InputValue::new(
            "subjectField",
            TypeRef::named(TypeRef::STRING),
        ))
}

/// A bounded context's payload limits (issue #132, docs/architecture.md
/// §238): the ones its writes are checked against, and the override a
/// superadmin stored, if any.
pub struct PayloadLimitsOverview {
    /// The bounded context.
    pub bounded_context: String,
    /// The builder's limits with the override applied.
    pub effective: skilj_core::payload_limits::PayloadLimits,
    /// The override, as stored.
    pub stored: skilj_core::db::PayloadLimitsOverride,
}

/// A byte count as a GraphQL `Int` - a 32-bit signed integer by the
/// spec, so a count past it (a limit of 2 GiB or more, which no payload
/// can usefully reach) reads as its maximum.
fn bytes_value(bytes: i64) -> Value {
    Value::from(i32::try_from(bytes).unwrap_or(i32::MAX))
}

fn optional_bytes(bytes: Option<i64>) -> Value {
    bytes.map_or(Value::Null, bytes_value)
}

/// `PayloadLimitsOverview` - `setPayloadLimits`' answer.
pub fn payload_limits_object(n: &Naming) -> Object {
    gql_object!(PayloadLimitsOverview => n.ty("PayloadLimits") {
        scalar "boundedContext": TypeRef::named_nn(TypeRef::STRING) => |l| Value::from(l.bounded_context.clone()),
        scalar "maxPayloadBytes": TypeRef::named_nn(TypeRef::INT) => |l| bytes_value(i64::try_from(l.effective.max_payload_bytes).unwrap_or(i64::MAX)),
        scalar "warnPayloadBytes": TypeRef::named(TypeRef::INT) => |l| optional_bytes(l.effective.warn_payload_bytes.map(|w| i64::try_from(w).unwrap_or(i64::MAX))),
        scalar "maxPayloadBytesOverride": TypeRef::named(TypeRef::INT) => |l| optional_bytes(l.stored.max_payload_bytes),
        scalar "warnPayloadBytesOverride": TypeRef::named(TypeRef::INT) => |l| optional_bytes(l.stored.warn_payload_bytes),
    })
}

/// `entity ContextCreator`. `kind` stands in for the Rust sum type's own
/// variant tag (the same "the enum variant tag is the field" treatment
/// the Rust side already gives it - see `ContextCreator`'s own doc
/// comment); `role` is present only for `SUPERADMIN`. A creator this
/// build predates reads `kind: UNSUPPORTED` with a null `role`: an object
/// field can't carry an error (docs/architecture.md §219), so `kind` is
/// where a client sees it.
pub fn context_creator_object(n: &Naming) -> Object {
    gql_object!(ContextCreator => n.ty("ContextCreator") {
        scalar "kind": TypeRef::named_nn(TypeRef::STRING) => |c| {
            Value::from(match c {
                ContextCreator::SuperadminCreator { .. } => "SUPERADMIN",
                ContextCreator::SystemCreator => "SYSTEM",
                _ => UNSUPPORTED_VALUE,
            })
        },
        object "role": TypeRef::named(n.ty("Role")) => |c| match c {
            ContextCreator::SuperadminCreator { role } => Some(role.clone()),
            ContextCreator::SystemCreator => None,
            _ => None,
        },
    })
}

/// `BoundedContext` plus its own currently-active `RoleAccessMapping`s -
/// built once, up front, by every resolver that returns a
/// `BoundedContext` (see `resolvers::load_bounded_context_with_mappings`),
/// since `BoundedContext` itself carries no such relationship as a
/// stored field (the same "caller resolves it" treatment every
/// relationship projection gets elsewhere in this codebase).
pub struct BoundedContextWithMappings {
    /// The bounded context itself.
    pub context: BoundedContext,
    /// Its currently active access mappings.
    pub access_mappings: Vec<RoleAccessMapping>,
}

/// `entity BoundedContext`, plus the `access_mappings` relationship
/// `surface BoundedContextDirectory`'s own `exposes` list asks for.
pub fn bounded_context_object(n: &Naming) -> Object {
    gql_object!(BoundedContextWithMappings => n.ty("BoundedContext") {
        scalar "name": TypeRef::named_nn(TypeRef::STRING) => |bc| Value::from(bc.context.name.clone()),
        scalar "status": TypeRef::named_nn(n.ty("BoundedContextStatus")) => |bc| {
            Value::from(bounded_context_status_name(bc.context.status))
        },
        scalar "createdAt": TypeRef::named_nn(TypeRef::STRING) => |bc| Value::from(rfc3339(bc.context.created_at)),
        object "createdBy": TypeRef::named_nn(n.ty("ContextCreator")) => |bc| Some(bc.context.created_by.clone()),
        list "accessMappings": TypeRef::named_nn_list_nn(n.ty("RoleAccessMapping")) => |bc| bc.access_mappings.clone(),
    })
}

// ---------------------------------------------------------------------
// Phase 2 additions: TypeRegistration, EventTypeAdminOperations,
// CommandTypeAdminOperations, TokenRevocation.
// ---------------------------------------------------------------------

/// `status`'s value in GraphQL's `enum AccessTokenStatus`;
/// [`UNSUPPORTED_VALUE`] for a variant this surface predates.
pub fn access_token_status_name(status: TokenStatus) -> &'static str {
    match status {
        TokenStatus::Active => "ACTIVE",
        TokenStatus::Revoked => "REVOKED",
        _ => UNSUPPORTED_VALUE,
    }
}

/// `enum AccessTokenStatus`.
pub fn access_token_status_enum(n: &Naming) -> Enum {
    Enum::new(n.ty("AccessTokenStatus"))
        .item("ACTIVE")
        .item("REVOKED")
}

/// `status`'s value in GraphQL's `enum ProjectionRebuildStatus`;
/// [`UNSUPPORTED_VALUE`] for a variant this surface predates.
pub fn projection_rebuild_status_name(status: ProjectionRebuildStatus) -> &'static str {
    match status {
        ProjectionRebuildStatus::Pending => "PENDING",
        ProjectionRebuildStatus::Building => "BUILDING",
        _ => UNSUPPORTED_VALUE,
    }
}

/// `enum ProjectionRebuildStatus`.
pub fn projection_rebuild_status_enum(n: &Naming) -> Enum {
    Enum::new(n.ty("ProjectionRebuildStatus"))
        .item("PENDING")
        .item("BUILDING")
}

/// `value TagMapping`. `TagMappingInput` (used by
/// `registerEventType`/`registerCommandType`'s own arguments) mirrors it
/// field-for-field, plain scalars only - no bridge needed between the two
/// beyond `resolvers::type_registration`'s own parsing. `blind`
/// (docs/architecture.md §205) is optional on input, false when left out.
pub fn tag_mapping_object(n: &Naming) -> Object {
    gql_object!(TagMapping => n.ty("TagMapping") {
        scalar "key": TypeRef::named_nn(TypeRef::STRING) => |t| Value::from(t.key.clone()),
        scalar "field": TypeRef::named_nn(TypeRef::STRING) => |t| Value::from(t.field.clone()),
        scalar "blind": TypeRef::named_nn(TypeRef::BOOLEAN) => |t| Value::from(t.blind),
    })
}

/// `type UsedTag`.
pub fn used_tag_object(n: &Naming) -> Object {
    gql_object!(Tag => n.ty("UsedTag") {
        scalar "key": TypeRef::named_nn(TypeRef::STRING) => |t| Value::from(t.key.clone()),
        scalar "value": TypeRef::named(TypeRef::STRING) => |t| optional_string(t.value.clone()),
    })
}

/// `input TagMappingInput`.
pub fn tag_mapping_input(n: &Naming) -> InputObject {
    InputObject::new(n.ty("TagMappingInput"))
        .field(InputValue::new("key", TypeRef::named_nn(TypeRef::STRING)))
        .field(InputValue::new("field", TypeRef::named_nn(TypeRef::STRING)))
        .field(InputValue::new("blind", TypeRef::named(TypeRef::BOOLEAN)))
}

/// `value SensitiveField`. See `tag_mapping_object`'s own doc comment -
/// same input/output split.
pub fn sensitive_field_object(n: &Naming) -> Object {
    gql_object!(SensitiveField => n.ty("SensitiveField") {
        scalar "field": TypeRef::named_nn(TypeRef::STRING) => |s| Value::from(s.field.clone()),
        scalar "subjectKey": TypeRef::named_nn(TypeRef::STRING) => |s| Value::from(s.subject_key.clone()),
        scalar "subjectField": TypeRef::named_nn(TypeRef::STRING) => |s| Value::from(s.subject_field.clone()),
    })
}

/// `input SensitiveFieldInput`.
pub fn sensitive_field_input(n: &Naming) -> InputObject {
    InputObject::new(n.ty("SensitiveFieldInput"))
        .field(InputValue::new("field", TypeRef::named_nn(TypeRef::STRING)))
        .field(InputValue::new(
            "subjectKey",
            TypeRef::named_nn(TypeRef::STRING),
        ))
        .field(InputValue::new(
            "subjectField",
            TypeRef::named_nn(TypeRef::STRING),
        ))
}

/// `enum PrivateFieldKind`.
pub fn private_field_kind_enum(n: &Naming) -> Enum {
    Enum::new(n.ty("PrivateFieldKind"))
        .item("OWN")
        .item("CAPABILITY")
        .item("ADDRESSED")
}

fn private_field_kind_name(kind: PrivateFieldKind) -> &'static str {
    match kind {
        PrivateFieldKind::Own => "OWN",
        PrivateFieldKind::Capability => "CAPABILITY",
        PrivateFieldKind::Addressed => "ADDRESSED",
        _ => UNSUPPORTED_VALUE,
    }
}

/// `value PrivateField`. See `tag_mapping_object`'s own doc comment -
/// same input/output split.
pub fn private_field_object(n: &Naming) -> Object {
    gql_object!(PrivateField => n.ty("PrivateField") {
        scalar "field": TypeRef::named_nn(TypeRef::STRING) => |p| Value::from(p.field.clone()),
        scalar "kind": TypeRef::named_nn(n.ty("PrivateFieldKind")) => |p| Value::from(private_field_kind_name(p.kind)),
        scalar "capability": TypeRef::named(TypeRef::STRING) => |p| optional_string(p.capability.clone()),
        scalar "addresseeField": TypeRef::named(TypeRef::STRING) => |p| optional_string(p.addressee_field.clone()),
    })
}

/// `input PrivateFieldInput`.
pub fn private_field_input(n: &Naming) -> InputObject {
    InputObject::new(n.ty("PrivateFieldInput"))
        .field(InputValue::new("field", TypeRef::named_nn(TypeRef::STRING)))
        .field(InputValue::new(
            "kind",
            TypeRef::named_nn(n.ty("PrivateFieldKind")),
        ))
        .field(InputValue::new(
            "capability",
            TypeRef::named(TypeRef::STRING),
        ))
        .field(InputValue::new(
            "addresseeField",
            TypeRef::named(TypeRef::STRING),
        ))
}

/// `entity PrivateFieldGrant`, minus `boundedContext` - the same "already
/// nested under the context it belongs to" omission
/// `role_access_mapping_object` makes. `eventSequence`/`commandId` are
/// this crate's own wire names for the Rust-side `event_sequence`/
/// `command_id` identity fields - see `access_control::PrivateFieldGrant`'s
/// own doc comment for why those stand in for the spec's `event: Event?`/
/// `command: Command?`.
pub fn private_field_grant_object(n: &Naming) -> Object {
    gql_object!(PrivateFieldGrant => n.ty("PrivateFieldGrant") {
        scalar "id": TypeRef::named_nn(TypeRef::ID) => |g| Value::from(g.id.clone()),
        object "grantor": TypeRef::named_nn(n.ty("Role")) => |g| Some(g.grantor.clone()),
        object "grantee": TypeRef::named_nn(n.ty("Role")) => |g| Some(g.grantee.clone()),
        scalar "eventSequence": TypeRef::named(TypeRef::INT) => |g| match g.event_sequence {
            Some(seq) => Value::from(seq),
            None => Value::Null,
        },
        scalar "commandId": TypeRef::named(TypeRef::ID) => |g| optional_string(g.command_id.clone()),
        scalar "field": TypeRef::named(TypeRef::STRING) => |g| optional_string(g.field.clone()),
        scalar "status": TypeRef::named_nn(n.ty("AccessTokenStatus")) => |g| Value::from(access_token_status_name(g.status)),
        scalar "createdAt": TypeRef::named_nn(TypeRef::STRING) => |g| Value::from(rfc3339(g.created_at)),
        scalar "revokedAt": TypeRef::named(TypeRef::STRING) => |g| optional_timestamp(g.revoked_at),
    })
}

/// `entity EventType`, minus the relationship projections
/// (`*_tokens`) - the same "caller resolves it, not a stored field"
/// treatment every relationship projection gets elsewhere in this
/// codebase.
pub fn event_type_object(n: &Naming) -> Object {
    gql_object!(EventType => n.ty("EventType") {
        scalar "name": TypeRef::named_nn(TypeRef::STRING) => |et| Value::from(et.name.clone()),
        scalar "schema": TypeRef::named_nn(TypeRef::STRING) => |et| Value::from(et.schema.clone()),
        scalar "schemaVersion": TypeRef::named_nn(TypeRef::INT) => |et| Value::from(et.schema_version),
        list "tagMappings": TypeRef::named_nn_list_nn(n.ty("TagMapping")) => |et| et.tag_mappings.clone(),
        scalar "ownerTagKey": TypeRef::named(TypeRef::STRING) => |et| optional_string(et.owner_tag_key.clone()),
        list "sensitiveFields": TypeRef::named_nn_list_nn(n.ty("SensitiveField")) => |et| et.sensitive_fields.clone(),
        list "blobFields": TypeRef::named_nn_list_nn(n.ty("BlobField")) => |et| et.blob_fields.clone(),
        scalar "externalCreationAllowed": TypeRef::named_nn(TypeRef::BOOLEAN) => |et| Value::from(et.external_creation_allowed),
        scalar "directCreationAllowed": TypeRef::named_nn(TypeRef::BOOLEAN) => |et| Value::from(et.direct_creation_allowed),
        scalar "systemTriggeredAllowed": TypeRef::named_nn(TypeRef::BOOLEAN) => |et| Value::from(et.system_triggered_allowed),
        scalar "systemTriggeredSchedule": TypeRef::named(TypeRef::STRING) => |et| match &et.system_triggered_schedule {
            Some(s) => Value::from(s.clone()),
            None => Value::Null,
        },
        scalar "missedOccurrencePolicy": TypeRef::named(n.ty("MissedOccurrencePolicy")) => |et| match et.missed_occurrence_policy {
            Some(policy) => Value::from(missed_occurrence_policy_name(policy)),
            None => Value::Null,
        },
        scalar "schedulePosition": TypeRef::named(TypeRef::STRING) => |et| optional_timestamp(et.schedule_position),
        scalar "lastFiredAt": TypeRef::named(TypeRef::STRING) => |et| optional_timestamp(et.last_fired_at),
        scalar "eventReadAllowed": TypeRef::named_nn(TypeRef::BOOLEAN) => |et| Value::from(et.event_read_allowed),
        list "privateFields": TypeRef::named_nn_list_nn(n.ty("PrivateField")) => |et| et.private_fields.clone(),
    })
}

/// `CommandType.approvalPolicy` (issue #98): present when the
/// type requires approval. `requiresApproval`/`approvalPolicy` are
/// resolved from `command_approval_policies`, since the loaded
/// `CommandType` row itself deliberately carries no approval fields.
pub fn command_approval_policy_object(n: &Naming) -> Object {
    gql_object!(CommandApprovalPolicy => n.ty("CommandApprovalPolicy") {
        scalar "approverRole": TypeRef::named(TypeRef::STRING) => |p| optional_string(p.approver_role.clone()),
        scalar "deadlineSeconds": TypeRef::named(TypeRef::INT) => |p| p.deadline_seconds.map(Value::from).unwrap_or(Value::Null),
        scalar "allowsSelfApproval": TypeRef::named_nn(TypeRef::BOOLEAN) => |p| Value::from(p.allow_self_approval),
    })
}

/// `entity CommandType`, same treatment as `event_type_object` above.
pub fn command_type_object(n: &Naming) -> Object {
    gql_object!(CommandType => n.ty("CommandType") {
        scalar "name": TypeRef::named_nn(TypeRef::STRING) => |ct| Value::from(ct.name.clone()),
        scalar "schema": TypeRef::named_nn(TypeRef::STRING) => |ct| Value::from(ct.schema.clone()),
        scalar "schemaVersion": TypeRef::named_nn(TypeRef::INT) => |ct| Value::from(ct.schema_version),
        list "tagMappings": TypeRef::named_nn_list_nn(n.ty("TagMapping")) => |ct| ct.tag_mappings.clone(),
        scalar "ownerTagKey": TypeRef::named(TypeRef::STRING) => |ct| optional_string(ct.owner_tag_key.clone()),
        list "sensitiveFields": TypeRef::named_nn_list_nn(n.ty("SensitiveField")) => |ct| ct.sensitive_fields.clone(),
        list "blobFields": TypeRef::named_nn_list_nn(n.ty("BlobField")) => |ct| ct.blob_fields.clone(),
        scalar "restTriggerAllowed": TypeRef::named_nn(TypeRef::BOOLEAN) => |ct| Value::from(ct.rest_trigger_allowed),
        list "privateFields": TypeRef::named_nn_list_nn(n.ty("PrivateField")) => |ct| ct.private_fields.clone(),
    })
    .field(command_type_consistency_query_field(n))
    .field(command_type_requires_approval_field())
    .field(command_type_approval_policy_field(n))
}

fn command_type_requires_approval_field() -> Field {
    Field::new(
        "requiresApproval",
        TypeRef::named_nn(TypeRef::BOOLEAN),
        |ctx: ResolverContext| {
            FieldFuture::new(async move {
                let command_type = ctx.parent_value.try_downcast_ref::<CommandType>()?;
                let state = ctx.data::<crate::GraphqlState>()?;
                let policy = skilj_core::db::get_command_approval_policy(
                    &state.pool,
                    &command_type.bounded_context.name,
                    &command_type.name,
                )
                .await
                .map_err(crate::error::to_graphql_error)?;
                Ok(Some(FieldValue::value(Value::from(policy.is_some()))))
            })
        },
    )
}

fn command_type_approval_policy_field(n: &Naming) -> Field {
    Field::new(
        "approvalPolicy",
        TypeRef::named(n.ty("CommandApprovalPolicy")),
        |ctx: ResolverContext| {
            FieldFuture::new(async move {
                let command_type = ctx.parent_value.try_downcast_ref::<CommandType>()?;
                let state = ctx.data::<crate::GraphqlState>()?;
                let policy = skilj_core::db::get_command_approval_policy(
                    &state.pool,
                    &command_type.bounded_context.name,
                    &command_type.name,
                )
                .await
                .map_err(crate::error::to_graphql_error)?;
                Ok(policy.map(FieldValue::owned_any))
            })
        },
    )
}

/// `CommandType.consistencyQuery` (docs/architecture.md §198): the query
/// as the answering instance has the command type compiled - it isn't
/// registered, so it comes from the dispatcher, not the loaded row.
/// Empty when the command type declares none, or this instance doesn't
/// deploy it.
fn command_type_consistency_query_field(n: &Naming) -> Field {
    Field::new(
        "consistencyQuery",
        TypeRef::named_nn_list_nn(n.ty("QueryItemMapping")),
        |ctx: ResolverContext| {
            FieldFuture::new(async move {
                let command_type = ctx.parent_value.try_downcast_ref::<CommandType>()?;
                let state = ctx.data::<crate::GraphqlState>()?;
                let query = state
                    .dispatcher
                    .consistency_query(&command_type.bounded_context.name, &command_type.name)
                    .unwrap_or_default();
                Ok(Some(FieldValue::list(
                    query.into_iter().map(FieldValue::owned_any),
                )))
            })
        },
    )
}

/// `value QueryItemMapping`: one item of a command type's consistency
/// query. `latest` is null for every match, else how many of the newest.
/// An item naming neither event types nor tag mappings is
/// `QueryItemMapping::nothing()`, alone in its query: the command needs no
/// history (docs/architecture.md §201). `snapshot` names the snapshot a
/// snapshot item reads the state of (§202), null for other items.
pub fn query_item_mapping_object(n: &Naming) -> Object {
    Object::new(n.ty("QueryItemMapping"))
        .field(Field::new(
            "eventTypes",
            TypeRef::named_nn_list_nn(TypeRef::STRING),
            |ctx: ResolverContext| {
                FieldFuture::new(async move {
                    let item = ctx.parent_value.try_downcast_ref::<QueryItemMapping>()?;
                    Ok(Some(FieldValue::list(
                        item.event_types
                            .iter()
                            .map(|t| FieldValue::value(Value::from(t.clone()))),
                    )))
                })
            },
        ))
        .field(list_field(
            "tagMappings",
            TypeRef::named_nn_list_nn(n.ty("TagMapping")),
            |item: &QueryItemMapping| item.tag_mappings.clone(),
        ))
        .field(scalar_field(
            "latest",
            TypeRef::named(TypeRef::INT),
            |item: &QueryItemMapping| match item.latest {
                Some(count) => Value::from(count),
                None => Value::Null,
            },
        ))
        .field(scalar_field(
            "snapshot",
            TypeRef::named(TypeRef::STRING),
            |item: &QueryItemMapping| match &item.snapshot {
                Some(name) => Value::from(name.clone()),
                None => Value::Null,
            },
        ))
}

/// `entity ProjectionRebuild`.
pub fn projection_rebuild_object(n: &Naming) -> Object {
    gql_object!(ProjectionRebuild => n.ty("ProjectionRebuild") {
        scalar "schema": TypeRef::named_nn(TypeRef::STRING) => |r| Value::from(r.schema.clone()),
        scalar "schemaVersion": TypeRef::named_nn(TypeRef::INT) => |r| Value::from(r.schema_version),
        list "consumedEventTypes": TypeRef::named_nn_list_nn(n.ty("EventType")) => |r| r.consumed_event_types.clone(),
        scalar "sync": TypeRef::named_nn(TypeRef::BOOLEAN) => |r| Value::from(r.sync),
        scalar "caughtUpTo": TypeRef::named(TypeRef::INT) => |r| match r.caught_up_to {
            Some(seq) => Value::from(seq),
            None => Value::Null,
        },
        scalar "status": TypeRef::named_nn(n.ty("ProjectionRebuildStatus")) => |r| Value::from(projection_rebuild_status_name(r.status)),
    })
}

/// `entity Projection`. `pending_rebuild`/`building_rebuild` are two
/// nullable fields, not the spec's own `exposes: ... for rebuild in
/// projection.rebuilds` loop phrasing rendered as a `[ProjectionRebuild!]!`
/// list - invariant `UniqueRebuildPerProjectionAndStatus` caps
/// `rebuilds` at exactly one per status, never an open-ended set, so a
/// list would just be an unindexed, always-length-≤2 collection a caller
/// has to search for the row it actually wants. Two named fields say
/// which is which for free - the same "deliberately coarse on the wire
/// contract" simplification `TypeRegistration`'s own guidance already
/// sanctions elsewhere. (Previously a single `rebuild` field, on the
/// wrong assumption that `ProjectionRebuild` was keyed 1:1 by
/// `(bounded_context, projection_name)` - the drift audit's own finding
/// on `UniqueRebuildPerProjectionAndStatus`'s "the two coexisting is the
/// deliberate case" catching that a pending and a building rebuild can
/// be live at once, which the old single field had no way to show both
/// of.)
#[derive(Clone)]
pub struct ProjectionWithRebuild {
    /// The projection itself.
    pub projection: Projection,
    /// Its rebuild waiting to start, if any.
    pub pending_rebuild: Option<ProjectionRebuild>,
    /// Its rebuild in progress, if any.
    pub building_rebuild: Option<ProjectionRebuild>,
}

/// `type Projection`.
pub fn projection_object(n: &Naming) -> Object {
    gql_object!(ProjectionWithRebuild => n.ty("Projection") {
        scalar "name": TypeRef::named_nn(TypeRef::STRING) => |p| Value::from(p.projection.name.clone()),
        scalar "schema": TypeRef::named_nn(TypeRef::STRING) => |p| Value::from(p.projection.schema.clone()),
        scalar "schemaVersion": TypeRef::named_nn(TypeRef::INT) => |p| Value::from(p.projection.schema_version),
        list "consumedEventTypes": TypeRef::named_nn_list_nn(n.ty("EventType")) => |p| p.projection.consumed_event_types.clone(),
        scalar "sync": TypeRef::named_nn(TypeRef::BOOLEAN) => |p| Value::from(p.projection.sync),
        scalar "ownerTagKey": TypeRef::named(TypeRef::STRING) => |p| optional_string(p.projection.owner_tag_key.clone()),
        scalar "requiresCapability": TypeRef::named(TypeRef::STRING) => |p| optional_string(p.projection.requires_capability.clone()),
        scalar "caughtUpTo": TypeRef::named(TypeRef::INT) => |p| match p.projection.caught_up_to {
            Some(seq) => Value::from(seq),
            None => Value::Null,
        },
        object "pendingRebuild": TypeRef::named(n.ty("ProjectionRebuild")) => |p| p.pending_rebuild.clone(),
        object "buildingRebuild": TypeRef::named(n.ty("ProjectionRebuild")) => |p| p.building_rebuild.clone(),
    })
}

/// `RegisterProjection`'s own three-way outcome
/// (`event_store::ProjectionRegistration`'s `Created`/`RebuildStaged`/
/// `ReconciledTrivially`), made explicit on the wire rather than
/// collapsed - `outcome` names which of `projection`/`rebuild` is
/// populated (`Created`/`ReconciledTrivially` fill `projection`,
/// `RebuildStaged` fills `rebuild`; the other is always null).
pub struct ProjectionRegistrationResult {
    /// Which of the three outcomes it was, as the wire names it.
    pub outcome: &'static str,
    /// The projection, for `Created` and `ReconciledTrivially`.
    pub projection: Option<ProjectionWithRebuild>,
    /// The staged rebuild, for `RebuildStaged`.
    pub rebuild: Option<ProjectionRebuild>,
}

/// `type ProjectionRegistrationResult`.
pub fn projection_registration_result_object(n: &Naming) -> Object {
    gql_object!(ProjectionRegistrationResult => n.ty("ProjectionRegistrationResult") {
        scalar "outcome": TypeRef::named_nn(TypeRef::STRING) => |r| Value::from(r.outcome),
        object "projection": TypeRef::named(n.ty("Projection")) => |r| r.projection.clone(),
        object "rebuild": TypeRef::named(n.ty("ProjectionRebuild")) => |r| r.rebuild.clone(),
    })
}

/// issue #21 - see `skilj_core::db::ParkedDeliveryKind`'s own
/// doc comment for what each variant means and which other
/// `ParkedDelivery` fields it implies are populated.
pub fn parked_delivery_kind_name(kind: skilj_core::db::ParkedDeliveryKind) -> &'static str {
    match kind {
        skilj_core::db::ParkedDeliveryKind::CrossContextRoute => "CROSS_CONTEXT_ROUTE",
        skilj_core::db::ParkedDeliveryKind::ExternalEvent => "EXTERNAL_EVENT",
        skilj_core::db::ParkedDeliveryKind::CommandTrigger => "COMMAND_TRIGGER",
        skilj_core::db::ParkedDeliveryKind::Deadline => "DEADLINE",
        _ => UNSUPPORTED_VALUE,
    }
}

/// `enum ParkedDeliveryKind`.
pub fn parked_delivery_kind_enum(n: &Naming) -> Enum {
    Enum::new(n.ty("ParkedDeliveryKind"))
        .item("CROSS_CONTEXT_ROUTE")
        .item("EXTERNAL_EVENT")
        .item("COMMAND_TRIGGER")
        .item("DEADLINE")
}

/// `entity ParkedDelivery` (no spec entity backs this - see
/// `skilj_core::db::ParkedDelivery`'s own doc comment). `requestJson` is
/// `Value::from(serde_json::to_string(...))`, the same "deliberately
/// coarse on the wire contract" `String`-carrying-JSON treatment
/// `EventDto.payload`/`CommandDto.payload` already use, rather than a
/// native GraphQL JSON scalar this schema has never needed elsewhere.
/// `targetBoundedContext`/`targetCommandType` are populated only for
/// `kind: CROSS_CONTEXT_ROUTE`/`DEADLINE`; `accessTokenId` only for `EXTERNAL_EVENT`/
/// `COMMAND_TRIGGER` - see `ParkedDeliveryKind`'s own doc comment for the
/// full split.
pub fn parked_delivery_object(n: &Naming) -> Object {
    gql_object!(skilj_core::db::ParkedDelivery => n.ty("ParkedDelivery") {
        scalar "id": TypeRef::named_nn(TypeRef::STRING) => |d| Value::from(d.id.clone()),
        scalar "source": TypeRef::named_nn(TypeRef::STRING) => |d| Value::from(d.source.clone()),
        scalar "kind": TypeRef::named_nn(n.ty("ParkedDeliveryKind")) => |d| Value::from(parked_delivery_kind_name(d.kind)),
        scalar "identifier": TypeRef::named_nn(TypeRef::STRING) => |d| Value::from(d.identifier.clone()),
        scalar "accessTokenId": TypeRef::named(TypeRef::STRING) => |d| optional_string(d.access_token_id.clone()),
        scalar "targetBoundedContext": TypeRef::named(TypeRef::STRING) => |d| optional_string(d.target_bounded_context.clone()),
        scalar "targetCommandType": TypeRef::named(TypeRef::STRING) => |d| optional_string(d.target_command_type.clone()),
        scalar "requestJson": TypeRef::named_nn(TypeRef::STRING) => |d| Value::from(
            serde_json::to_string(&d.request_json).unwrap_or_default()
        ),
        scalar "error": TypeRef::named_nn(TypeRef::STRING) => |d| Value::from(d.error.clone()),
        scalar "attemptCount": TypeRef::named_nn(TypeRef::INT) => |d| Value::from(d.attempt_count),
        scalar "firstFailedAt": TypeRef::named_nn(TypeRef::STRING) => |d| Value::from(rfc3339(d.first_failed_at)),
        scalar "lastFailedAt": TypeRef::named_nn(TypeRef::STRING) => |d| Value::from(rfc3339(d.last_failed_at)),
        // Pass as `parkedDeliveries(after:)` for the next page.
        scalar "cursor": TypeRef::named_nn(TypeRef::STRING) => |d| Value::from(
            skilj_core::db::ParkedDeliveryCursor::of(d).encode()
        ),
    })
}

/// One `Object` per `AccessToken` variant, sharing the same base fields
/// (`id`/`secret`/`status`/`createdAt`/`revokedAt`/`scope`) plus one
/// type-specific nested field - the same "the enum variant tag is the
/// GraphQL type" treatment the `AccessToken` union below relies on.
/// `scope` used to be `EventReadToken`'s alone (cross-tenant read fix,
/// docs/architecture.md's own write-up of these passes) but was never
/// actually exposed here even for that one kind - a real admin read-back
/// gap this macro closes for all four at once, the write-side pass
/// giving `ExternalEventToken`/`DirectCreationToken`/`CommandToken` the
/// same Rust field made it obviously wrong to leave any of the four
/// unreadable, the same "why leave three gaps when one fix closes all
/// four" reasoning `[§26](../../docs/architecture.md#admin-read-back-owner-tag-key)`'s own admin read-back fix already applied to
/// `owner_tag_key`.
macro_rules! token_object {
    ($n:expr, $object_name:literal, $rust_type:ty, $scoped_field_name:literal, $scoped_type:literal, $scoped_accessor:expr) => {
        Object::new($n.ty($object_name))
            .field(scalar_field(
                "id",
                TypeRef::named_nn(TypeRef::ID),
                |t: &$rust_type| Value::from(t.id.clone()),
            ))
            .field(scalar_field(
                "secret",
                TypeRef::named_nn(TypeRef::STRING),
                |t: &$rust_type| Value::from(t.secret.clone()),
            ))
            .field(scalar_field(
                "status",
                TypeRef::named_nn($n.ty("AccessTokenStatus")),
                |t: &$rust_type| Value::from(access_token_status_name(t.status)),
            ))
            .field(scalar_field(
                "createdAt",
                TypeRef::named_nn(TypeRef::STRING),
                |t: &$rust_type| Value::from(rfc3339(t.created_at)),
            ))
            .field(scalar_field(
                "revokedAt",
                TypeRef::named(TypeRef::STRING),
                |t: &$rust_type| optional_timestamp(t.revoked_at),
            ))
            .field(scalar_field(
                "scope",
                TypeRef::named(TypeRef::STRING),
                |t: &$rust_type| optional_string(t.scope.clone()),
            ))
            .field(object_field(
                $scoped_field_name,
                TypeRef::named_nn($n.ty($scoped_type)),
                $scoped_accessor,
            ))
    };
}

/// `type ExternalEventToken`.
pub fn external_event_token_object(n: &Naming) -> Object {
    token_object!(
        n,
        "ExternalEventToken",
        ExternalEventToken,
        "eventType",
        "EventType",
        |t: &ExternalEventToken| Some(t.event_type.clone())
    )
}

/// `type DirectCreationToken`.
pub fn direct_creation_token_object(n: &Naming) -> Object {
    token_object!(
        n,
        "DirectCreationToken",
        DirectCreationToken,
        "eventType",
        "EventType",
        |t: &DirectCreationToken| Some(t.event_type.clone())
    )
}

/// The one field `token_object!` doesn't give this type - `startFrom`,
/// appended directly rather than folded into the macro since it's the
/// only one of the four token kinds that has it (`EventReadToken.
/// start_from`'s own doc comment).
pub fn event_read_token_object(n: &Naming) -> Object {
    token_object!(
        n,
        "EventReadToken",
        EventReadToken,
        "eventType",
        "EventType",
        |t: &EventReadToken| Some(t.event_type.clone())
    )
    .field(scalar_field(
        "startFrom",
        TypeRef::named_nn(n.ty("EventReadStartPosition")),
        |t: &EventReadToken| Value::from(event_read_start_position_name(t.start_from)),
    ))
    .field(scalar_field(
        "startAtSequence",
        TypeRef::named(TypeRef::INT),
        |t: &EventReadToken| match t.start_at_sequence {
            Some(seq) => Value::from(seq),
            None => Value::Null,
        },
    ))
    .field(scalar_field(
        "startAtTime",
        TypeRef::named(TypeRef::STRING),
        |t: &EventReadToken| optional_timestamp(t.start_at_time),
    ))
}

/// `type CommandToken`.
pub fn command_token_object(n: &Naming) -> Object {
    token_object!(
        n,
        "CommandToken",
        CommandToken,
        "commandType",
        "CommandType",
        |t: &CommandToken| Some(t.command_type.clone())
    )
}

/// `entity AccessToken`'s `purpose` sum type - a GraphQL union over the
/// four variant objects above, the same role the Rust
/// `access_control::AccessToken` enum plays. `RevokeToken`'s own return
/// type: the one place this crate needs to hand back "any `AccessToken`
/// variant" polymorphically, mirroring why `access_control::AccessToken`
/// exists as its own Rust type in the first place.
pub fn access_token_union(n: &Naming) -> Union {
    Union::new(n.ty("AccessToken"))
        .possible_type(n.ty("ExternalEventToken"))
        .possible_type(n.ty("DirectCreationToken"))
        .possible_type(n.ty("EventReadToken"))
        .possible_type(n.ty("CommandToken"))
}

// ---------------------------------------------------------------------
// Phase 3 additions: EventQuery, CommandQuery, CommandSubmission.
// ---------------------------------------------------------------------

/// `input TagInput`.
pub fn tag_input(n: &Naming) -> InputObject {
    InputObject::new(n.ty("TagInput"))
        .field(InputValue::new("key", TypeRef::named_nn(TypeRef::STRING)))
        .field(InputValue::new("value", TypeRef::named(TypeRef::STRING)))
        // docs/architecture.md §207: `value` is a blind tag's plaintext,
        // hashed by the server. False when left out.
        .field(InputValue::new(
            "plaintext",
            TypeRef::named(TypeRef::BOOLEAN),
        ))
}

/// `queryEvents`' own per-row shape - `event_store::query_events`'s
/// return type is `Vec<(i64, String)>` (sequence paired with the
/// rendered payload, see that function's own doc comment for why the
/// sequence travels with it now), so `(i64, String)` is this object's
/// parent value directly - no wrapper struct needed.
pub fn queried_event_object(n: &Naming) -> Object {
    gql_object!((i64, String) => n.ty("QueriedEvent") {
        scalar "sequence": TypeRef::named_nn(TypeRef::INT) => |e| Value::from(e.0),
        scalar "payload": TypeRef::named_nn(TypeRef::STRING) => |e| Value::from(e.1.clone()),
        list "blobs": TypeRef::named_nn_list_nn(n.ty("BlobReference")) => |e| blob_references(&e.1),
    })
}

/// `fetchCommands`' per-command shape: `(id, createdAt, rendered payload)`.
/// `id` is the command's own `Command.id` - what a caller passes back as
/// `afterCommandId` to get the next page (rule `FetchCommands`'
/// `after_command`).
pub fn queried_command_object(n: &Naming) -> Object {
    gql_object!((String, String, String) => n.ty("QueriedCommand") {
        scalar "id": TypeRef::named_nn(TypeRef::STRING) => |c| Value::from(c.0.clone()),
        scalar "createdAt": TypeRef::named_nn(TypeRef::STRING) => |c| Value::from(c.1.clone()),
        scalar "payload": TypeRef::named_nn(TypeRef::STRING) => |c| Value::from(c.2.clone()),
        list "blobs": TypeRef::named_nn_list_nn(n.ty("BlobReference")) => |c| blob_references(&c.2),
    })
}

/// `SubmitCommandResult.matchingEvents`' own per-row shape (
/// issue #7's DCB conflict visualizer) - a real `Event`, not
/// `QueriedEvent`'s `(i64, String)` pair, since `eventTypeName` matters
/// here in a way it doesn't for `queryEvents` (a caller there already
/// filtered by event type; a rejection's matching set can span several).
/// Deliberately narrow - `sequence`/`eventTypeName`/`payload` only,
/// enough to actually debug a conflict without inventing a bigger wire
/// type than the issue asks for.
pub fn matching_event_object(n: &Naming) -> Object {
    use skilj_core::event_store::Event;

    gql_object!(Event => n.ty("MatchingEvent") {
        scalar "sequence": TypeRef::named_nn(TypeRef::INT) => |e| Value::from(e.sequence),
        scalar "eventTypeName": TypeRef::named_nn(TypeRef::STRING) => |e| Value::from(e.event_type.name.clone()),
        scalar "payload": TypeRef::named_nn(TypeRef::STRING) => |e| Value::from(e.payload.clone()),
    })
}

/// `entity Event`'s `origin` field - a flat "kind + nullable per-variant
/// fields" shape, the same treatment `ContextCreator` already got in
/// Phase 1, not a GraphQL union: nothing here needs the return type
/// itself to vary structurally the way `TokenRevocation`'s `AccessToken`
/// does.
pub fn event_origin_object(n: &Naming) -> Object {
    use skilj_core::event_store::EventOrigin;

    gql_object!(EventOrigin => n.ty("EventOrigin") {
        scalar "kind": TypeRef::named_nn(TypeRef::STRING) => |o| {
            Value::from(match o {
                EventOrigin::ExternalTriggered { .. } => "EXTERNAL_TRIGGERED".to_string(),
                EventOrigin::DirectlyCreated => "DIRECTLY_CREATED".to_string(),
                EventOrigin::SystemTriggered => "SYSTEM_TRIGGERED".to_string(),
                EventOrigin::SkiljRecorded => "SKILJ_RECORDED".to_string(),
                EventOrigin::CommandTriggered { .. } => "COMMAND_TRIGGERED".to_string(),
                // Written by a newer version: its kind, in the casing that
                // version answers with.
                EventOrigin::Unknown { kind } => kind.to_uppercase(),
                _ => UNSUPPORTED_VALUE.to_string(),
            })
        },
        scalar "sourceContent": TypeRef::named(TypeRef::STRING) => |o| match o {
            EventOrigin::ExternalTriggered { source_content, .. } => {
                Value::from(source_content.clone())
            }
            _ => Value::Null,
        },
        scalar "sourceContext": TypeRef::named(TypeRef::STRING) => |o| match o {
            EventOrigin::ExternalTriggered { source_context, .. } => {
                optional_string(source_context.clone())
            }
            _ => Value::Null,
        },
        object "triggeringCommandType": TypeRef::named(n.ty("CommandType")) => |o| match o {
            EventOrigin::CommandTriggered { command } => Some(command.command_type.clone()),
            _ => None,
        },
        scalar "triggeringCommandPayload": TypeRef::named(TypeRef::STRING) => |o| match o {
            EventOrigin::CommandTriggered { command } => Value::from(command.payload.clone()),
            _ => Value::Null,
        },
    })
}

fn optional_string(s: Option<String>) -> Value {
    match s {
        Some(s) => Value::from(s),
        None => Value::Null,
    }
}

/// `InspectEvent`'s own `exposes:` list - `event.metadata.created_at`,
/// `event.origin` - nothing more. The parent value is a plain
/// `event_store::Event` directly; no wrapper struct needed.
pub fn event_meta_object(n: &Naming) -> Object {
    use skilj_core::event_store::Event;

    gql_object!(Event => n.ty("EventMeta") {
        scalar "createdAt": TypeRef::named_nn(TypeRef::STRING) => |e| Value::from(rfc3339(e.metadata.created_at)),
        // issue #18. `correlationId` is null only for a record
        // written before this field existed.
        scalar "correlationId": TypeRef::named(TypeRef::STRING) => |e| optional_string(e.metadata.correlation_id.clone()),
        scalar "causationId": TypeRef::named(TypeRef::STRING) => |e| optional_string(e.metadata.causation_id.clone()),
        object "origin": TypeRef::named_nn(n.ty("EventOrigin")) => |e| Some(e.origin.clone()),
    })
}

/// `rule InspectEvent`'s own `ensures` - `event` and `rendered_payload`
/// delivered alongside each other (see `event_store::EventInspected`'s
/// own doc comment, which this mirrors on the wire).
pub struct InspectedEventData {
    /// The event as stored.
    pub event: skilj_core::event_store::Event,
    /// Its payload rendered for the caller.
    pub rendered_payload: String,
    /// Whether it stands, is retracted or is doubted.
    pub stance: skilj_core::retraction::EventStance,
}

/// `type InspectedEvent`.
pub fn inspected_event_object(n: &Naming) -> Object {
    gql_object!(InspectedEventData => n.ty("InspectedEvent") {
        object "event": TypeRef::named_nn(n.ty("EventMeta")) => |i| Some(i.event.clone()),
        scalar "renderedPayload": TypeRef::named_nn(TypeRef::STRING) => |i| Value::from(i.rendered_payload.clone()),
        // docs/architecture.md §235, §236: what has been said about the event.
        scalar "retractedBy": TypeRef::named(TypeRef::INT) => |i| i.stance.retracted_by.map(Value::from).unwrap_or(Value::Null),
        scalar "doubtedBy": TypeRef::named(TypeRef::INT) => |i| i.stance.doubted_by.map(Value::from).unwrap_or(Value::Null),
    })
}

/// `inspectSnapshot`'s own response shape ([docs/architecture.md §19](../../docs/architecture.md#optional-snapshotting-matching-events)) -
/// a real, stored `{schema}.snapshots` row, resolved by
/// `resolvers::snapshot_query`. `state` is the raw JSON a `Snapshot`
/// impl's own `fold()` produced, not decoded any further here - this
/// endpoint has no compiled `Snapshot::State` type to decode it into,
/// only the in-process `SnapshotDispatcher` registry's own `tag_key`/
/// `version` (see that resolver's own doc comment).
pub struct InspectedSnapshotData {
    /// The tag key the snapshot is kept per.
    pub tag_key: String,
    /// The tag value this row is for.
    pub tag_value: String,
    /// The snapshot impl's version the state was folded with.
    pub version: i64,
    /// The last event sequence folded into the state.
    pub as_of_sequence: i64,
    /// The folded state, as stored JSON.
    pub state: String,
    /// When the row was last written.
    pub updated_at: jiff::Timestamp,
}

/// `type InspectedSnapshot`.
pub fn inspected_snapshot_object(n: &Naming) -> Object {
    gql_object!(InspectedSnapshotData => n.ty("InspectedSnapshot") {
        scalar "tagKey": TypeRef::named_nn(TypeRef::STRING) => |i| Value::from(i.tag_key.clone()),
        scalar "tagValue": TypeRef::named_nn(TypeRef::STRING) => |i| Value::from(i.tag_value.clone()),
        scalar "version": TypeRef::named_nn(TypeRef::INT) => |i| Value::from(i.version),
        scalar "asOfSequence": TypeRef::named_nn(TypeRef::INT) => |i| Value::from(i.as_of_sequence),
        scalar "state": TypeRef::named_nn(TypeRef::STRING) => |i| Value::from(i.state.clone()),
        scalar "updatedAt": TypeRef::named_nn(TypeRef::STRING) => |i| Value::from(rfc3339(i.updated_at)),
    })
}

/// `SubmitCommand`'s own response shape - docs/architecture.md §5.4's
/// already-committed `SubmitCommandPayload`: business rejections surface
/// as ordinary typed data here, never through GraphQL's real `errors`
/// array (that's reserved for library-level errors, rendered through
/// `to_graphql_error` as everywhere else in this crate).
#[derive(Clone)]
pub struct SubmitCommandResult {
    /// Whether `decide()` accepted the command.
    pub accepted: bool,
    /// The sequences of the events it produced; `None` unless accepted.
    pub triggered_event_sequences: Option<Vec<i64>>,
    /// `decide()`'s human-readable reason, for a rejection.
    pub rejection_reason: Option<String>,
    /// `decide()`'s machine-readable kind, for a rejection.
    pub rejection_kind: Option<String>,
    /// issue #7's DCB conflict visualizer - `Some` only on
    /// rejection (see the resolver's own construction of this struct for
    /// why `Accepted` gets `None`), the tag-scoped set `decide()`
    /// actually evaluated against for the rejection that governed.
    pub matching_events: Option<Vec<skilj_core::event_store::Event>>,
    /// Alongside `matching_events`: whether events the caller may see
    /// were left out for `max_events_per_read` (docs/architecture.md
    /// §118). `None` whenever `matching_events` is.
    pub matching_events_truncated: Option<bool>,
    /// issue #12: `true` only when an `idempotencyKey` was given
    /// and it matched a prior `Accepted` outcome - `triggered_event_sequences`
    /// is that prior outcome's, not a fresh decision. Always `false` when
    /// no key was given, matching today's behaviour exactly.
    pub deduplicated: bool,
    /// issue #18: the resulting Command's own correlation_id -
    /// the caller's, if it supplied one, or generated server-side
    /// otherwise. `None` for a rejection (nothing was stored) and for a
    /// deduplicated outcome (the cached prior answer doesn't carry it -
    /// see the resolver's own construction of this struct).
    pub correlation_id: Option<String>,
    /// issue #98: `true` when the command became a proposal
    /// instead of being decided. `proposal_id` names it; `accepted` is
    /// false in that case (nothing was accepted yet).
    pub pending_approval: bool,
    /// The proposal's id, when `pending_approval`.
    pub proposal_id: Option<String>,
}

/// `type SubmitCommandPayload`.
pub fn submit_command_payload_object(n: &Naming) -> Object {
    // `triggeredEventSequences` is a nullable *list of scalars*, and
    // `matchingEvents` a nullable *list of objects* -
    // `scalar_field`/`object_field`/`list_field` (and so `gql_object!`
    // itself) only cover a bare scalar, a nullable nested object, and a
    // non-null list of nested objects; neither shape fits, so both stay
    // hand-written `Field::new(...)`s, appended after the macro-generated
    // ones below.
    gql_object!(SubmitCommandResult => n.ty("SubmitCommandPayload") {
        scalar "accepted": TypeRef::named_nn(TypeRef::BOOLEAN) => |r| Value::from(r.accepted),
        scalar "rejectionReason": TypeRef::named(TypeRef::STRING) => |r| optional_string(r.rejection_reason.clone()),
        scalar "rejectionKind": TypeRef::named(TypeRef::STRING) => |r| optional_string(r.rejection_kind.clone()),
        scalar "deduplicated": TypeRef::named_nn(TypeRef::BOOLEAN) => |r| Value::from(r.deduplicated),
        scalar "correlationId": TypeRef::named(TypeRef::STRING) => |r| optional_string(r.correlation_id.clone()),
        scalar "pendingApproval": TypeRef::named_nn(TypeRef::BOOLEAN) => |r| Value::from(r.pending_approval),
        scalar "proposalId": TypeRef::named(TypeRef::STRING) => |r| optional_string(r.proposal_id.clone()),
        scalar "matchingEventsTruncated": TypeRef::named(TypeRef::BOOLEAN) => |r| {
            r.matching_events_truncated.map(Value::from).unwrap_or(Value::Null)
        },
    })
    .field(Field::new(
        "triggeredEventSequences",
        TypeRef::named_list(TypeRef::INT),
        |ctx: ResolverContext| {
            FieldFuture::new(async move {
                let parent = ctx.parent_value.try_downcast_ref::<SubmitCommandResult>()?;
                Ok(parent.triggered_event_sequences.as_ref().map(|sequences| {
                    FieldValue::list(sequences.iter().map(|s| FieldValue::value(Value::from(*s))))
                }))
            })
        },
    ))
    .field(Field::new(
        "matchingEvents",
        TypeRef::named_list(n.ty("MatchingEvent")),
        |ctx: ResolverContext| {
            FieldFuture::new(async move {
                let parent = ctx.parent_value.try_downcast_ref::<SubmitCommandResult>()?;
                Ok(parent.matching_events.as_ref().map(|events| {
                    FieldValue::list(events.iter().cloned().map(FieldValue::owned_any))
                }))
            })
        },
    ))
}

/// `submitCommands`' input for one command (docs/architecture.md §227):
/// `submitCommand`'s arguments apart from the bounded context, which the
/// call names once.
pub fn submit_command_input(n: &Naming) -> InputObject {
    InputObject::new(n.ty("SubmitCommandInput"))
        .field(InputValue::new(
            "commandTypeName",
            TypeRef::named_nn(TypeRef::STRING),
        ))
        .field(InputValue::new(
            "payload",
            TypeRef::named_nn(TypeRef::STRING),
        ))
        .field(InputValue::new(
            "idempotencyKey",
            TypeRef::named(TypeRef::STRING),
        ))
        .field(InputValue::new(
            "correlationId",
            TypeRef::named(TypeRef::STRING),
        ))
        .field(InputValue::new(
            "causationId",
            TypeRef::named(TypeRef::STRING),
        ))
}

/// A command of a batch that failed on its own: the code, message, hint and
/// guide `submitCommand` would have answered it with in `errors`.
#[derive(Clone)]
#[non_exhaustive]
pub struct BatchItemError {
    /// The error's stable code, as `extensions.code` would carry it.
    pub code: String,
    /// The error's message.
    pub message: String,
    /// What to change, as `extensions.hint` would carry it, where an agent
    /// guide section explains the code (docs/architecture.md §258).
    pub hint: Option<String>,
    /// That guide section, as `extensions.guide` would carry it.
    pub guide: Option<String>,
}

/// `type BatchItemError`.
pub fn batch_item_error_object(n: &Naming) -> Object {
    gql_object!(BatchItemError => n.ty("BatchItemError") {
        scalar "code": TypeRef::named_nn(TypeRef::STRING) => |e| Value::from(e.code.clone()),
        scalar "message": TypeRef::named_nn(TypeRef::STRING) => |e| Value::from(e.message.clone()),
        scalar "hint": TypeRef::named(TypeRef::STRING) => |e| optional_string(e.hint.clone()),
        scalar "guide": TypeRef::named(TypeRef::STRING) => |e| optional_string(e.guide.clone()),
    })
}

/// One answer of `submitCommands`: exactly one of `result`, what
/// `submitCommand` would have answered, and `error`, the error it would
/// have answered with instead.
pub struct SubmitCommandsItem {
    /// The command's result, when it didn't fail on its own.
    pub result: Option<SubmitCommandResult>,
    /// The command's error, when it did.
    pub error: Option<BatchItemError>,
}

/// `type SubmitCommandsItem`.
pub fn submit_commands_item_object(n: &Naming) -> Object {
    gql_object!(SubmitCommandsItem => n.ty("SubmitCommandsItem") {
        object "result": TypeRef::named(n.ty("SubmitCommandPayload")) => |i| i.result.clone(),
        object "error": TypeRef::named(n.ty("BatchItemError")) => |i| i.error.clone(),
    })
}

/// One pending (or decided) command proposal, with its payload already
/// rendered for the reader - the same decrypt-granted/redact-private pass
/// `fetchCommands` applies to a real `Command`.
#[derive(Clone)]
pub struct CommandProposalData {
    /// The proposal as stored.
    pub proposal: CommandProposal,
    /// Its payload rendered for the reader.
    pub payload: String,
}

/// `status`'s value in GraphQL's `enum CommandProposalStatus`;
/// [`UNSUPPORTED_VALUE`] for a variant this surface predates.
pub fn command_proposal_status_name(status: CommandProposalStatus) -> &'static str {
    match status {
        CommandProposalStatus::Pending => "PENDING",
        CommandProposalStatus::Approving => "APPROVING",
        CommandProposalStatus::Approved => "APPROVED",
        CommandProposalStatus::Rejected => "REJECTED",
        CommandProposalStatus::Expired => "EXPIRED",
        CommandProposalStatus::Forgotten => "FORGOTTEN",
        _ => UNSUPPORTED_VALUE,
    }
}

/// `enum CommandProposalStatus`.
pub fn command_proposal_status_enum(n: &Naming) -> Enum {
    Enum::new(n.ty("CommandProposalStatus"))
        .item("PENDING")
        .item("APPROVING")
        .item("APPROVED")
        .item("REJECTED")
        .item("EXPIRED")
        .item("FORGOTTEN")
}

/// `approveCommand`/`rejectCommand`'s answer: the proposal after the
/// decision, plus whatever the ordinary submission pipeline answered.
/// `accepted` is true only when approval actually produced a command
/// (or a deduplicated one); a `decide()` rejection comes back as
/// `accepted: false` with the rejection reason/kind.
pub struct CommandProposalDecisionResult {
    /// The proposal after the decision.
    pub proposal: CommandProposalData,
    /// Whether approval produced a command.
    pub accepted: bool,
    /// `decide()`'s human-readable reason, for a rejection.
    pub rejection_reason: Option<String>,
    /// `decide()`'s machine-readable kind, for a rejection.
    pub rejection_kind: Option<String>,
    /// The sequences of the events the command produced; `None` unless
    /// accepted.
    pub triggered_event_sequences: Option<Vec<i64>>,
}

/// `type CommandProposal`.
pub fn command_proposal_object(n: &Naming) -> Object {
    gql_object!(CommandProposalData => n.ty("CommandProposal") {
        scalar "id": TypeRef::named_nn(TypeRef::STRING) => |p| Value::from(p.proposal.id.clone()),
        scalar "boundedContext": TypeRef::named_nn(TypeRef::STRING) => |p| Value::from(p.proposal.bounded_context.name.clone()),
        scalar "commandTypeName": TypeRef::named_nn(TypeRef::STRING) => |p| Value::from(p.proposal.command_type_name.clone()),
        scalar "payload": TypeRef::named_nn(TypeRef::STRING) => |p| Value::from(p.payload.clone()),
        scalar "status": TypeRef::named_nn(n.ty("CommandProposalStatus")) => |p| Value::from(command_proposal_status_name(p.proposal.status)),
        scalar "proposedBy": TypeRef::named_nn(TypeRef::STRING) => |p| Value::from(p.proposal.metadata.client_id.clone()),
        scalar "createdAt": TypeRef::named_nn(TypeRef::STRING) => |p| Value::from(rfc3339(p.proposal.created_at)),
        scalar "expiresAt": TypeRef::named(TypeRef::STRING) => |p| optional_timestamp(p.proposal.expires_at),
        scalar "decidedAt": TypeRef::named(TypeRef::STRING) => |p| optional_timestamp(p.proposal.decided_at),
        scalar "decidedByRoleId": TypeRef::named(TypeRef::STRING) => |p| optional_string(p.proposal.decided_by_role_id.clone()),
        scalar "rejectionReason": TypeRef::named(TypeRef::STRING) => |p| optional_string(p.proposal.rejection_reason.clone()),
        scalar "rejectionKind": TypeRef::named(TypeRef::STRING) => |p| optional_string(p.proposal.rejection_kind.clone()),
        scalar "commandId": TypeRef::named(TypeRef::STRING) => |p| optional_string(p.proposal.command_id.clone()),
        // Pass as `commandProposals(after:)` for the next page.
        scalar "cursor": TypeRef::named_nn(TypeRef::STRING) => |p| Value::from(skilj_core::db::CommandProposalCursor::of(&p.proposal).encode()),
    })
}

/// `type CommandProposalDecisionPayload`.
pub fn command_proposal_decision_object(n: &Naming) -> Object {
    gql_object!(CommandProposalDecisionResult => n.ty("CommandProposalDecisionPayload") {
        scalar "accepted": TypeRef::named_nn(TypeRef::BOOLEAN) => |r| Value::from(r.accepted),
        scalar "rejectionReason": TypeRef::named(TypeRef::STRING) => |r| optional_string(r.rejection_reason.clone()),
        scalar "rejectionKind": TypeRef::named(TypeRef::STRING) => |r| optional_string(r.rejection_kind.clone()),
    })
    .field(Field::new(
        "proposal",
        TypeRef::named_nn(n.ty("CommandProposal")),
        |ctx: ResolverContext| {
            FieldFuture::new(async move {
                let parent = ctx
                    .parent_value
                    .try_downcast_ref::<CommandProposalDecisionResult>()?;
                Ok(Some(FieldValue::owned_any(parent.proposal.clone())))
            })
        },
    ))
    .field(Field::new(
        "triggeredEventSequences",
        TypeRef::named_list(TypeRef::INT),
        |ctx: ResolverContext| {
            FieldFuture::new(async move {
                let parent = ctx
                    .parent_value
                    .try_downcast_ref::<CommandProposalDecisionResult>()?;
                Ok(parent.triggered_event_sequences.as_ref().map(|sequences| {
                    FieldValue::list(sequences.iter().map(|s| FieldValue::value(Value::from(*s))))
                }))
            })
        },
    ))
}

/// `dryRunCommand`'s response (`rule DryRunCommand`, issue #47):
/// what `decide()` would say about a command right now. Admin-only, so
/// unlike `SubmitCommandPayload` it always carries the matching events,
/// accepted or not.
pub struct DryRunCommandResult {
    /// Whether `decide()` would accept the command.
    pub accepted: bool,
    /// `decide()`'s human-readable reason, for a rejection.
    pub rejection_reason: Option<String>,
    /// `decide()`'s machine-readable kind, for a rejection.
    pub rejection_kind: Option<String>,
    /// Empty on a rejection. Each one's payload already rendered
    /// (`event_store::render_would_be_event`).
    pub events: Vec<skilj_core::event_store::WouldBeEvent>,
    /// Rendered and scoped as `SubmitCommandPayload.matchingEvents`.
    pub matching_events: Vec<skilj_core::event_store::Event>,
    /// Whether events the caller may see were left out of
    /// `matching_events` for `max_events_per_read`.
    pub matching_events_truncated: bool,
}

/// `type DryRunCommandPayload`.
pub fn dry_run_command_payload_object(n: &Naming) -> Object {
    gql_object!(DryRunCommandResult => n.ty("DryRunCommandPayload") {
        scalar "accepted": TypeRef::named_nn(TypeRef::BOOLEAN) => |r| Value::from(r.accepted),
        scalar "rejectionReason": TypeRef::named(TypeRef::STRING) => |r| optional_string(r.rejection_reason.clone()),
        scalar "rejectionKind": TypeRef::named(TypeRef::STRING) => |r| optional_string(r.rejection_kind.clone()),
        list "events": TypeRef::named_nn_list_nn(n.ty("WouldBeEvent")) => |r| r.events.clone(),
        list "matchingEvents": TypeRef::named_nn_list_nn(n.ty("MatchingEvent")) => |r| r.matching_events.clone(),
        scalar "matchingEventsTruncated": TypeRef::named_nn(TypeRef::BOOLEAN) => |r| Value::from(r.matching_events_truncated),
    })
}

/// An event a dry-run's `decide()` would emit - `MatchingEvent` without a
/// sequence, since it has none.
pub fn would_be_event_object(n: &Naming) -> Object {
    use skilj_core::event_store::WouldBeEvent;

    gql_object!(WouldBeEvent => n.ty("WouldBeEvent") {
        scalar "eventTypeName": TypeRef::named_nn(TypeRef::STRING) => |e| Value::from(e.event_type.name.clone()),
        scalar "payload": TypeRef::named_nn(TypeRef::STRING) => |e| Value::from(e.payload.clone()),
    })
}

/// `status`'s value in GraphQL's `enum EncryptionKeyStatus`;
/// [`UNSUPPORTED_VALUE`] for a variant this surface predates.
pub fn encryption_key_status_name(status: EncryptionKeyStatus) -> &'static str {
    match status {
        EncryptionKeyStatus::Active => "ACTIVE",
        EncryptionKeyStatus::Destroyed => "DESTROYED",
        _ => UNSUPPORTED_VALUE,
    }
}

/// `enum EncryptionKeyStatus`.
pub fn encryption_key_status_enum(n: &Naming) -> Enum {
    Enum::new(n.ty("EncryptionKeyStatus"))
        .item("ACTIVE")
        .item("DESTROYED")
}

/// `entity EncryptionKey`, minus `bounded_context` (already implied by
/// the query that scoped the lookup, the same treatment `RoleAccessMapping`
/// gives its own `bounded_context` field) and any key material - that
/// never crosses this boundary at all, see `skilj_core::encryption`'s own
/// doc comment.
pub fn encryption_key_object(n: &Naming) -> Object {
    gql_object!(EncryptionKey => n.ty("EncryptionKey") {
        scalar "subjectKey": TypeRef::named_nn(TypeRef::STRING) => |k| Value::from(k.subject_key.clone()),
        scalar "subjectValue": TypeRef::named_nn(TypeRef::STRING) => |k| Value::from(k.subject_value.clone()),
        scalar "status": TypeRef::named_nn(n.ty("EncryptionKeyStatus")) => |k| Value::from(encryption_key_status_name(k.status)),
        scalar "createdAt": TypeRef::named_nn(TypeRef::STRING) => |k| Value::from(rfc3339(k.created_at)),
        scalar "destroyedAt": TypeRef::named(TypeRef::STRING) => |k| optional_timestamp(k.destroyed_at),
    })
}

/// `value Filter`'s own `operator` field. `resolvers::event_subscription`'s
/// own `eventsByType(filters: ...)` is this type's only user - real wire
/// shape (matching `CreateEventTypeSubscription`'s own signature
/// faithfully) and real behaviour end to end now that `matches_filters`/
/// `valid_filters` are real.
pub fn filter_operator_enum(n: &Naming) -> Enum {
    Enum::new(n.ty("FilterOperator"))
        .item("EQUALS")
        .item("CONTAINS")
        .item("IS_LIKE")
        .item("GREATER_THAN")
        .item("LESS_THAN")
        .item("NEAR")
        .item("SIMILAR_COLOR")
        .item("IN_SUBNET")
        .item("IN")
}

/// `input FilterInput`.
pub fn filter_input(n: &Naming) -> InputObject {
    InputObject::new(n.ty("FilterInput"))
        .field(InputValue::new("field", TypeRef::named_nn(TypeRef::STRING)))
        .field(InputValue::new(
            "operator",
            TypeRef::named_nn(n.ty("FilterOperator")),
        ))
        .field(InputValue::new("value", TypeRef::named_nn(TypeRef::STRING)))
}
