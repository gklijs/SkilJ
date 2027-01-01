//! `Role`, `RoleAccessMapping`, `AccessToken` (and its four variants);
//! `CreateRole`, `RevokeRole`, `GrantRoleAccessMapping`,
//! `RevokeRoleAccessMapping`, `TokenRevocation`; actor resolution
//! (`ReadAccess`/`WriteAccess`/`AdminAccess`/`SensitiveDataAccess`/
//! `Superadmin`) and the JWT-to-Role identity resolution entry point. See
//! docs/architecture.md §3.2 and [§6](../../../docs/architecture.md#idp-trust-configuration) (JWKS/JWT verification lives here,
//! behind the `jsonwebtoken` crate).

use crate::error::SkiljRejection;
use crate::event_store::BoundedContext;

// Real JWKS fetching and JWT signature verification (step 1 of the
// identity resolution note above `entity Role`) now live below
// (`IdpConfig`/`SigningAlgorithm`/`JwksCache`/`verify_and_extract_subject`)
// - genuine I/O, so unlike every pure function in this module they
// aren't tested by construction alone; see their own doc comments and
// docs/architecture.md §6 for the concrete design the spec's own "black
// box" text left this document to fill in. The four actors
// (`ReadAccess`/`WriteAccess`/`AdminAccess`/`SensitiveDataAccess`)
// and `Superadmin` have no resolution function of their own to add
// beyond that: each is a predicate over an already-resolved
// `RoleAccessMapping`/`Role` (see `actor ReadAccess` etc. in the spec),
// and every rule elsewhere in this crate that faces one already inlines
// exactly that predicate as its own `requires` checks - there is no
// separate obligation for the actor declarations themselves to
// propagate, only each surface's own still-deferred `surface-actor`
// obligation (the GraphQL-scaffolding gap every test file in this crate
// already defers for the same reason).
// `EventReadToken`/`ExternalEventToken`/`DirectCreationToken`/
// `CommandToken`/`Role`/`RoleAccessMapping` below are first, partial cuts
// - see their own doc comments - added while propagating tests for the
// EventFetch/ExternalEventIngestion/DirectEventCreation/CommandTrigger/
// AccessManagement surfaces (docs/architecture.md §9's pilot and its
// follow-ups). The base `AccessToken` shape (`secret`/`created_at`/
// `revoked_at`, plus `id` on `EventReadToken`) and the `AccessToken` sum
// type itself, `create_external_event_token`/`create_direct_creation_token`/
// `create_command_token`/`create_event_read_token`, and `revoke_token` were
// added next, propagating EventTypeAdminOperations/
// CommandTypeAdminOperations/TokenRevocation - the token lifecycle's
// minting and revocation halves, completing `AccessToken`'s entity shape.
// `resolve_role_by_external_subject` was added last - the one pure
// fragment of JWT-to-Role identity resolution (see its own doc comment
// for why the JWT/JWKS verification itself stays unmodelled).

/// See `entity Role`'s `status` field/transition graph.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum RoleStatus {
    /// In force.
    Active,
    /// Revoked; it grants nothing.
    Revoked,
}

/// See `entity Role`. `access_mappings` (a relationship projection, not a
/// stored field - the same treatment `EventType`'s `*_tokens` get) is
/// omitted.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Role {
    /// The role's id.
    pub id: String,
    /// The identity at the IdP this role belongs to: a verified JWT's subject
    /// claim is matched against it.
    pub external_subject: String,
    /// A display name.
    pub name: String,
    /// Whether it is a superadmin: it may add bounded contexts and manage
    /// every role and grant, independently of its own grants.
    pub superadmin: bool,
    /// Whether it is in force.
    pub status: RoleStatus,
    /// When it was created.
    pub created_at: jiff::Timestamp,
    /// When it was revoked; `None` while active.
    pub revoked_at: Option<jiff::Timestamp>,
    /// The kind of data subject (a sensitive field's `subject_key`, e.g.
    /// `customer`) this role's identity is. Without `can_read_sensitive`,
    /// a role reads a sensitive field only when its `external_subject` is
    /// that field's subject value *and* the field's subject key is this
    /// one, so an identity can't read another kind of subject that happens
    /// to share its value (audit 2026-11-30). `None`, the value of roles
    /// created before it existed, keeps the old value-only match; set it
    /// with `setRoleIdentitySubjectKey`.
    pub identity_subject_key: Option<String>,
}

impl Role {
    /// Whether this role's identity is the data subject `(subject_key,
    /// subject_value)`: its external subject is the value and, when it
    /// names a kind of subject, the key is that kind.
    pub fn is_identity_of(&self, subject_key: &str, subject_value: &str) -> bool {
        self.external_subject == subject_value
            && self
                .identity_subject_key
                .as_deref()
                .is_none_or(|key| key == subject_key)
    }
}

/// The two-grant test itself (see the note above rule
/// `DeliverToSubscriptions`, restated identically above `QueryEvents`/
/// `FetchCommands`/`QueryProjection`): a sensitive field decrypts under
/// either `access_mapping.can_read_sensitive`, or the caller's own
/// verified identity matching the specific subject that field is about.
/// Factored out as its own function so `render_event`/`render_command`
/// (whether to actually substitute a decrypted value) and their own
/// caller's pre-resolution step (which subjects are even worth fetching
/// a key for) share the identical check, never two independently-drifting
/// copies of the same boolean.
///
/// The identity match compares the whole subject: the value *and*, when
/// the role says what kind of data subject its identity is
/// ([`Role::identity_subject_key`](Role::identity_subject_key)),
/// the subject key. Without that a user whose identity equals some other
/// kind of subject's value read that subject's fields too (audit
/// 2026-11-30). A role with no identity subject key keeps the value-only
/// match.
pub fn sensitive_field_is_granted(
    access_mapping: &RoleAccessMapping,
    subject_key: &str,
    subject_value: &str,
) -> bool {
    access_mapping.can_read_sensitive
        || access_mapping
            .role
            .is_identity_of(subject_key, subject_value)
}

/// See `enum AccessLevel`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum AccessLevel {
    /// May read events, commands and projections.
    Read,
    /// May also submit commands.
    Write,
    /// May also register types, mint tokens and administer the bounded
    /// context.
    Admin,
}

/// See `entity RoleAccessMapping`. Reuses `RoleStatus` for its own
/// `status` - the spec declares both as the identical `active | revoked`
/// shape, and nothing here needs to tell "a revoked Role" apart from "a
/// revoked grant" by type alone (each already lives on its own struct).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RoleAccessMapping {
    /// The role granted.
    pub role: Role,
    /// The bounded context it is granted on.
    pub bounded_context: BoundedContext,
    /// What it may do there.
    pub level: AccessLevel,
    /// Whether it may read every subject's sensitive fields, not only its own.
    pub can_read_sensitive: bool,
    /// Orthogonal to `level`, exactly as `can_read_sensitive` is: `None`
    /// (the default for every mapping today) means unrestricted within
    /// `bounded_context`, identical to this grant's own behaviour before
    /// this field existed. `Some(v)` restricts this grant to projection
    /// instances whose own derived "owner" value equals `v`, for a
    /// projection that declares an owner-tag dimension (see
    /// `plugin::Projection::OWNER_TAG_KEY`) - a projection with no such
    /// declaration is unaffected by this field regardless of its value.
    /// No validation on the value itself, the same unchecked
    /// pass-through `can_read_sensitive`'s boolean already gets. See
    /// `projections::query_projection`'s own enforcement and
    /// specs/skilj.allium's `owner_scope_satisfied`.
    pub scope: Option<String>,
    /// Named privileges this grant holds within `bounded_context`
    /// (`RoleAccessMapping.capabilities` in the spec). A projection or a
    /// capability-kind private field names the one it needs, and a grant
    /// opens it only by holding that exact name: no `level` implies one,
    /// and neither does `Role::superadmin`. Changed in place by
    /// [`grant_capability`] and [`revoke_capability`].
    pub capabilities: std::collections::BTreeSet<String>,
    /// The capabilities this grant may hand out to other grants in its
    /// own bounded context, meaningful only at `level` `Admin`. Set by a
    /// superadmin alone ([`set_delegable_capabilities`]).
    pub delegable: std::collections::BTreeSet<String>,
    /// Whether the grant is in force.
    pub status: RoleStatus,
    /// When it was granted.
    pub created_at: jiff::Timestamp,
    /// When it was revoked; `None` while active.
    pub revoked_at: Option<jiff::Timestamp>,
}

/// See `entity PrivateFieldGrant`. One Role letting another read the
/// private fields of a record it is itself the default reader of - the
/// only entity the private-field mechanism needs (see `value PrivateField`
/// in the spec). Self-service, unlike every other grant in this module:
/// made by the ordinary caller who already holds the thing being shared,
/// needing no admin/superadmin anywhere, and revocable only by that same
/// caller (see `revoke_private_field_access`).
///
/// `id` is a Rust/DB-only addressing detail the spec entity itself
/// doesn't name - `RevokePrivateFieldAccess`'s own `grant` parameter has
/// to unambiguously identify one grant among however many a
/// `(grantor, grantee)` pair may have accumulated over time (unlike
/// `RoleAccessMapping`, there is no "at most one active" uniqueness
/// constraint here - a grantor may grant the same grantee several
/// different records, or re-grant after revoking), so a synthetic id is
/// the same practical elaboration `AccessToken`'s own `id` already is,
/// not a new domain fact.
///
/// `event_sequence`/`command_id` stand in for the spec's own `event:
/// Event?`/`command: Command?` - a deliberate Rust/DB elaboration, not a
/// narrower domain fact: every real use of the record a per-record grant
/// names is an identity comparison alone (`render_event`/`render_command`'s
/// own `matches_this_record` closure - "does this grant name exactly the
/// record being read", never any of that record's own fields), so
/// carrying `Event.sequence`/`Command.id` is exactly as capable as
/// embedding the whole value and needs no extra load to reconstruct one
/// at read time - the same trade-off `CommandAuthorised.consistency_tags`
/// already made in an earlier pass (docs/architecture.md's own write-up).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PrivateFieldGrant {
    /// The grant's id.
    pub id: String,
    /// The bounded context of the shared record.
    pub bounded_context: BoundedContext,
    /// The role sharing its private fields.
    pub grantor: Role,
    /// The role they are shared with.
    pub grantee: Role,
    /// At most one of the two is ever set - see the invariant
    /// `PrivateFieldGrantNamesAtMostOneRecord` in the spec. Both `None` is
    /// a blanket grant: every record of any type `grantor` is itself the
    /// default private reader of, present and future alike, re-derived at
    /// every read rather than trusted from grant time (see
    /// `event_store::is_default_private_reader`'s own doc comment).
    pub event_sequence: Option<i64>,
    /// The `Command::id` of the one command shared; see `event_sequence`.
    pub command_id: Option<String>,
    /// The one private field shared, as its `PrivateField.field` path, or
    /// `None` for every `Own`/`Addressed` field. Either way the grant
    /// reaches a field only where `grantor` is that field's own default
    /// reader, re-derived at every read for a per-record and a blanket
    /// grant alike.
    pub field: Option<String>,
    /// Whether the grant is in force.
    pub status: TokenStatus,
    /// When it was granted.
    pub created_at: jiff::Timestamp,
    /// When it was revoked; `None` while active.
    pub revoked_at: Option<jiff::Timestamp>,
}

/// See `entity AccessToken`'s `status` field/transition graph. Reused by
/// `PrivateFieldGrant` too - both are the identical `active | revoked`
/// shape, the same "no need for a third type to tell them apart"
/// reasoning `RoleAccessMapping` reusing `RoleStatus` already gives.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum TokenStatus {
    /// Accepted.
    Active,
    /// Revoked; refused from then on.
    Revoked,
}

/// See `variant EventReadToken` in the spec. Now carries the full
/// `entity AccessToken` base shape - `id` included, promoted from the
/// earlier EventFetch-only cut (nothing in EventFetch's own rules reads
/// it, but `RevokeToken` and its `AccessToken` sum type below need every
/// variant to carry the same base fields uniformly).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct EventReadToken {
    /// The token's id: the part before the `.` in a bearer credential.
    pub id: String,
    /// The token's secret: the part after the `.`.
    pub secret: String,
    /// Whether it is accepted.
    pub status: TokenStatus,
    /// When it was minted.
    pub created_at: jiff::Timestamp,
    /// When it was revoked; `None` while active.
    pub revoked_at: Option<jiff::Timestamp>,
    /// The event type it reads.
    pub event_type: crate::event_store::EventType,
    /// Cross-tenant read fix (docs/architecture.md's own write-up of
    /// these passes) - the REST track's own counterpart to
    /// `RoleAccessMapping.scope`, set at minting time
    /// (`create_event_read_token`) by whichever admin issues this token,
    /// independent of that admin's own `access_mapping.scope`: an
    /// unscoped staff admin can mint a company-scoped token. Same
    /// null-is-unrestricted semantics, checked by
    /// `event_store::event_owner_scope_satisfied` in
    /// `fetch_events`/`consume_events`.
    pub scope: Option<String>,
    /// See `variant EventReadToken.start_from` - decided once at minting
    /// time (`create_event_read_token`), consulted once, by
    /// `event_store::consume_events`, on this token's own first
    /// `ConsumeEvents` call alone. Never absent: the spec's own
    /// `start_from ?? beginning` default substitution happens inside
    /// `create_event_read_token` rather than being carried as an
    /// `Option` here, the same "the entity itself never stores the
    /// absence" treatment `consume_events`' own resolved `mode` binding
    /// already gives `AckMode`.
    pub start_from: EventReadStartPosition,
    /// See `EventReadToken.start_at_sequence` in the spec. Populated iff
    /// `start_from = AtSequence` - `create_event_read_token`'s own
    /// `requires` guards are what hold that true, not a type-level
    /// enforcement here (the same "construction, not a restating
    /// invariant" register the spec's own doc comment on this exact
    /// point uses).
    pub start_at_sequence: Option<i64>,
    /// See `EventReadToken.start_at_time` in the spec - `start_at_sequence`'s
    /// own sibling, populated iff `start_from = AtTime`.
    pub start_at_time: Option<jiff::Timestamp>,
}

/// See `variant EventReadToken.start_from`. `Beginning` unless a minting
/// admin names `Latest` explicitly (`create_event_read_token`) - the
/// spec-backed counterpart to `plugin::CrossContextRouteStartFrom`,
/// which exists because `CrossContextRoute` has no spec entity of its
/// own to carry this one (docs/architecture.md §36's "no spec entity"
/// note) - the two are deliberately separate types, not a shared one,
/// since nothing here depends on the plugin module or vice versa.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum EventReadStartPosition {
    /// From the first event of its type.
    Beginning,
    /// From events committed after the first read; earlier ones are skipped.
    Latest,
    /// See `EventReadToken.start_at_sequence` - the value this variant
    /// reads is carried on the token itself, not on this tag.
    AtSequence,
    /// See `EventReadToken.start_at_time` - same treatment as
    /// `AtSequence` above.
    AtTime,
}

/// See `variant ExternalEventToken`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ExternalEventToken {
    /// The token's id: the part before the `.` in a bearer credential.
    pub id: String,
    /// The token's secret: the part after the `.`.
    pub secret: String,
    /// Whether it is accepted.
    pub status: TokenStatus,
    /// When it was minted.
    pub created_at: jiff::Timestamp,
    /// When it was revoked; `None` while active.
    pub revoked_at: Option<jiff::Timestamp>,
    /// The event type it creates.
    pub event_type: crate::event_store::EventType,
    /// Cross-tenant write fix (docs/architecture.md's own write-up of
    /// these passes) - `EventReadToken.scope`'s own write-side
    /// counterpart: set at minting time (`create_external_event_token`)
    /// by whichever admin issues this token, independent of that
    /// admin's own `access_mapping.scope`. Same null-is-unrestricted
    /// semantics, checked by `event_store::owner_scope_satisfied` in
    /// `create_external_event` - a token naming a scope may create
    /// events only for the owner it names.
    pub scope: Option<String>,
}

/// See `variant DirectCreationToken`. Same shape as `ExternalEventToken`
/// above, `scope` included.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DirectCreationToken {
    /// The token's id: the part before the `.` in a bearer credential.
    pub id: String,
    /// The token's secret: the part after the `.`.
    pub secret: String,
    /// Whether it is accepted.
    pub status: TokenStatus,
    /// When it was minted.
    pub created_at: jiff::Timestamp,
    /// When it was revoked; `None` while active.
    pub revoked_at: Option<jiff::Timestamp>,
    /// The event type it creates.
    pub event_type: crate::event_store::EventType,
    /// The one owner it may create events for; `None` for any.
    pub scope: Option<String>,
}

/// See `variant CommandToken`. Same shape as `ExternalEventToken`/
/// `DirectCreationToken` above, scoped to a `CommandType` instead of an
/// `EventType`, `scope` included - checked by
/// `event_store::owner_scope_satisfied` in `authorise_command_trigger`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CommandToken {
    /// The token's id: the part before the `.` in a bearer credential.
    pub id: String,
    /// The token's secret: the part after the `.`.
    pub secret: String,
    /// Whether it is accepted.
    pub status: TokenStatus,
    /// When it was minted.
    pub created_at: jiff::Timestamp,
    /// When it was revoked; `None` while active.
    pub revoked_at: Option<jiff::Timestamp>,
    /// The command type it submits.
    pub command_type: crate::event_store::CommandType,
    /// The one owner it may submit commands for; `None` for any.
    pub scope: Option<String>,
}

/// See `entity AccessToken`'s `purpose` field - a Rust sum type over the
/// four variants stands in for it directly, the same "the enum variant
/// tag is the purpose" treatment `Event.origin`/`EventOrigin` gets, so
/// there is no separate `purpose` field to carry: matching on this enum
/// already tells the four apart. Exists for `RevokeToken`, the one rule
/// that operates on "any `AccessToken`" polymorphically rather than on one
/// concrete variant.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub enum AccessToken {
    /// Lets an external system create one event type.
    ExternalEventToken(ExternalEventToken),
    /// Lets a caller create one event type without a command.
    DirectCreationToken(DirectCreationToken),
    /// Lets a REST caller submit one command type.
    CommandToken(CommandToken),
    /// Lets a REST caller read one event type.
    EventReadToken(EventReadToken),
}

impl AccessToken {
    fn status(&self) -> TokenStatus {
        match self {
            AccessToken::ExternalEventToken(t) => t.status,
            AccessToken::DirectCreationToken(t) => t.status,
            AccessToken::CommandToken(t) => t.status,
            AccessToken::EventReadToken(t) => t.status,
        }
    }

    /// `token_scope` from `rule RevokeToken`: `token.command_type.bounded_context`
    /// for a `CommandToken`, `token.event_type.bounded_context` for the
    /// other three.
    fn scope(&self) -> &BoundedContext {
        match self {
            AccessToken::ExternalEventToken(t) => &t.event_type.bounded_context,
            AccessToken::DirectCreationToken(t) => &t.event_type.bounded_context,
            AccessToken::CommandToken(t) => &t.command_type.bounded_context,
            AccessToken::EventReadToken(t) => &t.event_type.bounded_context,
        }
    }

    /// The token's own owner scope (`None` = unrestricted) - not to be
    /// confused with [`scope`](Self::scope) above, which is `RevokeToken`'s
    /// bounded-context `token_scope`.
    fn owner_scope(&self) -> Option<&str> {
        match self {
            AccessToken::ExternalEventToken(t) => t.scope.as_deref(),
            AccessToken::DirectCreationToken(t) => t.scope.as_deref(),
            AccessToken::CommandToken(t) => t.scope.as_deref(),
            AccessToken::EventReadToken(t) => t.scope.as_deref(),
        }
    }
}

/// Library-level errors this module's own rules reject for - an
/// enumerable, closed set, unlike a bounded context's own
/// `CommandDecision::Rejected` (see crate::error and
/// docs/architecture.md §4.1).
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum Error {
    /// This Role is not active.
    #[error("this Role is not active")]
    RoleNotActive,

    /// This RoleAccessMapping is not active.
    #[error("this RoleAccessMapping is not active")]
    GrantNotActive,

    /// This grant's access level is too low for this action.
    #[error("this grant's access level is too low for this action")]
    InsufficientAccessLevel,

    /// Shared schema, projection rebuild, bounded-context archival, or
    /// cross-grantor private-field grant listing changes need an admin grant
    /// with no owner scope; they affect or expose data for every owner in the
    /// bounded context.
    #[error(
        "schema, projection rebuild, bounded-context archival, and cross-grantor private-field grant listing require an unscoped admin grant"
    )]
    UnscopedAdminRequired,

    /// This RoleAccessMapping is scoped to a different bounded context.
    #[error("this RoleAccessMapping is scoped to a different bounded context")]
    GrantBoundedContextMismatch,

    /// Cross-tenant read/write/delegation fix (docs/architecture.md's own
    /// write-up of these passes): a grant/token names a `scope` and either
    /// the record's own type declares an owner dimension whose derived owner
    /// differs from `scope` or is not yet established, a scoped admin tries
    /// to delegate or revoke a capability on a target grant whose `scope`
    /// does not equal `admin.scope`, or a scoped caller tries to mint a
    /// blanket (recordless) private-field grant - fail-closed, the same
    /// "affirmatively provable, not merely un-contradicted" framing every
    /// caller of this variant shares. Single-record surfaces
    /// (`projections::query_projection`, `event_store::inspect_event`,
    /// `event_store::authorise_command_submission`/
    /// `authorise_command_trigger`/`create_external_event`/
    /// `create_direct_event`, `grant_capability`/`revoke_capability`,
    /// `grant_private_field_access_for_event`/
    /// `grant_private_field_access_for_command`) reject outright with this;
    /// multi-record read surfaces (`event_store::query_events`/`count_events`/
    /// `deliver_to_subscriptions`/`fetch_events`/`consume_events`, and
    /// `capabilityDelegation` for scoped ordinary admins) never construct it
    /// at all - out-of-scope entries are filtered out of the result, not a
    /// reason to fail the whole call.
    #[error("this grant is scoped to a value that does not match this record's own owner")]
    GrantScopeMismatch,

    /// `projections::query_projection`'s own whole-instance capability
    /// gate (`Projection::REQUIRES_CAPABILITY`, docs/architecture.md's
    /// write-up of capabilities, replacing issue #17's `Role.name` team
    /// gate): a projection requires a capability and the querying
    /// `access_mapping.capabilities` does not hold it. Kept distinct
    /// from `GrantScopeMismatch` above even though both reject a
    /// `query_projection` call - that one is about tenant ownership of
    /// one instance, this one is about holding the capability to query
    /// the projection at all, and the two are independent, composable
    /// checks (a projection may declare both). A caller-facing surface
    /// must not hand this back as it is: it answers exactly as for a
    /// projection that does not exist, so the refusal is no oracle for the
    /// projection's existence.
    #[error("this grant does not hold the capability this projection requires to query it")]
    CapabilityNotHeld,

    /// A capability name that is not well formed
    /// ([`valid_capability_name`]).
    #[error("a capability name is lowercase letters, digits, '_' and '-', 1 to 64 characters")]
    InvalidCapabilityName,

    /// The grant already holds this capability, or the change would give
    /// it more than [`MAX_CAPABILITIES`].
    #[error("this grant already holds this capability, or holds the most capabilities allowed")]
    CapabilityNotAdded,

    /// The grant does not hold the capability being revoked.
    #[error("this grant does not hold this capability")]
    CapabilityNotRevoked,

    /// An admin may only hand out, or take back, a capability in its own
    /// `delegable` set, on another grant in its own bounded context.
    #[error("this capability is not one this admin grant may delegate here")]
    CapabilityNotDelegable,

    /// An admin may not change the capabilities of its own grant, even
    /// one it may delegate (`SelfGrantRefused`).
    #[error("an admin grant cannot change its own capabilities")]
    SelfGrantRefused,

    /// The private-field mechanism's own grant-time check: `event =
    /// null or is_default_private_reader(event, access_mapping)` (and the
    /// `command` sibling) from `rule GrantPrivateFieldAccessForEvent`/
    /// `GrantPrivateFieldAccessForCommand`. Only ever constructed for a
    /// per-record grant - a blanket one (naming neither) names nothing to
    /// check yet, and is trusted at grant time, re-derived at every read
    /// instead (see `event_store::is_default_private_reader`'s own doc
    /// comment).
    #[error("the caller is not this record's own default private reader")]
    NotDefaultPrivateReader,

    /// A grant named a `field` that the record's type does not declare
    /// private, or, on a blanket grant, an empty one.
    #[error("this field is not declared private on this record's type")]
    PrivateFieldNotDeclared,

    /// `rule RevokePrivateFieldAccess`'s own guard: only the `Role` that
    /// made a `PrivateFieldGrant` may end it - not the grantee, and not an
    /// admin. The self-service counterpart to every other grant in this
    /// module needing a superadmin/admin to revoke it.
    #[error("only the Role that made this PrivateFieldGrant may revoke it")]
    NotGrantor,

    /// This PrivateFieldGrant is not active.
    #[error("this PrivateFieldGrant is not active")]
    PrivateFieldGrantNotActive,

    /// A named `event`/`command` belongs to a different bounded context
    /// than the grantor's own `access_mapping` - the `PrivateFieldGrant`
    /// counterpart to `GrantBoundedContextMismatch` above, kept distinct
    /// since the message names the right entity.
    #[error("this record does not belong to the grantor's own bounded context")]
    PrivateFieldRecordWrongBoundedContext,

    /// This AccessToken is not active.
    #[error("this AccessToken is not active")]
    TokenNotActive,

    /// Only an active superadmin Role may perform this action.
    #[error("only an active superadmin Role may perform this action")]
    NotSuperadmin,

    /// No active Role's external_subject matches this JWT's subject claim.
    #[error("no active Role's external_subject matches this JWT's subject claim")]
    UnrecognisedSubject,

    /// This external_subject is already claimed by another active Role.
    #[error("this external_subject is already claimed by another active Role")]
    ExternalSubjectAlreadyClaimed,

    /// This Role already holds an active RoleAccessMapping for this bounded context.
    #[error("this Role already holds an active RoleAccessMapping for this bounded context")]
    DuplicateActiveMapping,

    #[error("the presented JWT is malformed: {0}")]
    /// The presented JWT is malformed.
    MalformedJwt(String),

    /// The presented JWT has no key id (kid) header, so no JWKS entry can verify it.
    #[error("the presented JWT has no key id (kid) header, so no JWKS entry can verify it")]
    JwtMissingKeyId,

    #[error(
        "the presented JWT's key id (kid) doesn't match any key in the trusted IdP's JWKS, \
         even after a refetch"
    )]
    /// The JWT's key id matches no key in the IdP's JWKS, even after a
    /// refetch.
    UnknownSigningKey,

    #[error("the presented JWT failed verification: {0}")]
    /// The JWT failed verification: signature, issuer, audience or time.
    JwtVerificationFailed(String),

    #[error("the presented JWT's verified claims have no {0} claim to trust as the subject")]
    /// The verified claims lack the configured subject claim.
    MissingSubjectClaim(String),

    #[error("fetching the trusted IdP's JWKS failed: {0}")]
    /// Fetching the IdP's JWKS failed.
    JwksFetchFailed(String),

    /// `rule CreateEventReadToken`'s first `start_at_sequence`/
    /// `start_at_time` guard: `start_from` (after its own `?? beginning`
    /// default) resolves to `at_sequence`, but `start_at_sequence` is
    /// absent, or `start_at_time` is present alongside it.
    #[error("start_from = at_sequence requires start_at_sequence and forbids start_at_time")]
    StartAtSequenceMismatch,

    /// Same guard's `at_time` counterpart.
    #[error("start_from = at_time requires start_at_time and forbids start_at_sequence")]
    StartAtTimeMismatch,

    /// Same guard's `beginning`/`latest` counterpart - neither of these
    /// two takes a value, so naming one anyway is refused rather than
    /// silently ignored (see `create_event_read_token`'s own doc
    /// comment).
    #[error("start_from = beginning or latest forbids both start_at_sequence and start_at_time")]
    StartAtValueNotAllowed,

    /// The four token-minting rules and `RevokeToken`: a scoped admin grant
    /// may only mint or revoke tokens within its own scope
    /// (docs/architecture.md §92).
    #[error(
        "this admin grant is scoped, so a token it mints or revokes must have the same \
         scope (a minted one may omit it to inherit that scope)"
    )]
    TokenScopeBeyondGrant,
}

impl SkiljRejection for Error {
    fn code(&self) -> &str {
        match self {
            Error::RoleNotActive => "role_not_active",
            Error::GrantNotActive => "grant_not_active",
            Error::InsufficientAccessLevel => "insufficient_access_level",
            Error::GrantBoundedContextMismatch => "grant_bounded_context_mismatch",
            Error::GrantScopeMismatch => "grant_scope_mismatch",
            Error::UnscopedAdminRequired => "unscoped_admin_required",
            Error::TokenScopeBeyondGrant => "token_scope_beyond_grant",
            Error::CapabilityNotHeld => "capability_not_held",
            Error::InvalidCapabilityName => "invalid_capability_name",
            Error::CapabilityNotAdded => "capability_not_added",
            Error::CapabilityNotRevoked => "capability_not_revoked",
            Error::CapabilityNotDelegable => "capability_not_delegable",
            Error::SelfGrantRefused => "self_grant_refused",
            Error::NotDefaultPrivateReader => "not_default_private_reader",
            Error::PrivateFieldNotDeclared => "private_field_not_declared",
            Error::NotGrantor => "not_grantor",
            Error::PrivateFieldGrantNotActive => "private_field_grant_not_active",
            Error::PrivateFieldRecordWrongBoundedContext => {
                "private_field_record_wrong_bounded_context"
            }
            Error::TokenNotActive => "token_not_active",
            Error::NotSuperadmin => "not_superadmin",
            Error::UnrecognisedSubject => "unrecognised_subject",
            Error::ExternalSubjectAlreadyClaimed => "external_subject_already_claimed",
            Error::DuplicateActiveMapping => "duplicate_active_mapping",
            Error::MalformedJwt(_) => "malformed_jwt",
            Error::JwtMissingKeyId => "jwt_missing_key_id",
            Error::UnknownSigningKey => "unknown_signing_key",
            Error::JwtVerificationFailed(_) => "jwt_verification_failed",
            Error::MissingSubjectClaim(_) => "missing_subject_claim",
            Error::JwksFetchFailed(_) => "jwks_fetch_failed",
            Error::StartAtSequenceMismatch => "start_at_sequence_mismatch",
            Error::StartAtTimeMismatch => "start_at_time_mismatch",
            Error::StartAtValueNotAllowed => "start_at_value_not_allowed",
        }
    }

    fn message(&self) -> String {
        self.to_string()
    }
}

/// Cross-tenant read fix (docs/architecture.md's own write-up of these
/// passes) - `snapshot_query::inspect_snapshot_field`'s own enforcement,
/// the identical single-record, fail-closed shape
/// `projections::query_projection`'s inline `access_mapping.scope`-vs-
/// instance-owner check already has (kept as its own tiny function here,
/// rather than inlined the same way, only because `inspectSnapshot` has
/// no other pure-function layer of its own for it to join - `event_owner_scope_satisfied`/
/// `command_owner_scope_satisfied` are functions in their own right for
/// the opposite reason, several call sites each). Holds when `scope` is
/// `None` (unrestricted - every caller's behaviour before `scope`
/// existed), or `owner` is `Some` and equal to it. Does not hold - fails
/// closed - when `scope` is `Some` and `owner` is either a different
/// value or `None` (not yet established): the identical "affirmatively
/// provable, not merely un-contradicted" stance every sibling in this
/// pass already takes.
pub fn scope_matches_owner(owner: Option<&str>, scope: Option<&str>) -> bool {
    match scope {
        None => true,
        Some(scope) => owner == Some(scope),
    }
}

/// Most capabilities one grant may hold, and most it may delegate
/// (`invariant CapabilitiesAreWellFormed`); the same number the database
/// statement that adds one enforces
/// ([`crate::db::MAX_CAPABILITIES_PER_MAPPING`]).
pub const MAX_CAPABILITIES: usize = 16;

/// `valid_capability_name` in the spec: lowercase ASCII letters, digits,
/// `_` and `-`, one to sixty-four characters.
pub fn valid_capability_name(name: &str) -> bool {
    (1..=64).contains(&name.len())
        && name
            .bytes()
            .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'_' || b == b'-')
}

/// "Does this grant hold the capability a projection or a private field
/// requires": the one test `projections::query_projection`'s whole-
/// projection gate and `event_store::entitled_to_read_private_field`'s
/// `Capability` arm both come down to. Kept as one function so a change
/// to what holding a capability means has exactly one definition to
/// update. Vacuously true when `required` is `None`. Deliberately looks
/// at nothing but the grant's own `capabilities`: not its `level`, not
/// its `delegable` set, not its Role's `superadmin` flag.
pub fn mapping_holds_capability(mapping: &RoleAccessMapping, required: Option<&str>) -> bool {
    match required {
        None => true,
        Some(name) => mapping.capabilities.contains(name),
    }
}

/// Who is changing a grant's capabilities (`rule GrantCapabilityAsSuperadmin`
/// and `rule GrantCapabilityAsAdmin`, and their revoke twins).
#[derive(Debug, Clone, Copy)]
#[expect(
    clippy::exhaustive_enums,
    reason = "#[non_exhaustive] would break 0.4's semver; add it with the next minor release"
)]
pub enum CapabilityActor<'a> {
    /// A superadmin Role: any grant, any well-formed name, its own grant
    /// included.
    Superadmin(&'a Role),
    /// A context admin's own grant: only another grant of its own bounded
    /// context, only a name in its own `delegable` set.
    Admin(&'a RoleAccessMapping),
}

fn check_capability_actor(
    actor: CapabilityActor<'_>,
    target: &RoleAccessMapping,
    capability: &str,
) -> crate::error::Result<()> {
    if target.status != RoleStatus::Active {
        return Err(Error::GrantNotActive.into());
    }
    match actor {
        CapabilityActor::Superadmin(caller) => require_active_superadmin(caller),
        CapabilityActor::Admin(admin) => {
            if admin.status != RoleStatus::Active {
                return Err(Error::GrantNotActive.into());
            }
            if admin.level != AccessLevel::Admin {
                return Err(Error::InsufficientAccessLevel.into());
            }
            if !admin.bounded_context.same_as(&target.bounded_context) {
                return Err(Error::GrantBoundedContextMismatch.into());
            }
            if admin.scope.is_some() && target.scope != admin.scope {
                return Err(Error::GrantScopeMismatch.into());
            }
            if admin.role == target.role {
                return Err(Error::SelfGrantRefused.into());
            }
            if !admin.delegable.contains(capability) {
                return Err(Error::CapabilityNotDelegable.into());
            }
            Ok(())
        }
    }
}

/// See `rule GrantCapabilityAsSuperadmin` and `rule GrantCapabilityAsAdmin`.
/// A scoped admin (`admin.scope.is_some()`) may delegate only to an active
/// target grant with the exact same `scope` (`Error::GrantScopeMismatch`
/// otherwise); unscoped admins and superadmins remain bounded-context-wide.
/// Returns the mapping as it should be stored; authorized persistence must go
/// through [`crate::db::change_mapping_capability_checked_with_trail`] (or
/// [`crate::db::change_mapping_capability_with_trail`]), which locks and
/// revalidates actor authority, scope, and target state together with the
/// access trail. Raw [`crate::db::add_mapping_capability`] is a low-level
/// column updater that bypasses actor and scope checks.
pub fn grant_capability(
    actor: CapabilityActor<'_>,
    target: &RoleAccessMapping,
    capability: &str,
) -> crate::error::Result<RoleAccessMapping> {
    check_capability_actor(actor, target, capability)?;
    if !valid_capability_name(capability) {
        return Err(Error::InvalidCapabilityName.into());
    }
    if target.capabilities.contains(capability) || target.capabilities.len() >= MAX_CAPABILITIES {
        return Err(Error::CapabilityNotAdded.into());
    }
    let mut updated = target.clone();
    updated.capabilities.insert(capability.to_owned());
    Ok(updated)
}

/// See `rule RevokeCapabilityAsSuperadmin` and `rule RevokeCapabilityAsAdmin`.
/// Authorized persistence must go through
/// [`crate::db::change_mapping_capability_checked_with_trail`] (or
/// [`crate::db::change_mapping_capability_with_trail`]), which locks and
/// revalidates actor authority, scope, and target state together with the
/// access trail; raw [`crate::db::remove_mapping_capability`] does not
/// revalidate actor authority or scope.
pub fn revoke_capability(
    actor: CapabilityActor<'_>,
    target: &RoleAccessMapping,
    capability: &str,
) -> crate::error::Result<RoleAccessMapping> {
    check_capability_actor(actor, target, capability)?;
    if !target.capabilities.contains(capability) {
        return Err(Error::CapabilityNotRevoked.into());
    }
    let mut updated = target.clone();
    updated.capabilities.remove(capability);
    Ok(updated)
}

/// See `rule SetDelegableCapabilities`. Lowering the set does not reach
/// back: capabilities the admin already granted stay where they are.
pub fn set_delegable_capabilities(
    caller: &Role,
    target: &RoleAccessMapping,
    delegable: std::collections::BTreeSet<String>,
) -> crate::error::Result<RoleAccessMapping> {
    require_active_superadmin(caller)?;
    if target.status != RoleStatus::Active {
        return Err(Error::GrantNotActive.into());
    }
    if target.level != AccessLevel::Admin {
        return Err(Error::InsufficientAccessLevel.into());
    }
    if delegable.len() > MAX_CAPABILITIES || !delegable.iter().all(|c| valid_capability_name(c)) {
        return Err(Error::InvalidCapabilityName.into());
    }
    let mut updated = target.clone();
    updated.delegable = delegable;
    Ok(updated)
}

/// Reused by `bootstrap::add_bounded_context`/
/// `bootstrap::list_bounded_contexts` (both `facing caller: Superadmin`,
/// the same actor every rule in this module already checks this way),
/// and by `skilj-graphql`'s superadmin-only resolvers, which check it
/// before any lookup (docs/architecture.md §139).
pub fn require_active_superadmin(caller: &Role) -> crate::error::Result<()> {
    if caller.status != RoleStatus::Active {
        return Err(Error::RoleNotActive.into());
    }
    if !caller.superadmin {
        return Err(Error::NotSuperadmin.into());
    }
    Ok(())
}

/// A deployment's trust configuration for exactly one external IdP - see
/// the identity resolution note above `entity Role` and docs/
/// [architecture.md §6](../../../docs/architecture.md#idp-trust-configuration). Runtime/library configuration, not domain state,
/// the same register the spec's own note gives the in-memory event
/// cache's startup warm-up count: nothing in the domain reads or writes
/// these values, they only parameterise `verify_and_extract_subject`
/// below.
#[derive(Debug, Clone)]
pub struct IdpConfig {
    /// Where the IdP publishes its signing keys.
    pub jwks_endpoint: reqwest::Url,
    /// The `iss` a JWT must carry.
    pub issuer: String,
    /// The algorithm a JWT must be signed with.
    pub signing_algorithm: SigningAlgorithm,
    /// The `aud` values a JWT must carry (at least one of) to be accepted:
    /// this deployment's own client id(s) at the IdP. Required, never
    /// empty. An IdP issues tokens to every application registered with
    /// it, all under the same `issuer` and signing keys, so without this
    /// check a token issued to any *other* application at the same IdP
    /// would be accepted here as its user (docs/architecture.md §81).
    pub audiences: Vec<String>,
    /// Defaults to `"sub"`, the standard JWT subject claim - the one
    /// degree of freedom the spec's own note leaves step 2 ("SkilJ
    /// trusts the subject claim of a verified JWT... configurable" per
    /// the identity resolution note's closing paragraph).
    pub subject_claim: String,
    /// The [`Role::identity_subject_key`] a role created without one gets:
    /// the kind of data subject this IdP's users are (e.g. `customer`).
    /// `None` by default.
    pub identity_subject_key: Option<String>,
}

impl IdpConfig {
    /// `audience` is the `aud` value the IdP puts in tokens issued for
    /// this deployment (usually its client id there); see
    /// [`audiences`](Self::audiences). More can be accepted with
    /// [`with_additional_audience`](Self::with_additional_audience).
    pub fn new(
        jwks_endpoint: reqwest::Url,
        issuer: impl Into<String>,
        audience: impl Into<String>,
        signing_algorithm: SigningAlgorithm,
    ) -> Self {
        Self {
            jwks_endpoint,
            issuer: issuer.into(),
            signing_algorithm,
            audiences: vec![audience.into()],
            subject_claim: "sub".to_string(),
            identity_subject_key: None,
        }
    }

    /// Also accept tokens whose `aud` is `audience` - for a deployment
    /// reached through more than one client registration at the same IdP
    /// (a web app and a CLI, say).
    pub fn with_additional_audience(mut self, audience: impl Into<String>) -> Self {
        self.audiences.push(audience.into());
        self
    }

    /// Trusts `claim` as the subject instead of `sub`.
    pub fn with_subject_claim(mut self, claim: impl Into<String>) -> Self {
        self.subject_claim = claim.into();
        self
    }

    /// Roles created without an identity subject key get `subject_key`:
    /// this IdP's users are data subjects of that kind, and read their own
    /// sensitive fields only under it (see [`Role::identity_subject_key`]).
    pub fn with_identity_subject_key(mut self, subject_key: impl Into<String>) -> Self {
        self.identity_subject_key = Some(subject_key.into());
        self
    }
}

/// The signing algorithms `IdpConfig` accepts - asymmetric only.
/// `jsonwebtoken::Algorithm` also offers HMAC variants, deliberately not
/// wrapped here: an HMAC signature is verified with the same secret it
/// was signed with, which would mean this process and the external IdP
/// sharing a symmetric secret - a trust shape the spec's own "SkilJ does
/// not authenticate GraphQL callers itself; it delegates to a trusted
/// external identity provider" framing doesn't fit. SkilJ only ever
/// verifies a JWT an external IdP already signed with its own private
/// key.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum SigningAlgorithm {
    /// RSA PKCS#1 v1.5 with SHA-256.
    Rs256,
    /// RSA PKCS#1 v1.5 with SHA-384.
    Rs384,
    /// RSA PKCS#1 v1.5 with SHA-512.
    Rs512,
    /// ECDSA on P-256 with SHA-256.
    Es256,
    /// ECDSA on P-384 with SHA-384.
    Es384,
}

impl SigningAlgorithm {
    fn to_jsonwebtoken(self) -> jsonwebtoken::Algorithm {
        match self {
            SigningAlgorithm::Rs256 => jsonwebtoken::Algorithm::RS256,
            SigningAlgorithm::Rs384 => jsonwebtoken::Algorithm::RS384,
            SigningAlgorithm::Rs512 => jsonwebtoken::Algorithm::RS512,
            SigningAlgorithm::Es256 => jsonwebtoken::Algorithm::ES256,
            SigningAlgorithm::Es384 => jsonwebtoken::Algorithm::ES384,
        }
    }
}

/// Caches an IdP's JWKS (JSON Web Key Set), keyed by each key's own
/// `kid` - see [docs/architecture.md §6](../../../docs/architecture.md#idp-trust-configuration) for why this is reactive-refresh
/// rather than a background-timer poll: a JWT whose `kid` isn't already
/// cached, or a key set past its maximum age, triggers one refetch of the whole set before giving
/// up, rather than a task refreshing on a schedule nothing here needs to
/// manage the lifecycle of. `min_refetch_interval` (a few seconds', not
/// configurable - an internal safety margin, not a tuning knob) is what
/// keeps a caller presenting JWTs with garbage `kid` values from cheaply
/// forcing a refetch on every single request.
///
/// One `JwksCache` per `IdpConfig`, held for the process's lifetime
/// (`Skilj` holds one, built once in `.build()`) - never reconstructed
/// per request, so its cached keys and refetch timer persist exactly the
/// way this design depends on.
pub struct JwksCache {
    client: reqwest::Client,
    /// Bounds each JWKS fetch end to end (connect, send, read). The
    /// refetch runs while holding `last_refetch`, so an unbounded fetch
    /// against an IdP endpoint that accepted the connection and then
    /// stalled held that lock forever: every later cache miss - including
    /// the refetch a real key rotation needs - queued behind it, and no
    /// JWT signed with a new key could be verified again until restart
    /// (docs/architecture.md §82).
    fetch_timeout: std::time::Duration,
    jwks_endpoint: reqwest::Url,
    min_refetch_interval: std::time::Duration,
    max_age: std::time::Duration,
    keys: tokio::sync::RwLock<CachedSigningKeys>,
    /// Held across the whole refetch, not just the timestamp update, so
    /// concurrent misses queue behind one in-flight fetch and then see
    /// its result - see `key_for`.
    last_refetch: tokio::sync::Mutex<Option<std::time::Instant>>,
}

#[derive(Default)]
struct CachedSigningKeys {
    keys: std::collections::HashMap<String, jsonwebtoken::DecodingKey>,
    fetched_at: Option<std::time::Instant>,
}

impl CachedSigningKeys {
    fn fresh(&self, max_age: std::time::Duration) -> bool {
        self.fetched_at.is_some_and(|at| at.elapsed() < max_age)
    }
}

impl JwksCache {
    /// How long one JWKS fetch may take before it fails with
    /// `JwksFetchFailed`.
    pub const DEFAULT_FETCH_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(10);

    /// Maximum lifetime of a fetched key set, including cache hits.
    /// Expired keys are refused if refreshing the set fails.
    pub const DEFAULT_MAX_AGE: std::time::Duration = std::time::Duration::from_secs(300);

    /// Overrides the maximum key-set age. A known key needs a successful
    /// refresh after this age. Refresh attempts remain throttled to one
    /// per five seconds, so shorter lifetimes can temporarily reject JWTs.
    pub fn with_max_age(mut self, max_age: std::time::Duration) -> Self {
        self.max_age = max_age;
        self
    }

    /// Overrides [`DEFAULT_FETCH_TIMEOUT`](Self::DEFAULT_FETCH_TIMEOUT).
    pub fn with_fetch_timeout(mut self, timeout: std::time::Duration) -> Self {
        self.fetch_timeout = timeout;
        self
    }

    /// A cache for the JWKS at `jwks_endpoint`, empty until the first JWT is
    /// verified.
    pub fn new(jwks_endpoint: reqwest::Url) -> Self {
        Self {
            client: reqwest::Client::new(),
            fetch_timeout: Self::DEFAULT_FETCH_TIMEOUT,
            jwks_endpoint,
            min_refetch_interval: std::time::Duration::from_secs(5),
            max_age: Self::DEFAULT_MAX_AGE,
            keys: tokio::sync::RwLock::new(CachedSigningKeys::default()),
            last_refetch: tokio::sync::Mutex::new(None),
        }
    }

    /// The cached `DecodingKey` for `kid`, refetching the whole JWKS
    /// document once first when it isn't already cached and the minimum
    /// refetch interval has elapsed since the last attempt (whether or
    /// not that attempt found the key being looked for now) - `None`
    /// either way it still can't be found, which
    /// `verify_and_extract_subject` below turns into
    /// `Error::UnknownSigningKey`.
    ///
    /// Single-flight: the refetch runs while holding `last_refetch`, and
    /// the cache is checked again once that lock is acquired. A caller
    /// that missed while another caller's fetch was in flight therefore
    /// waits for it and finds the key, rather than seeing a refetch "too
    /// recent" and being rejected - which used to 401 every concurrent
    /// request on a cold start or an IdP key rotation.
    async fn key_for(&self, kid: &str) -> crate::error::Result<Option<jsonwebtoken::DecodingKey>> {
        {
            let cached = self.keys.read().await;
            if cached.fresh(self.max_age) {
                if let Some(key) = cached.keys.get(kid) {
                    return Ok(Some(key.clone()));
                }
            }
        }

        let mut last_refetch = self.last_refetch.lock().await;
        {
            let cached = self.keys.read().await;
            if cached.fresh(self.max_age) {
                if let Some(key) = cached.keys.get(kid) {
                    return Ok(Some(key.clone()));
                }
            }
        }
        let now = std::time::Instant::now();
        if last_refetch.is_some_and(|last| now.duration_since(last) < self.min_refetch_interval) {
            return Ok(None);
        }
        *last_refetch = Some(now);

        self.refetch().await?;
        let cached = self.keys.read().await;
        Ok(cached
            .fresh(self.max_age)
            .then(|| cached.keys.get(kid).cloned())
            .flatten())
    }

    #[tracing::instrument(skip_all, fields(jwks_endpoint = %self.jwks_endpoint))]
    async fn refetch(&self) -> crate::error::Result<()> {
        let jwks: jsonwebtoken::jwk::JwkSet = self
            .client
            .get(self.jwks_endpoint.clone())
            .timeout(self.fetch_timeout)
            .send()
            .await
            .map_err(|e| Error::JwksFetchFailed(e.to_string()))?
            .error_for_status()
            .map_err(|e| Error::JwksFetchFailed(e.to_string()))?
            .json()
            .await
            .map_err(|e| Error::JwksFetchFailed(e.to_string()))?;

        let mut keys = self.keys.write().await;
        keys.keys.clear();
        for jwk in &jwks.keys {
            let (Some(kid), Ok(decoding_key)) = (
                jwk.common.key_id.clone(),
                jsonwebtoken::DecodingKey::from_jwk(jwk),
            ) else {
                continue;
            };
            keys.keys.insert(kid, decoding_key);
        }
        keys.fetched_at = Some(std::time::Instant::now());
        Ok(())
    }
}

/// Step 1 of the identity resolution note above `entity Role`: verifies
/// `jwt`'s signature against `config`'s trusted IdP (fetching/caching its
/// JWKS via `cache` as needed), then step 2, pulling out - and trusting -
/// only `config.subject_claim`. Everything else in the JWT's claims is
/// read by nobody: `jsonwebtoken::decode` verifies the signature,
/// `issuer`, audience, algorithm, `exp` and `nbf`, but claims are
/// decoded into a generic JSON map rather than a fixed struct, since
/// `subject_claim` is configurable rather than always `"sub"`.
///
/// Genuine I/O (JWKS fetch on a cache miss), so - unlike every function
/// above in this module - not a pure function `skilj-core`'s own test
/// suite exercises via plain unit tests; see this crate's `tests/`
/// directory for its own JWKS-serving test harness instead. Called by
/// `skilj-graphql`'s auth extractor, once per request that presents a
/// bearer JWT; its output is what `resolve_role_by_external_subject`
/// below takes as `verified_subject`.
pub async fn verify_and_extract_subject(
    jwt: &str,
    config: &IdpConfig,
    cache: &JwksCache,
) -> crate::error::Result<String> {
    verify_jwt(jwt, config, cache).await.map(|v| v.subject)
}

/// What [`verify_jwt`] trusts from a verified JWT.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct VerifiedJwt {
    /// `config.subject_claim`'s value.
    pub subject: String,
    /// The last moment this token is still accepted: its `exp` plus the
    /// same leeway verification allows. A connection authenticated once
    /// and kept open (a GraphQL websocket) must stop being served by then
    /// (docs/architecture.md §135).
    pub valid_until: std::time::SystemTime,
}

/// [`verify_and_extract_subject`], also returning when the token expires.
pub async fn verify_jwt(
    jwt: &str,
    config: &IdpConfig,
    cache: &JwksCache,
) -> crate::error::Result<VerifiedJwt> {
    let header =
        jsonwebtoken::decode_header(jwt).map_err(|e| Error::MalformedJwt(e.to_string()))?;
    let kid = header.kid.ok_or(Error::JwtMissingKeyId)?;
    let Some(decoding_key) = cache.key_for(&kid).await? else {
        return Err(Error::UnknownSigningKey.into());
    };

    let mut validation = jsonwebtoken::Validation::new(config.signing_algorithm.to_jsonwebtoken());
    validation.set_issuer(&[&config.issuer]);
    // Audience is required, not optional: `IdpConfig::audiences` is
    // never empty, and a token with no `aud` at all is refused rather
    // than let through (`jsonwebtoken` otherwise only checks `aud` when
    // the token carries one). This used to be `validate_aud = false`,
    // after `Validation::new`'s own default (check against *no*
    // configured audience, rejecting every real OIDC token) broke a real
    // IdP - which accepted any token the same IdP issued to any other
    // application (docs/architecture.md §81).
    validation.set_audience(&config.audiences);
    validation.set_required_spec_claims(&["exp", "iss", "aud"]);
    // `nbf` is optional, but when a token carries one it isn't valid
    // before then (RFC 7519 §4.1.5). `jsonwebtoken` skips the check by
    // default; it uses the same leeway as `exp` (docs/architecture.md §111).
    validation.validate_nbf = true;

    let token_data = jsonwebtoken::decode::<serde_json::Map<String, serde_json::Value>>(
        jwt,
        &decoding_key,
        &validation,
    )
    .map_err(|e| Error::JwtVerificationFailed(e.to_string()))?;

    let subject = token_data
        .claims
        .get(&config.subject_claim)
        .and_then(|v| v.as_str())
        .map(str::to_string)
        .ok_or_else(|| Error::MissingSubjectClaim(config.subject_claim.clone()))?;
    // `exp` is a required claim and `decode` has already checked it is a
    // number in the future (within leeway), so this only reads it back.
    let exp = token_data
        .claims
        .get("exp")
        .and_then(|v| v.as_f64())
        .ok_or_else(|| Error::JwtVerificationFailed("exp is not a number".to_string()))?;
    // Clamped so an absurd `exp` can't overflow `SystemTime` (year 2106
    // is as good as never for a connection).
    let valid_until = std::time::UNIX_EPOCH
        + std::time::Duration::from_secs(exp.clamp(0.0, u32::MAX as f64) as u64)
        + std::time::Duration::from_secs(validation.leeway);
    Ok(VerifiedJwt {
        subject,
        valid_until,
    })
}

/// See the GraphQL identity resolution note above `entity Role`, step 3:
/// "That claim value resolves to the one active Role whose
/// external_subject matches it". The one pure part of the JWT-to-Role
/// resolution pipeline - step 1, verifying the presented JWT's signature
/// against the trusted IdP's JWKS, is a black box this engine doesn't own
/// ("a black box here, the same register as `protect_sensitive_fields`
/// and `generate_token_secret`" per the spec's own text), so it stays a
/// caller-supplied `verified_subject: &str` rather than something this
/// function fetches or verifies itself - the caller has already done
/// that and is handing over the JWT's trusted subject claim, nothing
/// else from it (step 2: "SkilJ trusts the subject claim of a verified
/// JWT, and nothing else in it"). `existing_roles` is every `Role` this
/// engine currently knows of, the same full-snapshot treatment
/// `create_role`'s own `existing_roles` gets below.
/// `UniqueActiveExternalSubject` is what makes "the one" well defined -
/// at most one active `Role` can ever match.
pub fn resolve_role_by_external_subject<'a>(
    verified_subject: &str,
    existing_roles: &'a [Role],
) -> crate::error::Result<&'a Role> {
    existing_roles
        .iter()
        .find(|r| r.status == RoleStatus::Active && r.external_subject == verified_subject)
        .ok_or_else(|| Error::UnrecognisedSubject.into())
}

/// See `rule CreateRole`. `id` is the value the caller's own
/// `generate_token_id()` already produced - not this function's to
/// generate, the same caller-supplied-black-box-output treatment
/// `next_sequence` gets elsewhere in this codebase (`generate_token_id`
/// is real, in `crate::shared`, a plain UUIDv4). `existing_roles` is
/// every `Role` this engine currently knows of, for the
/// `UniqueActiveExternalSubject` check - a full-snapshot parameter, the
/// same shape `consistency_boundary` takes `Event`s
/// in, since there's no single key to look this existential check up by.
#[allow(
    clippy::too_many_arguments,
    reason = "one argument per Role field the caller chooses, plus the caller and the snapshot the uniqueness check needs"
)]
pub fn create_role(
    caller: &Role,
    name: String,
    superadmin: bool,
    external_subject: String,
    identity_subject_key: Option<String>,
    existing_roles: &[Role],
    id: String,
    now: jiff::Timestamp,
) -> crate::error::Result<Role> {
    require_active_superadmin(caller)?;
    if existing_roles
        .iter()
        .any(|r| r.external_subject == external_subject && r.status == RoleStatus::Active)
    {
        return Err(Error::ExternalSubjectAlreadyClaimed.into());
    }

    Ok(Role {
        identity_subject_key,
        id,
        external_subject,
        name,
        superadmin,
        status: RoleStatus::Active,
        created_at: now,
        revoked_at: None,
    })
}

/// See `rule RevokeRole`. `active_mappings` is `role.access_mappings
/// where status = active` as already looked up by the caller - the same
/// "relationship projection resolved by the caller" treatment
/// `Role.access_mappings` gets everywhere else (see the doc comment on
/// `Role`). Returns the revoked `Role` and every mapping it just
/// cascaded the revocation to - together they *are*
/// `RevokedRoleImpliesMappingsRevoked`, established in the same
/// transaction rather than checked after the fact.
pub fn revoke_role(
    caller: &Role,
    role: &Role,
    active_mappings: &[RoleAccessMapping],
    now: jiff::Timestamp,
) -> crate::error::Result<(Role, Vec<RoleAccessMapping>)> {
    require_active_superadmin(caller)?;
    if role.status != RoleStatus::Active {
        return Err(Error::RoleNotActive.into());
    }

    let revoked_role = Role {
        status: RoleStatus::Revoked,
        revoked_at: Some(now),
        ..role.clone()
    };
    let revoked_mappings = active_mappings
        .iter()
        .cloned()
        .map(|m| RoleAccessMapping {
            status: RoleStatus::Revoked,
            revoked_at: Some(now),
            ..m
        })
        .collect();

    Ok((revoked_role, revoked_mappings))
}

/// See `rule GrantRoleAccessMapping`. `existing_mappings` is every
/// `RoleAccessMapping` this engine currently knows of, for the `not
/// exists RoleAccessMapping{role, bounded_context, status: active}`
/// check - same full-snapshot treatment as `create_role`'s
/// `existing_roles`.
#[allow(
    clippy::too_many_arguments,
    reason = "a rule function: each input it decides on is its own argument"
)]
pub fn grant_role_access_mapping(
    caller: &Role,
    role: &Role,
    bounded_context: &BoundedContext,
    level: AccessLevel,
    can_read_sensitive: bool,
    scope: Option<String>,
    existing_mappings: &[RoleAccessMapping],
    now: jiff::Timestamp,
) -> crate::error::Result<RoleAccessMapping> {
    require_active_superadmin(caller)?;
    if role.status != RoleStatus::Active {
        return Err(Error::RoleNotActive.into());
    }
    if bounded_context.status != crate::event_store::BoundedContextStatus::Active {
        return Err(crate::event_store::Error::BoundedContextArchived.into());
    }
    if existing_mappings.iter().any(|m| {
        &m.role == role && &m.bounded_context == bounded_context && m.status == RoleStatus::Active
    }) {
        return Err(Error::DuplicateActiveMapping.into());
    }

    Ok(RoleAccessMapping {
        role: role.clone(),
        bounded_context: bounded_context.clone(),
        level,
        can_read_sensitive,
        scope,
        capabilities: Default::default(),
        delegable: Default::default(),
        status: RoleStatus::Active,
        created_at: now,
        revoked_at: None,
    })
}

/// See `rule RevokeRoleAccessMapping`.
pub fn revoke_role_access_mapping(
    caller: &Role,
    access_mapping: &RoleAccessMapping,
    now: jiff::Timestamp,
) -> crate::error::Result<RoleAccessMapping> {
    require_active_superadmin(caller)?;
    if access_mapping.status != RoleStatus::Active {
        return Err(Error::GrantNotActive.into());
    }

    Ok(RoleAccessMapping {
        status: RoleStatus::Revoked,
        revoked_at: Some(now),
        ..access_mapping.clone()
    })
}

/// The grant-time check both minting rules share. With a record, the
/// grantor must be its default private reader: of the record when no
/// `field` is named (`is_default_private_reader`), of that field when one
/// is, which also requires the type to declare it private. A
/// `Capability`-kind field has no default reader, so naming one is
/// refused. Without a record there is nothing to check a name against, so
/// it is trusted here and re-derived at every read, as a blanket grant
/// always is; only an empty name, which could never match, is refused.
fn require_may_share<R: crate::event_store::PrivateFieldRecord>(
    record: Option<&R>,
    field: Option<&str>,
    role: &Role,
) -> crate::error::Result<()> {
    let Some(record) = record else {
        return match field {
            Some("") => Err(Error::PrivateFieldNotDeclared.into()),
            _ => Ok(()),
        };
    };
    let entitled = match field {
        None => crate::event_store::is_default_private_reader(record, role),
        Some(name) => {
            let declared = record
                .private_fields()
                .iter()
                .find(|p| p.field == name)
                .ok_or(Error::PrivateFieldNotDeclared)?;
            crate::event_store::private_field_default_reader(record, declared, role)
        }
    };
    if !entitled {
        return Err(Error::NotDefaultPrivateReader.into());
    }
    Ok(())
}

/// See `rule GrantPrivateFieldAccessForEvent`. `id` is the caller's own
/// `generate_token_id()` output, not this function's to generate - the
/// same treatment `create_role`'s `id`/every `create_*_token` function's
/// `id` already gets. `event: None` mints a blanket grant and requires an
/// unscoped grant (`access_mapping.scope.is_none()`); `Some` mints a
/// per-record one, checked against `event_owner_scope_satisfied` and
/// `require_may_share`. `field: None` shares every `Own`/`Addressed` field;
/// `Some` only that one.
pub fn grant_private_field_access_for_event(
    access_mapping: &RoleAccessMapping,
    grantee: &Role,
    event: Option<&crate::event_store::Event>,
    field: Option<&str>,
    id: String,
    now: jiff::Timestamp,
) -> crate::error::Result<PrivateFieldGrant> {
    if access_mapping.status != RoleStatus::Active {
        return Err(Error::GrantNotActive.into());
    }
    if grantee.status != RoleStatus::Active {
        return Err(Error::RoleNotActive.into());
    }
    match event {
        Some(event) => {
            if !event
                .bounded_context
                .same_as(&access_mapping.bounded_context)
            {
                return Err(Error::PrivateFieldRecordWrongBoundedContext.into());
            }
            if !crate::event_store::event_owner_scope_satisfied(
                event,
                access_mapping.scope.as_deref(),
            ) {
                return Err(Error::GrantScopeMismatch.into());
            }
        }
        None => {
            if access_mapping.scope.is_some() {
                return Err(Error::GrantScopeMismatch.into());
            }
        }
    }
    require_may_share(event, field, &access_mapping.role)?;
    Ok(PrivateFieldGrant {
        id,
        bounded_context: access_mapping.bounded_context.clone(),
        grantor: access_mapping.role.clone(),
        grantee: grantee.clone(),
        event_sequence: event.map(|e| e.sequence),
        command_id: None,
        field: field.map(str::to_string),
        status: TokenStatus::Active,
        created_at: now,
        revoked_at: None,
    })
}

/// See `rule GrantPrivateFieldAccessForCommand` - same shape and
/// reasoning as `grant_private_field_access_for_event` above, checked
/// against a `Command` and `command_owner_scope_satisfied` instead of an
/// `Event`.
pub fn grant_private_field_access_for_command(
    access_mapping: &RoleAccessMapping,
    grantee: &Role,
    command: Option<&crate::event_store::Command>,
    field: Option<&str>,
    id: String,
    now: jiff::Timestamp,
) -> crate::error::Result<PrivateFieldGrant> {
    if access_mapping.status != RoleStatus::Active {
        return Err(Error::GrantNotActive.into());
    }
    if grantee.status != RoleStatus::Active {
        return Err(Error::RoleNotActive.into());
    }
    match command {
        Some(command) => {
            if !command
                .bounded_context
                .same_as(&access_mapping.bounded_context)
            {
                return Err(Error::PrivateFieldRecordWrongBoundedContext.into());
            }
            if !crate::event_store::command_owner_scope_satisfied(
                command,
                access_mapping.scope.as_deref(),
            ) {
                return Err(Error::GrantScopeMismatch.into());
            }
        }
        None => {
            if access_mapping.scope.is_some() {
                return Err(Error::GrantScopeMismatch.into());
            }
        }
    }
    require_may_share(command, field, &access_mapping.role)?;
    Ok(PrivateFieldGrant {
        id,
        bounded_context: access_mapping.bounded_context.clone(),
        grantor: access_mapping.role.clone(),
        grantee: grantee.clone(),
        event_sequence: None,
        command_id: command.map(|c| c.id.clone()),
        field: field.map(str::to_string),
        status: TokenStatus::Active,
        created_at: now,
        revoked_at: None,
    })
}

/// See `rule RevokePrivateFieldAccess`. Only the Role that made a grant
/// may end it - not the grantee, and not an admin (`Error::NotGrantor`) -
/// the self-service counterpart to `revoke_role_access_mapping`'s own
/// superadmin-only guard just below.
pub fn revoke_private_field_access(
    access_mapping: &RoleAccessMapping,
    grant: &PrivateFieldGrant,
    now: jiff::Timestamp,
) -> crate::error::Result<PrivateFieldGrant> {
    if access_mapping.status != RoleStatus::Active {
        return Err(Error::GrantNotActive.into());
    }
    if access_mapping.role != grant.grantor {
        return Err(Error::NotGrantor.into());
    }
    if grant.status != TokenStatus::Active {
        return Err(Error::PrivateFieldGrantNotActive.into());
    }
    Ok(PrivateFieldGrant {
        status: TokenStatus::Revoked,
        revoked_at: Some(now),
        ..grant.clone()
    })
}

/// Checks whether `access_mapping` may list outgoing private-field grants
/// for `grantor_role_id` (or its own grants when `None`), returning the
/// authorized grantor role id.
///
/// Self-listing (`None` or equal to `access_mapping.role.id`) is open to
/// every active grant. Listing a different grantor requires an active,
/// unscoped `AccessLevel::Admin` grant: non-admins fail with
/// `Error::InsufficientAccessLevel`, and scoped admins fail with
/// `Error::UnscopedAdminRequired`.
pub(crate) fn authorize_private_field_grant_listing<'a>(
    access_mapping: &'a RoleAccessMapping,
    grantor_role_id: Option<&'a str>,
) -> crate::error::Result<&'a str> {
    if access_mapping.status != RoleStatus::Active {
        return Err(Error::GrantNotActive.into());
    }
    match grantor_role_id {
        None => Ok(&access_mapping.role.id),
        Some(id) if id == access_mapping.role.id => Ok(id),
        Some(id) if access_mapping.level == AccessLevel::Admin => {
            if access_mapping.scope.is_some() {
                return Err(Error::UnscopedAdminRequired.into());
            }
            Ok(id)
        }
        Some(_) => Err(Error::InsufficientAccessLevel.into()),
    }
}

/// See `rule ListPrivateFieldGrants`. `all_grants_in_context` is the
/// caller's own already-loaded snapshot - this bounded context's rows
/// alone, the same "pure function, I/O resolved before the call" split
/// every other rule in this crate follows - filtered here down to
/// `grantor`'s own (or, when `grantor` is omitted, the caller's own).
/// Naming a *different* grantor requires an unscoped
/// `access_mapping.level = admin` grant (`Error::InsufficientAccessLevel`
/// for non-admins, `Error::UnscopedAdminRequired` for scoped admins);
/// naming none, or naming oneself, needs no particular level - reading
/// back one's own decisions needs no grant beyond having made them.
/// Revoked grants are included, not filtered out - see the rule's own
/// `@guidance` for why.
pub fn list_private_field_grants(
    access_mapping: &RoleAccessMapping,
    grantor: Option<&Role>,
    all_grants_in_context: &[PrivateFieldGrant],
) -> crate::error::Result<Vec<PrivateFieldGrant>> {
    let subject_id = authorize_private_field_grant_listing(
        access_mapping,
        grantor.map(|role| role.id.as_str()),
    )?;
    Ok(all_grants_in_context
        .iter()
        .filter(|g| g.grantor.id == subject_id)
        .cloned()
        .collect())
}

/// One now-inactive `RoleAccessMapping`, identified the same way a live
/// `EventSubscription` connection already scopes itself - `role_id` plus
/// `bounded_context` name, never the full entity. `RevocationBroadcaster`'s
/// own publish payload.
#[derive(Debug, Clone)]
pub struct RevokedMapping {
    /// The role whose grant was revoked.
    pub role_id: String,
    /// The bounded context it was revoked on.
    pub bounded_context: String,
}

/// One revoked [`Role`], broadcast over [`RevocationBroadcaster`] so open
/// authenticated GraphQL WebSocket connections for that role close
/// immediately rather than waiting for JWT expiry (docs/architecture.md §272).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RevokedRole {
    /// The id of the revoked role.
    pub role_id: String,
}

/// `EventSubscription`'s and GraphQL WebSocket connections' broadcast channel,
/// alongside `event_store::EventBroadcaster` - drift audit finding #4
/// (2026-08-20, see project memory `skilj-drift-audit-2026-08-20`) and
/// docs/architecture.md §272. Fixes `RevocationClosesTheConnection`'s real gap:
/// the per-delivered-event re-check `resolvers::event_subscription` already
/// did only ever ran when an event happened to arrive, so a subscription in a
/// bounded context that had gone quiet stayed open indefinitely after its own
/// grant was revoked - exactly the scenario that guarantee's own spec text
/// exists to rule out ("the caller would wait on it indefinitely believing
/// itself current"). Likewise, an open WebSocket connection would otherwise
/// keep trusting its `connection_init` `Role` until JWT expiry. This is the
/// push half of the fix: every site that revokes a `RoleAccessMapping` or a
/// `Role` in `skilj-graphql/src/resolvers/access_management.rs` publishes here
/// right after the revocation is durably committed, and both subscription
/// resolvers and `serve_websocket` `tokio::select!` against it, closing the
/// instant a notification names their own `(role_id, bounded_context)` or
/// `role_id` rather than waiting for the next matching event or token expiry.
///
/// Revocations are rare and low-volume compared to events, so unlike
/// `EventBroadcaster`'s own `capacity` this has no builder-configurable
/// knob - a fixed, generous capacity is enough headroom that a lagged
/// receiver is already an exceptional case, handled defensively (a direct
/// database re-check, not assumed-still-active) rather than tuned around.
#[derive(Clone)]
pub struct RevocationBroadcaster {
    sender: tokio::sync::broadcast::Sender<RevokedMapping>,
    role_sender: tokio::sync::broadcast::Sender<RevokedRole>,
    gap_tx: std::sync::Arc<tokio::sync::watch::Sender<u64>>,
    instance_id: String,
}

impl RevocationBroadcaster {
    /// A broadcaster no one listens to yet.
    ///
    /// # Panics
    /// Panics if secure randomness is unavailable. Use [`Self::try_new`]
    /// to return the failure instead.
    pub fn new() -> Self {
        Self::try_new().expect("secure randomness is unavailable")
    }

    /// Creates a broadcaster, returning OS randomness failures.
    pub fn try_new() -> crate::error::Result<Self> {
        let (sender, _receiver) = tokio::sync::broadcast::channel(256);
        let (role_sender, _role_receiver) = tokio::sync::broadcast::channel(256);
        let (gap_tx, _gap_rx) = tokio::sync::watch::channel(0);
        Ok(Self {
            sender,
            role_sender,
            gap_tx: std::sync::Arc::new(gap_tx),
            instance_id: crate::shared::try_generate_token_id()?,
        })
    }

    /// See `EventBroadcaster::instance_id`'s own doc comment - identical
    /// role, for `db::notify_revocation`/`db::notify_role_revocation` and
    /// this instance's cross-instance dispatch loop instead of
    /// `db::notify_event_appended`/the `EventBroadcaster` one.
    pub fn instance_id(&self) -> &str {
        &self.instance_id
    }

    /// A fresh, independent receiver for mapping revocations - one call per
    /// live GraphQL subscription, the same as `EventBroadcaster::subscribe`.
    pub fn subscribe(&self) -> tokio::sync::broadcast::Receiver<RevokedMapping> {
        self.sender.subscribe()
    }

    /// Called once per revoked `RoleAccessMapping`, right after that
    /// revocation is durably committed - see this type's own doc comment
    /// for the two real call sites. A `SendError` (zero receivers
    /// currently subscribed) is the expected steady state, not a
    /// failure - identical reasoning to `EventBroadcaster::publish`.
    pub fn publish(&self, revoked: RevokedMapping) {
        let _ = self.sender.send(revoked);
    }

    /// A fresh, independent receiver for role-level revocations - one call per
    /// GraphQL WebSocket connection so open connections for a revoked role
    /// close immediately (docs/architecture.md §272).
    pub fn subscribe_roles(&self) -> tokio::sync::broadcast::Receiver<RevokedRole> {
        self.role_sender.subscribe()
    }

    /// Called once when a `Role` is revoked, right after the revocation is
    /// durably committed. A `SendError` (zero receivers currently subscribed)
    /// is the expected steady state, not a failure.
    pub fn publish_role(&self, revoked: RevokedRole) {
        let _ = self.role_sender.send(revoked);
    }

    /// Tells every live subscriber that cross-instance revocations may have
    /// been missed while the `PgListener` connection was down, so receivers
    /// re-check Postgres directly (docs/architecture.md §83, §272).
    pub fn signal_gap(&self) {
        self.gap_tx.send_modify(|n| *n = n.wrapping_add(1));
    }

    /// A receiver for [`signal_gap`](Self::signal_gap), taken before auth
    /// completes on a GraphQL WebSocket connection: its `changed()` resolves
    /// on the next gap signalled after this call.
    pub fn subscribe_gaps(&self) -> tokio::sync::watch::Receiver<u64> {
        self.gap_tx.subscribe()
    }
}

impl Default for RevocationBroadcaster {
    fn default() -> Self {
        Self::new()
    }
}

/// `access_mapping.status = active`/`access_mapping.level = admin` -
/// shared by every `Create*Token` rule below and by `revoke_token`, all
/// four of which require this exact pair (see
/// `EventTypeAdminOperations`/`CommandTypeAdminOperations`/
/// `TokenRevocation`'s own `facing access_mapping: AdminAccess`).
fn require_active_admin(access_mapping: &RoleAccessMapping) -> crate::error::Result<()> {
    if access_mapping.status != RoleStatus::Active {
        return Err(Error::GrantNotActive.into());
    }
    if access_mapping.level != AccessLevel::Admin {
        return Err(Error::InsufficientAccessLevel.into());
    }
    Ok(())
}

/// The scope a token minted under `access_mapping` gets, for all four
/// token-minting rules (docs/architecture.md §92). An unscoped grant mints
/// whatever `requested` names, narrowing included - the ordinary staff
/// case. A scoped grant is confined to its own scope and can't mint its
/// way out of it: omitted, the token inherits the grant's scope; naming
/// the same scope is fine; naming another, or none, is refused.
fn scope_for_minted_token(
    access_mapping: &RoleAccessMapping,
    requested: Option<String>,
) -> crate::error::Result<Option<String>> {
    match (access_mapping.scope.as_deref(), requested) {
        (None, requested) => Ok(requested),
        (Some(own), None) => Ok(Some(own.to_string())),
        (Some(own), Some(requested)) if requested == own => Ok(Some(requested)),
        (Some(_), Some(_)) => Err(Error::TokenScopeBeyondGrant.into()),
    }
}

/// See `rule CreateExternalEventToken`. `id`/`secret` are the caller's own
/// `generate_token_id()`/`generate_token_secret()` output - not this
/// function's to generate, the same treatment `create_role`'s `id` gets
/// (see its own doc comment; both are real, in `crate::shared`). `scope`
/// is carried through unvalidated - `ExternalEventToken.scope`'s own doc
/// comment, and `create_event_read_token`'s below for the full
/// "independent of the minting admin's own scope" reasoning, shared by
/// all four token-minting functions alike.
pub fn create_external_event_token(
    access_mapping: &RoleAccessMapping,
    event_type: &crate::event_store::EventType,
    id: String,
    secret: String,
    scope: Option<String>,
    now: jiff::Timestamp,
) -> crate::error::Result<ExternalEventToken> {
    require_active_admin(access_mapping)?;
    let scope = scope_for_minted_token(access_mapping, scope)?;
    if !access_mapping
        .bounded_context
        .same_as(&event_type.bounded_context)
    {
        return Err(Error::GrantBoundedContextMismatch.into());
    }

    Ok(ExternalEventToken {
        id,
        secret,
        status: TokenStatus::Active,
        created_at: now,
        revoked_at: None,
        event_type: event_type.clone(),
        scope,
    })
}

/// See `rule CreateDirectCreationToken`. Same shape and reasoning as
/// `create_external_event_token` above.
pub fn create_direct_creation_token(
    access_mapping: &RoleAccessMapping,
    event_type: &crate::event_store::EventType,
    id: String,
    secret: String,
    scope: Option<String>,
    now: jiff::Timestamp,
) -> crate::error::Result<DirectCreationToken> {
    require_active_admin(access_mapping)?;
    let scope = scope_for_minted_token(access_mapping, scope)?;
    if !access_mapping
        .bounded_context
        .same_as(&event_type.bounded_context)
    {
        return Err(Error::GrantBoundedContextMismatch.into());
    }

    Ok(DirectCreationToken {
        id,
        secret,
        status: TokenStatus::Active,
        created_at: now,
        revoked_at: None,
        event_type: event_type.clone(),
        scope,
    })
}

/// See `rule CreateEventReadToken`. Same shape and reasoning as
/// `create_external_event_token` above, plus `scope` -
/// `EventReadToken.scope`'s own doc comment - carried through
/// unvalidated, the same "no validation on this value" treatment
/// `RoleAccessMapping.scope` already gets from `grant_role_access_mapping`.
/// It is the minted token's own scope, independent of the minting
/// admin's own `access_mapping.scope`: the grant authorising this call
/// (and every other token-minting call in this module) is checked for
/// level and bounded context alone, and has no bearing on what may be
/// named here - an admin holding an unscoped staff grant may mint a
/// company-scoped token, and that is the ordinary case, not an oversight.
///
/// `start_from` is the one parameter this function doesn't share with
/// its three siblings above - see `EventReadToken.start_from`'s own doc
/// comment for what it means. `None` (the caller omitted it, the spec's
/// own `start_from?`) resolves to `Beginning` here, the rule's own
/// `start_from ?? beginning` default substitution - the entity itself
/// never stores the absence, only the resolved value.
///
/// `start_at_sequence`/`start_at_time` are `AtSequence`/`AtTime`'s own
/// values (`EventReadToken.start_at_sequence`/`.start_at_time`'s own doc
/// comments) - the rule's three guards, checked here in the same order
/// the spec states them: `AtSequence` demands `start_at_sequence` and
/// forbids `start_at_time`, `AtTime` demands the reverse, and
/// `Beginning`/`Latest` forbid both. A caller that names one without its
/// value, or with the other one's, is refused outright
/// (`StartAtSequenceMismatch`/`StartAtTimeMismatch`/`StartAtValueNotAllowed`)
/// rather than silently resolved to some default - see those guards' own
/// doc comment in the spec for why.
#[allow(
    clippy::too_many_arguments,
    reason = "a rule function: each input it decides on is its own argument"
)]
pub fn create_event_read_token(
    access_mapping: &RoleAccessMapping,
    event_type: &crate::event_store::EventType,
    id: String,
    secret: String,
    scope: Option<String>,
    start_from: Option<EventReadStartPosition>,
    start_at_sequence: Option<i64>,
    start_at_time: Option<jiff::Timestamp>,
    now: jiff::Timestamp,
) -> crate::error::Result<EventReadToken> {
    require_active_admin(access_mapping)?;
    let scope = scope_for_minted_token(access_mapping, scope)?;
    if !access_mapping
        .bounded_context
        .same_as(&event_type.bounded_context)
    {
        return Err(Error::GrantBoundedContextMismatch.into());
    }

    let resolved_start_from = start_from.unwrap_or(EventReadStartPosition::Beginning);
    match resolved_start_from {
        EventReadStartPosition::AtSequence => {
            if start_at_sequence.is_none() || start_at_time.is_some() {
                return Err(Error::StartAtSequenceMismatch.into());
            }
        }
        EventReadStartPosition::AtTime => {
            if start_at_time.is_none() || start_at_sequence.is_some() {
                return Err(Error::StartAtTimeMismatch.into());
            }
        }
        EventReadStartPosition::Beginning | EventReadStartPosition::Latest => {
            if start_at_sequence.is_some() || start_at_time.is_some() {
                return Err(Error::StartAtValueNotAllowed.into());
            }
        }
    }

    Ok(EventReadToken {
        id,
        secret,
        status: TokenStatus::Active,
        created_at: now,
        revoked_at: None,
        event_type: event_type.clone(),
        scope,
        start_from: resolved_start_from,
        start_at_sequence,
        start_at_time,
    })
}

/// See `rule CreateCommandToken`. Same shape and reasoning as
/// `create_external_event_token` above, scoped to a `CommandType` instead
/// of an `EventType`.
pub fn create_command_token(
    access_mapping: &RoleAccessMapping,
    command_type: &crate::event_store::CommandType,
    id: String,
    secret: String,
    scope: Option<String>,
    now: jiff::Timestamp,
) -> crate::error::Result<CommandToken> {
    require_active_admin(access_mapping)?;
    let scope = scope_for_minted_token(access_mapping, scope)?;
    if !access_mapping
        .bounded_context
        .same_as(&command_type.bounded_context)
    {
        return Err(Error::GrantBoundedContextMismatch.into());
    }

    Ok(CommandToken {
        id,
        secret,
        status: TokenStatus::Active,
        created_at: now,
        revoked_at: None,
        command_type: command_type.clone(),
        scope,
    })
}

/// Refuses a token that isn't active, with [`Error::TokenNotActive`].
///
/// The one statement of the rule: each surface applies it where it
/// resolves a presented credential (REST's `resolve_token`, the MCP agent
/// endpoint), and the `event_store` rules a token is checked against apply
/// it again, so a route that reaches a rule without the first check is
/// still refused.
pub fn require_active(status: TokenStatus) -> crate::error::Result<()> {
    if status != TokenStatus::Active {
        return Err(Error::TokenNotActive.into());
    }
    Ok(())
}

/// See `rule RevokeToken`. One function for all four `AccessToken`
/// variants, matching the spec's own "one revocation rule for every
/// variant" framing - `token_scope` is `AccessToken::scope`, the only
/// place the variants differ here.
pub fn revoke_token(
    access_mapping: &RoleAccessMapping,
    token: &AccessToken,
    now: jiff::Timestamp,
) -> crate::error::Result<AccessToken> {
    require_active_admin(access_mapping)?;
    if !access_mapping.bounded_context.same_as(token.scope()) {
        return Err(Error::GrantBoundedContextMismatch.into());
    }
    // docs/architecture.md §92: a scoped admin's reach over tokens is its
    // own scope, for revoking as for minting - it can't revoke (cut off)
    // another owner's credentials, or an unrestricted staff one.
    if access_mapping
        .scope
        .as_deref()
        .is_some_and(|own| token.owner_scope() != Some(own))
    {
        return Err(Error::TokenScopeBeyondGrant.into());
    }
    if token.status() != TokenStatus::Active {
        return Err(Error::TokenNotActive.into());
    }

    Ok(match token.clone() {
        AccessToken::ExternalEventToken(t) => AccessToken::ExternalEventToken(ExternalEventToken {
            status: TokenStatus::Revoked,
            revoked_at: Some(now),
            ..t
        }),
        AccessToken::DirectCreationToken(t) => {
            AccessToken::DirectCreationToken(DirectCreationToken {
                status: TokenStatus::Revoked,
                revoked_at: Some(now),
                ..t
            })
        }
        AccessToken::CommandToken(t) => AccessToken::CommandToken(CommandToken {
            status: TokenStatus::Revoked,
            revoked_at: Some(now),
            ..t
        }),
        AccessToken::EventReadToken(t) => AccessToken::EventReadToken(EventReadToken {
            status: TokenStatus::Revoked,
            revoked_at: Some(now),
            ..t
        }),
    })
}
