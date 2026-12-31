//! `Projection`, `ProjectionRebuild`; `RegisterProjection`,
//! `RebuildProjection`, `DiscardProjectionRebuild`, `QueryProjection`;
//! `project()`, `read_projection()`, `await_projection_caught_up()`. See
//! docs/architecture.md §3.2.

use crate::access_control::{AccessLevel, RoleAccessMapping, RoleStatus};
use crate::error::SkiljRejection;
use crate::event_store::{BoundedContext, BoundedContextStatus, Event, EventType};

// `project()` - the plugged-in, per-projection fold black box (see the
// note above the rules in specs/skilj.allium) - is `plugin::
// ProjectionDispatcher::project`, called both by the sync inline path
// (`db::insert_event_and_update_sync_projections`) and the async
// background consumer (`db::catch_up_bounded_context`), which also
// drives a building `ProjectionRebuild`'s own replay and its automatic
// promotion once caught up - see that function's own doc comment.
// `await_projection_caught_up()` is still fully caller-supplied in
// `query_projection` below - see its own doc comment for why (the same
// "black box in the same register as decide()" treatment
// `process_command`'s `decision` gets). `read_projection()` is real now -
// see its own doc comment - but `query_projection` itself stays
// unchanged: the resolver calls `read_projection` first and hands
// `query_projection` the already-decrypted result, the identical
// "pure function takes what the caller already resolved" shape
// `event_store::query_events` has relative to `render_event`.
//
// This module was originally scaffolded with its own placeholder `Error`
// (`EventTypeOutsideBoundedContext`/`RebuildAlreadyStaged`/
// `CaughtUpTimeout`) ahead of the rules themselves being worked out in
// full. `Projection`/`ProjectionRebuild` and the four rules below were
// first built directly in `event_store` instead - missing this module
// entirely - then moved here once that mismatch against
// docs/architecture.md's own module map was caught; `event_store`'s
// `schema_is_backwards_compatible` is reused across the module boundary
// the same way `bootstrap` already reuses `event_store::Error::
// BoundedContextArchived`. The placeholder `Error` variants didn't
// survive the move unchanged - `RebuildAlreadyStaged` in particular
// named a rejection no rule actually has (restaging an already-pending
// rebuild is `RegisterProjection`'s success path, not an error) - so
// they were replaced with the three the rules actually need, matching
// the naming convention `event_store`'s own `*NotInBoundedContext`
// errors already use.

/// Library-level errors this module's own rules reject for.
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum Error {
    /// A synchronous projection cannot safely fold its live generation during a rebuild.
    #[error("synchronous projection {0:?} is paused for an incompatible rebuild")]
    LiveFoldPaused(String),

    /// A projection may only consume EventTypes from its own bounded context.
    #[error("a projection may only consume EventTypes from its own bounded context")]
    ConsumedEventTypeNotInBoundedContext,

    /// `consumed_event_types` is a set (`entity Projection`): a list
    /// naming one twice is a malformed registration, refused rather than
    /// quietly collapsed (docs/architecture.md §145).
    #[error("consumedEventTypes names the EventType {0:?} more than once")]
    DuplicateConsumedEventType(String),

    /// No pending ProjectionRebuild is staged for this projection.
    #[error("no pending ProjectionRebuild is staged for this projection")]
    NoProjectionRebuildStaged,

    /// Distinguishable from every other rejection this rule can produce
    /// (see `ReadYourWritesWhenRequested`) - a caller retries a timeout,
    /// unlike a permanent rejection such as a revoked grant.
    #[error(
        "the projection did not catch up to the requested sequence within the configured wait"
    )]
    ProjectionCaughtUpTimedOut,
}

impl SkiljRejection for Error {
    fn code(&self) -> &str {
        match self {
            Error::LiveFoldPaused(_) => "live_fold_paused",
            Error::ConsumedEventTypeNotInBoundedContext => {
                "consumed_event_type_not_in_bounded_context"
            }
            Error::DuplicateConsumedEventType(_) => "duplicate_consumed_event_type",
            Error::NoProjectionRebuildStaged => "no_projection_rebuild_staged",
            Error::ProjectionCaughtUpTimedOut => "projection_caught_up_timed_out",
        }
    }

    fn message(&self) -> String {
        self.to_string()
    }
}

/// See `entity Projection`. `rebuilds` (a relationship projection, not a
/// stored field - the same treatment `EventType`'s `*_tokens` get) is
/// omitted.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Projection {
    /// The bounded context the projection is registered in.
    pub bounded_context: BoundedContext,
    /// The projection's name, unique within its bounded context.
    pub name: String,
    /// The state's JSON Schema, as registered.
    pub schema: String,
    /// Incremented by each re-registration that changes the schema.
    pub schema_version: i64,
    /// The event types it folds.
    pub consumed_event_types: Vec<EventType>,
    /// Whether it is updated in the same transaction as the events it folds,
    /// rather than caught up in the background.
    pub sync: bool,
    /// The last sequence it has processed; `None` before any.
    pub caught_up_to: Option<i64>,
    /// The capability a grant must hold to query it at all
    /// (`Projection.requires_capability` in the spec), registered from
    /// `plugin::Projection::REQUIRES_CAPABILITY` so an admin can read it
    /// back. Takes effect at once on re-registration: it neither
    /// rebuilds the projection nor bumps `schema_version`, since it
    /// changes who may read, not what is folded.
    pub requires_capability: Option<String>,
    /// Tag dimension that owns each instance; reconciled without a rebuild.
    pub owner_tag_key: Option<String>,
}

/// See `entity ProjectionRebuild`'s `status` field/transition graph.
/// `building` is terminal - see the entity's own doc comment: promotion
/// and discarding both end a rebuild by making the row cease to exist,
/// neither is a further `status` transition.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum ProjectionRebuildStatus {
    /// Staged by a re-registration, waiting for an admin to start the rebuild.
    Pending,
    /// Replaying the bounded context's events; promoted when caught up.
    Building,
}

/// See `entity ProjectionRebuild`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ProjectionRebuild {
    /// The live projection it would replace.
    pub projection: Projection,
    /// The new state schema.
    pub schema: String,
    /// The schema version it would take.
    pub schema_version: i64,
    /// The event types it would fold.
    pub consumed_event_types: Vec<EventType>,
    /// Whether it would be a sync projection.
    pub sync: bool,
    /// The last sequence the rebuild has processed; `None` before any.
    pub caught_up_to: Option<i64>,
    /// Where the rebuild is.
    pub status: ProjectionRebuildStatus,
}

/// The outcome of `register_projection` below - the spec's own three-way
/// `ensures` branch (`Projection.created`, staging/restaging a
/// `ProjectionRebuild`, or reconciling the live `Projection` in place),
/// made explicit the same way `event_store::EventTypeRegistration` makes
/// `RegisterEventType`'s two-way branch explicit. `RebuildStaged` doesn't
/// separately distinguish "a new row was staged" from "an already-staged
/// row was restaged" - unlike the created/updated split on the other two,
/// that distinction isn't its own obligation here (`allium plan` has no
/// `rule-entity-creation` for `RegisterProjection` - its `ensures` block
/// is a three-way conditional, not a single `.created()` clause), and the
/// returned `ProjectionRebuild`'s own fields already show what a caller
/// needs either way.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub enum ProjectionRegistration {
    /// A new projection was registered.
    Created {
        /// The projection.
        projection: Projection,
        /// `true` only for a first-time registration where `sync` is
        /// true and the bounded context already has committed events
        /// for at least one of `consumed_event_types` - drift audit
        /// finding #3 (2026-08-20, see project memory
        /// `skilj-drift-audit-2026-08-20`): a sync projection has no
        /// periodic catch-up of its own (`db::catch_up_bounded_context`
        /// filters to `!p.sync`, deliberately - a sync projection is
        /// meant to be kept current inline, by
        /// `insert_event_and_update_sync_projections`, not polled), so
        /// without this flag a brand-new sync projection registered
        /// into a context with pre-existing matching history would
        /// permanently miss it: nothing ever folds it in, since only
        /// *future* events reach the sync inline path. The caller must
        /// respond by folding that history in immediately, before the
        /// projection is considered caught up - see
        /// `db::fold_history_into_new_sync_projection`. Safe to do
        /// synchronously, unlike a re-registration's `RebuildStaged`
        /// two-step (stage now, replay later, promote atomically): a
        /// brand-new projection has no live readers yet to protect from
        /// an in-progress fold.
        needs_history_fold: bool,
    },
    /// The registration changed what the projection computes: a rebuild is
    /// staged, and the live projection keeps serving until it is promoted.
    RebuildStaged(ProjectionRebuild),
    /// Nothing that needs a rebuild changed; the live projection was updated
    /// in place.
    ReconciledTrivially(Projection),
}

/// Refuses a `consumed_event_types` list naming any `EventType` twice -
/// the spec's `Set<EventType>` has no room for a repeat. Separate from
/// [`register_projection`] so a caller holding only the names (the
/// GraphQL resolver, before it looks any of them up) can refuse the same
/// way, with the same error, before doing any work per name.
pub fn check_consumed_event_type_names<'a>(
    names: impl IntoIterator<Item = &'a str>,
) -> crate::error::Result<()> {
    let mut seen = std::collections::HashSet::new();
    for name in names {
        if !seen.insert(name) {
            return Err(Error::DuplicateConsumedEventType(name.to_string()).into());
        }
    }
    Ok(())
}

impl ProjectionRegistration {
    /// Attach the declared owner dimension to the registration result. It is
    /// access metadata and does not itself require a state rebuild.
    pub fn with_owner_tag_key(mut self, owner_tag_key: Option<String>) -> Self {
        match &mut self {
            Self::Created { projection, .. } | Self::ReconciledTrivially(projection) => {
                projection.owner_tag_key = owner_tag_key
            }
            Self::RebuildStaged(rebuild) => rebuild.projection.owner_tag_key = owner_tag_key,
        }
        self
    }
}

/// Every `(event type, private field)` among `consumed_event_types` - what
/// a projection consuming them is handed in plaintext (docs/architecture.md
/// §177). `privateFields` are redacted when an event or command is read,
/// not before a projection folds it: whatever of them a projection keeps
/// in its state, every reader of that projection sees, whatever their
/// private-field grants. Nothing here refuses that - a projection may need
/// one (a staff view behind `requires_capability`, say) - but `SkiljBuilder::build`
/// reports each one, so it is a choice rather than an accident.
pub fn private_fields_consumed(
    consumed_event_types: &[crate::event_store::EventType],
) -> Vec<(String, String)> {
    consumed_event_types
        .iter()
        .flat_map(|event_type| {
            event_type
                .private_fields
                .iter()
                .map(|field| (event_type.name.clone(), field.field.clone()))
        })
        .collect()
}

/// Every problem [`register_projection`] would refuse a declaration for
/// after its grant and bounded-context checks, in its order, against the
/// stored projection's state schema `existing_schema`: an invalid schema
/// (which suppresses the compatibility check), an invalid capability name,
/// each event type named twice in `consumed_event_types`, and each schema
/// incompatibility (docs/architecture.md §259). Whether the consumed event
/// types are registered is not checked.
pub fn projection_declaration_problems(
    schema: &str,
    requires_capability: Option<&str>,
    consumed_event_types: &[&str],
    existing_schema: Option<&str>,
) -> Vec<crate::event_store::DeclarationProblem> {
    use crate::event_store::DeclarationProblem;
    let mut problems = Vec::new();
    let schema_ok = crate::event_store::valid_schema(schema);
    if !schema_ok {
        problems.push(DeclarationProblem::new(
            crate::event_store::Error::InvalidSchema,
            Vec::new(),
        ));
    }
    if let Some(capability) =
        requires_capability.filter(|c| !crate::access_control::valid_capability_name(c))
    {
        problems.push(DeclarationProblem::new(
            crate::access_control::Error::InvalidCapabilityName,
            vec![capability.to_string()],
        ));
    }
    let mut seen = std::collections::HashSet::new();
    let mut reported = std::collections::HashSet::new();
    for name in consumed_event_types {
        if !seen.insert(*name) && reported.insert(*name) {
            problems.push(DeclarationProblem::new(
                Error::DuplicateConsumedEventType(name.to_string()),
                vec![name.to_string()],
            ));
        }
    }
    if let (true, Some(existing_schema)) = (schema_ok, existing_schema) {
        for incompatibility in crate::event_store::schema_incompatibilities(existing_schema, schema)
        {
            let mut problem = DeclarationProblem::new(
                crate::event_store::Error::SchemaIncompatible,
                incompatibility.field.clone().into_iter().collect(),
            );
            problem.detail = Some(incompatibility.to_string());
            problems.push(problem);
        }
    }
    problems
}

/// See `rule RegisterProjection`. `existing` is `Projection{bounded_context,
/// name}` and `staged` is `ProjectionRebuild{projection: existing, status:
/// pending}`, both as already looked up by the caller - the same get-or-
/// create lookup treatment `event_store::register_event_type`'s `existing`
/// and `event_store::consume_events`' `existing_cursor` get.
/// `bounded_context_events` is every `Event` in `bounded_context` this
/// engine currently knows of, for `consumed_change_has_history` - the one
/// check in this function that needs more than the two looked-up rows,
/// the same full-snapshot treatment `access_control::create_role`'s
/// `existing_roles` gets elsewhere.
#[allow(
    clippy::too_many_arguments,
    reason = "a rule function: each input it decides on is its own argument"
)]
pub fn register_projection(
    access_mapping: &RoleAccessMapping,
    bounded_context: &BoundedContext,
    name: String,
    schema: String,
    consumed_event_types: Vec<EventType>,
    sync: bool,
    requires_capability: Option<String>,
    existing: Option<&Projection>,
    staged: Option<&ProjectionRebuild>,
    bounded_context_events: &[Event],
) -> crate::error::Result<ProjectionRegistration> {
    if access_mapping.status != RoleStatus::Active {
        return Err(crate::access_control::Error::GrantNotActive.into());
    }
    if access_mapping.level != AccessLevel::Admin {
        return Err(crate::access_control::Error::InsufficientAccessLevel.into());
    }
    // Schema and rebuild changes affect every owner in the context.
    if access_mapping.scope.is_some() {
        return Err(crate::access_control::Error::UnscopedAdminRequired.into());
    }
    if !access_mapping.bounded_context.same_as(bounded_context) {
        return Err(crate::access_control::Error::GrantBoundedContextMismatch.into());
    }
    if bounded_context.status != BoundedContextStatus::Active {
        return Err(crate::event_store::Error::BoundedContextArchived.into());
    }
    // Drift audit finding #16's own follow-up (2026-08-20, see project
    // memory `skilj-drift-audit-2026-08-20`): RegisterProjection had no
    // schema check at all, unlike RegisterEventType/RegisterCommandType -
    // not even the vacuous kind those two had before this same finding's
    // fix, since this rule never had a `valid_tag_mappings`/
    // `valid_sensitive_fields` pair to begin with. Worse than what the
    // finding originally covered: a projection's schema has no
    // `valid_payload`-style backstop later either (its real consumer is
    // the generated GraphQL type, not a runtime payload check), so a
    // malformed one could persist indefinitely with no eventual
    // rejection at all. Reuses `event_store::Error::InvalidSchema` rather
    // than a duplicate variant here, the same cross-module reuse
    // `BoundedContextArchived` just above already does.
    if !crate::event_store::valid_schema(&schema) {
        return Err(crate::event_store::Error::InvalidSchema.into());
    }
    if requires_capability
        .as_deref()
        .is_some_and(|c| !crate::access_control::valid_capability_name(c))
    {
        return Err(crate::access_control::Error::InvalidCapabilityName.into());
    }
    if !consumed_event_types
        .iter()
        .all(|et| et.bounded_context.same_as(bounded_context))
    {
        return Err(Error::ConsumedEventTypeNotInBoundedContext.into());
    }
    check_consumed_event_type_names(consumed_event_types.iter().map(|et| et.name.as_str()))?;

    let Some(existing) = existing else {
        let needs_history_fold = sync
            && consumed_event_types
                .iter()
                .any(|et| bounded_context_events.iter().any(|e| &e.event_type == et));
        return Ok(ProjectionRegistration::Created {
            projection: Projection {
                bounded_context: bounded_context.clone(),
                name,
                schema,
                schema_version: 1,
                consumed_event_types,
                sync,
                caught_up_to: None,
                requires_capability,
                owner_tag_key: None,
            },
            needs_history_fold,
        });
    };

    if !crate::event_store::schema_is_backwards_compatible(&existing.schema, &schema) {
        return Err(crate::event_store::Error::SchemaIncompatible.into());
    }

    let schema_changed = existing.schema != schema;
    let changed_event_types = existing
        .consumed_event_types
        .iter()
        .filter(|et| !consumed_event_types.contains(et))
        .chain(
            consumed_event_types
                .iter()
                .filter(|et| !existing.consumed_event_types.contains(et)),
        );
    let consumed_change_has_history = changed_event_types
        .into_iter()
        .any(|et| bounded_context_events.iter().any(|e| &e.event_type == et));
    let becoming_sync = !existing.sync && sync;
    let rebuild_needed = schema_changed || consumed_change_has_history || becoming_sync;

    let new_schema_version = if schema_changed {
        crate::registration_checks::next_schema_version(existing.schema_version)?
    } else {
        existing.schema_version
    };

    if !rebuild_needed {
        // A trivial change, by definition one the schema did not take part
        // in (schema_changed is itself enough to make a registration
        // non-trivial), so neither schema nor schema_version is touched.
        return Ok(ProjectionRegistration::ReconciledTrivially(Projection {
            consumed_event_types,
            sync,
            requires_capability,
            ..existing.clone()
        }));
    }

    Ok(ProjectionRegistration::RebuildStaged(match staged {
        Some(staged) => ProjectionRebuild {
            schema,
            schema_version: new_schema_version,
            consumed_event_types,
            sync,
            caught_up_to: None,
            ..staged.clone()
        },
        None => ProjectionRebuild {
            projection: existing.clone(),
            schema,
            schema_version: new_schema_version,
            consumed_event_types,
            sync,
            caught_up_to: None,
            status: ProjectionRebuildStatus::Pending,
        },
    }))
}

/// See `rule RebuildProjection`. `staged` is `ProjectionRebuild{projection,
/// status: pending}` as already looked up by the caller - since that
/// lookup is itself filtered to `status: pending`, `staged.status =
/// pending` (the spec's own second `requires`) holds true by construction
/// whenever `staged` is `Some` at all, the same "derived, not a separate
/// parameter" treatment `event_store::authorise_command_trigger`'s
/// `token.command_type = command_type` gets.
pub fn rebuild_projection(
    access_mapping: &RoleAccessMapping,
    projection: &Projection,
    staged: Option<&ProjectionRebuild>,
) -> crate::error::Result<ProjectionRebuild> {
    if access_mapping.status != RoleStatus::Active {
        return Err(crate::access_control::Error::GrantNotActive.into());
    }
    if access_mapping.level != AccessLevel::Admin {
        return Err(crate::access_control::Error::InsufficientAccessLevel.into());
    }
    // Schema and rebuild changes affect every owner in the context.
    if access_mapping.scope.is_some() {
        return Err(crate::access_control::Error::UnscopedAdminRequired.into());
    }
    if !access_mapping
        .bounded_context
        .same_as(&projection.bounded_context)
    {
        return Err(crate::access_control::Error::GrantBoundedContextMismatch.into());
    }
    let Some(staged) = staged else {
        return Err(Error::NoProjectionRebuildStaged.into());
    };

    Ok(ProjectionRebuild {
        status: ProjectionRebuildStatus::Building,
        ..staged.clone()
    })
}

/// See `rule DiscardProjectionRebuild`. Same lookup treatment as
/// `rebuild_projection`'s `staged` above. Returns the discarded row
/// rather than `()`: the spec's own `ensures` is a deletion (`not exists
/// staged`), which this pure function can't perform itself (see
/// `access_control::revoke_role`'s cascade for the same "hands back what
/// changed" shape applied to an update rather than a delete) - the caller
/// is the one that removes the row this confirms discarding.
pub fn discard_projection_rebuild(
    access_mapping: &RoleAccessMapping,
    projection: &Projection,
    staged: Option<&ProjectionRebuild>,
) -> crate::error::Result<ProjectionRebuild> {
    if access_mapping.status != RoleStatus::Active {
        return Err(crate::access_control::Error::GrantNotActive.into());
    }
    if access_mapping.level != AccessLevel::Admin {
        return Err(crate::access_control::Error::InsufficientAccessLevel.into());
    }
    // Schema and rebuild changes affect every owner in the context.
    if access_mapping.scope.is_some() {
        return Err(crate::access_control::Error::UnscopedAdminRequired.into());
    }
    if !access_mapping
        .bounded_context
        .same_as(&projection.bounded_context)
    {
        return Err(crate::access_control::Error::GrantBoundedContextMismatch.into());
    }
    let Some(staged) = staged else {
        return Err(Error::NoProjectionRebuildStaged.into());
    };

    Ok(staged.clone())
}

/// `read_projection`'s own real branch - see `crate::encryption::decrypt_ciphertext_leaves`'s
/// own doc comment for the full design and why it's automatic rather than
/// a declared `Projection.sensitive_fields`. `data_keys` is the caller's
/// own pre-resolution (`db::projection_subject_data_key`,
/// gated on `event_store::sensitive_field_is_granted` first) - empty
/// means either the caller isn't granted for this instance's own subject,
/// or nothing sensitive was ever found for it; either way `state_json` is
/// returned verbatim, not even re-parsed. Non-empty means at least one
/// key was resolved for this instance's own `key` - every string leaf,
/// at any depth, is tried against each.
pub fn read_projection(state_json: &str, data_keys: &[crate::encryption::DataKey]) -> String {
    if data_keys.is_empty() {
        return state_json.to_string();
    }
    let Ok(mut value) = serde_json::from_str(state_json) else {
        // Not valid JSON - can't happen for a real projection_state row
        // (always written by serde_json::to_string), but returning it
        // verbatim rather than panicking matches every other black box's
        // own "malformed input is left alone, never a crash" treatment.
        return state_json.to_string();
    };
    crate::encryption::decrypt_ciphertext_leaves(&mut value, data_keys);
    serde_json::to_string(&value).expect("re-serialising a parsed JSON Value is infallible")
}

/// See `rule QueryProjection`. `read_projection(projection, key, access_mapping)`
/// and `await_projection_caught_up(projection, wait_for_sequence)` are
/// both black boxes "in the same register as `decide()`" per the spec's
/// own text above rule `CreateExternalEvent` - unlike `event_store::
/// render_event`/`render_command`, there is no trivial/empty case to
/// implement for real here (`Projection` carries no queryable content of
/// its own to fall back to unchanged - that content is exactly what the
/// black box computes), so both are caller-supplied outputs, the same
/// treatment `event_store::process_command`'s `decision` gets. `caught_up`
/// is only consulted when `wait_for_sequence` is `Some` - the spec's own
/// `wait_for_sequence = null or await_projection_caught_up(...)`
/// short-circuit, owned here rather than pushed onto the caller, the same
/// "this function resolves its own null-coalescing" treatment
/// `event_store::fetch_events`'s `after_sequence ?? -1` gets. A sync
/// projection satisfies any sequence immediately, by construction (see
/// the note above the rules) - reflected in whatever `caught_up` the
/// caller computed, not re-derived here.
///
/// `key` (the rule's own `instance_key = key ?? ""`, already resolved by
/// the caller - the identical null-coalescing treatment `wait_for_sequence`
/// itself gets) is accepted here purely for trigger-parameter parity with
/// `when: QueryProjection(access_mapping, projection, key?, wait_for_sequence?)` -
/// this function's own `requires` clauses don't gate on it (which
/// instance to read is already baked into `read_projection_result` by
/// the time it's handed in), but `ProjectionDelivered`'s own `ensures`
/// carries it alongside `result`, so the caller echoes it back in its own
/// response shape.
///
/// `owner_scope_satisfied(projection, key, access_mapping)`'s three
/// caller-resolved inputs (cross-tenant projection read fix,
/// docs/architecture.md's own write-up of this pass) plus `requires_capability`
/// (issue #17), grouped into one value rather than three/four
/// adjacent positional parameters on `query_projection` itself -
/// `instance_owner`/`requires_capability` are both `Option<&str>` and answer
/// unrelated questions, so left as bare positional arguments they could
/// be silently transposed at a call site with no compile error; named
/// fields on a struct rule that out.
///
/// `declares_owner` is whether this projection registered an
/// `OWNER_TAG_KEY` at all (from `ProjectionDispatcher::owner_tag_key`,
/// the caller's own already-resolved lookup); `instance_owner` is the
/// queried instance's own stored `owner` column, or `None` for a row
/// that doesn't exist yet or has never had one derived. `requires_capability` is
/// the projection's own `Projection::REQUIRES_CAPABILITY` (`ProjectionDispatcher::
/// requires_capability`, likewise already resolved), or `None` when it declares no
/// required capability - every projection before this pass, and most after
/// it.
pub struct ProjectionAccessScope<'a> {
    /// Whether the projection declares an owner tag key.
    pub declares_owner: bool,
    /// The queried instance's stored owner; `None` for none.
    pub instance_owner: Option<&'a str>,
    /// The capability the projection is restricted to; `None` for no restriction.
    pub requires_capability: Option<&'a str>,
}

/// When the projection declares no owner dimension, `access_mapping.scope`
/// is irrelevant here regardless of its own value - it only ever
/// restricts an owner-declaring projection. When it does, and
/// `access_mapping.scope` is `Some`, the query is rejected unless
/// `access.instance_owner` is `Some` and equal to it - fail-closed: an
/// instance whose ownership can't be affirmatively proven (including one
/// nothing has touched yet) is treated the same as a proven mismatch,
/// not the same as a proven match.
///
/// `access.requires_capability` (issue #17's own gap, docs/architecture.md's
/// own write-up of this pass): vacuously satisfied when `None`,
/// regardless of the caller's own grant. When `Some`, the query is
/// rejected unless `access_mapping.capabilities` holds it
/// (`access_control::mapping_holds_capability` - the identical test
/// a `Capability`-kind private field's own entitlement check already uses).
/// Unlike the owner-scope check above, this is a whole-*projection*
/// gate, not a per-*instance* one - there is no `capability` column on a
/// stored instance the way there is an `owner` one, since a required
/// capability names no dimension to derive per instance, just one fixed
/// test every instance shares. Independent of and composable
/// with the owner-scope check: a projection may declare both
/// `OWNER_TAG_KEY` and `REQUIRES_CAPABILITY` (company-scoped *and* staff-only),
/// and a query must satisfy both, the same way `sensitive_fields` and
/// `scope` already coexist without one subsuming the other. See
/// specs/skilj.allium's `QueryProjection` capability check.
/// Context-name sibling of [`query_projection`] for callers holding a
/// [`ProjectionHeader`](crate::db::ProjectionHeader) rather than a full
/// [`Projection`] (so `consumed_event_types` need not be loaded on read paths).
///
/// Enforces grant status, bounded-context match, owner scope, required
/// capability, and the `wait_for_sequence` catch-up check identically to
/// [`query_projection`].
pub fn query_projection_for_context(
    access_mapping: &RoleAccessMapping,
    bounded_context: &str,
    _key: &str,
    wait_for_sequence: Option<i64>,
    caught_up: bool,
    access: ProjectionAccessScope<'_>,
    read_projection_result: String,
) -> crate::error::Result<String> {
    if access_mapping.status != RoleStatus::Active {
        return Err(crate::access_control::Error::GrantNotActive.into());
    }
    if access_mapping.bounded_context.name != bounded_context {
        return Err(crate::access_control::Error::GrantBoundedContextMismatch.into());
    }
    if access.declares_owner {
        if let Some(scope) = &access_mapping.scope {
            if access.instance_owner != Some(scope.as_str()) {
                return Err(crate::access_control::Error::GrantScopeMismatch.into());
            }
        }
    }
    // Whole-instance capability gate (`Projection::REQUIRES_CAPABILITY`,
    // formerly issue #17's `Role.name` team gate) - independent from the owner-scope check
    // just above, not a replacement for it: a projection may declare
    // both, and both must hold. See `query_projection`'s own doc comment.
    if !crate::access_control::mapping_holds_capability(access_mapping, access.requires_capability)
    {
        return Err(crate::access_control::Error::CapabilityNotHeld.into());
    }
    if wait_for_sequence.is_some() && !caught_up {
        return Err(Error::ProjectionCaughtUpTimedOut.into());
    }

    Ok(read_projection_result)
}

/// Evaluates projection query authorization and `wait_for_sequence` catch-up
/// checks against a full [`Projection`], delegating to
/// [`query_projection_for_context`].
pub fn query_projection(
    access_mapping: &RoleAccessMapping,
    projection: &Projection,
    key: &str,
    wait_for_sequence: Option<i64>,
    caught_up: bool,
    access: ProjectionAccessScope<'_>,
    read_projection_result: String,
) -> crate::error::Result<String> {
    query_projection_for_context(
        access_mapping,
        &projection.bounded_context.name,
        key,
        wait_for_sequence,
        caught_up,
        access,
        read_projection_result,
    )
}
