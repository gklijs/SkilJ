//! `surface BoundedContextTemplating` - `createBoundedContextFromTemplate`,
//! `resyncBoundedContextFromTemplate` (issue #13). `Superadmin`-
//! gated, like `bounded_context_creation`/`bounded_context_deletion`
//! (`@guarantee SuperadminOnly`) - not a per-context `RoleAccessMapping`,
//! since both are operations on the set of contexts a deployment has
//! rather than operations within one.
//!
//! `createBoundedContextFromTemplate` also grants the given `role` access
//! to the new tenant in the same call (`@guarantee
//! AccessGrantedWithCreation`) - a deliberate, spec-documented exception
//! to `addBoundedContext`'s own "creation and access-granting are always
//! two separate acts" precedent, justified by this feature's whole point:
//! adding a tenant should be one ops action, not several coordinated ones.
//!
//! The type-registration copy step both mutations share
//! (`apply_template_registrations`) runs on the caller's own superadmin
//! authority, not a real per-context `RoleAccessMapping` - see the note
//! above `rule CreateBoundedContextFromTemplate` in specs/skilj.allium for
//! why: the grant `createBoundedContextFromTemplate` makes can be at any
//! level (even `read`), and `resyncBoundedContextFromTemplate` names no
//! mapping at all to gate on. `synthetic_admin_mapping` builds a
//! transient, never-persisted `RoleAccessMapping` purely to satisfy
//! `register_event_type`/`register_command_type`/`register_projection`'s
//! own existing gate, reusing those functions - and their real
//! validation/versioning/staging behaviour - wholesale rather than
//! duplicating it.

use super::{load_bounded_context_with_mappings, not_found, require_superadmin};
use crate::error::to_graphql_error;
use crate::naming::Naming;
use crate::GraphqlState;
use async_graphql::dynamic::{Field, FieldFuture, FieldValue, InputValue, TypeRef};
use skilj_core::access_control::{AccessLevel, Role, RoleAccessMapping, RoleStatus};
use skilj_core::db::Pool;
use skilj_core::event_store::{BoundedContext, EventType};
use skilj_core::plugin::ProjectionDispatcher;
use skilj_core::projections::{ProjectionRebuildStatus, ProjectionRegistration};
use std::collections::HashMap;

fn synthetic_admin_mapping(
    caller: &Role,
    bounded_context: &BoundedContext,
    now: jiff::Timestamp,
) -> RoleAccessMapping {
    RoleAccessMapping {
        role: caller.clone(),
        bounded_context: bounded_context.clone(),
        level: AccessLevel::Admin,
        can_read_sensitive: true,
        scope: None,
        capabilities: Default::default(),
        delegable: Default::default(),
        status: RoleStatus::Active,
        created_at: now,
        revoked_at: None,
    }
}

/// See `rule ApplyTemplateRegistrations` - the shared step
/// `createBoundedContextFromTemplate`/`resyncBoundedContextFromTemplate`
/// both drive. Loop order (event types, then command types, then
/// projections) matches `skilj/src/lib.rs`'s own `reconcile_*` order, for
/// the same reason: `ConsistencyTagKeysAreDeclared` needs a `CommandType`
/// tag key already declared by an `EventType`, and `RegisterProjection`'s
/// `consumed_event_types` argument needs those `EventType`s to already
/// exist in `tenant`'s own schema.
async fn apply_template_registrations(
    pool: &Pool,
    caller: &Role,
    template: &BoundedContext,
    tenant: &BoundedContext,
    projection_dispatcher: &dyn ProjectionDispatcher,
    blind_index: &skilj_core::blind::BlindIndex,
    now: jiff::Timestamp,
) -> async_graphql::Result<()> {
    let mapping = synthetic_admin_mapping(caller, tenant, now);

    // docs/architecture.md §205: the tenant's blind tags before its types,
    // which map them blind. The tenant's hashes are keyed by its own name,
    // so is its key fingerprint (§208); an instance that doesn't declare
    // the template's `BlindTag` leaves it for one that does to record.
    for mut declaration in skilj_core::db::list_blind_tags(pool, &template.name)
        .await
        .map_err(to_graphql_error)?
    {
        // At the template's key generation (§209): the tenant starts where
        // its template is.
        declaration.key_fingerprint = blind_index.tenant_fingerprint(
            &template.name,
            &tenant.name,
            &declaration.tag_key,
            declaration.key_generation,
        );
        skilj_core::db::register_blind_tag(pool, &tenant.name, &declaration, now)
            .await
            .map_err(to_graphql_error)?;
    }

    let template_event_types =
        skilj_core::db::list_event_types_for_bounded_context(pool, &template.name)
            .await
            .map_err(to_graphql_error)?;
    let mut tenant_event_types_by_name: HashMap<String, EventType> = HashMap::new();
    for source in template_event_types {
        let existing = skilj_core::db::get_event_type(pool, &tenant.name, &source.name)
            .await
            .map_err(to_graphql_error)?;
        let registration = skilj_core::event_store::register_event_type(
            &mapping,
            tenant,
            source.name.clone(),
            source.schema.clone(),
            source.tag_mappings.clone(),
            source.owner_tag_key.clone(),
            source.sensitive_fields.clone(),
            source.private_fields.clone(),
            source.blob_fields.clone(),
            source.external_creation_allowed,
            source.direct_creation_allowed,
            source.system_triggered_allowed,
            source.system_triggered_schedule.clone(),
            source.missed_occurrence_policy,
            source.event_read_allowed,
            existing.as_ref(),
            now,
        )
        .map_err(to_graphql_error)?;
        skilj_core::db::upsert_event_type(pool, registration.event_type())
            .await
            .map_err(to_graphql_error)?;
        tenant_event_types_by_name.insert(
            registration.event_type().name.clone(),
            registration.event_type().clone(),
        );
    }

    let template_command_types =
        skilj_core::db::list_command_types_for_bounded_context(pool, &template.name)
            .await
            .map_err(to_graphql_error)?;
    for source in template_command_types {
        let existing = skilj_core::db::get_command_type(pool, &tenant.name, &source.name)
            .await
            .map_err(to_graphql_error)?;
        let registration = skilj_core::event_store::register_command_type(
            &mapping,
            tenant,
            source.name.clone(),
            source.schema.clone(),
            source.tag_mappings.clone(),
            source.owner_tag_key.clone(),
            source.sensitive_fields.clone(),
            source.private_fields.clone(),
            source.blob_fields.clone(),
            source.rest_trigger_allowed,
            existing.as_ref(),
        )
        .map_err(to_graphql_error)?;
        skilj_core::db::upsert_command_type(pool, registration.command_type())
            .await
            .map_err(to_graphql_error)?;
        // Mirror the template's approval policy onto the tenant. The
        // `command_types` row itself carries no approval state (issue #98
        // keeps that in a separate `command_approval_policies` table), so
        // without this a command type that required human approval in the
        // template requires none in the tenant - every copied command
        // type would commit directly with no proposal.
        //
        // Backfill only: a tenant policy that already exists is left
        // untouched. `createBoundedContextFromTemplate`'s tenant is
        // brand-new here, so this always copies; `resyncBoundedContext-
        // FromTemplate` never clobbers a policy a tenant admin set or
        // stripped one the template later removed - the same "startup
        // never removes a protection" stance §102 takes for the
        // resolver's `requiresApproval`-omitted arm.
        let tenant_policy =
            skilj_core::db::get_command_approval_policy(pool, &tenant.name, &source.name)
                .await
                .map_err(to_graphql_error)?;
        if tenant_policy.is_none() {
            let template_policy =
                skilj_core::db::get_command_approval_policy(pool, &template.name, &source.name)
                    .await
                    .map_err(to_graphql_error)?;
            if let Some(template_policy) = &template_policy {
                skilj_core::db::set_command_approval_policy(
                    pool,
                    &tenant.name,
                    &source.name,
                    Some(template_policy),
                )
                .await
                .map_err(to_graphql_error)?;
            }
        }
    }

    let template_projections =
        skilj_core::db::list_projections_for_bounded_context(pool, &template.name)
            .await
            .map_err(to_graphql_error)?;
    for source in template_projections {
        let mut consumed_event_types = Vec::with_capacity(source.consumed_event_types.len());
        for consumed in &source.consumed_event_types {
            let tenant_event_type = tenant_event_types_by_name
                .get(&consumed.name)
                .cloned()
                .ok_or_else(|| not_found("EventType", &consumed.name))?;
            consumed_event_types.push(tenant_event_type);
        }
        let existing = skilj_core::db::get_projection(pool, &tenant.name, &source.name)
            .await
            .map_err(to_graphql_error)?;
        let staged = skilj_core::db::get_projection_rebuild(
            pool,
            &tenant.name,
            &source.name,
            ProjectionRebuildStatus::Pending,
        )
        .await
        .map_err(to_graphql_error)?;

        // Backfill only: existing tenant projection protections are left
        // untouched, matching command_approval_policies above (docs/architecture.md §102).
        let effective_requires_capability = existing
            .as_ref()
            .and_then(|p| p.requires_capability.clone())
            .or_else(|| source.requires_capability.clone());
        let effective_owner_tag_key = existing
            .as_ref()
            .and_then(|p| p.owner_tag_key.clone())
            .or_else(|| source.owner_tag_key.clone());

        let tenant_events =
            skilj_core::db::witness_events_of_types(pool, &tenant.name, &consumed_event_types)
                .await
                .map_err(to_graphql_error)?;
        let registration = skilj_core::projections::register_projection(
            &mapping,
            tenant,
            source.name.clone(),
            source.schema.clone(),
            consumed_event_types,
            source.sync,
            effective_requires_capability.clone(),
            existing.as_ref(),
            staged.as_ref(),
            &tenant_events,
        )
        .map_err(to_graphql_error)?
        .with_owner_tag_key(effective_owner_tag_key.clone());

        match registration {
            ProjectionRegistration::Created {
                projection,
                needs_history_fold,
            } => {
                // docs/architecture.md §113.
                skilj_core::db::create_projection(
                    pool,
                    &projection,
                    needs_history_fold,
                    projection_dispatcher,
                )
                .await
                .map_err(to_graphql_error)?;
            }
            ProjectionRegistration::ReconciledTrivially(projection) => {
                skilj_core::db::upsert_projection(pool, &projection)
                    .await
                    .map_err(to_graphql_error)?;
            }
            ProjectionRegistration::RebuildStaged(rebuild) => {
                skilj_core::db::set_projection_requires_capability(
                    pool,
                    &tenant.name,
                    &source.name,
                    effective_requires_capability.as_deref(),
                )
                .await
                .map_err(to_graphql_error)?;
                skilj_core::db::set_projection_owner_tag_key(
                    pool,
                    &tenant.name,
                    &source.name,
                    effective_owner_tag_key.as_deref(),
                )
                .await
                .map_err(to_graphql_error)?;
                skilj_core::db::upsert_projection_rebuild(pool, &rebuild)
                    .await
                    .map_err(to_graphql_error)?;
            }
            _ => {
                return Err(to_graphql_error(skilj_core::error::Error::Unsupported {
                    what: "ProjectionRegistration",
                }))
            }
        }
    }

    Ok(())
}

/// Everything `createBoundedContextFromTemplate` still has to do once
/// its tenant durably exists: mark the tenant's own permanent dispatch-
/// routing name (ultra-review bug_005 - see `skilj_core::template_cache`'s
/// own doc comment for why this is a second, never-cleared field rather
/// than reusing `BoundedContext.template`), grant the given role access,
/// apply the template's current registrations, and load the result back.
/// Factored out so the caller can wrap it: any `Err` here means a
/// compensating `hard_delete_bounded_context_with_trail` runs before the error is
/// propagated (ultra-review bug_002).
#[allow(
    clippy::too_many_arguments,
    reason = "the request's state plus each input of the tenant's grant"
)]
async fn finish_creating_tenant(
    state: &GraphqlState,
    caller: &Role,
    template: &BoundedContext,
    template_name: &str,
    tenant: &BoundedContext,
    name: &str,
    role: &Role,
    level: AccessLevel,
    can_read_sensitive: bool,
    scope: Option<String>,
    now: jiff::Timestamp,
) -> async_graphql::Result<crate::gql_types::BoundedContextWithMappings> {
    skilj_core::db::set_dispatch_template(&state.pool, &tenant.name, template_name)
        .await
        .map_err(to_graphql_error)?;

    let existing_mappings = skilj_core::db::list_role_access_mappings(&state.pool)
        .await
        .map_err(to_graphql_error)?;
    // `CreateBoundedContextFromTemplate` (specs/skilj.allium) carries its
    // own optional `scope` through unvalidated, the same treatment
    // `GrantRoleAccessMapping`'s does - lets a templated tenant's own
    // initial grant be created already-scoped, in this one call, rather
    // than needing a revoke-then-re-grant follow-up (`UniqueActiveGrantPerRoleAndContext`
    // blocks a second active grant for the same pair, so a plain
    // `GrantRoleAccessMapping` call afterward couldn't rescope this same
    // grant anyway). See `RoleAccessMapping.scope`'s own doc comment.
    let mapping = skilj_core::access_control::grant_role_access_mapping(
        caller,
        role,
        tenant,
        level,
        can_read_sensitive,
        scope,
        &existing_mappings,
        now,
    )
    .map_err(to_graphql_error)?;
    skilj_core::db::grant_role_access_mapping_with_trail(&state.pool, &mapping, Some(&caller.id))
        .await
        .map_err(to_graphql_error)?;

    apply_template_registrations(
        &state.pool,
        caller,
        template,
        tenant,
        state.projection_dispatcher.as_ref(),
        &state.dispatcher.blind_index(),
        now,
    )
    .await?;

    load_bounded_context_with_mappings(&state.pool, name)
        .await
        .map_err(to_graphql_error)?
        .ok_or_else(|| {
            async_graphql::Error::new(
                "just inserted this bounded context - it must be readable back",
            )
        })
}

/// `createBoundedContextFromTemplate(template: String!, name: String!, roleId: ID!, level: AccessLevel!, canReadSensitive: Boolean!, scope: String): BoundedContext!`
///
/// `scope` (cross-tenant read fix, docs/architecture.md's own write-up
/// of these passes): lets the tenant's own initial grant be created
/// already-scoped, in this one call - see `finish_creating_tenant`'s own
/// doc comment for why that matters (`UniqueActiveGrantPerRoleAndContext`
/// means a follow-up `grantRoleAccessMapping` couldn't rescope this same
/// grant afterward).
pub fn create_bounded_context_from_template_field(n: &Naming) -> Field {
    Field::new(
        n.root("createBoundedContextFromTemplate"),
        TypeRef::named_nn(n.ty("BoundedContext")),
        |ctx| {
            FieldFuture::new(async move {
                let caller = require_superadmin(&ctx)?;
                let state = ctx.data::<GraphqlState>()?;
                let template_name = ctx.args.try_get("template")?.string()?.to_string();
                let name = ctx.args.try_get("name")?.string()?.to_string();
                let role_id = ctx.args.try_get("roleId")?.string()?.to_string();
                let level = match ctx.args.try_get("level")?.enum_name()? {
                    "READ" => AccessLevel::Read,
                    "WRITE" => AccessLevel::Write,
                    _ => AccessLevel::Admin,
                };
                let can_read_sensitive = ctx.args.try_get("canReadSensitive")?.boolean()?;
                let scope = ctx
                    .args
                    .get("scope")
                    .filter(|v| !v.is_null())
                    .map(|v| v.string().map(str::to_string))
                    .transpose()?;
                let now = jiff::Timestamp::now();

                let template = skilj_core::db::get_bounded_context(&state.pool, &template_name)
                    .await
                    .map_err(to_graphql_error)?
                    .ok_or_else(|| not_found("BoundedContext", &template_name))?;
                let existing_contexts = skilj_core::db::list_bounded_contexts(&state.pool)
                    .await
                    .map_err(to_graphql_error)?;

                // Ultra-review bug_002: `role` is looked up and validated
                // *before* `insert_bounded_context` runs - a caller-typo'd
                // `roleId` is by far the most reachable way this mutation
                // can fail, and this is the one part of the flow a plain
                // reordering (no transaction, no cleanup) fully closes.
                let role = skilj_core::db::get_role(&state.pool, &role_id)
                    .await
                    .map_err(to_graphql_error)?
                    .ok_or_else(|| not_found("Role", &role_id))?;

                let tenant = skilj_core::bootstrap::create_bounded_context_from_template(
                    &caller,
                    &template,
                    name.clone(),
                    &existing_contexts,
                    now,
                )
                .map_err(to_graphql_error)?;
                skilj_core::db::insert_bounded_context(&state.pool, &tenant)
                    .await
                    .map_err(to_graphql_error)?;

                // Everything from here on runs against a tenant that now
                // durably exists. Ultra-review bug_002's remaining gap
                // (a role revoked mid-flight, an existing-mapping
                // conflict, or a template registration that fails to
                // apply) is closed with a compensating delete rather than
                // a shared transaction across `skilj-core::access_control`/
                // `event_store`/`projections` - `db::hard_delete_bounded_
                // context` needs no prior archival (that precondition
                // lives in `bootstrap::delete_bounded_context`, the
                // ordinary user-facing rule this bypasses on purpose:
                // this is an internal rollback of a resource the *same*
                // request just created, not a real deletion request).
                let finish = finish_creating_tenant(
                    state,
                    &caller,
                    &template,
                    &template_name,
                    &tenant,
                    &name,
                    &role,
                    level,
                    can_read_sensitive,
                    scope,
                    now,
                )
                .await;
                let with_mappings = match finish {
                    Ok(with_mappings) => with_mappings,
                    Err(err) => {
                        if let Err(cleanup_err) =
                            skilj_core::db::hard_delete_bounded_context_with_trail(
                                &state.pool,
                                &tenant.name,
                                &caller.id,
                            )
                            .await
                        {
                            tracing::warn!(
                                error = %cleanup_err,
                                bounded_context = %tenant.name,
                                "createBoundedContextFromTemplate: failed to clean up a \
                                 partially-created tenant after a downstream error"
                            );
                        }
                        return Err(err);
                    }
                };

                // Ultra-review bug_001: refreshed synchronously, not left
                // to the cross-instance `RegistrationChanged` listener
                // alone - that refreshes every *other* instance, but this
                // is the one that just created the tenant, and an
                // immediate `submitCommand` right after this call returns
                // needs to see it too.
                if let Err(err) = state.template_cache.refresh(&state.pool).await {
                    tracing::warn!(
                        error = %err,
                        bounded_context = %tenant.name,
                        "createBoundedContextFromTemplate: synchronous template cache refresh \
                         failed - dispatch for this tenant on this instance will only become \
                         reachable once the cross-instance listener catches up"
                    );
                }

                Ok(Some(FieldValue::owned_any(with_mappings)))
            })
        },
    )
    .argument(InputValue::new(
        "template",
        TypeRef::named_nn(TypeRef::STRING),
    ))
    .argument(InputValue::new("name", TypeRef::named_nn(TypeRef::STRING)))
    .argument(InputValue::new("roleId", TypeRef::named_nn(TypeRef::ID)))
    .argument(InputValue::new(
        "level",
        TypeRef::named_nn(n.ty("AccessLevel")),
    ))
    .argument(InputValue::new(
        "canReadSensitive",
        TypeRef::named_nn(TypeRef::BOOLEAN),
    ))
    .argument(InputValue::new("scope", TypeRef::named(TypeRef::STRING)))
}

/// `resyncBoundedContextFromTemplate(boundedContext: String!): BoundedContext!`
pub fn resync_bounded_context_from_template_field(n: &Naming) -> Field {
    Field::new(
        n.root("resyncBoundedContextFromTemplate"),
        TypeRef::named_nn(n.ty("BoundedContext")),
        |ctx| {
            FieldFuture::new(async move {
                let caller = require_superadmin(&ctx)?;
                let state = ctx.data::<GraphqlState>()?;
                let bounded_context_name =
                    ctx.args.try_get("boundedContext")?.string()?.to_string();
                let now = jiff::Timestamp::now();

                let tenant =
                    skilj_core::db::get_bounded_context(&state.pool, &bounded_context_name)
                        .await
                        .map_err(to_graphql_error)?
                        .ok_or_else(|| not_found("BoundedContext", &bounded_context_name))?;
                let template =
                    skilj_core::bootstrap::resync_bounded_context_from_template(&caller, &tenant)
                        .map_err(to_graphql_error)?
                        .clone();

                apply_template_registrations(
                    &state.pool,
                    &caller,
                    &template,
                    &tenant,
                    state.projection_dispatcher.as_ref(),
                    &state.dispatcher.blind_index(),
                    now,
                )
                .await?;

                // `apply_template_registrations` above does real, multi-step
                // work (registering event/command types), a genuinely wider
                // window than the other versions of this race elsewhere in
                // this codebase for a concurrent `deleteBoundedContext` to
                // land in - an ordinary error, not a panic, same treatment.
                let with_mappings =
                    load_bounded_context_with_mappings(&state.pool, &bounded_context_name)
                        .await
                        .map_err(to_graphql_error)?
                        .ok_or_else(|| not_found("BoundedContext", &bounded_context_name))?;
                Ok(Some(FieldValue::owned_any(with_mappings)))
            })
        },
    )
    .argument(InputValue::new(
        "boundedContext",
        TypeRef::named_nn(TypeRef::STRING),
    ))
}
