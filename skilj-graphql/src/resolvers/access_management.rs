//! `surface AccessManagement` - `createRole`, `revokeRole`,
//! `grantRoleAccessMapping`, `revokeRoleAccessMapping`. All four are
//! `Superadmin`-gated - `require_caller` alone resolves the actor;
//! `access_control::create_role`/`revoke_role`/`grant_role_access_mapping`/
//! `revoke_role_access_mapping` each re-check `caller.superadmin` for
//! real via `require_active_superadmin`, so this module never duplicates
//! that check itself.

use super::{not_found, require_superadmin};
use crate::error::to_graphql_error;
use crate::naming::Naming;
use crate::GraphqlState;
use async_graphql::dynamic::{Field, FieldFuture, FieldValue, InputValue, TypeRef};
use skilj_core::access_control::AccessLevel;
use skilj_core::shared::try_generate_token_id;

/// `createRole(name: String!, superadmin: Boolean!, externalSubject: String!,
/// identitySubjectKey: String): Role!` - an omitted `identitySubjectKey`
/// takes the identity provider's default (`IdpConfig::identity_subject_key`).
pub fn create_role_field(n: &Naming) -> Field {
    Field::new(
        n.root("createRole"),
        TypeRef::named_nn(n.ty("Role")),
        |ctx| {
            FieldFuture::new(async move {
                let caller = require_superadmin(&ctx)?;
                let state = ctx.data::<GraphqlState>()?;
                let name = ctx.args.try_get("name")?.string()?.to_string();
                let superadmin = ctx.args.try_get("superadmin")?.boolean()?;
                let external_subject = ctx.args.try_get("externalSubject")?.string()?.to_string();
                let identity_subject_key = match ctx.args.get("identitySubjectKey") {
                    Some(value) if !value.is_null() => Some(value.string()?.to_string()),
                    _ => state
                        .identity
                        .as_ref()
                        .and_then(|identity| identity.config.identity_subject_key.clone()),
                };

                let existing_roles = skilj_core::db::list_roles(&state.pool)
                    .await
                    .map_err(to_graphql_error)?;
                let role = skilj_core::access_control::create_role(
                    &caller,
                    name,
                    superadmin,
                    external_subject,
                    identity_subject_key,
                    &existing_roles,
                    try_generate_token_id().map_err(crate::error::to_graphql_error)?,
                    jiff::Timestamp::now(),
                )
                .map_err(to_graphql_error)?;
                skilj_core::db::insert_role(&state.pool, &role)
                    .await
                    .map_err(to_graphql_error)?;

                Ok(Some(FieldValue::owned_any(role)))
            })
        },
    )
    .argument(InputValue::new("name", TypeRef::named_nn(TypeRef::STRING)))
    .argument(InputValue::new(
        "superadmin",
        TypeRef::named_nn(TypeRef::BOOLEAN),
    ))
    .argument(InputValue::new(
        "externalSubject",
        TypeRef::named_nn(TypeRef::STRING),
    ))
    .argument(InputValue::new(
        "identitySubjectKey",
        TypeRef::named(TypeRef::STRING),
    ))
}

/// `setRoleIdentitySubjectKey(roleId: ID!, identitySubjectKey: String): Role!`
///
/// Sets (or, with `null`, clears) the kind of data subject a role's
/// identity is (`Role::identity_subject_key`, audit 2026-11-30). For roles
/// created before the field existed, which keep the value-only match until
/// it is set. Superadmin only.
pub fn set_role_identity_subject_key_field(n: &Naming) -> Field {
    Field::new(
        n.root("setRoleIdentitySubjectKey"),
        TypeRef::named_nn(n.ty("Role")),
        |ctx| {
            FieldFuture::new(async move {
                let caller = require_superadmin(&ctx)?;
                skilj_core::access_control::require_active_superadmin(&caller)
                    .map_err(to_graphql_error)?;
                let state = ctx.data::<GraphqlState>()?;
                let role_id = ctx.args.try_get("roleId")?.string()?.to_string();
                let identity_subject_key = match ctx.args.get("identitySubjectKey") {
                    Some(value) if !value.is_null() => Some(value.string()?.to_string()),
                    _ => None,
                };
                let mut role = skilj_core::db::get_role(&state.pool, &role_id)
                    .await
                    .map_err(to_graphql_error)?
                    .ok_or_else(|| not_found("Role", &role_id))?;
                role.identity_subject_key = identity_subject_key;
                skilj_core::db::update_role(&state.pool, &role)
                    .await
                    .map_err(to_graphql_error)?;
                Ok(Some(FieldValue::owned_any(role)))
            })
        },
    )
    .argument(InputValue::new("roleId", TypeRef::named_nn(TypeRef::ID)))
    .argument(InputValue::new(
        "identitySubjectKey",
        TypeRef::named(TypeRef::STRING),
    ))
}

/// `revokeRole(roleId: ID!): Role!`
pub fn revoke_role_field(n: &Naming) -> Field {
    Field::new(
        n.root("revokeRole"),
        TypeRef::named_nn(n.ty("Role")),
        |ctx| {
            FieldFuture::new(async move {
                let caller = require_superadmin(&ctx)?;
                let state = ctx.data::<GraphqlState>()?;
                let role_id = ctx.args.try_get("roleId")?.string()?.to_string();

                let role = skilj_core::db::get_role(&state.pool, &role_id)
                    .await
                    .map_err(to_graphql_error)?
                    .ok_or_else(|| not_found("Role", &role_id))?;

                let (revoked_role, _) = skilj_core::access_control::revoke_role(
                    &caller,
                    &role,
                    &[],
                    jiff::Timestamp::now(),
                )
                .map_err(to_graphql_error)?;

                let revoked_bounded_contexts = skilj_core::db::revoke_role_and_mappings(
                    &state.pool,
                    &revoked_role,
                    &caller.id,
                )
                .await
                .map_err(to_graphql_error)?;

                // Close open authenticated WebSocket connections for the revoked
                // role immediately, locally and across instances (§272).
                let revoked_role_event = skilj_core::access_control::RevokedRole {
                    role_id: revoked_role.id.clone(),
                };
                state
                    .revocation_broadcaster
                    .publish_role(revoked_role_event.clone());
                skilj_core::db::notify_role_revocation(
                    &state.pool,
                    &revoked_role_event,
                    state.revocation_broadcaster.instance_id(),
                )
                .await;

                // RevocationClosesTheConnection's push half (drift audit
                // finding #4) - one notification per mapping this cascade
                // just revoked, since each may back a live EventSubscription
                // in its own bounded context. `notify_revocation` alongside
                // it is the same push's cross-instance half (`@guarantee
                // DeliverySpansInstances`) - see `skilj_core::cross_instance`'s
                // own module doc comment.
                for bounded_context in revoked_bounded_contexts {
                    let revoked = skilj_core::access_control::RevokedMapping {
                        role_id: revoked_role.id.clone(),
                        bounded_context,
                    };
                    state.revocation_broadcaster.publish(revoked.clone());
                    skilj_core::db::notify_revocation(
                        &state.pool,
                        &revoked,
                        state.revocation_broadcaster.instance_id(),
                    )
                    .await;
                }

                Ok(Some(FieldValue::owned_any(revoked_role)))
            })
        },
    )
    .argument(InputValue::new("roleId", TypeRef::named_nn(TypeRef::ID)))
}

/// `grantRoleAccessMapping(roleId: ID!, boundedContext: String!, level: AccessLevel!, canReadSensitive: Boolean!, scope: String): RoleAccessMapping!`
///
/// `scope` (cross-tenant projection read fix,
/// docs/architecture.md's own write-up of this pass): omitted or
/// explicitly `null` grants unrestricted read within `boundedContext`,
/// identical to this mutation's own behaviour before this argument
/// existed. A non-null value restricts the granted mapping to projection
/// instances whose own derived owner matches it, for a projection that
/// declares an owner-tag dimension - see
/// `skilj_core::access_control::RoleAccessMapping::scope`'s own doc
/// comment and `skilj_core::projections::query_projection`'s
/// enforcement.
pub fn grant_role_access_mapping_field(n: &Naming) -> Field {
    Field::new(
        n.root("grantRoleAccessMapping"),
        TypeRef::named_nn(n.ty("RoleAccessMapping")),
        |ctx| {
            FieldFuture::new(async move {
                let caller = require_superadmin(&ctx)?;
                let state = ctx.data::<GraphqlState>()?;
                let role_id = ctx.args.try_get("roleId")?.string()?.to_string();
                let bounded_context_name =
                    ctx.args.try_get("boundedContext")?.string()?.to_string();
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

                let role = skilj_core::db::get_role(&state.pool, &role_id)
                    .await
                    .map_err(to_graphql_error)?
                    .ok_or_else(|| not_found("Role", &role_id))?;
                let bounded_context =
                    skilj_core::db::get_bounded_context(&state.pool, &bounded_context_name)
                        .await
                        .map_err(to_graphql_error)?
                        .ok_or_else(|| not_found("BoundedContext", &bounded_context_name))?;
                let existing_mappings = skilj_core::db::list_role_access_mappings(&state.pool)
                    .await
                    .map_err(to_graphql_error)?;

                let mapping = skilj_core::access_control::grant_role_access_mapping(
                    &caller,
                    &role,
                    &bounded_context,
                    level,
                    can_read_sensitive,
                    scope,
                    &existing_mappings,
                    jiff::Timestamp::now(),
                )
                .map_err(to_graphql_error)?;
                skilj_core::db::grant_role_access_mapping_with_trail(
                    &state.pool,
                    &mapping,
                    Some(&caller.id),
                )
                .await
                .map_err(to_graphql_error)?;

                Ok(Some(FieldValue::owned_any(mapping)))
            })
        },
    )
    .argument(InputValue::new("roleId", TypeRef::named_nn(TypeRef::ID)))
    .argument(InputValue::new(
        "boundedContext",
        TypeRef::named_nn(TypeRef::STRING),
    ))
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

/// `revokeRoleAccessMapping(roleId: ID!, boundedContext: String!): RoleAccessMapping!`,
/// identifying the mapping to revoke by its `(role, bounded_context)`
/// key, the same unambiguous pair `db::get_active_role_access_mapping`
/// already looks up by (see its own doc comment: at most one active
/// mapping can ever match).
pub fn revoke_role_access_mapping_field(n: &Naming) -> Field {
    Field::new(
        n.root("revokeRoleAccessMapping"),
        TypeRef::named_nn(n.ty("RoleAccessMapping")),
        |ctx| {
            FieldFuture::new(async move {
                let caller = require_superadmin(&ctx)?;
                let state = ctx.data::<GraphqlState>()?;
                let role_id = ctx.args.try_get("roleId")?.string()?.to_string();
                let bounded_context_name =
                    ctx.args.try_get("boundedContext")?.string()?.to_string();

                let mapping = skilj_core::db::get_active_role_access_mapping(
                    &state.pool,
                    &role_id,
                    &bounded_context_name,
                )
                .await
                .map_err(to_graphql_error)?
                .ok_or_else(|| {
                    not_found(
                        "RoleAccessMapping",
                        &format!("{role_id}/{bounded_context_name}"),
                    )
                })?;

                let revoked = skilj_core::access_control::revoke_role_access_mapping(
                    &caller,
                    &mapping,
                    jiff::Timestamp::now(),
                )
                .map_err(to_graphql_error)?;
                skilj_core::db::revoke_role_access_mapping_with_trail(
                    &state.pool,
                    &role_id,
                    &bounded_context_name,
                    revoked
                        .revoked_at
                        .expect("revoke_role_access_mapping always stamps revoked_at"),
                    &caller.id,
                )
                .await
                .map_err(to_graphql_error)?;

                // RevocationClosesTheConnection's push half (drift audit
                // finding #4), plus its cross-instance half - see
                // revoke_role_field's own identical call above.
                let revoked_mapping = skilj_core::access_control::RevokedMapping {
                    role_id: role_id.clone(),
                    bounded_context: bounded_context_name.clone(),
                };
                state
                    .revocation_broadcaster
                    .publish(revoked_mapping.clone());
                skilj_core::db::notify_revocation(
                    &state.pool,
                    &revoked_mapping,
                    state.revocation_broadcaster.instance_id(),
                )
                .await;

                Ok(Some(FieldValue::owned_any(revoked)))
            })
        },
    )
    .argument(InputValue::new("roleId", TypeRef::named_nn(TypeRef::ID)))
    .argument(InputValue::new(
        "boundedContext",
        TypeRef::named_nn(TypeRef::STRING),
    ))
}
