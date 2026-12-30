//! `surface BoundedContextCreation` - `addBoundedContext`. `Superadmin`-
//! gated; `bootstrap::add_bounded_context` re-checks `caller.superadmin`
//! for real.

use super::{load_bounded_context_with_mappings, not_found, require_superadmin};
use crate::error::to_graphql_error;
use crate::naming::Naming;
use crate::GraphqlState;
use async_graphql::dynamic::{Field, FieldFuture, FieldValue, InputValue, TypeRef};

/// `addBoundedContext(name: String!): BoundedContext!`
pub fn field(n: &Naming) -> Field {
    Field::new(
        n.root("addBoundedContext"),
        TypeRef::named_nn(n.ty("BoundedContext")),
        |ctx| {
            FieldFuture::new(async move {
                let caller = require_superadmin(&ctx)?;
                let state = ctx.data::<GraphqlState>()?;
                let name = ctx.args.try_get("name")?.string()?.to_string();

                let existing_contexts = skilj_core::db::list_bounded_contexts(&state.pool)
                    .await
                    .map_err(to_graphql_error)?;
                let bounded_context = skilj_core::bootstrap::add_bounded_context(
                    &caller,
                    name.clone(),
                    &existing_contexts,
                    jiff::Timestamp::now(),
                )
                .map_err(to_graphql_error)?;
                skilj_core::db::insert_bounded_context(&state.pool, &bounded_context)
                    .await
                    .map_err(to_graphql_error)?;

                // Although `bootstrap::delete_bounded_context` requires
                // `Archived`, a trigger or concurrent out-of-band delete could
                // still remove the row between this insert and reload; return
                // the same `not_found` error as `bounded_context_archival`
                // instead of panicking.
                let with_mappings = load_bounded_context_with_mappings(&state.pool, &name)
                    .await
                    .map_err(to_graphql_error)?
                    .ok_or_else(|| not_found("BoundedContext", &name))?;
                Ok(Some(FieldValue::owned_any(with_mappings)))
            })
        },
    )
    .argument(InputValue::new("name", TypeRef::named_nn(TypeRef::STRING)))
}
