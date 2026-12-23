//! `surface SubjectErasure` - the one mutation, `forgetSubject`.
//! `AdminAccess`-gated (`require_admin_mapping`), matching
//! `ForgetSubject`'s own `requires: access_mapping.level = admin` and
//! every other Phase 2 mutation. No `exposes` list on this surface at
//! all - there is no query to list `EncryptionKey`s, only this one
//! write, so `EncryptionKey` itself is only ever reachable as this
//! mutation's own return value.

use super::{not_found, require_admin_mapping};
use crate::error::to_graphql_error;
use crate::naming::Naming;
use crate::GraphqlState;
use async_graphql::dynamic::{Field, FieldFuture, FieldValue, InputValue, TypeRef};

/// `forgetSubject(boundedContext: String!, subjectKey: String!, subjectValue: String!): EncryptionKey!`
///
/// "There is no un-forget: destroying an `EncryptionKey` is irreversible
/// by design" (the surface's own `@guidance`) - `db::destroy_encryption_key_by_id`
/// nulls the wrapped data key in the same statement that flips
/// `status`/`destroyed_at`, real crypto-shredding rather than a status
/// flag alone (see `skilj_core::encryption`'s own doc comment). The
/// destroy is scoped to the exact row `get_active_encryption_key_with_id`
/// returned, not to whatever active key exists at destroy time, so a
/// concurrent erasure that lost the race affects zero rows and returns
/// `encryption_key_not_active` instead of crypto-shredding a
/// re-provisioned key (docs/architecture.md §107).
pub fn field(n: &Naming) -> Field {
    Field::new(
        n.root("forgetSubject"),
        TypeRef::named_nn(n.ty("EncryptionKey")),
        |ctx| {
            FieldFuture::new(async move {
                let state = ctx.data::<GraphqlState>()?;
                let bounded_context_name =
                    ctx.args.try_get("boundedContext")?.string()?.to_string();
                let access_mapping =
                    require_admin_mapping(&ctx, &state.pool, &bounded_context_name).await?;
                let subject_key = ctx.args.try_get("subjectKey")?.string()?.to_string();
                let subject_value = ctx.args.try_get("subjectValue")?.string()?.to_string();

                let (key, key_id) = skilj_core::db::get_active_encryption_key_with_id(
                    &state.pool,
                    &bounded_context_name,
                    &subject_key,
                    &subject_value,
                )
                .await
                .map_err(to_graphql_error)?
                .ok_or_else(|| {
                    not_found("EncryptionKey", &format!("{subject_key}/{subject_value}"))
                })?;

                let now = jiff::Timestamp::now();
                let _ = skilj_core::event_store::forget_subject(&access_mapping, &key, now)
                    .map_err(to_graphql_error)?;
                // docs/architecture.md §91: parked deliveries hold the plaintext
                // request, outside the key's reach. Before the key goes, so a
                // failure here leaves forgetSubject retryable.
                skilj_core::db::delete_parked_deliveries_for_subject(
                    &state.pool,
                    &bounded_context_name,
                    &subject_key,
                    &subject_value,
                )
                .await
                .map_err(to_graphql_error)?;
                // docs/architecture.md §132: pending deadlines hold their target
                // command's plaintext payload too, and would submit it again
                // once due. Also before the key goes.
                skilj_core::db::forget_subject_in_deadlines(
                    &state.pool,
                    &bounded_context_name,
                    &subject_key,
                    &subject_value,
                    now,
                )
                .await
                .map_err(to_graphql_error)?;
                // docs/architecture.md §221: pending proposals encrypted for
                // the subject could never be approved once the key is gone.
                skilj_core::db::forget_subject_in_command_proposals(
                    &state.pool,
                    &bounded_context_name,
                    &subject_key,
                    &subject_value,
                    now,
                )
                .await
                .map_err(to_graphql_error)?;
                // docs/architecture.md §205: blind tags erased with their
                // subject. Also before the key goes.
                skilj_core::db::forget_subject_in_blind_tags(
                    &state.pool,
                    &bounded_context_name,
                    &subject_key,
                    &subject_value,
                )
                .await
                .map_err(to_graphql_error)?;
                // docs/architecture.md §239: blobs encrypted for the subject
                // stop being served now; the collection task removes the bytes.
                skilj_core::db::forget_subject_in_blobs(
                    &state.pool,
                    &bounded_context_name,
                    &subject_key,
                    &subject_value,
                    now,
                )
                .await
                .map_err(to_graphql_error)?;
                let destroyed = skilj_core::db::destroy_encryption_key_by_id(
                    &state.pool,
                    &bounded_context_name,
                    key_id,
                    now,
                )
                .await
                .map_err(to_graphql_error)?;
                // Post-destroy sweep: any concurrent POST /v1/parked-deliveries
                // that took FOR SHARE on the active key row before our UPDATE
                // locked it has committed by now and is removed here; anything
                // arriving afterwards sees status = 'destroyed' and discards
                // itself with 204 No Content. Log and continue if the sweep
                // fails after the key is already destroyed.
                if let Err(err) = skilj_core::db::delete_parked_deliveries_for_subject(
                    &state.pool,
                    &bounded_context_name,
                    &subject_key,
                    &subject_value,
                )
                .await
                {
                    tracing::error!(
                        bounded_context = %bounded_context_name,
                        subject_key = %subject_key,
                        subject_value = %subject_value,
                        error = %err,
                        "post-destroy parked-delivery sweep failed after destroying encryption key"
                    );
                }

                Ok(Some(FieldValue::owned_any(destroyed)))
            })
        },
    )
    .argument(InputValue::new(
        "boundedContext",
        TypeRef::named_nn(TypeRef::STRING),
    ))
    .argument(InputValue::new(
        "subjectKey",
        TypeRef::named_nn(TypeRef::STRING),
    ))
    .argument(InputValue::new(
        "subjectValue",
        TypeRef::named_nn(TypeRef::STRING),
    ))
}
