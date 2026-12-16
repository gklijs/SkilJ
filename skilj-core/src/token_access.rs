//! Token authorization and active bounded-context checks shared by
//! [`crate::event_store`] and `skilj-rest` (docs/architecture.md §273, §274).
//! Re-exported by [`crate::event_store`].

use crate::access_control::{CommandToken, DirectCreationToken, ExternalEventToken};
use crate::event_store::{BoundedContext, BoundedContextStatus, Error};

/// Refuses an archived bounded context with [`Error::BoundedContextArchived`].
pub(crate) fn require_active_bounded_context(
    bounded_context: &BoundedContext,
) -> crate::error::Result<()> {
    if bounded_context.status != BoundedContextStatus::Active {
        return Err(Error::BoundedContextArchived.into());
    }
    Ok(())
}

/// Checks that `adapter` is active, its event type allows external creation,
/// and its bounded context is active.
pub fn check_external_event_token_access(adapter: &ExternalEventToken) -> crate::error::Result<()> {
    crate::access_control::require_active(adapter.status)?;
    if !adapter.event_type.external_creation_allowed {
        return Err(Error::ExternalCreationNotAllowed.into());
    }
    require_active_bounded_context(&adapter.event_type.bounded_context)
}

/// Checks that `adapter` is active, its event type allows direct creation,
/// and its bounded context is active.
pub fn check_direct_creation_token_access(
    adapter: &DirectCreationToken,
) -> crate::error::Result<()> {
    crate::access_control::require_active(adapter.status)?;
    if !adapter.event_type.direct_creation_allowed {
        return Err(Error::DirectCreationNotAllowed.into());
    }
    require_active_bounded_context(&adapter.event_type.bounded_context)
}

/// Checks that `token` is active, its command type allows REST triggers, and
/// its bounded context is active.
pub fn check_command_token_access(token: &CommandToken) -> crate::error::Result<()> {
    crate::access_control::require_active(token.status)?;
    if !token.command_type.rest_trigger_allowed {
        return Err(Error::RestTriggerNotAllowed.into());
    }
    require_active_bounded_context(&token.command_type.bounded_context)
}
