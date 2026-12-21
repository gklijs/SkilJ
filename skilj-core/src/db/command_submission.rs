//! Single-command submission authorization, shared by the surfaces
//! (issue #229, docs/architecture.md §263): GraphQL's `submitCommand` and
//! `submitCommands` (a Role, through a `RoleAccessMapping`), REST's
//! `POST /v1/commands/trigger` (a `CommandToken`), and the agent tools,
//! which call the same functions so no third copy of the sequence exists.
//! Moved here unchanged from the two surfaces.

use super::*;
use crate::command_batcher::CommandBatchItem;
use crate::payload_limits::PayloadLimits;
use crate::plugin::CommandDispatcher;

/// A command authorised for submission: already answered, as a proposal
/// or a retained acceptance, or ready for the batcher.
#[non_exhaustive]
pub enum PreparedCommand {
    /// The command requires approval: the id of the new or existing open
    /// proposal.
    Proposal(String),
    /// A retained acceptance under the same idempotency key, read by the
    /// approval gate: the sequences of the events it triggered.
    Deduplicated(Vec<i64>),
    /// Ready for `CommandBatcher::decide_and_submit`.
    Queued(Box<CommandBatchItem>),
}

/// Why [`prepare_role_command`] refused a command.
#[non_exhaustive]
#[derive(Debug)]
pub enum RoleCommandRefusal {
    /// A refusal or failure from the core rules or the database.
    Core(crate::Error),
    /// No such command type in the mapping's bounded context.
    CommandTypeNotFound,
    /// The command type is stored but no `decide()` is registered for it
    /// in this process.
    NoDeciderRegistered,
    /// `#[requires_role]` names another role: the name it requires.
    InsufficientRole(String),
}

impl From<crate::Error> for RoleCommandRefusal {
    fn from(err: crate::Error) -> Self {
        Self::Core(err)
    }
}

/// The caller's grant on the bounded context: any active mapping, any
/// level - `authorise_command_submission` itself enforces Write|Admin and
/// returns its own precise rejection for a read-only one. `GrantNotActive`
/// when there is none. A whole-call lookup: `submitCommands` makes it
/// once for its batch.
pub async fn role_access_mapping(
    pool: &Pool,
    caller: &Role,
    bounded_context: &str,
) -> crate::error::Result<RoleAccessMapping> {
    get_active_role_access_mapping(pool, &caller.id, bounded_context)
        .await?
        .ok_or_else(|| crate::access_control::Error::GrantNotActive.into())
}

/// Everything a Role's submission checks and does before the batcher, for
/// one command: the reserved key prefix, the command type in the mapping's
/// bounded context, the grant (`authorise_command_submission`, which keeps
/// the mapping's level and owner-scope checks), `#[requires_role]`, and an
/// approval policy that turns the command into a proposal.
#[expect(
    clippy::too_many_arguments,
    reason = "the submission's own inputs, passed through unchanged from each surface"
)]
pub async fn prepare_role_command(
    pool: &Pool,
    dispatcher: &dyn CommandDispatcher,
    caller: &Role,
    mapping: &RoleAccessMapping,
    command_type_name: &str,
    payload: String,
    idempotency_key: Option<String>,
    correlation_id: Option<String>,
    causation_id: Option<String>,
    key_service: Option<&KeyService>,
    payload_limits: PayloadLimits,
    now: Timestamp,
) -> Result<PreparedCommand, RoleCommandRefusal> {
    // A security-review finding on CrossContextRoute (docs/architecture.md
    // §36): its own background task's internally-derived idempotency keys
    // share this same table's namespace, unscoped by caller - reject a
    // caller-supplied key that impersonates one before it ever reaches the
    // shared idempotency lookup, rather than letting an ordinary
    // Write-level caller pre-plant one and silently swallow a real route
    // delivery. See `reject_reserved_idempotency_key`'s own doc comment.
    crate::event_store::reject_reserved_idempotency_key(idempotency_key.as_deref())?;

    let bounded_context = mapping.bounded_context.name.as_str();
    let command_type = get_command_type(pool, bounded_context, command_type_name)
        .await?
        .ok_or(RoleCommandRefusal::CommandTypeNotFound)?;

    prepare_resolved_role_command(
        pool,
        dispatcher,
        caller,
        mapping,
        &command_type,
        payload,
        idempotency_key,
        correlation_id,
        causation_id,
        key_service,
        payload_limits,
        now,
    )
    .await
}

/// [`prepare_role_command`] for a caller that already resolved `command_type`
/// (avoiding a second `get_command_type` lookup).
#[expect(
    clippy::too_many_arguments,
    reason = "the submission's own inputs, passed through unchanged from each surface"
)]
pub async fn prepare_resolved_role_command(
    pool: &Pool,
    dispatcher: &dyn CommandDispatcher,
    caller: &Role,
    mapping: &RoleAccessMapping,
    command_type: &CommandType,
    payload: String,
    idempotency_key: Option<String>,
    correlation_id: Option<String>,
    causation_id: Option<String>,
    key_service: Option<&KeyService>,
    payload_limits: PayloadLimits,
    now: Timestamp,
) -> Result<PreparedCommand, RoleCommandRefusal> {
    crate::event_store::reject_reserved_idempotency_key(idempotency_key.as_deref())?;
    let bounded_context = mapping.bounded_context.name.as_str();

    let (authorised, parsed) = crate::event_store::authorise_command_submission_parsed(
        mapping,
        command_type,
        payload,
        correlation_id,
        causation_id,
    )?;

    // §1.3.1: checked before dispatch, so an unauthorised caller never
    // reaches decide().
    match dispatcher.required_role(bounded_context, &command_type.name) {
        None => return Err(RoleCommandRefusal::NoDeciderRegistered),
        Some(Some(required)) if required != caller.name => {
            return Err(RoleCommandRefusal::InsufficientRole(required.to_string()))
        }
        Some(_) => {}
    }

    route_prepared(
        pool,
        authorised,
        &parsed,
        idempotency_key,
        key_service,
        payload_limits,
        now,
    )
    .await
    .map_err(RoleCommandRefusal::Core)
}

/// Everything `POST /v1/commands/trigger` checks and does before the
/// batcher, for a token whose secret the caller already verified: the
/// reserved key prefix, `authorise_command_trigger` (token status,
/// `rest_trigger_allowed`, archived context, payload schema, owner
/// scope), and an approval policy that turns the command into a proposal.
#[expect(
    clippy::too_many_arguments,
    reason = "the submission's own inputs, passed through unchanged from each surface"
)]
pub async fn prepare_token_command(
    pool: &Pool,
    token: &CommandToken,
    payload: String,
    idempotency_key: Option<String>,
    correlation_id: Option<String>,
    causation_id: Option<String>,
    key_service: Option<&KeyService>,
    payload_limits: PayloadLimits,
    now: Timestamp,
) -> crate::error::Result<PreparedCommand> {
    // See prepare_role_command's own comment on the reserved prefix.
    crate::event_store::reject_reserved_idempotency_key(idempotency_key.as_deref())?;
    let (authorised, parsed) = crate::event_store::authorise_command_trigger_parsed(
        token,
        payload,
        correlation_id,
        causation_id,
    )?;
    route_prepared(
        pool,
        authorised,
        &parsed,
        idempotency_key,
        key_service,
        payload_limits,
        now,
    )
    .await
}

async fn route_prepared(
    pool: &Pool,
    authorised: crate::event_store::CommandAuthorised,
    parsed: &serde_json::Value,
    idempotency_key: Option<String>,
    key_service: Option<&KeyService>,
    payload_limits: PayloadLimits,
    now: Timestamp,
) -> crate::error::Result<PreparedCommand> {
    let approval = route_approval_submission_parsed(
        pool,
        &authorised,
        Some(parsed),
        idempotency_key.as_deref(),
        key_service,
        payload_limits,
        now,
    )
    .await?;
    match approval {
        ApprovalSubmission::Ordinary => {}
        ApprovalSubmission::Proposal(id) => return Ok(PreparedCommand::Proposal(id)),
        ApprovalSubmission::Deduplicated(sequences) => {
            return Ok(PreparedCommand::Deduplicated(sequences))
        }
    }
    Ok(PreparedCommand::Queued(Box::new(CommandBatchItem {
        command_type: authorised.command_type,
        payload: authorised.payload,
        client_id: authorised.client_id,
        correlation_id: authorised.correlation_id,
        causation_id: authorised.causation_id,
        idempotency_key,
    })))
}
