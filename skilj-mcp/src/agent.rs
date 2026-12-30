//! Commands as AI-agent tools (issue #229, docs/architecture.md §263): one
//! [`Tool`] per command type marked `agent_callable` that the caller may
//! submit, which submits it through the same pipeline GraphQL's
//! `submitCommand` and REST's `POST /v1/commands/trigger` use.
//!
//! Unlike the read-only servers, this one runs against the application's
//! production database, with the caller's own credential: a Role (from a
//! verified JWT) is authorized exactly as `submitCommand` authorizes it,
//! a `CommandToken` exactly as the REST trigger does
//! (`skilj_core::db::prepare_role_command`, `prepare_token_command`). The
//! transport authenticates the caller; this module never sees a secret.
//!
//! Tools are resolved per message ([`server_for`]): `tools/list` builds
//! every tool the caller may see, `tools/call` only the one it names, and
//! `initialize`, `ping` and notifications none, without a query. A tool
//! the caller can't see doesn't exist for its `tools/call` either: the
//! call answers `-32602` "unknown tool", and nothing is decided. What
//! depends on the payload - its schema, the grant's owner scope, an
//! archived context, a reserved idempotency key - is refused at call, as
//! an `isError` result with its code.

use crate::protocol::{Server, Tool, ToolError, ToolFuture};
use futures_util::future::BoxFuture;
use serde_json::{json, Value};
use skilj_core::access_control::{AccessLevel, CommandToken, Role, RoleAccessMapping};
use skilj_core::command_batcher::CommandBatcher;
use skilj_core::db::{Pool, PreparedCommand, RoleCommandRefusal, SubmitCommandOutcome};
use skilj_core::encryption::KeyService;
use skilj_core::error::SkiljRejection;
use skilj_core::event_cache::EventCache;
use skilj_core::event_store::{CommandType, EventBroadcaster};
use skilj_core::payload_limits::PayloadLimits;
use skilj_core::plugin::{CommandDispatcher, ProjectionDispatcher, SnapshotDispatcher};
use skilj_core::template_cache::TemplateCache;
use std::sync::Arc;

/// What `initialize` tells an agent about using the tools.
pub const INSTRUCTIONS: &str = "Each tool submits one command of a skilj application. The \
     arguments are {payload, idempotency_key?}: payload follows the tool's schema. An accepted \
     command answers outcome \"accepted\" with the sequences of the events it appended. A command \
     the application rejects answers isError with outcome \"rejected\", a kind and a reason: the \
     tool's description lists the kinds it may reject with, so you can tell how to recover \
     (change the payload, or tell the user). A command that needs approval answers outcome \
     \"pending_approval\" with a proposal_id: a person approves it later; don't submit it again. \
     Pass an idempotency_key you choose, and reuse the same key when you retry the same command \
     after a failure or a timeout: an accepted command is then not applied twice (deduplicated: \
     true). Only accepted commands are remembered under a key, for a limited time; a rejected one \
     is decided again on retry. Use a new key for a new command. Any other isError result is a \
     refusal with a code (the payload doesn't match the schema, the grant doesn't cover it, ...). \
     A CommandToken caller can use a tool only when the command type also allows REST \
     triggering.";

/// Who calls the agent tools, as the transport authenticated them.
#[derive(Debug, Clone)]
#[non_exhaustive]
pub enum AgentCaller {
    /// A Role, resolved from a verified JWT: authorized as GraphQL's
    /// `submitCommand` authorizes it, through its `RoleAccessMapping`s.
    Role(Role),
    /// A `CommandToken` whose secret the transport already verified:
    /// authorized as `POST /v1/commands/trigger` authorizes it, for its
    /// one command type.
    Token(Box<CommandToken>),
}

/// A command type marked `agent_callable`, as the application declares
/// it.
#[derive(Debug, Clone)]
pub struct MarkedCommand {
    /// The bounded context that declares it: a template's name for a
    /// tenant's commands.
    pub bounded_context: String,
    /// The command type's name.
    pub name: String,
    /// Its tool definition, `{name, description, inputSchema}`, from
    /// `skilj_core::agent_tools::tool_definition`.
    pub definition: Value,
}

/// What the agent tools submit with: the application's own pipeline, as
/// its REST and GraphQL surfaces hold it, and its marked command types.
pub struct SubmissionContext {
    /// The application's pool.
    pub pool: Pool,
    /// The application's command dispatcher.
    pub dispatcher: Arc<dyn CommandDispatcher>,
    /// The application's projection dispatcher.
    pub projection_dispatcher: Arc<dyn ProjectionDispatcher>,
    /// The application's snapshot dispatcher.
    pub snapshot_dispatcher: Arc<dyn SnapshotDispatcher>,
    /// Where committed events are published.
    pub event_broadcaster: EventBroadcaster,
    /// The process's event cache.
    pub event_cache: EventCache,
    /// The application's key service, if it encrypts sensitive fields.
    pub key_service: Option<KeyService>,
    /// The process's command batcher.
    pub command_batcher: CommandBatcher,
    /// Which bounded contexts are tenants of which template.
    pub template_cache: TemplateCache,
    /// The application's payload limits.
    pub payload_limits: PayloadLimits,
    /// The command types marked `agent_callable`.
    pub marked: Vec<MarkedCommand>,
}

/// The reads that decide which tools a caller sees. The pool's, except in
/// this module's tests, which count them.
trait Lookups: Send + Sync {
    fn role_mappings<'a>(
        &'a self,
        role: &'a Role,
    ) -> BoxFuture<'a, skilj_core::error::Result<Vec<RoleAccessMapping>>>;
    fn role_mapping<'a>(
        &'a self,
        role: &'a Role,
        bounded_context: &'a str,
    ) -> BoxFuture<'a, skilj_core::error::Result<Option<RoleAccessMapping>>>;
    fn command_types<'a>(
        &'a self,
        bounded_context: &'a str,
    ) -> BoxFuture<'a, skilj_core::error::Result<Vec<CommandType>>>;
    fn command_type<'a>(
        &'a self,
        bounded_context: &'a str,
        name: &'a str,
    ) -> BoxFuture<'a, skilj_core::error::Result<Option<CommandType>>>;
}

impl Lookups for Pool {
    fn role_mappings<'a>(
        &'a self,
        role: &'a Role,
    ) -> BoxFuture<'a, skilj_core::error::Result<Vec<RoleAccessMapping>>> {
        Box::pin(skilj_core::db::list_active_role_access_mappings_for_role(
            self, &role.id,
        ))
    }
    fn role_mapping<'a>(
        &'a self,
        role: &'a Role,
        bounded_context: &'a str,
    ) -> BoxFuture<'a, skilj_core::error::Result<Option<RoleAccessMapping>>> {
        Box::pin(skilj_core::db::get_active_role_access_mapping(
            self,
            &role.id,
            bounded_context,
        ))
    }
    fn command_types<'a>(
        &'a self,
        bounded_context: &'a str,
    ) -> BoxFuture<'a, skilj_core::error::Result<Vec<CommandType>>> {
        Box::pin(skilj_core::db::list_command_types_for_bounded_context(
            self,
            bounded_context,
        ))
    }
    fn command_type<'a>(
        &'a self,
        bounded_context: &'a str,
        name: &'a str,
    ) -> BoxFuture<'a, skilj_core::error::Result<Option<CommandType>>> {
        Box::pin(skilj_core::db::get_command_type(
            self,
            bounded_context,
            name,
        ))
    }
}

/// How a visible tool submits: through the Role's mapping, or the token.
#[derive(Clone)]
enum Grant {
    Role {
        role: Role,
        mapping: Box<RoleAccessMapping>,
    },
    Token(Box<CommandToken>),
}

/// A tool the caller may see and call.
struct Visible {
    /// The resolved command type, retained so `CommandTool::submit` does not
    /// re-fetch it from Postgres.
    command_type: CommandType,
    /// Its definition, named for the caller's bounded context.
    definition: Value,
    grant: Grant,
}

/// Which tools a message needs.
enum Wanted<'a> {
    /// None: `initialize`, `ping`, a notification, an unknown method.
    None,
    /// Every visible tool: `tools/list`.
    All,
    /// Only the tool of this name: `tools/call`.
    Named(&'a str),
}

fn wanted(message: &Value) -> Wanted<'_> {
    // A notification (no id) is never answered, so needs no tools.
    if message.get("id").is_none() {
        return Wanted::None;
    }
    match message.get("method").and_then(Value::as_str) {
        Some("tools/list") => Wanted::All,
        Some("tools/call") => match message
            .get("params")
            .and_then(|p| p.get("name"))
            .and_then(Value::as_str)
        {
            Some(name) => Wanted::Named(name),
            None => Wanted::None,
        },
        _ => Wanted::None,
    }
}

/// The marked command `command` of the bounded context `effective`
/// declares, if any.
fn marked<'a>(
    marked: &'a [MarkedCommand],
    effective: &str,
    command: &str,
) -> Option<&'a MarkedCommand> {
    marked
        .iter()
        .find(|m| m.bounded_context == effective && m.name == command)
}

/// `definition` named `name`, or `None` when that name isn't a valid tool
/// name - a tenant whose name makes it too long, skipped with a warning.
fn renamed(definition: &Value, name: String) -> Option<Value> {
    if !skilj_core::agent_tools::valid_tool_name(&name) {
        tracing::warn!(
            tool = name,
            "an agent tool is left out: its name, made from a tenant's name, isn't a valid tool name"
        );
        return None;
    }
    let mut definition = definition.clone();
    let Some(object) = definition.as_object_mut() else {
        tracing::warn!(
            tool = name,
            "an agent tool is left out: its definition isn't a JSON object"
        );
        return None;
    };
    object.insert("name".to_string(), Value::String(name));
    Some(definition)
}

/// Whether `#[requires_role]` lets `role` submit the command.
fn role_may_submit(
    dispatcher: &dyn CommandDispatcher,
    role: &Role,
    bounded_context: &str,
    command: &str,
) -> bool {
    match dispatcher.required_role(bounded_context, command) {
        Some(None) => true,
        Some(Some(required)) => required == role.name,
        None => false,
    }
}

fn writes(mapping: &RoleAccessMapping) -> bool {
    matches!(mapping.level, AccessLevel::Write | AccessLevel::Admin)
}

/// The tools `caller` sees, of those `wanted` asks for.
async fn visible_tools(
    lookups: &dyn Lookups,
    dispatcher: &dyn CommandDispatcher,
    template_cache: &TemplateCache,
    all_marked: &[MarkedCommand],
    caller: &AgentCaller,
    wanted: Wanted<'_>,
) -> skilj_core::error::Result<Vec<Visible>> {
    let mut visible = Vec::new();
    match (caller, wanted) {
        (_, Wanted::None) => {}
        (AgentCaller::Token(token), wanted) => {
            let command_type = &token.command_type;
            let bc = command_type.bounded_context.name.as_str();
            let name = skilj_core::agent_tools::tool_name(bc, &command_type.name);
            let asked = match wanted {
                Wanted::Named(asked) => asked == name,
                _ => true,
            };
            let effective = template_cache.effective_bounded_context(bc);
            if let Some(m) = marked(all_marked, &effective, &command_type.name)
                .filter(|_| asked && command_type.rest_trigger_allowed)
            {
                if let Some(definition) = renamed(&m.definition, name) {
                    visible.push(Visible {
                        command_type: command_type.clone(),
                        definition,
                        grant: Grant::Token(token.clone()),
                    });
                }
            }
        }
        (AgentCaller::Role(role), Wanted::All) => {
            for mapping in lookups.role_mappings(role).await? {
                if !writes(&mapping) {
                    continue;
                }
                let bc = mapping.bounded_context.name.clone();
                let effective = template_cache.effective_bounded_context(&bc);
                let candidates: Vec<&MarkedCommand> = all_marked
                    .iter()
                    .filter(|m| m.bounded_context == effective)
                    .filter(|m| role_may_submit(dispatcher, role, &bc, &m.name))
                    .collect();
                if candidates.is_empty() {
                    continue;
                }
                let stored = lookups.command_types(&bc).await?;
                for m in candidates {
                    let Some(command_type) = stored.iter().find(|t| t.name == m.name) else {
                        continue;
                    };
                    let name = skilj_core::agent_tools::tool_name(&bc, &m.name);
                    if let Some(definition) = renamed(&m.definition, name) {
                        visible.push(Visible {
                            command_type: command_type.clone(),
                            definition,
                            grant: Grant::Role {
                                role: role.clone(),
                                mapping: Box::new(mapping.clone()),
                            },
                        });
                    }
                }
            }
            visible.sort_by(|a, b| {
                a.definition["name"]
                    .as_str()
                    .cmp(&b.definition["name"].as_str())
            });
        }
        (AgentCaller::Role(role), Wanted::Named(asked)) => {
            let Some((bc, command)) = skilj_core::agent_tools::split_tool_name(asked) else {
                return Ok(visible);
            };
            let effective = template_cache.effective_bounded_context(bc);
            let Some(m) = marked(all_marked, &effective, command) else {
                return Ok(visible);
            };
            if !role_may_submit(dispatcher, role, bc, command) {
                return Ok(visible);
            }
            let Some(mapping) = lookups.role_mapping(role, bc).await?.filter(writes) else {
                return Ok(visible);
            };
            let Some(command_type) = lookups.command_type(bc, command).await? else {
                return Ok(visible);
            };
            if let Some(definition) = renamed(&m.definition, asked.to_string()) {
                visible.push(Visible {
                    command_type,
                    definition,
                    grant: Grant::Role {
                        role: role.clone(),
                        mapping: Box::new(mapping),
                    },
                });
            }
        }
    }
    Ok(visible)
}

/// The agent server for one message from `caller`: the tools the message
/// needs, among those the caller may see (see the module's doc comment).
/// An `Err` is a database failure, which the transport answers as an
/// internal error.
pub async fn server_for(
    ctx: &Arc<SubmissionContext>,
    caller: &AgentCaller,
    message: &Value,
) -> skilj_core::error::Result<Server> {
    let visible = visible_tools(
        &ctx.pool,
        ctx.dispatcher.as_ref(),
        &ctx.template_cache,
        &ctx.marked,
        caller,
        wanted(message),
    )
    .await?;
    let mut server = agent_server();
    for tool in visible {
        server = server.tool(Arc::new(CommandTool {
            ctx: Arc::clone(ctx),
            command_type: tool.command_type,
            definition: tool.definition,
            grant: tool.grant,
        }));
    }
    Ok(server)
}

/// An agent server with no tools yet: its instructions, and failure
/// details hidden.
pub fn agent_server() -> Server {
    Server::new("skilj-agent-tools", env!("CARGO_PKG_VERSION"))
        .instructions(INSTRUCTIONS)
        .hide_failure_details()
}

/// One marked command type, as a tool for one caller.
struct CommandTool {
    ctx: Arc<SubmissionContext>,
    command_type: CommandType,
    definition: Value,
    grant: Grant,
}

/// What a tool call came to, before it is answered.
#[derive(Debug)]
enum Outcome {
    Accepted {
        sequences: Vec<i64>,
        correlation_id: Option<String>,
    },
    Deduplicated(Vec<i64>),
    Proposal(String),
    Rejected {
        kind: String,
        reason: String,
    },
}

impl Outcome {
    fn from_submission(outcome: SubmitCommandOutcome) -> Result<Self, ToolError> {
        Ok(match outcome {
            SubmitCommandOutcome::Accepted { command, events } => Self::Accepted {
                sequences: events.iter().map(|e| e.sequence).collect(),
                correlation_id: command.metadata.correlation_id,
            },
            SubmitCommandOutcome::Rejected { reason, kind, .. } => Self::Rejected { kind, reason },
            SubmitCommandOutcome::Deduplicated {
                triggered_event_sequences,
            } => Self::Deduplicated(triggered_event_sequences),
            _ => {
                return Err(agent_error(&skilj_core::Error::Unsupported {
                    what: "SubmitCommandOutcome",
                }))
            }
        })
    }

    /// The tool's answer: a result's `structuredContent`, or, for a
    /// rejection, an `isError` result's.
    fn answer(self) -> Result<Value, ToolError> {
        match self {
            Self::Accepted {
                sequences,
                correlation_id,
            } => Ok(json!({
                "outcome": "accepted",
                "deduplicated": false,
                "triggered_event_sequences": sequences,
                "correlation_id": correlation_id,
            })),
            Self::Deduplicated(sequences) => Ok(json!({
                "outcome": "accepted",
                "deduplicated": true,
                "triggered_event_sequences": sequences,
            })),
            Self::Proposal(id) => Ok(json!({
                "outcome": "pending_approval",
                "proposal_id": id,
            })),
            Self::Rejected { kind, reason } => Err(ToolError::failed(reason.clone())
                .with("outcome", "rejected")
                .with("kind", kind)
                .with("reason", reason)),
        }
    }
}

/// A skilj error as the agent endpoint answers it: an internal failure
/// (one with an internal detail, or a database error) as "internal
/// error" with only its code, logged; anything else as a refusal with its
/// code, message, hint and guide. Never the internal detail.
fn agent_error(err: &skilj_core::Error) -> ToolError {
    if err.internal_detail().is_some() || err.code() == "database_error" {
        tracing::error!(code = err.code(), error = %err, "an agent tool call failed");
        return ToolError::failed("internal error").with("code", err.code());
    }
    ToolError::agent_refusal(err.code(), err.message(), err.hint(), err.guide())
}

/// A refusal of GraphQL's own codes for what `prepare_role_command`
/// refuses outside the core rules.
fn coded_refusal(code: &str, message: String) -> ToolError {
    let guidance = skilj_core::error::guidance(code);
    ToolError::agent_refusal(
        code,
        message,
        guidance.map(|g| g.hint),
        guidance.map(|g| g.guide),
    )
}

fn role_refusal(refusal: RoleCommandRefusal, command: &str) -> ToolError {
    match refusal {
        RoleCommandRefusal::Core(err) => agent_error(&err),
        RoleCommandRefusal::CommandTypeNotFound => coded_refusal(
            "CommandType_not_found",
            format!("no CommandType matches {command:?}"),
        ),
        RoleCommandRefusal::NoDeciderRegistered => coded_refusal(
            "no_decider_registered",
            "this CommandType has no decide() registered in the running process".to_string(),
        ),
        RoleCommandRefusal::InsufficientRole(required) => coded_refusal(
            "insufficient_role",
            format!("this command type requires the caller's Role.name to be {required:?}"),
        ),
        _ => agent_error(&skilj_core::Error::Unsupported {
            what: "RoleCommandRefusal",
        }),
    }
}

/// The arguments of a tool call: the payload as JSON, and the key.
fn arguments(arguments: &Value) -> Result<(String, Option<String>), ToolError> {
    let payload = match arguments.get("payload") {
        Some(payload @ Value::Object(_)) => {
            serde_json::to_string(payload).expect("a JSON value serialises")
        }
        _ => {
            return Err(ToolError::invalid_arguments(
                "payload is required, a JSON object following the tool's schema",
            ))
        }
    };
    let key = match arguments.get("idempotency_key") {
        None | Some(Value::Null) => None,
        Some(Value::String(key)) => Some(key.clone()),
        Some(_) => {
            return Err(ToolError::invalid_arguments(
                "idempotency_key is a string when present",
            ))
        }
    };
    Ok((payload, key))
}

impl CommandTool {
    async fn submit(&self, arguments_value: Value) -> Result<Value, ToolError> {
        let (payload, key) = arguments(&arguments_value)?;
        let ctx = &self.ctx;
        let now = jiff::Timestamp::now();
        let prepared = match &self.grant {
            Grant::Role { role, mapping } => skilj_core::db::prepare_resolved_role_command(
                &ctx.pool,
                ctx.dispatcher.as_ref(),
                role,
                mapping,
                &self.command_type,
                payload,
                key,
                None,
                None,
                ctx.key_service.as_ref(),
                ctx.payload_limits,
                now,
            )
            .await
            .map_err(|refusal| role_refusal(refusal, &self.command_type.name))?,
            Grant::Token(token) => skilj_core::db::prepare_token_command(
                &ctx.pool,
                token,
                payload,
                key,
                None,
                None,
                ctx.key_service.as_ref(),
                ctx.payload_limits,
                now,
            )
            .await
            .map_err(|err| agent_error(&err))?,
        };
        let outcome = match prepared {
            PreparedCommand::Proposal(id) => Outcome::Proposal(id),
            PreparedCommand::Deduplicated(sequences) => Outcome::Deduplicated(sequences),
            PreparedCommand::Queued(item) => {
                let submitted = ctx
                    .command_batcher
                    .decide_and_submit(
                        &ctx.pool,
                        &ctx.dispatcher,
                        &ctx.projection_dispatcher,
                        ctx.snapshot_dispatcher.as_ref(),
                        &ctx.event_broadcaster,
                        &ctx.event_cache,
                        &item.command_type,
                        &item.payload,
                        &item.client_id,
                        item.correlation_id.as_deref(),
                        item.causation_id.as_deref(),
                        ctx.key_service.as_ref(),
                        jiff::Timestamp::now(),
                        item.idempotency_key.as_deref(),
                    )
                    .await
                    .map_err(|err| agent_error(&err))?;
                Outcome::from_submission(submitted)?
            }
            _ => {
                return Err(agent_error(&skilj_core::Error::Unsupported {
                    what: "PreparedCommand",
                }))
            }
        };
        outcome.answer()
    }
}

impl Tool for CommandTool {
    fn name(&self) -> String {
        self.definition["name"]
            .as_str()
            .unwrap_or_default()
            .to_string()
    }

    fn description(&self) -> String {
        self.definition["description"]
            .as_str()
            .unwrap_or_default()
            .to_string()
    }

    fn input_schema(&self) -> Value {
        self.definition["inputSchema"].clone()
    }

    fn call(&self, arguments: Value) -> ToolFuture<'_> {
        Box::pin(self.submit(arguments))
    }
}

/// Whether `details` carry the internal detail an agent result never has.
#[cfg(test)]
fn has_detail(details: &serde_json::Map<String, Value>) -> bool {
    details.contains_key("detail")
}

#[cfg(test)]
mod tests {
    use super::*;
    use skilj_core::access_control::RoleStatus;
    use skilj_core::bootstrap::ContextCreator;
    use skilj_core::event_store::{BoundedContext, BoundedContextStatus, Event};
    use skilj_core::shared::CommandDecision;
    use std::sync::atomic::{AtomicUsize, Ordering};

    #[derive(Default)]
    struct Counting {
        lists: AtomicUsize,
        singles: AtomicUsize,
        mapping: Option<RoleAccessMapping>,
        stored: Vec<CommandType>,
    }

    impl Lookups for Counting {
        fn role_mappings<'a>(
            &'a self,
            _: &'a Role,
        ) -> BoxFuture<'a, skilj_core::error::Result<Vec<RoleAccessMapping>>> {
            self.lists.fetch_add(1, Ordering::SeqCst);
            Box::pin(async move { Ok(self.mapping.clone().into_iter().collect()) })
        }
        fn role_mapping<'a>(
            &'a self,
            _: &'a Role,
            _: &'a str,
        ) -> BoxFuture<'a, skilj_core::error::Result<Option<RoleAccessMapping>>> {
            self.singles.fetch_add(1, Ordering::SeqCst);
            Box::pin(async move { Ok(self.mapping.clone()) })
        }
        fn command_types<'a>(
            &'a self,
            _: &'a str,
        ) -> BoxFuture<'a, skilj_core::error::Result<Vec<CommandType>>> {
            self.lists.fetch_add(1, Ordering::SeqCst);
            Box::pin(async move { Ok(self.stored.clone()) })
        }
        fn command_type<'a>(
            &'a self,
            _: &'a str,
            name: &'a str,
        ) -> BoxFuture<'a, skilj_core::error::Result<Option<CommandType>>> {
            self.singles.fetch_add(1, Ordering::SeqCst);
            Box::pin(async move { Ok(self.stored.iter().find(|t| t.name == name).cloned()) })
        }
    }

    struct Dispatcher;

    impl CommandDispatcher for Dispatcher {
        fn dispatch(
            &self,
            _: &str,
            _: &str,
            _: &str,
            _: &[Event],
        ) -> Option<skilj_core::error::Result<CommandDecision>> {
            None
        }
        fn required_role(&self, _: &str, command: &str) -> Option<Option<&'static str>> {
            match command {
                "Guarded" => Some(Some("treasurer")),
                _ => Some(None),
            }
        }
        fn snapshot_name(&self, _: &str, _: &str) -> Option<Option<&'static str>> {
            Some(None)
        }
        fn dispatch_from_snapshot(
            &self,
            _: &str,
            _: &str,
            _: &str,
            _: &str,
            _: &[Event],
            _: &skilj_core::plugin::DecisionContext,
        ) -> Option<skilj_core::error::Result<CommandDecision>> {
            None
        }
    }

    fn bc(name: &str) -> BoundedContext {
        BoundedContext {
            name: name.to_string(),
            status: BoundedContextStatus::Active,
            created_at: jiff::Timestamp::UNIX_EPOCH,
            created_by: ContextCreator::SystemCreator,
            template: None,
        }
    }

    fn role(name: &str) -> Role {
        Role {
            id: "role-1".to_string(),
            external_subject: "agent".to_string(),
            name: name.to_string(),
            superadmin: false,
            status: RoleStatus::Active,
            created_at: jiff::Timestamp::UNIX_EPOCH,
            revoked_at: None,
            identity_subject_key: None,
        }
    }

    fn mapping(level: AccessLevel) -> RoleAccessMapping {
        RoleAccessMapping {
            role: role("Agent"),
            bounded_context: bc("banking"),
            level,
            can_read_sensitive: false,
            scope: None,
            capabilities: Default::default(),
            delegable: Default::default(),
            status: RoleStatus::Active,
            created_at: jiff::Timestamp::UNIX_EPOCH,
            revoked_at: None,
        }
    }

    fn command_type(name: &str, rest_trigger_allowed: bool) -> CommandType {
        CommandType {
            bounded_context: bc("banking"),
            name: name.to_string(),
            schema: "{}".to_string(),
            schema_version: 1,
            tag_mappings: Vec::new(),
            owner_tag_key: None,
            sensitive_fields: Vec::new(),
            private_fields: Vec::new(),
            blob_fields: Vec::new(),
            rest_trigger_allowed,
        }
    }

    fn token(command: &str, rest_trigger_allowed: bool) -> CommandToken {
        CommandToken {
            id: "tok".to_string(),
            secret: "hashed".to_string(),
            status: skilj_core::access_control::TokenStatus::Active,
            created_at: jiff::Timestamp::UNIX_EPOCH,
            revoked_at: None,
            command_type: command_type(command, rest_trigger_allowed),
            scope: None,
        }
    }

    fn marked_commands() -> Vec<MarkedCommand> {
        ["Deposit", "Withdraw", "Guarded"]
            .into_iter()
            .map(|name| MarkedCommand {
                bounded_context: "banking".to_string(),
                name: name.to_string(),
                definition: json!({
                    "name": format!("banking-{name}"),
                    "description": name,
                    "inputSchema": {"type": "object"},
                }),
            })
            .collect()
    }

    fn lookups(level: AccessLevel) -> Counting {
        Counting {
            mapping: Some(mapping(level)),
            stored: vec![
                command_type("Deposit", true),
                command_type("Withdraw", true),
                command_type("Guarded", true),
                command_type("Unmarked", true),
            ],
            ..Counting::default()
        }
    }

    async fn names(lookups: &Counting, caller: &AgentCaller, message: Value) -> Vec<String> {
        visible_tools(
            lookups,
            &Dispatcher,
            &TemplateCache::new(),
            &marked_commands(),
            caller,
            wanted(&message),
        )
        .await
        .unwrap()
        .into_iter()
        .map(|v| v.definition["name"].as_str().unwrap().to_string())
        .collect()
    }

    fn call(name: &str) -> Value {
        json!({"jsonrpc": "2.0", "id": 1, "method": "tools/call", "params": {"name": name}})
    }

    #[tokio::test]
    async fn initialize_ping_and_notifications_build_no_tools_and_read_nothing() {
        let caller = AgentCaller::Role(role("Agent"));
        let lookups = lookups(AccessLevel::Write);
        for message in [
            json!({"jsonrpc": "2.0", "id": 1, "method": "initialize", "params": {}}),
            json!({"jsonrpc": "2.0", "id": 2, "method": "ping"}),
            json!({"jsonrpc": "2.0", "method": "notifications/initialized"}),
            json!({"jsonrpc": "2.0", "method": "tools/list"}),
            json!({"jsonrpc": "2.0", "id": 3, "method": "resources/list"}),
        ] {
            assert!(names(&lookups, &caller, message).await.is_empty());
        }
        assert_eq!(lookups.lists.load(Ordering::SeqCst), 0);
        assert_eq!(lookups.singles.load(Ordering::SeqCst), 0);
    }

    #[tokio::test]
    async fn tools_list_shows_the_marked_commands_the_role_may_submit() {
        let list = json!({"jsonrpc": "2.0", "id": 1, "method": "tools/list"});
        let lookups = lookups(AccessLevel::Write);
        assert_eq!(
            names(&lookups, &AgentCaller::Role(role("Agent")), list.clone()).await,
            ["banking-Deposit", "banking-Withdraw"]
        );
        assert_eq!(
            names(
                &lookups,
                &AgentCaller::Role(role("treasurer")),
                list.clone()
            )
            .await,
            ["banking-Deposit", "banking-Guarded", "banking-Withdraw"]
        );
        // A read-level grant lists nothing, and reads no command types.
        let read = self::lookups(AccessLevel::Read);
        assert!(
            names(&read, &AgentCaller::Role(role("Agent")), list.clone())
                .await
                .is_empty()
        );
        assert_eq!(read.lists.load(Ordering::SeqCst), 1);
        // A marked command not stored in the bounded context isn't listed.
        let unstored = Counting {
            mapping: Some(mapping(AccessLevel::Admin)),
            stored: vec![command_type("Deposit", true)],
            ..Counting::default()
        };
        assert_eq!(
            names(&unstored, &AgentCaller::Role(role("Agent")), list).await,
            ["banking-Deposit"]
        );
    }

    #[tokio::test]
    async fn tools_call_builds_only_the_named_tool() {
        let caller = AgentCaller::Role(role("Agent"));
        let lookups = lookups(AccessLevel::Write);
        let list = json!({"jsonrpc": "2.0", "id": 1, "method": "tools/list"});
        let listed = visible_tools(
            &lookups,
            &Dispatcher,
            &TemplateCache::new(),
            &marked_commands(),
            &caller,
            wanted(&list),
        )
        .await
        .unwrap();
        assert_eq!(listed.len(), 2);
        assert_eq!(listed[0].command_type.name, "Deposit");
        assert_eq!(listed[0].command_type.bounded_context.name, "banking");
        assert_eq!(listed[0].command_type.schema_version, 1);
        assert_eq!(listed[1].command_type.name, "Withdraw");
        assert_eq!(listed[1].command_type.bounded_context.name, "banking");
        assert_eq!(listed[1].command_type.schema_version, 1);

        let named = visible_tools(
            &lookups,
            &Dispatcher,
            &TemplateCache::new(),
            &marked_commands(),
            &caller,
            wanted(&call("banking-Deposit")),
        )
        .await
        .unwrap();
        assert_eq!(named.len(), 1);
        assert_eq!(named[0].command_type.name, "Deposit");
        assert_eq!(named[0].command_type.bounded_context.name, "banking");
        assert_eq!(named[0].command_type.schema_version, 1);
        assert_eq!(lookups.lists.load(Ordering::SeqCst), 2);
        assert_eq!(lookups.singles.load(Ordering::SeqCst), 2);

        let lookups = self::lookups(AccessLevel::Write);
        assert_eq!(
            names(&lookups, &caller, call("banking-Deposit")).await,
            ["banking-Deposit"]
        );
        assert_eq!(lookups.lists.load(Ordering::SeqCst), 0);
        assert_eq!(lookups.singles.load(Ordering::SeqCst), 2);

        // Not marked, guarded by another role, unknown or unsplittable:
        // no tool, and nothing read for any of them.
        let quiet = self::lookups(AccessLevel::Write);
        for name in [
            "banking-Unmarked",
            "banking-Guarded",
            "courses-Deposit",
            "nodash",
        ] {
            assert!(
                names(&quiet, &caller, call(name)).await.is_empty(),
                "{name}"
            );
        }
        assert_eq!(quiet.lists.load(Ordering::SeqCst), 0);
        assert_eq!(quiet.singles.load(Ordering::SeqCst), 0);

        // A read-level grant: no tool.
        let read = self::lookups(AccessLevel::Read);
        assert!(names(&read, &caller, call("banking-Deposit"))
            .await
            .is_empty());
        // No grant at all: no tool.
        let none = Counting::default();
        assert!(names(&none, &caller, call("banking-Deposit"))
            .await
            .is_empty());
    }

    #[tokio::test]
    async fn a_token_sees_only_its_own_marked_command_with_rest_trigger_allowed() {
        let lookups = Counting::default();
        let list = json!({"jsonrpc": "2.0", "id": 1, "method": "tools/list"});
        let withdraw = AgentCaller::Token(Box::new(token("Withdraw", true)));
        assert_eq!(
            names(&lookups, &withdraw, list.clone()).await,
            ["banking-Withdraw"]
        );
        assert_eq!(
            names(&lookups, &withdraw, call("banking-Withdraw")).await,
            ["banking-Withdraw"]
        );
        assert!(names(&lookups, &withdraw, call("banking-Deposit"))
            .await
            .is_empty());
        let not_rest = AgentCaller::Token(Box::new(token("Withdraw", false)));
        assert!(names(&lookups, &not_rest, list.clone()).await.is_empty());
        let unmarked = AgentCaller::Token(Box::new(token("Unmarked", true)));
        assert!(names(&lookups, &unmarked, list).await.is_empty());
        assert_eq!(lookups.lists.load(Ordering::SeqCst), 0);
        assert_eq!(lookups.singles.load(Ordering::SeqCst), 0);
    }

    #[test]
    fn every_outcome_has_its_answer() {
        assert_eq!(
            Outcome::Accepted {
                sequences: vec![4, 5],
                correlation_id: Some("c".to_string())
            }
            .answer()
            .unwrap(),
            json!({"outcome": "accepted", "deduplicated": false,
                   "triggered_event_sequences": [4, 5], "correlation_id": "c"})
        );
        assert_eq!(
            Outcome::Deduplicated(vec![4]).answer().unwrap(),
            json!({"outcome": "accepted", "deduplicated": true, "triggered_event_sequences": [4]})
        );
        assert_eq!(
            Outcome::Proposal("p-1".to_string()).answer().unwrap(),
            json!({"outcome": "pending_approval", "proposal_id": "p-1"})
        );
        let rejected = Outcome::Rejected {
            kind: "insufficient_funds".to_string(),
            reason: "not enough".to_string(),
        }
        .answer()
        .unwrap_err();
        assert!(!rejected.invalid_arguments);
        assert_eq!(rejected.message, "not enough");
        assert_eq!(rejected.details["outcome"], "rejected");
        assert_eq!(rejected.details["kind"], "insufficient_funds");
        assert_eq!(rejected.details["reason"], "not enough");
        // Both sources of a deduplicated answer read the same.
        assert_eq!(
            Outcome::from_submission(SubmitCommandOutcome::Deduplicated {
                triggered_event_sequences: vec![4],
            })
            .unwrap()
            .answer()
            .unwrap(),
            Outcome::Deduplicated(vec![4]).answer().unwrap()
        );
    }

    #[test]
    fn arguments_are_checked() {
        assert_eq!(
            arguments(&json!({"payload": {"a": 1}, "idempotency_key": "k"})).unwrap(),
            (r#"{"a":1}"#.to_string(), Some("k".to_string()))
        );
        assert_eq!(
            arguments(&json!({"payload": {}})).unwrap(),
            ("{}".to_string(), None)
        );
        for bad in [
            json!({}),
            json!({"payload": "{}"}),
            json!({"payload": [1]}),
            json!({"payload": {}, "idempotency_key": 7}),
        ] {
            assert!(arguments(&bad).unwrap_err().invalid_arguments, "{bad}");
        }
    }

    #[test]
    fn errors_never_carry_internal_details() {
        let database = skilj_core::Error::Database(sqlx::Error::PoolTimedOut);
        let internal = agent_error(&database);
        assert_eq!(internal.message, "internal error");
        assert_eq!(internal.details["code"], "database_error");
        assert!(!has_detail(&internal.details));
        assert_eq!(internal.details.len(), 1);
        let blob = agent_error(&skilj_core::Error::BlobStore("disk at 10.0.0.7".into()));
        assert_eq!(blob.message, "internal error");
        assert!(!blob
            .details
            .values()
            .any(|v| v.to_string().contains("10.0.0.7")));

        let refusal = agent_error(&skilj_core::access_control::Error::GrantScopeMismatch.into());
        assert!(!refusal.invalid_arguments);
        assert_eq!(refusal.details["code"], "grant_scope_mismatch");
        assert!(!has_detail(&refusal.details));

        let coded = role_refusal(RoleCommandRefusal::NoDeciderRegistered, "X");
        assert_eq!(coded.details["code"], "no_decider_registered");
        let guidance = skilj_core::error::guidance("no_decider_registered").unwrap();
        assert_eq!(coded.details["hint"], guidance.hint);
        assert_eq!(coded.details["guide"], guidance.guide);
        assert!(!has_detail(&coded.details));
        assert_eq!(
            role_refusal(RoleCommandRefusal::InsufficientRole("t".into()), "X").details["code"],
            "insufficient_role"
        );

        let explicit = ToolError::agent_refusal("c", "m", Some("h"), None);
        assert_eq!(explicit.details.len(), 2);
        assert!(!has_detail(&explicit.details));
    }
}
