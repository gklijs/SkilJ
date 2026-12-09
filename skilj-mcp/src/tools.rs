//! The tools that need only the database (docs/architecture.md §262), and
//! the pieces skilj's in-process server builds its own from: argument
//! readers, lookups that answer an agent with the names it could have
//! meant, and the JSON every tool gives an event, a type or a tag in.
//!
//! Every function here reads, on whatever pool it is given; the servers
//! give them a read-only one (`skilj_core::db::connect_read_only`).

use crate::protocol::{Tool, ToolError, ToolFuture};
use crate::redact::{redact_payload, PRIVATE_MARKER, SENSITIVE_MARKER};
use serde_json::{json, Map, Value};
use skilj_core::db::Pool;
use skilj_core::event_store::{BoundedContext, CommandType, Event, EventOrigin, EventType};
use skilj_core::shared::{QueryItem, Tag, TagMapping};
use std::collections::BTreeSet;
use std::sync::Arc;

/// The tool listing bounded contexts.
pub const LIST_BOUNDED_CONTEXTS: &str = "list_bounded_contexts";
/// The tool describing one bounded context's types.
pub const DESCRIBE_BOUNDED_CONTEXT: &str = "describe_bounded_context";
/// The tool reading recent events.
pub const READ_EVENTS: &str = "read_events";
/// The tool showing the events a command would be decided on.
pub const COMMAND_HISTORY: &str = "command_history";
/// The in-process tool replaying a command's decision.
pub const REPLAY_COMMAND: &str = "replay_command";
/// The in-process tool previewing what startup would reconcile.
pub const RECONCILIATION_STATE: &str = "reconciliation_state";

/// [`READ_EVENTS`]' default limit.
pub const DEFAULT_EVENT_LIMIT: i64 = 20;
/// [`READ_EVENTS`]' largest limit.
pub const MAX_EVENT_LIMIT: i64 = 200;

/// [`COMMAND_HISTORY`]'s default limit: how many of the matching events
/// it shows, newest first, when the agent names none.
pub const DEFAULT_HISTORY_LIMIT: i64 = 50;
/// [`COMMAND_HISTORY`]'s largest limit, [`READ_EVENTS`]' too.
pub const MAX_HISTORY_LIMIT: i64 = MAX_EVENT_LIMIT;

/// What [`COMMAND_HISTORY`] says it read with on the database-only server.
pub const DEFAULT_QUERY_SOURCE: &str = "default (stored tag mappings)";

/// Why a blind tag can't be derived without the application's key.
pub const NO_BLIND_INDEX_KEY: &str =
    "a blind tag's value is a keyed hash of the field, and this server has no \
     blind index key: only the application's own mcp server derives it";

/// What the redaction markers are, for a tool's description.
pub fn redaction_note() -> String {
    format!(
        "Sensitive fields are shown as \"{SENSITIVE_MARKER}\" and private fields as \
         \"{PRIVATE_MARKER}\": never decrypted, never as stored."
    )
}

/// What `initialize` tells the agent about the server: read only, never
/// decrypts, for local and development databases.
pub fn instructions(in_process: bool) -> String {
    let scope = if in_process {
        "This is the application's own server: command_history uses the registered \
         consistency_query(), replay_command replays decide() without writing, and \
         reconciliation_state previews what startup would register or skip."
    } else {
        "This server reads the database only: command_history uses the default query of the \
         stored tag mappings, and a custom consistency_query() is not visible to it."
    };
    format!(
        "Read-only debugging tools for a skilj application's database. Nothing is written. \
         {} {scope} For local and development databases only, never production.",
        redaction_note()
    )
}

// --- arguments ---

/// The string argument `key`.
pub fn string_argument<'a>(arguments: &'a Value, key: &str) -> Result<&'a str, ToolError> {
    arguments
        .get(key)
        .and_then(Value::as_str)
        .filter(|value| !value.is_empty())
        .ok_or_else(|| ToolError::invalid_arguments(format!("{key} is required, a string")))
}

/// The `payload` argument, as the JSON text a command type's schema is
/// checked against: an object, or a string holding one.
pub fn payload_argument(arguments: &Value) -> Result<String, ToolError> {
    match arguments.get("payload") {
        Some(object @ Value::Object(_)) => Ok(object.to_string()),
        Some(Value::String(text)) => match serde_json::from_str::<Value>(text) {
            Ok(object @ Value::Object(_)) => Ok(object.to_string()),
            _ => Err(ToolError::invalid_arguments(
                "payload is the command's JSON object",
            )),
        },
        _ => Err(ToolError::invalid_arguments(
            "payload is required: the command's JSON object",
        )),
    }
}

/// The `limit` argument: `default` when left out, otherwise an integer from
/// 1 to `max`, and arguments refused (`-32602`) when it isn't.
pub fn limit_argument(arguments: &Value, default: i64, max: i64) -> Result<i64, ToolError> {
    match arguments.get("limit") {
        None | Some(Value::Null) => Ok(default),
        Some(limit) => limit
            .as_i64()
            .filter(|limit| (1..=max).contains(limit))
            .ok_or_else(|| {
                ToolError::invalid_arguments(format!("limit is an integer from 1 to {max}"))
            }),
    }
}

/// The input schema of [`COMMAND_HISTORY`]: [`command_input_schema`] and
/// its `limit`.
pub fn command_history_input_schema() -> Value {
    let mut schema = command_input_schema();
    schema["properties"]["limit"] = json!({
        "type": "integer", "minimum": 1, "maximum": MAX_HISTORY_LIMIT,
        "description": format!(
            "How many of the matching events to show at most, newest first; \
             {DEFAULT_HISTORY_LIMIT} when left out. total counts them all."
        )
    });
    schema
}

/// What [`COMMAND_HISTORY`]'s description says about its limit.
pub fn history_limit_note() -> String {
    format!(
        "It shows the newest limit of the matching events (default {DEFAULT_HISTORY_LIMIT}, at \
         most {MAX_HISTORY_LIMIT}): count is how many are shown, total how many match, and \
         truncated whether some are left out."
    )
}

/// The newest `limit` of `events`, by sequence: what [`COMMAND_HISTORY`]
/// shows of a history.
pub fn newest_events(events: &[Event], limit: i64) -> Vec<Event> {
    let mut newest: Vec<&Event> = events.iter().collect();
    newest.sort_by_key(|e| std::cmp::Reverse(e.sequence));
    newest.truncate(usize::try_from(limit).unwrap_or(usize::MAX));
    newest.into_iter().cloned().collect()
}

/// The input schema of a tool taking a bounded context, a command type and
/// a payload.
pub fn command_input_schema() -> Value {
    json!({
        "type": "object",
        "properties": {
            "bounded_context": { "type": "string", "description": "The bounded context's name." },
            "command_type": { "type": "string", "description": "The command type's name." },
            "payload": {
                "type": "object",
                "description": "The command's payload, as it would be submitted."
            }
        },
        "required": ["bounded_context", "command_type", "payload"]
    })
}

// --- lookups ---

/// The bounded context `name`, or an error naming the ones there are.
pub async fn require_bounded_context(pool: &Pool, name: &str) -> Result<BoundedContext, ToolError> {
    if let Some(bounded_context) = skilj_core::db::get_bounded_context(pool, name).await? {
        return Ok(bounded_context);
    }
    let mut known: Vec<String> = skilj_core::db::list_bounded_contexts(pool)
        .await?
        .into_iter()
        .map(|bc| bc.name)
        .collect();
    known.sort();
    Err(
        ToolError::failed(format!("there is no bounded context {name}"))
            .with("known_bounded_contexts", known),
    )
}

/// The stored command type `name` of `bounded_context`, or an error naming
/// the ones there are.
pub async fn require_command_type(
    pool: &Pool,
    bounded_context: &str,
    name: &str,
) -> Result<CommandType, ToolError> {
    require_bounded_context(pool, bounded_context).await?;
    let command_types =
        skilj_core::db::list_command_types_for_bounded_context(pool, bounded_context).await?;
    let known: Vec<String> = command_types.iter().map(|t| t.name.clone()).collect();
    command_types
        .into_iter()
        .find(|t| t.name == name)
        .ok_or_else(|| {
            ToolError::failed(format!(
                "bounded context {bounded_context} has no command type {name} registered"
            ))
            .with("code", "unregistered_command_type")
            .with("known_command_types", known)
        })
}

/// Refuses a payload off `command_type`'s stored schema, with the code the
/// server gives.
pub fn check_payload(command_type: &CommandType, payload: &str) -> Result<(), ToolError> {
    if skilj_core::event_store::valid_payload(&command_type.schema, payload) {
        return Ok(());
    }
    let error: skilj_core::Error = skilj_core::event_store::Error::PayloadDoesNotMatchSchema.into();
    Err(ToolError::from(error).with("schema", parse_or_text(&command_type.schema)))
}

/// The tag keys of `bounded_context` that are blind: the stored blind tags',
/// and every key a stored type maps blind.
pub async fn blind_tag_keys(
    pool: &Pool,
    bounded_context: &str,
) -> Result<BTreeSet<String>, ToolError> {
    let mut keys: BTreeSet<String> = skilj_core::db::stored_blind_tag_keys(pool, bounded_context)
        .await?
        .into_iter()
        .collect();
    for event_type in
        skilj_core::db::list_event_types_for_bounded_context(pool, bounded_context).await?
    {
        keys.extend(blind_keys(&event_type.tag_mappings));
    }
    for command_type in
        skilj_core::db::list_command_types_for_bounded_context(pool, bounded_context).await?
    {
        keys.extend(blind_keys(&command_type.tag_mappings));
    }
    Ok(keys)
}

fn blind_keys(mappings: &[TagMapping]) -> impl Iterator<Item = String> + '_ {
    mappings.iter().filter(|m| m.blind).map(|m| m.key.clone())
}

// --- JSON ---

fn parse_or_text(text: &str) -> Value {
    serde_json::from_str(text).unwrap_or_else(|_| Value::String(text.to_string()))
}

/// A tag as the tools give it.
pub fn tag_json(tag: &Tag) -> Value {
    json!({ "key": tag.key, "value": tag.value })
}

/// Tags as the tools give them.
pub fn tags_json(tags: &[Tag]) -> Vec<Value> {
    tags.iter().map(tag_json).collect()
}

/// A consistency query's items as the tools give them.
pub fn query_json(query: &[QueryItem]) -> Vec<Value> {
    query
        .iter()
        .map(|item| {
            let mut value = json!({
                "event_types": item.event_types,
                "tags": tags_json(&item.tags),
                "latest": item.latest,
            });
            if let Some(snapshot) = &item.snapshot {
                value["snapshot"] = Value::String(snapshot.clone());
            }
            value
        })
        .collect()
}

fn mappings_json(mappings: &[TagMapping]) -> Vec<Value> {
    mappings
        .iter()
        .map(|m| json!({ "key": m.key, "field": m.field, "blind": m.blind }))
        .collect()
}

fn origin_json(origin: &EventOrigin) -> (String, Map<String, Value>) {
    let mut extra = Map::new();
    let kind = match origin {
        EventOrigin::CommandTriggered { command } => {
            extra.insert("command_id".to_string(), Value::String(command.id.clone()));
            extra.insert(
                "command_type".to_string(),
                Value::String(command.command_type.name.clone()),
            );
            "command_triggered".to_string()
        }
        // The source's content may hold what the type protects; only
        // where it came from is shown.
        EventOrigin::ExternalTriggered { source_context, .. } => {
            extra.insert(
                "source_context".to_string(),
                source_context.clone().map_or(Value::Null, Value::String),
            );
            "external_triggered".to_string()
        }
        EventOrigin::DirectlyCreated => "directly_created".to_string(),
        EventOrigin::SystemTriggered => "system_triggered".to_string(),
        EventOrigin::SkiljRecorded => "skilj_recorded".to_string(),
        EventOrigin::Unknown { kind } => kind.clone(),
        _ => "unknown".to_string(),
    };
    (kind, extra)
}

/// An event as the tools give it: its payload redacted ([`crate::redact`]),
/// with what was said about it (`stance`) and its blob count.
pub fn event_json(event: &Event, stance: Option<&skilj_core::retraction::EventStance>) -> Value {
    let (origin, extra) = origin_json(&event.origin);
    let markers = format!(
        "{}{}",
        stance.map_or_else(String::new, crate::markers::stance_marker),
        crate::markers::blob_marker(&event.payload)
    );
    let mut value = json!({
        "sequence": event.sequence,
        "event_type": event.event_type.name,
        "schema_version": event.metadata.version,
        "created_at": event.metadata.created_at.to_string(),
        "client_id": event.metadata.client_id,
        "correlation_id": event.metadata.correlation_id,
        "causation_id": event.metadata.causation_id,
        "origin": origin,
        "tags": tags_json(&event.tags),
        "payload": redact_payload(
            &event.payload,
            &event.event_type.sensitive_fields,
            &event.event_type.private_fields,
        ),
        "blob_count": crate::markers::blob_count(&event.payload),
        "retracted_by": stance.and_then(|s| s.retracted_by),
        "in_doubt_by": stance.and_then(|s| s.doubted_by),
        "markers": markers.trim(),
    });
    if let Value::Object(object) = &mut value {
        object.extend(extra);
    }
    value
}

/// `events` of `bounded_context` as the tools give them, newest first, with
/// what was said about each.
pub async fn events_json(
    pool: &Pool,
    bounded_context: &str,
    events: &[Event],
) -> Result<Vec<Value>, ToolError> {
    let sequences: Vec<i64> = events.iter().map(|e| e.sequence).collect();
    let stances = skilj_core::db::event_stances(pool, bounded_context, &sequences).await?;
    let mut ordered: Vec<&Event> = events.iter().collect();
    ordered.sort_by_key(|e| std::cmp::Reverse(e.sequence));
    Ok(ordered
        .into_iter()
        .map(|e| event_json(e, stances.get(&e.sequence)))
        .collect())
}

/// An event type as [`DESCRIBE_BOUNDED_CONTEXT`] gives it.
pub fn event_type_json(event_type: &EventType) -> Value {
    json!({
        "name": event_type.name,
        "schema": parse_or_text(&event_type.schema),
        "schema_version": event_type.schema_version,
        "tag_mappings": mappings_json(&event_type.tag_mappings),
        "owner_tag_key": event_type.owner_tag_key,
        "sensitive_fields": event_type.sensitive_fields.iter().map(|f| json!({
            "field": f.field, "subject_key": f.subject_key, "subject_field": f.subject_field,
        })).collect::<Vec<_>>(),
        "private_fields": event_type.private_fields.iter().map(|f| json!({
            "field": f.field, "kind": f.kind,
        })).collect::<Vec<_>>(),
        "blob_fields": event_type.blob_fields.iter().map(|f| f.field.clone()).collect::<Vec<_>>(),
        "external_creation_allowed": event_type.external_creation_allowed,
        "direct_creation_allowed": event_type.direct_creation_allowed,
        "system_triggered_schedule": event_type.system_triggered_schedule,
        "event_read_allowed": event_type.event_read_allowed,
    })
}

/// A command type as [`DESCRIBE_BOUNDED_CONTEXT`] gives it.
pub fn command_type_json(command_type: &CommandType) -> Value {
    json!({
        "name": command_type.name,
        "schema": parse_or_text(&command_type.schema),
        "schema_version": command_type.schema_version,
        "tag_mappings": mappings_json(&command_type.tag_mappings),
        "owner_tag_key": command_type.owner_tag_key,
        "sensitive_fields": command_type.sensitive_fields.iter().map(|f| json!({
            "field": f.field, "subject_key": f.subject_key, "subject_field": f.subject_field,
        })).collect::<Vec<_>>(),
        "private_fields": command_type.private_fields.iter().map(|f| json!({
            "field": f.field, "kind": f.kind,
        })).collect::<Vec<_>>(),
        "blob_fields": command_type.blob_fields.iter().map(|f| f.field.clone()).collect::<Vec<_>>(),
        "rest_trigger_allowed": command_type.rest_trigger_allowed,
    })
}

// --- the tools ---

/// [`LIST_BOUNDED_CONTEXTS`]: every bounded context, with how many types
/// and projections it registers.
pub struct ListBoundedContexts {
    pool: Pool,
}

impl ListBoundedContexts {
    /// The tool, reading `pool`.
    pub fn new(pool: Pool) -> Self {
        Self { pool }
    }
}

impl Tool for ListBoundedContexts {
    fn name(&self) -> String {
        LIST_BOUNDED_CONTEXTS.to_string()
    }

    fn description(&self) -> String {
        "Lists every bounded context in the database: its name, status, when it was created, \
         and how many event types, command types and projections it registers. Start here."
            .to_string()
    }

    fn input_schema(&self) -> Value {
        json!({ "type": "object", "properties": {} })
    }

    fn call(&self, _arguments: Value) -> ToolFuture<'_> {
        Box::pin(async move {
            let pool = &self.pool;
            let mut contexts = skilj_core::db::list_bounded_contexts(pool).await?;
            contexts.sort_by(|a, b| a.name.cmp(&b.name));
            let mut listed = Vec::with_capacity(contexts.len());
            for bc in contexts {
                let name = &bc.name;
                listed.push(json!({
                    "name": name,
                    "status": format!("{:?}", bc.status).to_lowercase(),
                    "created_at": bc.created_at.to_string(),
                    "template": bc.template.as_ref().map(|t| t.name.clone()),
                    "event_types": skilj_core::db::list_event_types_for_bounded_context(pool, name).await?.len(),
                    "command_types": skilj_core::db::list_command_types_for_bounded_context(pool, name).await?.len(),
                    "projections": skilj_core::db::list_projections_for_bounded_context(pool, name).await?.len(),
                }));
            }
            Ok(json!({ "bounded_contexts": listed }))
        })
    }
}

/// [`DESCRIBE_BOUNDED_CONTEXT`]: a bounded context's stored event and
/// command types and projections.
pub struct DescribeBoundedContext {
    pool: Pool,
}

impl DescribeBoundedContext {
    /// The tool, reading `pool`.
    pub fn new(pool: Pool) -> Self {
        Self { pool }
    }
}

impl Tool for DescribeBoundedContext {
    fn name(&self) -> String {
        DESCRIBE_BOUNDED_CONTEXT.to_string()
    }

    fn description(&self) -> String {
        "Describes one bounded context as stored: each event type and command type with its \
         schema, schema version, tag mappings (blind ones marked), owner tag key, sensitive, \
         private and blob fields, and each projection with the event types it consumes."
            .to_string()
    }

    fn input_schema(&self) -> Value {
        json!({
            "type": "object",
            "properties": {
                "bounded_context": { "type": "string", "description": "The bounded context's name." }
            },
            "required": ["bounded_context"]
        })
    }

    fn call(&self, arguments: Value) -> ToolFuture<'_> {
        Box::pin(async move {
            let pool = &self.pool;
            let name = string_argument(&arguments, "bounded_context")?;
            require_bounded_context(pool, name).await?;
            let event_types =
                skilj_core::db::list_event_types_for_bounded_context(pool, name).await?;
            let command_types =
                skilj_core::db::list_command_types_for_bounded_context(pool, name).await?;
            let projections =
                skilj_core::db::list_projections_for_bounded_context(pool, name).await?;
            let blind_tags = skilj_core::db::stored_blind_tag_keys(pool, name).await?;
            Ok(json!({
                "bounded_context": name,
                "event_types": event_types.iter().map(event_type_json).collect::<Vec<_>>(),
                "command_types": command_types.iter().map(command_type_json).collect::<Vec<_>>(),
                "projections": projections.iter().map(|p| json!({
                    "name": p.name,
                    "schema_version": p.schema_version,
                    "sync": p.sync,
                    "consumed_event_types": p.consumed_event_types.iter().map(|t| t.name.clone()).collect::<Vec<_>>(),
                    "caught_up_to": p.caught_up_to,
                    "owner_tag_key": p.owner_tag_key,
                })).collect::<Vec<_>>(),
                "blind_tags": blind_tags,
            }))
        })
    }
}

/// [`READ_EVENTS`]: a bounded context's newest events, narrowed by type
/// and tags.
pub struct ReadEvents {
    pool: Pool,
}

impl ReadEvents {
    /// The tool, reading `pool`.
    pub fn new(pool: Pool) -> Self {
        Self { pool }
    }
}

impl Tool for ReadEvents {
    fn name(&self) -> String {
        READ_EVENTS.to_string()
    }

    fn description(&self) -> String {
        format!(
            "Reads a bounded context's newest events, newest first: of one of event_types (any \
             type when left out), carrying every tag in tags, at most limit (default \
             {DEFAULT_EVENT_LIMIT}, at most {MAX_EVENT_LIMIT}). Each event has its sequence, \
             type, metadata, tags and payload, and whether it is retracted or in doubt. A blind \
             tag can't be filtered on: its stored value is a keyed hash. {}",
            redaction_note()
        )
    }

    fn input_schema(&self) -> Value {
        json!({
            "type": "object",
            "properties": {
                "bounded_context": { "type": "string", "description": "The bounded context's name." },
                "event_types": {
                    "type": "array", "items": { "type": "string" },
                    "description": "Only events of these types; every type when left out."
                },
                "tags": {
                    "type": "array",
                    "items": {
                        "type": "object",
                        "properties": {
                            "key": { "type": "string" },
                            "value": { "type": ["string", "null"] }
                        },
                        "required": ["key", "value"]
                    },
                    "description": "Only events carrying every one of these tags."
                },
                "limit": {
                    "type": "integer", "minimum": 1, "maximum": MAX_EVENT_LIMIT,
                    "description": format!("How many events at most; {DEFAULT_EVENT_LIMIT} when left out.")
                }
            },
            "required": ["bounded_context"]
        })
    }

    fn call(&self, arguments: Value) -> ToolFuture<'_> {
        Box::pin(async move {
            let pool = &self.pool;
            let name = string_argument(&arguments, "bounded_context")?;
            let event_types: Vec<String> = match arguments.get("event_types") {
                None | Some(Value::Null) => Vec::new(),
                Some(Value::Array(items)) => items
                    .iter()
                    .map(|item| item.as_str().map(str::to_string))
                    .collect::<Option<_>>()
                    .ok_or_else(|| ToolError::invalid_arguments("event_types are strings"))?,
                Some(_) => return Err(ToolError::invalid_arguments("event_types is an array")),
            };
            let tags: Vec<Tag> = match arguments.get("tags") {
                None | Some(Value::Null) => Vec::new(),
                Some(Value::Array(items)) => items
                    .iter()
                    .map(|item| {
                        let key = item.get("key")?.as_str()?.to_string();
                        let value = match item.get("value") {
                            None | Some(Value::Null) => None,
                            Some(Value::String(value)) => Some(value.clone()),
                            Some(_) => return None,
                        };
                        Some(Tag { key, value })
                    })
                    .collect::<Option<_>>()
                    .ok_or_else(|| {
                        ToolError::invalid_arguments(
                            "tags are objects with a string key and a string or null value",
                        )
                    })?,
                Some(_) => return Err(ToolError::invalid_arguments("tags is an array")),
            };
            let limit = limit_argument(&arguments, DEFAULT_EVENT_LIMIT, MAX_EVENT_LIMIT)?;
            require_bounded_context(pool, name).await?;
            let blind = blind_tag_keys(pool, name).await?;
            if let Some(tag) = tags.iter().find(|tag| blind.contains(&tag.key)) {
                return Err(ToolError::failed(format!(
                    "tag key {} is a blind tag of bounded context {name}: its stored value is a \
                     keyed hash, so a plaintext value can't match it",
                    tag.key
                ))
                .with("blind_tag_keys", blind.into_iter().collect::<Vec<_>>()));
            }
            let events =
                skilj_core::db::list_recent_events_matching(pool, name, &event_types, &tags, limit)
                    .await?;
            Ok(json!({
                "bounded_context": name,
                "count": events.len(),
                "events": events_json(pool, name, &events).await?,
            }))
        })
    }
}

/// [`COMMAND_HISTORY`] on the database-only server: the events the default
/// query of a command type's stored tag mappings reads for a payload.
pub struct DefaultCommandHistory {
    pool: Pool,
}

impl DefaultCommandHistory {
    /// The tool, reading `pool`.
    pub fn new(pool: Pool) -> Self {
        Self { pool }
    }
}

/// The note [`DefaultCommandHistory`] gives with every history.
pub const DEFAULT_QUERY_NOTE: &str =
    "the database stores a command type's tag mappings but not its \
     consistency_query() or snapshot(): this is the default query, one item per tag mapping. A \
     command type with a custom consistency_query() or snapshot items is decided on other events; \
     only the application's own mcp server (its src/bin/mcp.rs) shows those.";

impl Tool for DefaultCommandHistory {
    fn name(&self) -> String {
        COMMAND_HISTORY.to_string()
    }

    fn description(&self) -> String {
        format!(
            "Shows the events a command of command_type with payload would be decided on, \
             newest first, by the default query of its stored tag mappings (one item per \
             tag). A custom consistency_query() is not visible to this server. `exact` is false \
             when a blind tag couldn't be derived (listed in underivable_tags): the history \
             shown is then broader than the one decide() sees. {} {}",
            history_limit_note(),
            redaction_note()
        )
    }

    fn input_schema(&self) -> Value {
        command_history_input_schema()
    }

    fn call(&self, arguments: Value) -> ToolFuture<'_> {
        Box::pin(async move {
            let pool = &self.pool;
            let bounded_context = string_argument(&arguments, "bounded_context")?;
            let name = string_argument(&arguments, "command_type")?;
            let payload = payload_argument(&arguments)?;
            let limit = limit_argument(&arguments, DEFAULT_HISTORY_LIMIT, MAX_HISTORY_LIMIT)?;
            let command_type = require_command_type(pool, bounded_context, name).await?;
            check_payload(&command_type, &payload)?;
            let blind = blind_tag_keys(pool, bounded_context).await?;
            let (derivable, underivable): (Vec<TagMapping>, Vec<TagMapping>) = command_type
                .tag_mappings
                .iter()
                .cloned()
                .partition(|m| !m.blind && !blind.contains(&m.key));
            let consistency_tags = skilj_core::event_store::derive_plain_tags(&derivable, &payload);
            let wanted: Vec<Tag> = consistency_tags
                .iter()
                .filter(|tag| tag.value.is_some())
                .cloned()
                .collect();
            let query = skilj_core::event_store::effective_query(&[], &consistency_tags);
            let read = skilj_core::db::list_events_for_bounded_context_matching_tags(
                pool,
                bounded_context,
                &wanted,
                None,
            )
            .await?;
            let events = skilj_core::event_store::select_matching_events(&query, &read);
            let shown = newest_events(&events, limit);
            let underivable: Vec<Value> = underivable
                .iter()
                .map(|m| json!({ "key": m.key, "reason": NO_BLIND_INDEX_KEY }))
                .collect();
            Ok(json!({
                "bounded_context": bounded_context,
                "command_type": name,
                "query_source": DEFAULT_QUERY_SOURCE,
                "note": DEFAULT_QUERY_NOTE,
                "exact": underivable.is_empty(),
                "underivable_tags": underivable,
                "consistency_tags": tags_json(&consistency_tags),
                "query": query_json(&query),
                "count": shown.len(),
                "total": events.len(),
                "truncated": shown.len() < events.len(),
                "events": events_json(pool, bounded_context, &shown).await?,
            }))
        })
    }
}

/// The three tools both servers share: [`LIST_BOUNDED_CONTEXTS`],
/// [`DESCRIBE_BOUNDED_CONTEXT`] and [`READ_EVENTS`].
pub fn shared_tools(pool: &Pool) -> Vec<Arc<dyn Tool>> {
    vec![
        Arc::new(ListBoundedContexts::new(pool.clone())),
        Arc::new(DescribeBoundedContext::new(pool.clone())),
        Arc::new(ReadEvents::new(pool.clone())),
    ]
}

/// The database-only server `skilj-inspector mcp` runs: the
/// [`shared_tools`] and [`DefaultCommandHistory`], on `pool`, with
/// `database_url`'s password scrubbed from everything it sends.
pub fn database_only_server(pool: &Pool, database_url: &str) -> crate::protocol::Server {
    let mut server = crate::protocol::Server::new("skilj-inspector", env!("CARGO_PKG_VERSION"))
        .instructions(instructions(false))
        .redacting_password_of(database_url);
    for tool in shared_tools(pool) {
        server = server.tool(tool);
    }
    server.tool(Arc::new(DefaultCommandHistory::new(pool.clone())))
}
