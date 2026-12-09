//! Commands as AI-agent tools (issue #229, docs/architecture.md §263).
//!
//! A command type that returns `true` from
//! [`CommandType::agent_callable`](crate::plugin::CommandType::agent_callable)
//! is offered to AI agents as a tool. These pure functions turn one into
//! the tool definition MCP's `tools/list` answers and function-calling
//! APIs accept: `{name, description, inputSchema}`. Nothing here touches
//! the database; `skilj` builds the definitions at startup and the agent
//! endpoint serves them.
//!
//! - `name` is `<bounded_context>-<CommandName>`, and must match
//!   `^[a-zA-Z0-9_-]{1,64}$`.
//! - `description` is the command's own description (or the payload
//!   schema's, or a generic sentence), followed by its declared rejection
//!   kinds.
//! - `inputSchema` is `{payload: <payload schema>, idempotency_key?:
//!   string}`, self-contained: every `$ref` inlined, no `$defs` and no
//!   `$schema`, so strict function-calling consumers accept it.

use serde_json::{json, Map, Value};
use std::fmt;

/// The longest tool name MCP clients and function-calling APIs accept.
pub const MAX_TOOL_NAME_LEN: usize = 64;

/// What the `idempotency_key` argument of every agent tool says about
/// itself (docs/architecture.md §21, §263).
pub const IDEMPOTENCY_KEY_DESCRIPTION: &str = "Optional. A key of your choosing that makes \
     retrying this call safe: reuse the same key when you retry the same command, and a new one \
     for a new command. Only an accepted command is remembered under its key, for a limited time; \
     a rejected one is decided again on retry.";

/// Why a command marked `agent_callable` can't be offered as a tool.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub enum AgentToolRefusal {
    /// The tool name `<bounded_context>-<CommandName>` doesn't match
    /// `^[a-zA-Z0-9_-]{1,64}$`.
    InvalidName {
        /// The tool name that was refused.
        name: String,
    },
    /// The payload schema can't be made self-contained: a recursive
    /// payload, or a `$ref` that doesn't resolve.
    Schema {
        /// What is wrong with it.
        reason: String,
    },
}

impl fmt::Display for AgentToolRefusal {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::InvalidName { name } => write!(
                f,
                "the tool name {name:?} must match ^[a-zA-Z0-9_-]{{1,{MAX_TOOL_NAME_LEN}}}$: \
                 shorten the bounded context or command name, or remove agent_callable"
            ),
            Self::Schema { reason } => write!(
                f,
                "its payload schema can't be made self-contained ({reason}): remove the \
                 recursion from the payload, or remove agent_callable"
            ),
        }
    }
}

impl std::error::Error for AgentToolRefusal {}

/// The tool name of a command: `<bounded_context>-<command>`.
pub fn tool_name(bounded_context: &str, command: &str) -> String {
    format!("{bounded_context}-{command}")
}

/// Splits a tool name back into its bounded context and command name, at
/// its first `-`. Exact, because no bounded context name can contain a
/// `-` (`bootstrap::valid_bounded_context_name`).
pub fn split_tool_name(name: &str) -> Option<(&str, &str)> {
    name.split_once('-')
        .filter(|(bc, command)| !bc.is_empty() && !command.is_empty())
}

/// Whether `name` matches `^[a-zA-Z0-9_-]{1,64}$`.
pub fn valid_tool_name(name: &str) -> bool {
    !name.is_empty()
        && name.len() <= MAX_TOOL_NAME_LEN
        && name
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b == b'_' || b == b'-')
}

/// A self-contained copy of a JSON Schema: every local `$ref`
/// (`#/$defs/<name>` or `#/definitions/<name>`) replaced by a copy of the
/// definition it names, recursively, and `$defs`, `definitions` and
/// `$schema` dropped. An `Err` names the definition when a `$ref` reaches
/// itself (a recursive payload, which can't be inlined), and names any
/// `$ref` it can't resolve.
pub fn portable_schema(schema: &Value) -> Result<Value, String> {
    let empty = Map::new();
    let root = schema.as_object();
    let defs = root
        .and_then(|o| o.get("$defs"))
        .and_then(Value::as_object)
        .unwrap_or(&empty);
    let definitions = root
        .and_then(|o| o.get("definitions"))
        .and_then(Value::as_object)
        .unwrap_or(&empty);
    let mut stack = Vec::new();
    inline(schema, defs, definitions, &mut stack, true)
}

/// Keywords whose value is a map from names to schemas: the names are a
/// payload's field names (or patterns), never keywords, so a field called
/// `$ref` or `$schema` is a field.
const NAMED_SCHEMAS: &[&str] = &["properties", "patternProperties", "dependentSchemas"];

/// Keywords whose value is data, not a schema: copied as they are.
const DATA: &[&str] = &["enum", "const", "default", "examples", "required"];

fn inline(
    value: &Value,
    defs: &Map<String, Value>,
    definitions: &Map<String, Value>,
    stack: &mut Vec<String>,
    root: bool,
) -> Result<Value, String> {
    match value {
        Value::Object(object) => {
            if let Some(reference) = object.get("$ref") {
                let Some(reference) = reference.as_str() else {
                    return Err("a $ref that isn't a string".to_string());
                };
                let (table, name) = if let Some(name) = reference.strip_prefix("#/$defs/") {
                    (defs, name)
                } else if let Some(name) = reference.strip_prefix("#/definitions/") {
                    (definitions, name)
                } else if reference == "#" {
                    return Err("the payload type refers to itself".to_string());
                } else {
                    return Err(format!("the $ref {reference:?} can't be resolved"));
                };
                let name = name.replace("~1", "/").replace("~0", "~");
                if stack.contains(&name) {
                    return Err(format!("the definition {name:?} refers to itself"));
                }
                let Some(definition) = table.get(&name) else {
                    return Err(format!("the $ref {reference:?} can't be resolved"));
                };
                stack.push(name);
                let mut inlined = inline(definition, defs, definitions, stack, false)?;
                stack.pop();
                // A `$ref` with siblings (a description, a default) keeps
                // them, over the definition's own.
                if let Value::Object(target) = &mut inlined {
                    for (key, sibling) in object {
                        if key != "$ref" {
                            target.insert(
                                key.clone(),
                                keyword(key, sibling, defs, definitions, stack)?,
                            );
                        }
                    }
                }
                return Ok(inlined);
            }
            let mut out = Map::new();
            for (key, child) in object {
                // Only the root's: a nested schema has none, and a field
                // of that name is in a `properties` map, not here.
                if root && (key == "$defs" || key == "definitions" || key == "$schema") {
                    continue;
                }
                out.insert(key.clone(), keyword(key, child, defs, definitions, stack)?);
            }
            Ok(Value::Object(out))
        }
        Value::Array(items) => items
            .iter()
            .map(|item| inline(item, defs, definitions, stack, false))
            .collect::<Result<Vec<_>, _>>()
            .map(Value::Array),
        other => Ok(other.clone()),
    }
}

/// The value of keyword `key` of a schema, portable: data as it is, each
/// schema of a name-to-schema map inlined under its name, any other value
/// inlined as a schema.
fn keyword(
    key: &str,
    value: &Value,
    defs: &Map<String, Value>,
    definitions: &Map<String, Value>,
    stack: &mut Vec<String>,
) -> Result<Value, String> {
    if DATA.contains(&key) {
        return Ok(value.clone());
    }
    match value {
        Value::Object(named) if NAMED_SCHEMAS.contains(&key) => {
            let mut out = Map::new();
            for (name, schema) in named {
                out.insert(
                    name.clone(),
                    inline(schema, defs, definitions, stack, false)?,
                );
            }
            Ok(Value::Object(out))
        }
        _ => inline(value, defs, definitions, stack, false),
    }
}

/// A tool's description: exactly `description`, then, when `kinds` are
/// declared, a blank line and `Rejection kinds: a, b.` in declared order.
/// How to read a rejection and reuse an idempotency key is said once, in
/// the agent server's instructions and in `idempotency_key`'s own schema
/// description, not in every tool's.
pub fn tool_description(description: &str, kinds: &[&str]) -> String {
    if kinds.is_empty() {
        description.to_string()
    } else {
        format!("{description}\n\nRejection kinds: {}.", kinds.join(", "))
    }
}

/// A tool's input schema around a portable payload schema:
/// `{payload: <payload>, idempotency_key?: string}`.
pub fn input_schema(portable_payload: Value) -> Value {
    json!({
        "type": "object",
        "properties": {
            "payload": portable_payload,
            "idempotency_key": {
                "type": "string",
                "description": IDEMPOTENCY_KEY_DESCRIPTION,
            },
        },
        "required": ["payload"],
        "additionalProperties": false,
    })
}

/// The tool definition `{name, description, inputSchema}` of a command
/// marked `agent_callable`. `description` falls back to the payload
/// schema's top-level description (the payload type's doc comment), then
/// to `Submits the <command> command of <bounded_context>.`
///
/// A recursive payload is refused rather than left out: the mark asked
/// for this tool, so leaving it out silently would contradict it.
pub fn tool_definition(
    bounded_context: &str,
    command: &str,
    description: Option<&str>,
    kinds: &[&str],
    payload_schema: &Value,
) -> Result<Value, AgentToolRefusal> {
    let name = tool_name(bounded_context, command);
    if !valid_tool_name(&name) {
        return Err(AgentToolRefusal::InvalidName { name });
    }
    let portable =
        portable_schema(payload_schema).map_err(|reason| AgentToolRefusal::Schema { reason })?;
    let schema_description = payload_schema
        .get("description")
        .and_then(Value::as_str)
        .filter(|d| !d.trim().is_empty());
    let description = match description.or(schema_description) {
        Some(description) => description.to_string(),
        None => format!("Submits the {command} command of {bounded_context}."),
    };
    Ok(json!({
        "name": name,
        "description": tool_description(&description, kinds),
        "inputSchema": input_schema(portable),
    }))
}

#[cfg(test)]
mod tests {
    use super::*;
    use schemars::JsonSchema;

    /// Moves money out of an account.
    #[derive(JsonSchema)]
    #[expect(dead_code, reason = "only its schema is used")]
    struct Withdraw {
        account_id: String,
        amount: i64,
        memo: Option<String>,
        target: Target,
        kind: Kind,
        more: Vec<Target>,
    }

    /// Where it goes.
    #[derive(JsonSchema)]
    #[expect(dead_code, reason = "only its schema is used")]
    struct Target {
        iban: String,
        inner: Inner,
    }

    #[derive(JsonSchema)]
    #[expect(dead_code, reason = "only its schema is used")]
    struct Inner {
        bic: String,
    }

    #[derive(JsonSchema)]
    #[expect(dead_code, reason = "only its schema is used")]
    enum Kind {
        Cash,
        Transfer,
    }

    #[derive(JsonSchema)]
    #[expect(dead_code, reason = "only its schema is used")]
    struct Tree {
        children: Vec<Tree>,
    }

    #[derive(JsonSchema)]
    #[expect(dead_code, reason = "only its schema is used")]
    struct HoldsNode {
        node: Node,
    }

    #[derive(JsonSchema)]
    #[expect(dead_code, reason = "only its schema is used")]
    struct Node {
        next: Option<Box<Node>>,
    }

    /// No doc comment on purpose.
    #[derive(JsonSchema)]
    #[expect(dead_code, reason = "only its schema is used")]
    struct Bare {
        x: i32,
    }

    fn schema<T: JsonSchema>() -> Value {
        serde_json::to_value(schemars::schema_for!(T)).unwrap()
    }

    fn has_key_anywhere(value: &Value, wanted: &str) -> bool {
        match value {
            Value::Object(o) => o
                .iter()
                .any(|(k, v)| k == wanted || has_key_anywhere(v, wanted)),
            Value::Array(a) => a.iter().any(|v| has_key_anywhere(v, wanted)),
            _ => false,
        }
    }

    #[test]
    fn tool_names() {
        assert_eq!(tool_name("banking", "DepositMoney"), "banking-DepositMoney");
        assert!(valid_tool_name("banking-DepositMoney"));
        assert!(valid_tool_name("a_b-C9"));
        assert!(valid_tool_name(&"a".repeat(64)));
        assert!(!valid_tool_name(&"a".repeat(65)));
        assert!(!valid_tool_name(""));
        assert!(!valid_tool_name("bank.ing-Deposit"));
        assert!(!valid_tool_name("bank ing-Deposit"));
        assert!(!valid_tool_name("bänking-Deposit"));
    }

    #[test]
    fn tool_name_and_split_round_trip() {
        for (bc, command) in [
            ("banking", "DepositMoney"),
            ("bank_2", "Withdraw_money_9"),
            ("t3nant_x", "Do-It"),
        ] {
            assert_eq!(
                split_tool_name(&tool_name(bc, command)),
                Some((bc, command))
            );
        }
        assert_eq!(split_tool_name("nodash"), None);
        assert_eq!(split_tool_name("-x"), None);
        assert_eq!(split_tool_name("x-"), None);
    }

    #[test]
    fn portable_schema_inlines_nested_structs_and_enums() {
        let raw = schema::<Withdraw>();
        assert!(has_key_anywhere(&raw, "$ref"), "{raw}");
        let portable = portable_schema(&raw).unwrap();
        for key in ["$ref", "$defs", "definitions", "$schema"] {
            assert!(!has_key_anywhere(&portable, key), "{key} in {portable}");
        }
        assert_eq!(portable["description"], "Moves money out of an account.");
        let target = &portable["properties"]["target"];
        assert_eq!(target["description"], "Where it goes.");
        assert_eq!(
            target["properties"]["inner"]["properties"]["bic"]["type"],
            "string"
        );
        assert_eq!(
            portable["properties"]["more"]["items"]["properties"]["iban"]["type"],
            "string"
        );
        let kind = &portable["properties"]["kind"];
        assert!(kind.to_string().contains("Cash"), "{kind}");
        // An Option field stays optional.
        let required = portable["required"].as_array().unwrap();
        assert!(!required.contains(&json!("memo")));
        assert!(required.contains(&json!("amount")));
    }

    #[test]
    fn portable_schema_refuses_recursion() {
        let err = portable_schema(&schema::<Tree>()).unwrap_err();
        assert!(err.contains("itself"), "{err}");
        let err = portable_schema(&schema::<HoldsNode>()).unwrap_err();
        assert!(err.contains("Node"), "{err}");
    }

    #[test]
    fn portable_schema_refuses_unresolvable_refs() {
        let err = portable_schema(&json!({"$ref": "#/$defs/Gone"})).unwrap_err();
        assert!(err.contains("#/$defs/Gone"), "{err}");
        let err = portable_schema(&json!({"$ref": "https://example.test/x"})).unwrap_err();
        assert!(err.contains("example.test"), "{err}");
    }

    #[test]
    fn portable_schema_reads_draft_7_definitions() {
        let portable = portable_schema(&json!({
            "$schema": "http://json-schema.org/draft-07/schema#",
            "definitions": {"A": {"type": "string"}},
            "properties": {"a": {"$ref": "#/definitions/A", "description": "an a"}},
        }))
        .unwrap();
        assert_eq!(
            portable,
            json!({"properties": {"a": {"type": "string", "description": "an a"}}})
        );
    }

    /// CODE-5: a payload field named `$ref` or `$schema` is a field, not a
    /// keyword, and data keywords are copied as they are.
    #[test]
    fn field_names_are_never_keywords() {
        #[derive(JsonSchema)]
        #[expect(dead_code, reason = "only its schema is used")]
        struct Odd {
            #[serde(rename = "$ref")]
            reference: String,
            #[serde(rename = "$schema")]
            schema: Target,
        }
        let portable = portable_schema(&schema::<Odd>()).unwrap();
        assert_eq!(
            portable["properties"]["$ref"]["type"], "string",
            "{portable}"
        );
        assert_eq!(
            portable["properties"]["$schema"]["properties"]["iban"]["type"], "string",
            "{portable}"
        );
        assert!(portable.get("$schema").is_none());
        let required = portable["required"].as_array().unwrap();
        assert!(required.contains(&json!("$ref")) && required.contains(&json!("$schema")));

        let data = portable_schema(&json!({
            "type": "object",
            "properties": {"x": {"default": {"$ref": 1, "$schema": "kept"}}},
        }))
        .unwrap();
        assert_eq!(
            data["properties"]["x"]["default"],
            json!({"$ref": 1, "$schema": "kept"})
        );
    }

    #[test]
    fn descriptions() {
        assert_eq!(tool_description("Deposits.", &[]), "Deposits.");
        assert_eq!(
            tool_description("Withdraws.", &["invalid_amount", "insufficient_funds"]),
            "Withdraws.\n\nRejection kinds: invalid_amount, insufficient_funds."
        );

        let raw = schema::<Withdraw>();
        let explicit =
            tool_definition("banking", "Withdraw", Some("Takes money."), &[], &raw).unwrap();
        assert_eq!(explicit["description"], "Takes money.");

        let fallback =
            tool_definition("banking", "Withdraw", None, &["insufficient_funds"], &raw).unwrap();
        assert_eq!(
            fallback["description"],
            "Moves money out of an account.\n\nRejection kinds: insufficient_funds."
        );

        let bare = json!({"type": "object", "properties": {"x": {"type": "integer"}}});
        let generic = tool_definition("banking", "Bare", None, &[], &bare).unwrap();
        assert_eq!(
            generic["description"],
            "Submits the Bare command of banking."
        );
        // A doc comment on the payload type is its schema's description.
        let documented = tool_definition("banking", "Bare", None, &[], &schema::<Bare>()).unwrap();
        assert_eq!(documented["description"], "No doc comment on purpose.");
    }

    #[test]
    fn definitions_wrap_the_payload() {
        let raw = schema::<Withdraw>();
        let definition = tool_definition("banking", "Withdraw", None, &[], &raw).unwrap();
        assert_eq!(definition["name"], "banking-Withdraw");
        let input = &definition["inputSchema"];
        assert_eq!(input["type"], "object");
        assert_eq!(input["required"], json!(["payload"]));
        assert_eq!(input["additionalProperties"], false);
        assert_eq!(input["properties"]["idempotency_key"]["type"], "string");
        assert_eq!(
            input["properties"]["payload"],
            portable_schema(&raw).unwrap()
        );
        let keys: Vec<&String> = definition.as_object().unwrap().keys().collect();
        assert_eq!(keys.len(), 3);
    }

    #[test]
    fn definitions_refuse_bad_names_and_recursive_payloads() {
        let long = "C".repeat(64);
        assert_eq!(
            tool_definition("banking", &long, None, &[], &json!({})),
            Err(AgentToolRefusal::InvalidName {
                name: format!("banking-{long}")
            })
        );
        let err = tool_definition("banking", "Tree", None, &[], &schema::<Tree>()).unwrap_err();
        assert!(matches!(err, AgentToolRefusal::Schema { .. }), "{err:?}");
        assert!(err.to_string().contains("agent_callable"), "{err}");
    }
}
