//! The MCP subset both servers speak (docs/architecture.md §262):
//! newline-delimited JSON-RPC 2.0 over a reader and a writer - standard
//! input and output for the binaries, `tokio::io::duplex` for tests - with
//! the `initialize` handshake of the revisions in
//! [`SUPPORTED_PROTOCOL_VERSIONS`], `ping`, `tools/list` and `tools/call`.
//!
//! Nothing but protocol messages is written to the writer; diagnostics go
//! to standard error. A notification gets no answer, an unknown method
//! `-32601`, a line that isn't JSON (or isn't UTF-8) `-32700`, an unknown
//! tool or arguments a tool refuses `-32602`. A tool that runs and fails
//! answers a result with `isError: true`, so the agent sees why; so does a
//! tool that panics, and the server keeps serving. Every string the server sends
//! goes through the server's scrubber first ([`Server::scrub_with`]), which
//! the binaries give the database password to remove. End of input ends
//! the loop.
//!
//! The protocol itself is transport-agnostic: [`Server::handle_message`]
//! answers one parsed message, which [`Server::serve`] calls for each line
//! and the Streamable HTTP transport (the `http` feature, docs/architecture.md
//! §263) for each request.

use futures_util::FutureExt;
use serde_json::{json, Map, Value};
use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use tokio::io::{AsyncBufRead, AsyncBufReadExt, AsyncWrite, AsyncWriteExt};

/// The handshake-based MCP revisions this server speaks, newest first. A
/// client asking for one of them gets it; any other gets the newest.
/// Revision `2026-07-28` and later drop the handshake for per-request
/// metadata; a client of both eras probes with `server/discover`, which
/// this server answers as an unknown method, and falls back to
/// `initialize` (docs/architecture.md §262).
pub const SUPPORTED_PROTOCOL_VERSIONS: &[&str] =
    &["2025-11-25", "2025-06-18", "2025-03-26", "2024-11-05"];

/// JSON-RPC's code for a line that isn't JSON.
pub const PARSE_ERROR: i64 = -32700;
/// JSON-RPC's code for a message that isn't a request.
pub const INVALID_REQUEST: i64 = -32600;
/// JSON-RPC's code for a method the server doesn't have.
pub const METHOD_NOT_FOUND: i64 = -32601;
/// JSON-RPC's code for an unknown tool or arguments a tool refuses.
pub const INVALID_PARAMS: i64 = -32602;

/// What [`Tool::call`] returns.
pub type ToolFuture<'a> = Pin<Box<dyn Future<Output = Result<Value, ToolError>> + Send + 'a>>;

/// One tool a [`Server`] offers. skilj-mcp's own are in [`crate::tools`];
/// skilj's `mcp` feature adds the ones that need the application's types.
pub trait Tool: Send + Sync {
    /// The tool's name: one of the constants in [`crate::tools`], or a
    /// name made at runtime, like an agent tool's
    /// `<bounded_context>-<Command>` (docs/architecture.md §263).
    fn name(&self) -> String;
    /// What the tool answers, for the agent choosing one.
    fn description(&self) -> String;
    /// The JSON Schema of the tool's arguments, an object schema.
    fn input_schema(&self) -> Value;
    /// Runs the tool on `arguments`: a JSON object for the result's
    /// `structuredContent`, or why it failed.
    fn call(&self, arguments: Value) -> ToolFuture<'_>;
}

/// Why a [`Tool::call`] failed.
#[derive(Debug, Clone, PartialEq)]
pub struct ToolError {
    /// Whether the arguments were refused (`-32602`) rather than the tool
    /// failing on them (`isError: true`).
    pub invalid_arguments: bool,
    /// What went wrong.
    pub message: String,
    /// More about it, merged into the error result's `structuredContent`:
    /// a rejection's `code`, `hint` and `guide`, known names.
    pub details: Map<String, Value>,
}

impl ToolError {
    /// Arguments the tool refuses: a JSON-RPC `-32602` error.
    pub fn invalid_arguments(message: impl Into<String>) -> Self {
        Self {
            invalid_arguments: true,
            message: message.into(),
            details: Map::new(),
        }
    }

    /// The tool ran and failed: a result with `isError: true`.
    pub fn failed(message: impl Into<String>) -> Self {
        Self {
            invalid_arguments: false,
            message: message.into(),
            details: Map::new(),
        }
    }

    /// A skilj rejection or error: its message, with its `code`, `hint`,
    /// `guide` and, for a database error, the detail a server would only
    /// log - this is a development tool.
    pub fn rejection(error: &dyn skilj_core::error::SkiljRejection) -> Self {
        let mut tool_error = Self::failed(error.message()).with("code", error.code());
        if let Some(hint) = error.hint() {
            tool_error = tool_error.with("hint", hint);
        }
        if let Some(guide) = error.guide() {
            tool_error = tool_error.with("guide", guide);
        }
        if let Some(detail) = error.internal_detail() {
            tool_error = tool_error.with("detail", detail);
        }
        tool_error
    }

    /// A refusal the agent endpoint answers (docs/architecture.md §263): a
    /// result with `isError: true`, its `code`, and its `hint` and `guide`
    /// when it has them. Never an internal detail, unlike
    /// [`rejection`](Self::rejection): the endpoint's callers aren't the
    /// application's developers.
    pub fn agent_refusal(
        code: &str,
        message: impl Into<String>,
        hint: Option<&str>,
        guide: Option<&str>,
    ) -> Self {
        let mut tool_error = Self::failed(message).with("code", code);
        if let Some(hint) = hint {
            tool_error = tool_error.with("hint", hint);
        }
        if let Some(guide) = guide {
            tool_error = tool_error.with("guide", guide);
        }
        tool_error
    }

    /// Adds `key` to [`details`](Self::details).
    pub fn with(mut self, key: &str, value: impl Into<Value>) -> Self {
        self.details.insert(key.to_string(), value.into());
        self
    }
}

impl From<skilj_core::Error> for ToolError {
    fn from(error: skilj_core::Error) -> Self {
        Self::rejection(&error)
    }
}

impl std::fmt::Display for ToolError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.message)
    }
}

impl std::error::Error for ToolError {}

/// What removes secrets from every string the server sends.
type Scrubber = Arc<dyn Fn(&str) -> String + Send + Sync>;

/// An MCP server over its [`Tool`]s.
pub struct Server {
    name: String,
    version: String,
    instructions: Option<String>,
    tools: Vec<Arc<dyn Tool>>,
    scrub: Scrubber,
    hide_failure_details: bool,
}

impl Server {
    /// A server answering `initialize` with `name` and `version`, and no
    /// tools yet.
    pub fn new(name: impl Into<String>, version: impl Into<String>) -> Self {
        Self {
            name: name.into(),
            version: version.into(),
            instructions: None,
            tools: Vec::new(),
            scrub: Arc::new(str::to_string),
            hide_failure_details: false,
        }
    }

    /// What `initialize` tells the client about using the server.
    pub fn instructions(mut self, instructions: impl Into<String>) -> Self {
        self.instructions = Some(instructions.into());
        self
    }

    /// Adds `tool`; a later tool with the same name replaces it.
    pub fn tool(mut self, tool: Arc<dyn Tool>) -> Self {
        let name = tool.name();
        self.tools.retain(|t| t.name() != name);
        self.tools.push(tool);
        self
    }

    /// For a server facing callers who mustn't see its internals - the
    /// agent endpoint (docs/architecture.md §263): a tool that panics
    /// answers `isError` with only "the tool failed with an internal
    /// error", no panic text and no claim about what was written, and the
    /// panic goes to `tracing::error` instead. The read-only debugging
    /// servers keep showing the panic, which is what an agent debugging
    /// the application needs.
    pub fn hide_failure_details(mut self) -> Self {
        self.hide_failure_details = true;
        self
    }

    /// Applies `scrub` to every string the server sends, in results and
    /// errors alike.
    pub fn scrub_with(mut self, scrub: impl Fn(&str) -> String + Send + Sync + 'static) -> Self {
        self.scrub = Arc::new(scrub);
        self
    }

    /// Applies [`skilj_core::db::redact_database_password`] for
    /// `database_url` to every string the server sends.
    pub fn redacting_password_of(self, database_url: impl Into<String>) -> Self {
        let database_url = database_url.into();
        self.scrub_with(move |text| skilj_core::db::redact_database_password(text, &database_url))
    }

    /// The names of the tools, in the order `tools/list` gives them.
    pub fn tool_names(&self) -> Vec<String> {
        self.tools.iter().map(|tool| tool.name()).collect()
    }

    /// `text` as the server sends it, scrubbed: for a diagnostic of the
    /// binary's own.
    pub fn scrubbed(&self, text: &str) -> String {
        (self.scrub)(text)
    }

    /// Serves `reader`'s requests, one JSON-RPC message per line, writing
    /// the answers to `writer`, until `reader` ends.
    pub async fn serve<R, W>(&self, reader: R, mut writer: W) -> std::io::Result<()>
    where
        R: AsyncBufRead + Unpin,
        W: AsyncWrite + Unpin,
    {
        let mut reader = reader;
        let mut bytes = Vec::new();
        loop {
            bytes.clear();
            if reader.read_until(b'\n', &mut bytes).await? == 0 {
                break;
            }
            // A line that isn't UTF-8 isn't JSON either: answered `-32700`
            // like any other, and the loop goes on.
            let answer = match std::str::from_utf8(&bytes) {
                Ok(line) if line.trim().is_empty() => continue,
                Ok(line) => self.handle_line(line.trim_end_matches(['\n', '\r'])).await,
                Err(err) => Some(self.scrubbed_value(error(
                    Value::Null,
                    PARSE_ERROR,
                    &format!("parse error: the line isn't UTF-8 ({err})"),
                ))),
            };
            if let Some(answer) = answer {
                let mut text = serde_json::to_string(&answer).expect("a JSON value serialises");
                text.push('\n');
                writer.write_all(text.as_bytes()).await?;
                writer.flush().await?;
            }
        }
        Ok(())
    }

    /// The answer to one line, `None` for a notification or a response.
    async fn handle_line(&self, line: &str) -> Option<Value> {
        match serde_json::from_str(line) {
            Ok(message) => self.handle_message(message).await,
            Err(err) => Some(self.scrubbed_value(error(
                Value::Null,
                PARSE_ERROR,
                &format!("parse error: {err}"),
            ))),
        }
    }

    /// The answer to one JSON-RPC message, scrubbed, or `None` for a
    /// notification or a response: what [`serve`](Self::serve) writes for
    /// a line once it is parsed, for any transport to send back.
    pub async fn handle_message(&self, message: Value) -> Option<Value> {
        self.answer(message)
            .await
            .map(|answer| self.scrubbed_value(answer))
    }

    fn scrubbed_value(&self, mut value: Value) -> Value {
        scrub_value(&mut value, &*self.scrub);
        value
    }

    async fn answer(&self, message: Value) -> Option<Value> {
        let Some(object) = message.as_object() else {
            return Some(error(
                Value::Null,
                INVALID_REQUEST,
                "invalid request: a message is a JSON object (batches aren't supported)",
            ));
        };
        let id = object.get("id").cloned();
        let Some(method) = object.get("method").and_then(Value::as_str) else {
            // A response to a request of ours: there are none to answer.
            if object.contains_key("result") || object.contains_key("error") {
                return None;
            }
            return Some(error(
                id.unwrap_or(Value::Null),
                INVALID_REQUEST,
                "invalid request: no method",
            ));
        };
        let Some(id) = id else {
            // A notification: `notifications/initialized`,
            // `notifications/cancelled` and the like. Never answered.
            return None;
        };
        let params = object.get("params").cloned().unwrap_or(Value::Null);
        Some(match method {
            "initialize" => success(id, self.initialize(&params)),
            "ping" => success(id, json!({})),
            "tools/list" => success(id, json!({ "tools": self.list_tools() })),
            "tools/call" => match self.call_tool(&params).await {
                Ok(result) => success(id, result),
                Err(message) => error(id, INVALID_PARAMS, &message),
            },
            other => error(id, METHOD_NOT_FOUND, &format!("method not found: {other}")),
        })
    }

    fn initialize(&self, params: &Value) -> Value {
        let requested = params.get("protocolVersion").and_then(Value::as_str);
        let version = requested
            .filter(|requested| SUPPORTED_PROTOCOL_VERSIONS.contains(requested))
            .unwrap_or(SUPPORTED_PROTOCOL_VERSIONS[0]);
        let mut result = json!({
            "protocolVersion": version,
            "capabilities": { "tools": {} },
            "serverInfo": { "name": self.name, "version": self.version },
        });
        if let Some(instructions) = &self.instructions {
            result["instructions"] = Value::String(instructions.clone());
        }
        result
    }

    fn list_tools(&self) -> Vec<Value> {
        self.tools
            .iter()
            .map(|tool| {
                json!({
                    "name": tool.name(),
                    "description": tool.description(),
                    "inputSchema": tool.input_schema(),
                })
            })
            .collect()
    }

    /// A `tools/call` result, or the message of a `-32602` error.
    async fn call_tool(&self, params: &Value) -> Result<Value, String> {
        let name = params
            .get("name")
            .and_then(Value::as_str)
            .ok_or("tools/call needs the tool's name")?;
        let tool = self
            .tools
            .iter()
            .find(|tool| tool.name() == name)
            .ok_or_else(|| match self.tool_names() {
                names if names.is_empty() => {
                    format!("unknown tool {name}; this server offers no tools")
                }
                names => format!("unknown tool {name}; the tools are {}", names.join(", ")),
            })?;
        let arguments = match params.get("arguments") {
            None | Some(Value::Null) => Value::Object(Map::new()),
            Some(arguments @ Value::Object(_)) => arguments.clone(),
            Some(_) => return Err(format!("the arguments of {name} are a JSON object")),
        };
        // A tool runs the application's code - decide(), a snapshot's fold,
        // an event's try_from_event, configure - and a panic in it is what
        // an agent may be debugging: it answers an error result, and the
        // server keeps serving. Whatever the call had open is dropped
        // during the unwind. On the read-only servers nothing was written
        // (the pool is read-only); a server with hidden failure details
        // (the agent endpoint) says nothing about that, nor the panic.
        let called = std::panic::AssertUnwindSafe(async { tool.call(arguments).await })
            .catch_unwind()
            .await
            .unwrap_or_else(|panic| {
                if self.hide_failure_details {
                    tracing::error!(
                        tool = name,
                        panic = panic_text(panic.as_ref()),
                        "an MCP tool panicked"
                    );
                    Err(ToolError::failed("the tool failed with an internal error"))
                } else {
                    Err(panicked(name, panic.as_ref()))
                }
            });
        match called {
            Ok(structured) => {
                let structured = match structured {
                    object @ Value::Object(_) => object,
                    other => json!({ "result": other }),
                };
                let text =
                    serde_json::to_string_pretty(&structured).expect("a JSON value serialises");
                Ok(json!({
                    "content": [{ "type": "text", "text": text }],
                    "structuredContent": structured,
                    "isError": false,
                }))
            }
            Err(err) if err.invalid_arguments => Err(format!("{name}: {}", err.message)),
            Err(err) => {
                let mut structured = err.details.clone();
                structured.insert("error".to_string(), Value::String(err.message.clone()));
                let structured = Value::Object(structured);
                let text =
                    serde_json::to_string_pretty(&structured).expect("a JSON value serialises");
                Ok(json!({
                    "content": [{ "type": "text", "text": text }],
                    "structuredContent": structured,
                    "isError": true,
                }))
            }
        }
    }
}

/// What a panic payload says.
fn panic_text(panic: &(dyn std::any::Any + Send)) -> String {
    panic
        .downcast_ref::<&str>()
        .map(|s| s.to_string())
        .or_else(|| panic.downcast_ref::<String>().cloned())
        .unwrap_or_else(|| "a panic payload that isn't a string".to_string())
}

/// The error result of a tool call that panicked with `panic`, on a
/// read-only server.
fn panicked(name: &str, panic: &(dyn std::any::Any + Send)) -> ToolError {
    let message = panic_text(panic);
    ToolError::failed(format!("{name} panicked: {message}")).with(
        "hint",
        "the panic came from the code the tool ran - the application's decide(), a snapshot's \
         fold, an event's try_from_event or configure, or skilj's own; nothing was written, \
         and the server goes on serving",
    )
}

fn success(id: Value, result: Value) -> Value {
    json!({ "jsonrpc": "2.0", "id": id, "result": result })
}

fn error(id: Value, code: i64, message: &str) -> Value {
    json!({ "jsonrpc": "2.0", "id": id, "error": { "code": code, "message": message } })
}

/// Applies `scrub` to every string in `value`, keys included.
fn scrub_value(value: &mut Value, scrub: &(dyn Fn(&str) -> String + Send + Sync)) {
    match value {
        Value::String(text) => *text = scrub(text),
        Value::Array(items) => {
            for item in items {
                scrub_value(item, scrub);
            }
        }
        Value::Object(object) => {
            let entries = std::mem::take(object);
            for (key, mut item) in entries {
                scrub_value(&mut item, scrub);
                object.insert(scrub(&key), item);
            }
        }
        Value::Null | Value::Bool(_) | Value::Number(_) => {}
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};

    struct Echo;

    impl Tool for Echo {
        fn name(&self) -> String {
            "echo".to_string()
        }
        fn description(&self) -> String {
            "answers its arguments".to_string()
        }
        fn input_schema(&self) -> Value {
            json!({ "type": "object", "properties": { "say": { "type": "string" } } })
        }
        fn call(&self, arguments: Value) -> ToolFuture<'_> {
            Box::pin(async move {
                match arguments.get("say").and_then(Value::as_str) {
                    Some("fail") => {
                        Err(ToolError::failed("it failed with secret-password-1").with("code", "x"))
                    }
                    Some("panic") => panic!("decide() unwrapped None near secret-password-1"),
                    Some(say) => Ok(json!({ "said": say })),
                    None => Err(ToolError::invalid_arguments("say is required")),
                }
            })
        }
    }

    /// Sends `lines` to a server with the echo tool, then closes its input:
    /// every line it wrote, parsed, and whether it ended.
    async fn exchange(lines: &[&str]) -> Vec<Value> {
        let lines: Vec<&[u8]> = lines.iter().map(|line| line.as_bytes()).collect();
        exchange_bytes(&lines).await
    }

    /// [`exchange`] with lines that needn't be UTF-8.
    async fn exchange_bytes(lines: &[&[u8]]) -> Vec<Value> {
        let server = Server::new("test", "0.0.1")
            .instructions("read only")
            .tool(Arc::new(Echo))
            .redacting_password_of("postgres://u:secret-password-1@h/d");
        let (client, server_end) = tokio::io::duplex(64 * 1024);
        let (server_read, server_write) = tokio::io::split(server_end);
        let serving = tokio::spawn(async move {
            server
                .serve(BufReader::new(server_read), server_write)
                .await
                .unwrap();
        });
        let (client_read, mut client_write) = tokio::io::split(client);
        for line in lines {
            client_write.write_all(line).await.unwrap();
            client_write.write_all(b"\n").await.unwrap();
        }
        client_write.shutdown().await.unwrap();
        drop(client_write);
        serving.await.unwrap();
        let mut answers = Vec::new();
        let mut reader = BufReader::new(client_read).lines();
        while let Some(line) = reader.next_line().await.unwrap() {
            answers.push(serde_json::from_str(&line).unwrap());
        }
        answers
    }

    #[tokio::test]
    async fn initialize_answers_the_clients_version_when_supported_and_the_newest_otherwise() {
        let answers = exchange(&[
            r#"{"jsonrpc":"2.0","id":1,"method":"initialize","params":{"protocolVersion":"2025-03-26","capabilities":{},"clientInfo":{"name":"c","version":"1"}}}"#,
            r#"{"jsonrpc":"2.0","method":"notifications/initialized"}"#,
            r#"{"jsonrpc":"2.0","id":2,"method":"initialize","params":{"protocolVersion":"1900-01-01"}}"#,
            r#"{"jsonrpc":"2.0","id":3,"method":"ping"}"#,
        ])
        .await;
        // The notification got no answer.
        assert_eq!(answers.len(), 3, "{answers:?}");
        assert_eq!(answers[0]["id"], 1);
        assert_eq!(answers[0]["result"]["protocolVersion"], "2025-03-26");
        assert_eq!(answers[0]["result"]["capabilities"], json!({ "tools": {} }));
        assert_eq!(answers[0]["result"]["serverInfo"]["name"], "test");
        assert_eq!(answers[0]["result"]["instructions"], "read only");
        assert_eq!(
            answers[1]["result"]["protocolVersion"],
            SUPPORTED_PROTOCOL_VERSIONS[0]
        );
        assert_eq!(
            answers[2],
            json!({ "jsonrpc": "2.0", "id": 3, "result": {} })
        );
    }

    #[tokio::test]
    async fn tools_are_listed_and_called() {
        let answers = exchange(&[
            r#"{"jsonrpc":"2.0","id":"a","method":"tools/list"}"#,
            r#"{"jsonrpc":"2.0","id":"b","method":"tools/call","params":{"name":"echo","arguments":{"say":"hi"}}}"#,
            r#"{"jsonrpc":"2.0","id":"c","method":"tools/call","params":{"name":"echo","arguments":{"say":"fail"}}}"#,
        ])
        .await;
        let tools = answers[0]["result"]["tools"].as_array().unwrap();
        assert_eq!(tools.len(), 1);
        assert_eq!(tools[0]["name"], "echo");
        assert_eq!(tools[0]["inputSchema"]["type"], "object");

        let result = &answers[1]["result"];
        assert_eq!(result["isError"], false);
        assert_eq!(result["structuredContent"], json!({ "said": "hi" }));
        let text: Value =
            serde_json::from_str(result["content"][0]["text"].as_str().unwrap()).unwrap();
        assert_eq!(text, json!({ "said": "hi" }));

        // A tool that fails is a result with isError, scrubbed of the
        // database password.
        let failed = &answers[2]["result"];
        assert_eq!(failed["isError"], true);
        assert_eq!(failed["structuredContent"]["code"], "x");
        assert_eq!(failed["structuredContent"]["error"], "it failed with ***");
        assert!(!answers[2].to_string().contains("secret-password-1"));
    }

    #[tokio::test]
    async fn protocol_errors_have_their_json_rpc_codes() {
        let answers = exchange(&[
            "this is not json",
            r#"{"jsonrpc":"2.0","id":1,"method":"resources/list"}"#,
            r#"{"jsonrpc":"2.0","id":2,"method":"tools/call","params":{"name":"nope"}}"#,
            r#"{"jsonrpc":"2.0","id":3,"method":"tools/call","params":{"name":"echo","arguments":{}}}"#,
            r#"{"jsonrpc":"2.0","id":4,"method":"server/discover"}"#,
            r#"[1,2]"#,
            r#"{"jsonrpc":"2.0","method":"some/notification"}"#,
            r#"{"jsonrpc":"2.0","id":9,"result":{}}"#,
        ])
        .await;
        let codes: Vec<i64> = answers
            .iter()
            .map(|a| a["error"]["code"].as_i64().unwrap())
            .collect();
        assert_eq!(
            codes,
            [
                PARSE_ERROR,
                METHOD_NOT_FOUND,
                INVALID_PARAMS,
                INVALID_PARAMS,
                METHOD_NOT_FOUND,
                INVALID_REQUEST
            ]
        );
        assert_eq!(answers[0]["id"], Value::Null);
        assert!(answers[2]["error"]["message"]
            .as_str()
            .unwrap()
            .contains("the tools are echo"));
    }

    /// CODE-2: a line that isn't UTF-8 is a parse error, and the next line
    /// is still answered.
    #[tokio::test]
    async fn a_line_that_isnt_utf8_is_a_parse_error_and_serving_goes_on() {
        let answers = exchange_bytes(&[
            b"{\"jsonrpc\":\"2.0\",\"id\":1,\"method\":\"ping\",\"x\":\"\xff\xfe\"}",
            b"{\"jsonrpc\":\"2.0\",\"id\":2,\"method\":\"ping\"}\r",
        ])
        .await;
        assert_eq!(answers.len(), 2, "{answers:?}");
        assert_eq!(answers[0]["id"], Value::Null);
        assert_eq!(answers[0]["error"]["code"], PARSE_ERROR);
        assert!(answers[0]["error"]["message"]
            .as_str()
            .unwrap()
            .contains("UTF-8"));
        assert_eq!(
            answers[1],
            json!({ "jsonrpc": "2.0", "id": 2, "result": {} })
        );
    }

    /// CODE-1: a tool that panics answers an error result with the panic's
    /// text, scrubbed, and the server answers the next call.
    #[tokio::test]
    async fn a_tool_that_panics_answers_an_error_result_and_serving_goes_on() {
        let answers = exchange(&[
            r#"{"jsonrpc":"2.0","id":1,"method":"tools/call","params":{"name":"echo","arguments":{"say":"panic"}}}"#,
            r#"{"jsonrpc":"2.0","id":2,"method":"tools/call","params":{"name":"echo","arguments":{"say":"hi"}}}"#,
        ])
        .await;
        assert_eq!(answers.len(), 2, "{answers:?}");
        let panicked = &answers[0]["result"];
        assert_eq!(panicked["isError"], true, "{panicked}");
        assert_eq!(
            panicked["structuredContent"]["error"],
            "echo panicked: decide() unwrapped None near ***"
        );
        assert!(panicked["structuredContent"]["hint"]
            .as_str()
            .unwrap()
            .contains("nothing was written"));
        assert!(!answers[0].to_string().contains("secret-password-1"));
        assert_eq!(
            answers[1]["result"]["structuredContent"],
            json!({ "said": "hi" })
        );
    }
    /// A tool whose name is made at runtime (docs/architecture.md §263).
    struct Owned(String);

    impl Tool for Owned {
        fn name(&self) -> String {
            self.0.clone()
        }
        fn description(&self) -> String {
            "owned".to_string()
        }
        fn input_schema(&self) -> Value {
            json!({ "type": "object" })
        }
        fn call(&self, _arguments: Value) -> ToolFuture<'_> {
            Box::pin(async move { Ok(json!({ "called": self.0 })) })
        }
    }

    /// `handle_message` answers each message exactly as `serve` answers its
    /// line, scrubbed alike, and `None` where `serve` writes nothing.
    #[tokio::test]
    async fn handle_message_answers_as_serve_does() {
        let lines = [
            r#"{"jsonrpc":"2.0","id":1,"method":"initialize","params":{"protocolVersion":"2025-03-26"}}"#,
            r#"{"jsonrpc":"2.0","method":"notifications/initialized"}"#,
            r#"{"jsonrpc":"2.0","id":2,"method":"ping"}"#,
            r#"{"jsonrpc":"2.0","id":3,"method":"tools/list"}"#,
            r#"{"jsonrpc":"2.0","id":4,"method":"tools/call","params":{"name":"echo","arguments":{"say":"fail"}}}"#,
            r#"{"jsonrpc":"2.0","id":5,"method":"tools/call","params":{"name":"nope"}}"#,
            r#"{"jsonrpc":"2.0","id":6,"method":"resources/list"}"#,
            r#"[1,2]"#,
            r#"{"jsonrpc":"2.0","id":9,"result":{}}"#,
        ];
        let served = exchange(&lines).await;
        let server = Server::new("test", "0.0.1")
            .instructions("read only")
            .tool(Arc::new(Echo))
            .redacting_password_of("postgres://u:secret-password-1@h/d");
        let mut handled = Vec::new();
        for line in lines {
            if let Some(answer) = server
                .handle_message(serde_json::from_str(line).unwrap())
                .await
            {
                handled.push(answer);
            }
        }
        assert_eq!(handled, served);
        assert!(!handled[3].to_string().contains("secret-password-1"));
    }

    #[tokio::test]
    async fn a_tool_with_an_owned_name_is_listed_and_called() {
        let server = Server::new("test", "0.0.1")
            .tool(Arc::new(Owned("banking-DepositMoney".to_string())))
            .tool(Arc::new(Owned("banking-DepositMoney".to_string())));
        assert_eq!(server.tool_names(), ["banking-DepositMoney"]);
        let listed = server
            .handle_message(json!({"jsonrpc":"2.0","id":1,"method":"tools/list"}))
            .await
            .unwrap();
        assert_eq!(listed["result"]["tools"][0]["name"], "banking-DepositMoney");
        let called = server
            .handle_message(json!({"jsonrpc":"2.0","id":2,"method":"tools/call",
                "params":{"name":"banking-DepositMoney"}}))
            .await
            .unwrap();
        assert_eq!(
            called["result"]["structuredContent"],
            json!({ "called": "banking-DepositMoney" })
        );
        let empty = Server::new("test", "0.0.1")
            .handle_message(json!({"jsonrpc":"2.0","id":3,"method":"tools/call",
                "params":{"name":"banking-DepositMoney"}}))
            .await
            .unwrap();
        assert_eq!(empty["error"]["code"], INVALID_PARAMS);
        assert!(empty["error"]["message"]
            .as_str()
            .unwrap()
            .contains("offers no tools"));
    }

    /// OP-1: with failure details hidden, a panicking tool answers only that
    /// it failed internally - no panic text, no claim about what was
    /// written - and the server answers the next call.
    #[tokio::test]
    async fn hidden_failure_details_leave_the_panic_out() {
        let server = Server::new("test", "0.0.1")
            .tool(Arc::new(Echo))
            .hide_failure_details();
        let panicked = server
            .handle_message(json!({"jsonrpc":"2.0","id":1,"method":"tools/call",
                "params":{"name":"echo","arguments":{"say":"panic"}}}))
            .await
            .unwrap();
        assert_eq!(panicked["result"]["isError"], true);
        assert_eq!(
            panicked["result"]["structuredContent"],
            json!({ "error": "the tool failed with an internal error" })
        );
        assert!(!panicked.to_string().contains("decide()"));
        let next = server
            .handle_message(json!({"jsonrpc":"2.0","id":2,"method":"tools/call",
                "params":{"name":"echo","arguments":{"say":"hi"}}}))
            .await
            .unwrap();
        assert_eq!(next["result"]["structuredContent"], json!({ "said": "hi" }));
    }
}
