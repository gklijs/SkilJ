//! The application's own read-only MCP server (docs/architecture.md §262),
//! behind the `mcp` feature: what an agent debugging a rejected command
//! asks, answered with the application's registered types.
//!
//! [`run`](crate::mcp::run) is what an application's `mcp` binary calls (the template's
//! `src/bin/mcp.rs`), as its `doctor` binary calls [`crate::doctor::run`].
//! It speaks MCP on standard input and output and offers skilj-mcp's
//! shared tools - [`LIST_BOUNDED_CONTEXTS`](skilj_mcp::tools::LIST_BOUNDED_CONTEXTS), [`DESCRIBE_BOUNDED_CONTEXT`](skilj_mcp::tools::DESCRIBE_BOUNDED_CONTEXT),
//! [`READ_EVENTS`](skilj_mcp::tools::READ_EVENTS) - and three of its own:
//!
//! - [`COMMAND_HISTORY`](skilj_mcp::tools::COMMAND_HISTORY): the events a command would be decided on, read
//!   with the registered `consistency_query()` (or the default query, one
//!   item per tag mapping, for a command type that declares none), its
//!   snapshot and its blind tags;
//! - [`REPLAY_COMMAND`](skilj_mcp::tools::REPLAY_COMMAND): `decide()` replayed on that history through
//!   `skilj_core::db::dry_run_command`, which writes nothing - refused when
//!   the command type or an event of the history declares a sensitive
//!   field, since nothing is decrypted here;
//! - [`RECONCILIATION_STATE`](skilj_mcp::tools::RECONCILIATION_STATE): [`SkiljBuilder::doctor`](crate::SkiljBuilder::doctor)'s findings, a
//!   preview of what startup would register, skip or refuse now - not a
//!   record of what the running instance did.
//!
//! Every connection is read-only (`default_transaction_read_only`), and the
//! builder is configured with [`Setup::doctor`](crate::dev::Setup::doctor),
//! which creates nothing. No event or command payload is decrypted:
//! [`COMMAND_HISTORY`](skilj_mcp::tools::COMMAND_HISTORY) and
//! [`REPLAY_COMMAND`](skilj_mcp::tools::REPLAY_COMMAND) read and decide with
//! no key service. [`RECONCILIATION_STATE`](skilj_mcp::tools::RECONCILIATION_STATE)
//! runs the doctor's checks with the application's configuration: when
//! `configure` sets a key provider, the doctor's data-key check unwraps a
//! few of the newest stored data keys with it, to tell whether it is the key
//! they were wrapped with, as startup does - the unwrapped keys decrypt
//! nothing and aren't shown, only the findings are. Rejection reasons and
//! error messages are the application's own text and aren't redacted, and
//! `decide()` is handed private fields in plaintext, as a GraphQL or REST
//! dry run is (docs/architecture.md §262). It is for local and development
//! databases, never production.

use crate::dispatcher::Dispatcher;
use crate::{default_pool_options, RegisteredBlindTag, SkiljBuilder};
use serde_json::{json, Value};
use skilj_core::db::Pool;
use skilj_core::event_store::CommandType;
use skilj_core::plugin::CommandDispatcher;
use skilj_core::shared::{CommandDecision, QueryItemMapping};
use skilj_mcp::tools::{
    check_payload, command_history_input_schema, command_input_schema, events_json,
    history_limit_note, limit_argument, newest_events, payload_argument, query_json,
    redaction_note, require_command_type, string_argument, tags_json, COMMAND_HISTORY,
    DEFAULT_HISTORY_LIMIT, MAX_HISTORY_LIMIT, RECONCILIATION_STATE, REPLAY_COMMAND,
};
use skilj_mcp::{Server, Tool, ToolError, ToolFuture};
use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::sync::Arc;

/// What [`RECONCILIATION_STATE`] says its findings are.
const PREVIEW_NOTE: &str =
    "what startup would do now, not a record of what the running instance did";

/// Why [`REPLAY_COMMAND`] doesn't replay a command involving sensitive
/// fields.
const SENSITIVE_REFUSAL: &str = "sensitive fields are never decrypted here, and decide() would \
     be handed them decrypted: the decision isn't replayed. The history is shown with those \
     fields redacted.";

const USAGE: &str = "\
usage: mcp [--local]
       mcp agent-tools

A read-only MCP server on standard input and output for debugging this
application (docs/architecture.md §262 in the skilj repository). It writes
nothing and decrypts no event or command. For local and development
databases, never production.

  DATABASE_URL set    serves that database
  --local             finds the running local-mode server's embedded
                      Postgres (start the server first with `cargo run`);
                      starts and stops nothing

SKILJ_RECONCILIATION_ROLE names the role whose grants reconciliation_state
checks when the application configures none. Exits 0 when its input ends,
1 when it can't start, and 2 for a usage error.

`mcp agent-tools` prints the tool definitions of the command types marked
agent_callable as JSON, [{name, description, inputSchema}], for an agent
framework's function calling (docs/architecture.md §263), and exits 0;
it connects to nothing. Exits 1 when a marked command type can't be a
tool.";

/// The command-line front end of an application's `mcp` binary
/// (docs/architecture.md §262): `register` adds the application's types to
/// a builder, `configure` its keys and other settings, given a
/// [`Setup`](crate::dev::Setup) that says nothing may be created, and
/// `bounded_contexts` are the ones the server creates and grants its
/// reconciliation role. Reads `DATABASE_URL`, `SKILJ_RECONCILIATION_ROLE`
/// and local mode's `SKILJ_LOCAL_*` settings; takes `--local` and
/// `--help`. Serves MCP on standard input and output until the input ends.
///
/// `register` and `configure` are called again for each
/// [`RECONCILIATION_STATE`] call, which checks a fresh builder.
///
/// ```no_run
/// # fn register(b: skilj::SkiljBuilder) -> skilj::SkiljBuilder { b }
/// # fn configure(_: &skilj::dev::Setup, b: skilj::SkiljBuilder)
/// #     -> Result<skilj::SkiljBuilder, Box<dyn std::error::Error>> { Ok(b) }
/// #[tokio::main]
/// async fn main() -> std::process::ExitCode {
///     skilj::mcp::run(std::env::args().skip(1), &["wallet"], register, configure).await
/// }
/// ```
pub async fn run<R, C>(
    args: impl IntoIterator<Item = String>,
    bounded_contexts: &[&str],
    register: R,
    configure: C,
) -> std::process::ExitCode
where
    R: Fn(SkiljBuilder) -> SkiljBuilder + Send + Sync + 'static,
    C: Fn(&crate::dev::Setup, SkiljBuilder) -> Result<SkiljBuilder, Box<dyn std::error::Error>>
        + Send
        + Sync
        + 'static,
{
    let status = run_with(
        args,
        |name| std::env::var_os(name),
        bounded_contexts,
        register,
        configure,
        tokio::io::BufReader::new(tokio::io::stdin()),
        tokio::io::stdout(),
        &mut std::io::stderr(),
    )
    .await;
    std::process::ExitCode::from(status)
}

/// [`run`] with the environment read through `var`, the protocol spoken on
/// `input` and `output`, and why it couldn't start written to `err`:
/// answers the exit status. For tests, and a front end of an
/// application's own.
#[allow(
    clippy::too_many_arguments,
    reason = "run's own arguments, plus the environment and the three streams a test replaces"
)]
pub async fn run_with<R, C, I, O>(
    args: impl IntoIterator<Item = String>,
    var: impl Fn(&str) -> Option<std::ffi::OsString>,
    bounded_contexts: &[&str],
    register: R,
    configure: C,
    input: I,
    output: O,
    err: &mut dyn std::io::Write,
) -> u8
where
    R: Fn(SkiljBuilder) -> SkiljBuilder + Send + Sync + 'static,
    C: Fn(&crate::dev::Setup, SkiljBuilder) -> Result<SkiljBuilder, Box<dyn std::error::Error>>
        + Send
        + Sync
        + 'static,
    I: tokio::io::AsyncBufRead + Unpin,
    O: tokio::io::AsyncWrite + Unpin,
{
    let mut local = false;
    let mut agent_tools = false;
    for arg in args {
        match arg.as_str() {
            "-h" | "--help" => {
                let _ = writeln!(err, "{USAGE}");
                return 0;
            }
            "--local" => local = true,
            "agent-tools" => agent_tools = true,
            other => return usage(err, &format!("unknown argument {other}")),
        }
    }
    if agent_tools {
        if local {
            return usage(err, "agent-tools takes no other argument");
        }
        return print_agent_tools(&register, output, err).await;
    }
    let text = |name: &str| var(name).and_then(|value| value.into_string().ok());
    let database_url = text("DATABASE_URL").filter(|url| !url.is_empty());
    if let Some(problem) = local_usage_error(local, database_url.is_some(), cfg!(feature = "local"))
    {
        return usage(err, problem);
    }

    #[cfg_attr(
        not(feature = "local"),
        allow(unused_mut, reason = "only local mode finds a data directory")
    )]
    let mut local_data_dir = None;
    #[cfg_attr(
        not(feature = "local"),
        allow(unused_mut, reason = "only local mode finds a running server")
    )]
    let mut url = database_url;
    #[cfg(feature = "local")]
    if local {
        let config = match crate::local::LocalConfig::from_vars(&var) {
            Ok(config) => config,
            Err(error) => return usage(err, &format!("local mode's settings: {error}")),
        };
        match crate::local::running_database_url(&config) {
            Ok(Some(running)) => url = Some(running),
            Ok(None) => {
                let _ = writeln!(
                    err,
                    "mcp: local mode's server isn't running on {}; start it first with `cargo \
                     run` (this server starts and stops nothing)",
                    config.data_dir.display()
                );
                return 2;
            }
            Err(error) => {
                let _ = writeln!(err, "mcp: finding local mode's server failed: {error}");
                return 1;
            }
        }
        local_data_dir = Some(config.data_dir);
    }
    let Some(url) = url else {
        return usage(
            err,
            "set DATABASE_URL, or pass --local to use local mode's running server",
        );
    };
    let scrub = |text: &str| skilj_core::db::redact_database_password(text, &url);

    let setup = crate::dev::Setup::doctor(Some(url.clone()), local_data_dir);
    let builder = match configure(&setup, register(crate::Skilj::builder(url.clone()))) {
        Ok(builder) => builder,
        Err(error) => {
            let _ = writeln!(
                err,
                "mcp: the application's configure failed: {}",
                scrub(&error.to_string())
            );
            return 1;
        }
    };
    let pool_options = builder
        .pool_options
        .clone()
        .unwrap_or_else(default_pool_options);
    let pool = match skilj_core::db::connect_read_only(
        &url,
        pool_options,
        builder.statement_cache_capacity,
    )
    .await
    {
        Ok(pool) => pool,
        Err(error) => {
            let _ = writeln!(
                err,
                "mcp: could not connect to the database: {}",
                scrub(&error.to_string())
            );
            return 1;
        }
    };
    let template_cache = skilj_core::template_cache::TemplateCache::new();
    if let Err(error) = template_cache.refresh(&pool).await {
        let _ = writeln!(
            err,
            "mcp: could not read the bounded contexts' templates: {}",
            scrub(&error.to_string())
        );
        return 1;
    }
    let application = Arc::new(Application::new(builder, pool.clone(), template_cache));
    let reconciliation = ReconciliationState {
        reconcile: Arc::new(Reconcile {
            register,
            configure,
            setup,
            bounded_contexts: bounded_contexts.iter().map(|bc| bc.to_string()).collect(),
            reconciliation_role: text("SKILJ_RECONCILIATION_ROLE").filter(|role| !role.is_empty()),
        }),
    };
    let mut server = Server::new("skilj", env!("CARGO_PKG_VERSION"))
        .instructions(skilj_mcp::tools::instructions(true))
        .redacting_password_of(url.clone());
    for tool in skilj_mcp::tools::shared_tools(&pool) {
        server = server.tool(tool);
    }
    let server = server
        .tool(Arc::new(InProcessCommandHistory {
            application: application.clone(),
        }))
        .tool(Arc::new(ReplayCommand { application }))
        .tool(Arc::new(reconciliation));
    let served = server.serve(input, output).await;
    pool.close().await;
    match served {
        Ok(()) => 0,
        Err(error) => {
            let _ = writeln!(err, "mcp: {}", scrub(&error.to_string()));
            1
        }
    }
}

/// `mcp agent-tools` (docs/architecture.md §263): the tool definitions of
/// `register`'s marked command types, pretty JSON on `output`; connects to
/// nothing.
async fn print_agent_tools<O: tokio::io::AsyncWrite + Unpin>(
    register: &(dyn Fn(SkiljBuilder) -> SkiljBuilder + Send + Sync),
    mut output: O,
    err: &mut dyn std::io::Write,
) -> u8 {
    use tokio::io::AsyncWriteExt;
    // The URL is never connected to: the definitions need no database.
    let builder = register(crate::Skilj::builder(String::new()));
    let definitions = match builder.agent_tool_definitions() {
        Ok(definitions) => definitions,
        Err(error) => {
            let _ = writeln!(err, "mcp agent-tools: {error}");
            return 1;
        }
    };
    let mut text = serde_json::to_string_pretty(&definitions).expect("a JSON value serialises");
    text.push('\n');
    match output.write_all(text.as_bytes()).await {
        Ok(()) => match output.flush().await {
            Ok(()) => 0,
            Err(error) => {
                let _ = writeln!(err, "mcp agent-tools: {error}");
                1
            }
        },
        Err(error) => {
            let _ = writeln!(err, "mcp agent-tools: {error}");
            1
        }
    }
}

/// Why `--local` can't be used: with `DATABASE_URL` set, or in a build
/// without skilj's `local` feature; `None` when it can, or isn't asked for.
fn local_usage_error(
    local_requested: bool,
    database_url_set: bool,
    local_enabled: bool,
) -> Option<&'static str> {
    if !local_requested {
        None
    } else if database_url_set {
        Some("--local serves local mode's running server; unset DATABASE_URL, or leave out --local")
    } else if !local_enabled {
        Some("--local needs skilj's `local` feature, which this application doesn't enable")
    } else {
        None
    }
}

fn usage(err: &mut dyn std::io::Write, problem: &str) -> u8 {
    let _ = writeln!(err, "mcp: {problem}\n\n{USAGE}");
    2
}

/// What the in-process tools read with: the application's registered
/// types, on a read-only pool.
struct Application {
    pool: Pool,
    /// No key service: nothing is decrypted.
    dispatcher: Dispatcher,
    /// The dispatcher's own blind index (a clone shares its observed
    /// generations), checked against the stored fingerprints before every
    /// derivation (docs/architecture.md §262, OP-10).
    blind_index: skilj_core::blind::BlindIndex,
    blind_tags: HashMap<(String, String), RegisteredBlindTag>,
    key_configured: bool,
    template_cache: skilj_core::template_cache::TemplateCache,
    /// Keeps nothing between calls: every read goes to Postgres.
    event_cache: skilj_core::event_cache::EventCache,
}

impl Application {
    fn new(
        builder: SkiljBuilder,
        pool: Pool,
        template_cache: skilj_core::template_cache::TemplateCache,
    ) -> Self {
        let blind_index = crate::dispatcher::blind_index(
            builder.blind_index_key.as_ref(),
            &builder.blind_tags,
            &builder.previous_blind_index_keys,
            &template_cache,
        );
        let dispatcher = Dispatcher::new(
            Arc::new(builder.command_types),
            Arc::new(builder.snapshots),
            blind_index.clone(),
            template_cache.clone(),
            None,
        );
        Self {
            pool,
            blind_index: dispatcher.blind_index(),
            dispatcher,
            blind_tags: builder.blind_tags,
            key_configured: builder.blind_index_key.is_some(),
            template_cache,
            event_cache: skilj_core::event_cache::EventCache::new(0),
        }
    }

    /// The blind tag keys `command_type`'s tags and query hash in
    /// `bounded_context` that can't be derived as stored, with why
    /// (docs/architecture.md §262, OP-4): no blind index key, a tag this
    /// application doesn't declare, a stored tag startup would refuse (its
    /// fingerprint or normalizer differs) or one stored without a
    /// fingerprint. A blind tag with no stored row is derived with the
    /// configured key: nothing stored to mismatch. Checked on every call,
    /// on the dispatcher's own index, which takes in each stored tag's
    /// generation, so a tag behind a rotation is derived as stored.
    async fn underivable_blind_tags(
        &self,
        bounded_context: &str,
        command_type: &CommandType,
    ) -> Result<BTreeMap<String, String>, ToolError> {
        self.template_cache.refresh(&self.pool).await?;
        let mut mappings = command_type.tag_mappings.clone();
        if let Some(query) = self
            .dispatcher
            .consistency_query(bounded_context, &command_type.name)
        {
            mappings.extend(query.into_iter().flat_map(|item| item.tag_mappings));
        }
        let blind: BTreeSet<String> = mappings
            .iter()
            .filter(|m| m.blind || self.blind_index.declares(bounded_context, &m.key))
            .map(|m| m.key.clone())
            .collect();
        let mut underivable = BTreeMap::new();
        if blind.is_empty() {
            return Ok(underivable);
        }
        if !self.key_configured {
            for key in blind {
                underivable.insert(
                    key,
                    "no key: the application's configure sets no blind index key here, so a \
                     blind tag's keyed hash can't be derived"
                        .to_string(),
                );
            }
            return Ok(underivable);
        }
        let checked = crate::stored_blind_tag_problems(
            &self.pool,
            &self.blind_tags,
            &self.blind_index,
            &self.template_cache,
            false,
        )
        .await?;
        for key in blind {
            if !self.blind_index.declares(bounded_context, &key) {
                underivable.insert(
                    key,
                    "this application declares no BlindTag for this key in this bounded context"
                        .to_string(),
                );
            } else if let Some(problem) = checked
                .problems
                .iter()
                .find(|p| p.bounded_context == bounded_context && p.tag_key == key)
            {
                underivable.insert(
                    key,
                    format!(
                        "the stored blind tag doesn't match this application's: {}",
                        problem.error
                    ),
                );
            } else if checked
                .missing
                .iter()
                .any(|(bc, tag_key, _)| bc == bounded_context && *tag_key == key)
            {
                underivable.insert(
                    key,
                    "the stored blind tag has no key fingerprint recorded, so the configured key \
                     can't be shown to be the one it was stored with"
                        .to_string(),
                );
            }
        }
        Ok(underivable)
    }

    /// The history a command of `command_type` with `payload` is decided
    /// on, read without the `without` blind tag keys.
    async fn history(
        &self,
        command_type: &CommandType,
        payload: &str,
        without: &BTreeSet<String>,
    ) -> Result<skilj_core::db::CommandHistory, ToolError> {
        let narrowed = Narrowed {
            inner: &self.dispatcher,
            without,
        };
        let mut command_type = command_type.clone();
        command_type
            .tag_mappings
            .retain(|m| !without.contains(&m.key));
        skilj_core::db::read_command_history(
            &self.pool,
            &narrowed,
            self.dispatcher.snapshot_dispatcher(),
            &self.event_cache,
            &command_type,
            payload,
        )
        .await
        .map_err(history_error)
    }

    /// The command type, payload and blind-tag check every in-process
    /// command tool starts with.
    async fn command(&self, arguments: &Value) -> Result<CommandCall, ToolError> {
        let bounded_context = string_argument(arguments, "bounded_context")?.to_string();
        let name = string_argument(arguments, "command_type")?.to_string();
        let payload = payload_argument(arguments)?;
        let command_type = require_command_type(&self.pool, &bounded_context, &name)
            .await
            .map_err(|error| {
                error.with(
                    "hint",
                    "a type this application registers but the database doesn't have was \
                     skipped or refused at startup: see reconciliation_state",
                )
            })?;
        check_payload(&command_type, &payload)?;
        let underivable = self
            .underivable_blind_tags(&bounded_context, &command_type)
            .await?;
        let registered = self
            .dispatcher
            .consistency_query(&bounded_context, &name)
            .is_some();
        Ok(CommandCall {
            bounded_context,
            name,
            payload,
            command_type,
            underivable,
            registered,
        })
    }

    /// The JSON of a history: its query, tags and events, newest first -
    /// the newest `limit` of them when there is one ([`COMMAND_HISTORY`]'s),
    /// all of them for [`REPLAY_COMMAND`]'s.
    async fn history_json(
        &self,
        call: &CommandCall,
        history: &skilj_core::db::CommandHistory,
        limit: Option<i64>,
    ) -> Result<Value, ToolError> {
        let query = skilj_core::event_store::effective_query(
            &history.consistency_query,
            &history.consistency_tags,
        );
        let query_source = if !call.registered {
            "default (stored tag mappings): this application doesn't register the command type"
        } else if history.consistency_query.is_empty() {
            "default (registered tag mappings): the command type declares no consistency_query()"
        } else {
            "registered consistency_query()"
        };
        let snapshot = history.snapshot_context.as_ref().map(|context| {
            json!({
                "name": self.dispatcher.snapshot_name(&call.bounded_context, &call.name).flatten(),
                "as_of_sequence": context.as_of_sequence,
            })
        });
        let underivable: Vec<Value> = call
            .underivable
            .iter()
            .map(|(key, reason)| json!({ "key": key, "reason": reason }))
            .collect();
        let shown = match limit {
            Some(limit) => newest_events(&history.matching_events, limit),
            None => history.matching_events.clone(),
        };
        Ok(json!({
            "bounded_context": call.bounded_context,
            "command_type": call.name,
            "query_source": query_source,
            "exact": underivable.is_empty(),
            "underivable_tags": underivable,
            "consistency_tags": tags_json(&history.consistency_tags),
            "query": query_json(&query),
            "snapshot": snapshot,
            "snapshot_items": history.snapshot_states.iter().map(|state| json!({
                "snapshot": state.snapshot,
                "tag_value": state.tag_value,
                "folded_through": state.folded_through,
            })).collect::<Vec<_>>(),
            "count": shown.len(),
            "total": history.matching_events.len(),
            "truncated": shown.len() < history.matching_events.len(),
            "events": events_json(&self.pool, &call.bounded_context, &shown).await?,
        }))
    }
}

/// One in-process command tool call's inputs, checked.
struct CommandCall {
    bounded_context: String,
    name: String,
    payload: String,
    command_type: CommandType,
    underivable: BTreeMap<String, String>,
    /// Whether this application registers the command type.
    registered: bool,
}

/// The sensitive fields the command type and the event types of `events`
/// declare: what replay refuses on.
fn sensitive_fields(call: &CommandCall, events: &[skilj_core::event_store::Event]) -> Vec<Value> {
    let mut sensitive: Vec<Value> = call
        .command_type
        .sensitive_fields
        .iter()
        .map(|f| json!({ "command_type": call.name, "field": f.field }))
        .collect();
    let mut seen = BTreeSet::new();
    for event in events {
        if seen.insert(event.event_type.name.clone()) {
            sensitive.extend(
                event
                    .event_type
                    .sensitive_fields
                    .iter()
                    .map(|f| json!({ "event_type": event.event_type.name, "field": f.field })),
            );
        }
    }
    sensitive
}

/// A history read's error as a tool's: a schema patch the read-only
/// connection refuses says the server has to start once.
fn history_error(error: skilj_core::Error) -> ToolError {
    let read_only = matches!(&error, skilj_core::Error::Database(e)
        if e.as_database_error().and_then(|d| d.code()).as_deref() == Some("25006"));
    if read_only {
        return ToolError::from(error).with(
            "hint",
            "the bounded context's schema is behind what this version reads, and this server \
             writes nothing: start the application's server once to upgrade it",
        );
    }
    ToolError::from(error)
}

/// The application's dispatcher, its consistency queries without some
/// blind tag keys: what a history is read with when those can't be
/// derived. Never decides.
struct Narrowed<'a> {
    inner: &'a Dispatcher,
    without: &'a BTreeSet<String>,
}

impl CommandDispatcher for Narrowed<'_> {
    fn blind_index(&self) -> skilj_core::blind::BlindIndex {
        self.inner.blind_index()
    }

    fn dispatch(
        &self,
        _bounded_context: &str,
        _command_type: &str,
        _payload: &str,
        _matching_events: &[skilj_core::event_store::Event],
    ) -> Option<skilj_core::error::Result<CommandDecision>> {
        None
    }

    fn snapshots(&self) -> Option<&dyn skilj_core::plugin::SnapshotDispatcher> {
        self.inner.snapshots()
    }

    fn required_role(
        &self,
        bounded_context: &str,
        command_type: &str,
    ) -> Option<Option<&'static str>> {
        self.inner.required_role(bounded_context, command_type)
    }

    fn consistency_query(
        &self,
        bounded_context: &str,
        command_type: &str,
    ) -> Option<Vec<QueryItemMapping>> {
        let mut query = self
            .inner
            .consistency_query(bounded_context, command_type)?;
        for item in &mut query {
            item.tag_mappings.retain(|m| !self.without.contains(&m.key));
        }
        Some(query)
    }

    fn snapshot_name(
        &self,
        bounded_context: &str,
        command_type: &str,
    ) -> Option<Option<&'static str>> {
        self.inner.snapshot_name(bounded_context, command_type)
    }

    fn dispatch_from_snapshot(
        &self,
        _bounded_context: &str,
        _command_type: &str,
        _payload: &str,
        _snapshot_state_json: &str,
        _events_since_snapshot: &[skilj_core::event_store::Event],
        _context: &skilj_core::plugin::DecisionContext,
    ) -> Option<skilj_core::error::Result<CommandDecision>> {
        None
    }
}

/// [`COMMAND_HISTORY`] with the application's types.
struct InProcessCommandHistory {
    application: Arc<Application>,
}

impl Tool for InProcessCommandHistory {
    fn name(&self) -> String {
        COMMAND_HISTORY.to_string()
    }

    fn description(&self) -> String {
        format!(
            "Shows the events a command of command_type with payload would be decided on, \
             newest first: read with the registered consistency_query() (or the default query, \
             one item per tag mapping, when the command type declares none), its snapshot and \
             its blind tags, as the server reads them. `exact` is false when a blind tag couldn't \
             be derived as stored (listed in underivable_tags with the reason): the history shown \
             is then read without that tag, broader than the one decide() sees. {} {}",
            history_limit_note(),
            redaction_note()
        )
    }

    fn input_schema(&self) -> Value {
        command_history_input_schema()
    }

    fn call(&self, arguments: Value) -> ToolFuture<'_> {
        Box::pin(async move {
            let application = &self.application;
            let limit = limit_argument(&arguments, DEFAULT_HISTORY_LIMIT, MAX_HISTORY_LIMIT)?;
            let call = application.command(&arguments).await?;
            let without: BTreeSet<String> = call.underivable.keys().cloned().collect();
            // The whole history is read, as decide() would see it; only
            // what is shown is limited.
            let history = application
                .history(&call.command_type, &call.payload, &without)
                .await?;
            application.history_json(&call, &history, Some(limit)).await
        })
    }
}

/// [`REPLAY_COMMAND`]: `decide()` on the history, writing nothing.
struct ReplayCommand {
    application: Arc<Application>,
}

impl Tool for ReplayCommand {
    fn name(&self) -> String {
        REPLAY_COMMAND.to_string()
    }

    fn description(&self) -> String {
        format!(
            "Replays the decision for a command of command_type with payload: reads the history \
             command_history shows and runs the registered decide() on it, writing nothing. \
             Answers outcome accepted with the events it would append, or rejected with its \
             reason and kind, and the events decided on. Not replayed (replayed: false, with the \
             reason and the history) when the command type or an event of the history declares \
             a sensitive field - nothing is decrypted here - or when a blind tag can't be \
             derived as stored. {} The rejection reason and any error message are the \
             application's own text and are not redacted, and decide() is handed private fields \
             in plaintext, as a GraphQL or REST dry run is: a reason that echoes one shows it.",
            redaction_note()
        )
    }

    fn input_schema(&self) -> Value {
        command_input_schema()
    }

    fn call(&self, arguments: Value) -> ToolFuture<'_> {
        Box::pin(async move {
            let application = &self.application;
            let call = application.command(&arguments).await?;
            let without: BTreeSet<String> = call.underivable.keys().cloned().collect();
            let history = application
                .history(&call.command_type, &call.payload, &without)
                .await?;
            if !call.underivable.is_empty() {
                return Ok(json!({
                    "replayed": false,
                    "reason": "a blind tag of the command can't be derived as stored (see \
                               underivable_tags): the history decide() would see can't be read, \
                               so the decision isn't replayed",
                    "history": application.history_json(&call, &history, None).await?,
                }));
            }
            let sensitive = sensitive_fields(&call, &history.matching_events);
            if !sensitive.is_empty() {
                return Ok(json!({
                    "replayed": false,
                    "reason": SENSITIVE_REFUSAL,
                    "sensitive_fields": sensitive,
                    "history": application.history_json(&call, &history, None).await?,
                }));
            }
            let dry_run = skilj_core::db::dry_run_command(
                &application.pool,
                &application.dispatcher,
                application.dispatcher.snapshot_dispatcher(),
                &application.event_cache,
                &call.command_type,
                &call.payload,
                "mcp",
                None,
                jiff::Timestamp::now(),
            )
            .await;
            let dry_run = match dry_run {
                Ok(dry_run) => dry_run,
                Err(skilj_core::Error::Encryption(
                    skilj_core::encryption::Error::MasterKeyNotConfigured,
                )) => {
                    // decide() is handed a sensitive history decrypted too,
                    // which fails the same way: one committed since the read
                    // above is a refusal, not an acceptance.
                    let history = application
                        .history(&call.command_type, &call.payload, &without)
                        .await?;
                    let sensitive = sensitive_fields(&call, &history.matching_events);
                    if !sensitive.is_empty() {
                        return Ok(json!({
                            "replayed": false,
                            "reason": SENSITIVE_REFUSAL,
                            "sensitive_fields": sensitive,
                            "history": application.history_json(&call, &history, None).await?,
                        }));
                    }
                    return Ok(json!({
                        "replayed": true,
                        "outcome": "accepted",
                        "events": null,
                        "note": "decide() accepted the command, and the command or an event it \
                                 would append carries a sensitive field, which is never shown \
                                 here: the events aren't shown",
                        "matching_events": events_json(
                            &application.pool, &call.bounded_context, &history.matching_events,
                        ).await?,
                    }));
                }
                Err(error) => return Err(history_error(error)),
            };
            let matching_events = events_json(
                &application.pool,
                &call.bounded_context,
                &dry_run.matching_events,
            )
            .await?;
            Ok(match dry_run.decision {
                skilj_core::db::DryRunDecision::Accepted { events } => json!({
                    "replayed": true,
                    "outcome": "accepted",
                    "events": events.iter().map(|event| json!({
                        "event_type": event.event_type.name,
                        "tags": tags_json(&event.tags),
                        "payload": skilj_mcp::redact::redact_payload(
                            &event.payload,
                            &event.event_type.sensitive_fields,
                            &event.event_type.private_fields,
                        ),
                    })).collect::<Vec<_>>(),
                    "matching_events": matching_events,
                }),
                skilj_core::db::DryRunDecision::Rejected { reason, kind } => json!({
                    "replayed": true,
                    "outcome": "rejected",
                    "reason": reason,
                    "kind": kind,
                    "matching_events": matching_events,
                }),
                _ => {
                    return Err(ToolError::failed(
                        "decide() answered an outcome this version doesn't know",
                    ))
                }
            })
        })
    }
}

/// What [`RECONCILIATION_STATE`] builds a fresh builder with.
struct Reconcile<R, C> {
    register: R,
    configure: C,
    setup: crate::dev::Setup,
    bounded_contexts: Vec<String>,
    reconciliation_role: Option<String>,
}

/// [`RECONCILIATION_STATE`]: doctor's findings, read only.
struct ReconciliationState<R, C> {
    reconcile: Arc<Reconcile<R, C>>,
}

impl<R, C> Tool for ReconciliationState<R, C>
where
    R: Fn(SkiljBuilder) -> SkiljBuilder + Send + Sync + 'static,
    C: Fn(&crate::dev::Setup, SkiljBuilder) -> Result<SkiljBuilder, Box<dyn std::error::Error>>
        + Send
        + Sync
        + 'static,
{
    fn name(&self) -> String {
        RECONCILIATION_STATE.to_string()
    }

    fn description(&self) -> String {
        format!(
            "Previews what startup would do with this application's registrations now, computed \
             read-only with the doctor's checks: every error and warning finding - a \
             registration skipped for lack of access (skipped_no_access), a schema startup \
             refuses (schema_incompatible), a stored blind tag or key that differs, and the \
             like - each with its code, message, hint and guide, and the preflight's verdict. \
             It is {PREVIEW_NOTE}."
        )
    }

    fn input_schema(&self) -> Value {
        json!({ "type": "object", "properties": {} })
    }

    fn call(&self, _arguments: Value) -> ToolFuture<'_> {
        Box::pin(async move {
            let reconcile = &self.reconcile;
            let url = reconcile.setup.database_url.clone().unwrap_or_default();
            let builder = (reconcile.configure)(
                &reconcile.setup,
                (reconcile.register)(crate::Skilj::builder(url)),
            )
            .map_err(|error| {
                ToolError::failed(format!("the application's configure failed: {error}"))
            })?;
            let mut options = crate::doctor::Options::new()
                .bounded_contexts(reconcile.bounded_contexts.iter().cloned());
            if let Some(role) = &reconcile.reconciliation_role {
                options = options.reconciliation_role(role.clone());
            }
            let report = builder.doctor(&options).await;
            let findings: Vec<Value> = report
                .findings
                .iter()
                .filter(|f| f.severity != crate::doctor::Severity::Info)
                .map(|f| serde_json::to_value(f).expect("a finding serialises"))
                .collect();
            let preflight = report.preflight.as_ref().map(|preflight| {
                json!({
                    "verdict": serde_json::to_value(preflight.verdict).expect("a verdict serialises"),
                    "summary": preflight.summary(),
                })
            });
            Ok(json!({
                "preview": PREVIEW_NOTE,
                "has_errors": report.has_errors(),
                "findings": findings,
                "preflight": preflight,
            }))
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// OP-8: `--local` with `DATABASE_URL` set, or without skilj's `local`
    /// feature, is a usage error; without `--local`, nothing is.
    #[test]
    fn local_is_refused_with_a_database_url_or_without_the_feature() {
        for database_url_set in [false, true] {
            for local_enabled in [false, true] {
                assert_eq!(
                    local_usage_error(false, database_url_set, local_enabled),
                    None
                );
            }
        }
        assert!(local_usage_error(true, true, true)
            .unwrap()
            .contains("unset DATABASE_URL"));
        assert!(local_usage_error(true, true, false)
            .unwrap()
            .contains("unset DATABASE_URL"));
        assert!(local_usage_error(true, false, false)
            .unwrap()
            .contains("`local` feature"));
        assert_eq!(local_usage_error(true, false, true), None);
    }

    mod agent_tools {
        use crate::{CommandType, EventType, SkiljBuilder};
        use schemars::JsonSchema;
        use serde::{Deserialize, Serialize};
        use skilj_core::event_store::Event;
        use skilj_core::plugin::BoundedContextEvent;

        #[derive(Serialize, Deserialize, JsonSchema)]
        pub(super) struct Amount {
            amount: i64,
        }

        /// A list that holds itself.
        #[derive(Serialize, Deserialize, JsonSchema)]
        pub(super) struct Tree {
            children: Vec<Tree>,
        }

        pub(super) struct Deposited;
        impl EventType for Deposited {
            type Payload = Amount;
            const NAME: &'static str = "Deposited";
        }

        pub(super) enum Events {}
        impl BoundedContextEvent for Events {
            fn try_from_event(_: &Event) -> Option<Result<Self, serde_json::Error>> {
                None
            }
        }

        pub(super) struct Deposit;
        impl CommandType for Deposit {
            type Payload = Amount;
            type Event = Events;
            const NAME: &'static str = "Deposit";
            fn agent_callable() -> bool {
                true
            }
            fn description() -> Option<&'static str> {
                Some("Deposits money.")
            }
            fn rejection_kinds() -> &'static [&'static str] {
                &["invalid_amount"]
            }
        }

        pub(super) struct Unmarked;
        impl CommandType for Unmarked {
            type Payload = Amount;
            type Event = Events;
            const NAME: &'static str = "Unmarked";
        }

        pub(super) struct Grow;
        impl CommandType for Grow {
            type Payload = Tree;
            type Event = Events;
            const NAME: &'static str = "Grow";
            fn agent_callable() -> bool {
                true
            }
        }

        pub(super) fn register(builder: SkiljBuilder) -> SkiljBuilder {
            builder
                .bounded_context("bank")
                .event_type::<Deposited>()
                .command_type::<Deposit>()
                .command_type::<Unmarked>()
        }

        pub(super) fn register_recursive(builder: SkiljBuilder) -> SkiljBuilder {
            register(builder).command_type::<Grow>()
        }
    }

    async fn agent_tools_run(register: fn(SkiljBuilder) -> SkiljBuilder) -> (u8, String, String) {
        let mut output = Vec::new();
        let mut err = Vec::new();
        let status = run_with(
            ["agent-tools".to_string()],
            |_| None,
            &[],
            register,
            |_: &crate::dev::Setup, builder| Ok(builder),
            &b""[..],
            &mut output,
            &mut err,
        )
        .await;
        (
            status,
            String::from_utf8(output).unwrap(),
            String::from_utf8(err).unwrap(),
        )
    }

    /// `mcp agent-tools` prints the marked command types' definitions,
    /// connecting to nothing (no DATABASE_URL is set), and refuses a marked
    /// command type that can't be a tool.
    #[tokio::test]
    async fn agent_tools_prints_the_definitions() {
        let (status, output, err) = agent_tools_run(agent_tools::register).await;
        assert_eq!(status, 0, "{err}");
        let printed: Value = serde_json::from_str(&output).unwrap();
        assert_eq!(
            printed,
            Value::Array(
                agent_tools::register(crate::Skilj::builder(String::new()))
                    .agent_tool_definitions()
                    .unwrap()
            )
        );
        let tools = printed.as_array().unwrap();
        assert_eq!(tools.len(), 1);
        assert_eq!(tools[0]["name"], "bank-Deposit");
        assert_eq!(
            tools[0]["description"],
            "Deposits money.\n\nRejection kinds: invalid_amount."
        );

        let (status, output, err) = agent_tools_run(agent_tools::register_recursive).await;
        assert_eq!(status, 1);
        assert!(output.is_empty());
        assert!(err.contains("bank-Grow"), "{err}");
        assert!(err.contains("agent_callable"), "{err}");

        let mut err = Vec::new();
        let status = run_with(
            ["agent-tools".to_string(), "--local".to_string()],
            |_| None,
            &[],
            agent_tools::register,
            |_: &crate::dev::Setup, builder| Ok(builder),
            &b""[..],
            Vec::new(),
            &mut err,
        )
        .await;
        assert_eq!(status, 2);
    }
}
