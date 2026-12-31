//! Non-object MCP agent tool definitions are omitted with a warning (docs/architecture.md §292).
#![expect(
    clippy::unwrap_used,
    reason = "integration test helpers; allow-unwrap-in-tests skips only #[test] fns and #[cfg(test)] modules"
)]

use serde_json::json;
use skilj_core::access_control::{CommandToken, TokenStatus};
use skilj_core::bootstrap::ContextCreator;
use skilj_core::command_batcher::CommandBatcher;
use skilj_core::event_cache::EventCache;
use skilj_core::event_store::{
    BoundedContext, BoundedContextStatus, CommandType, Event, EventBroadcaster,
};
use skilj_core::payload_limits::PayloadLimits;
use skilj_core::plugin::{CommandDispatcher, ProjectionDispatcher, SnapshotDispatcher};
use skilj_core::shared::CommandDecision;
use skilj_core::template_cache::TemplateCache;
use skilj_mcp::agent::{server_for, AgentCaller, MarkedCommand, SubmissionContext};
use std::sync::{Arc, Mutex};
use tracing::Level;
use tracing_subscriber::layer::{Context, Layer};
use tracing_subscriber::prelude::*;

struct NoopCommandDispatcher;

impl CommandDispatcher for NoopCommandDispatcher {
    fn dispatch(
        &self,
        _: &str,
        _: &str,
        _: &str,
        _: &[Event],
    ) -> Option<skilj_core::error::Result<CommandDecision>> {
        None
    }

    fn required_role(&self, _: &str, _: &str) -> Option<Option<&'static str>> {
        None
    }

    fn snapshot_name(&self, _: &str, _: &str) -> Option<Option<&'static str>> {
        None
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

struct NoopProjectionDispatcher;

impl ProjectionDispatcher for NoopProjectionDispatcher {
    fn keys(&self, _: &str, _: &str, _: &Event) -> Option<Vec<String>> {
        None
    }

    fn project(
        &self,
        _: &str,
        _: &str,
        _: &str,
        _: &Event,
        _: &str,
    ) -> Option<skilj_core::error::Result<String>> {
        None
    }

    fn default_state(&self, _: &str, _: &str) -> Option<String> {
        None
    }

    fn owner_tag_key(&self, _: &str, _: &str) -> Option<Option<&'static str>> {
        None
    }
}

struct NoopSnapshotDispatcher;

impl SnapshotDispatcher for NoopSnapshotDispatcher {
    fn snapshot_names(&self, _: &str) -> Vec<&'static str> {
        Vec::new()
    }

    fn tag_key(&self, _: &str, _: &str) -> Option<&'static str> {
        None
    }

    fn owner_tag_key(&self, _: &str, _: &str) -> Option<Option<&'static str>> {
        None
    }

    fn version(&self, _: &str, _: &str) -> Option<u64> {
        None
    }

    fn fold(
        &self,
        _: &str,
        _: &str,
        _: &str,
        _: &Event,
    ) -> Option<skilj_core::error::Result<String>> {
        None
    }

    fn default_state(&self, _: &str, _: &str) -> Option<String> {
        None
    }
}

#[derive(Clone, Default)]
struct CapturedWarnings(Arc<Mutex<Vec<String>>>);

impl<S: tracing::Subscriber> Layer<S> for CapturedWarnings {
    fn on_event(&self, event: &tracing::Event<'_>, _ctx: Context<'_, S>) {
        if *event.metadata().level() != Level::WARN {
            return;
        }
        let mut visitor = EventMessage::default();
        event.record(&mut visitor);
        self.0.lock().unwrap().push(visitor.0);
    }
}

#[derive(Default)]
struct EventMessage(String);

impl tracing::field::Visit for EventMessage {
    fn record_debug(&mut self, field: &tracing::field::Field, value: &dyn std::fmt::Debug) {
        if field.name() == "message" {
            self.0 = format!("{value:?}");
        }
    }

    fn record_str(&mut self, field: &tracing::field::Field, value: &str) {
        if field.name() == "message" {
            self.0 = value.to_string();
        }
    }
}

fn command_token(command_name: &str) -> CommandToken {
    let bc = BoundedContext {
        name: "banking".into(),
        status: BoundedContextStatus::Active,
        created_at: jiff::Timestamp::UNIX_EPOCH,
        created_by: ContextCreator::SystemCreator,
        template: None,
    };
    CommandToken {
        id: format!("tok-{command_name}"),
        secret: "hashed".into(),
        status: TokenStatus::Active,
        created_at: jiff::Timestamp::UNIX_EPOCH,
        revoked_at: None,
        command_type: CommandType {
            bounded_context: bc,
            name: command_name.into(),
            schema: "{}".into(),
            schema_version: 1,
            tag_mappings: Vec::new(),
            owner_tag_key: None,
            sensitive_fields: Vec::new(),
            private_fields: Vec::new(),
            blob_fields: Vec::new(),
            rest_trigger_allowed: true,
        },
        scope: None,
    }
}

#[tokio::test]
async fn non_object_tool_definition_is_omitted_with_warning() {
    let warnings = CapturedWarnings::default();
    let subscriber = tracing_subscriber::registry().with(warnings.clone());
    let _guard = tracing::subscriber::set_default(subscriber);

    let pool = sqlx::postgres::PgPoolOptions::new()
        .connect_lazy("postgres://unused:unused@127.0.0.1:1/unused")
        .expect("lazy pool URL must parse");
    let ctx = Arc::new(SubmissionContext {
        pool,
        dispatcher: Arc::new(NoopCommandDispatcher),
        projection_dispatcher: Arc::new(NoopProjectionDispatcher),
        snapshot_dispatcher: Arc::new(NoopSnapshotDispatcher),
        event_broadcaster: EventBroadcaster::new(1),
        event_cache: EventCache::new(0),
        key_service: None,
        command_batcher: CommandBatcher::new(),
        template_cache: TemplateCache::new(),
        payload_limits: PayloadLimits::default(),
        marked: vec![
            MarkedCommand {
                bounded_context: "banking".into(),
                name: "StrCmd".into(),
                definition: json!("not-an-object"),
            },
            MarkedCommand {
                bounded_context: "banking".into(),
                name: "NumCmd".into(),
                definition: json!(42),
            },
            MarkedCommand {
                bounded_context: "banking".into(),
                name: "ArrCmd".into(),
                definition: json!([1]),
            },
            MarkedCommand {
                bounded_context: "banking".into(),
                name: "NullCmd".into(),
                definition: json!(null),
            },
            MarkedCommand {
                bounded_context: "banking".into(),
                name: "ValidCmd".into(),
                definition: json!({
                    "name": "original-name",
                    "description": "Valid command",
                    "inputSchema": { "type": "object" }
                }),
            },
        ],
    });

    let list_request = json!({
        "jsonrpc": "2.0",
        "id": 1,
        "method": "tools/list",
    });

    for cmd in ["StrCmd", "NumCmd", "ArrCmd", "NullCmd"] {
        let before = warnings.0.lock().unwrap().len();
        let caller = AgentCaller::Token(Box::new(command_token(cmd)));
        let server = server_for(&ctx, &caller, &list_request)
            .await
            .expect("token tools/list needs no database queries");
        let response = server
            .handle_message(list_request.clone())
            .await
            .expect("tools/list request must receive a response");
        let tools = response["result"]["tools"]
            .as_array()
            .expect("tools/list must return a tools array");
        assert!(
            tools.is_empty(),
            "non-object definition for {cmd} must be omitted, got: {tools:?}"
        );
        let after = warnings.0.lock().unwrap().len();
        assert!(
            after > before,
            "expected a WARN tracing event when omitting {cmd}"
        );
    }

    let caller = AgentCaller::Token(Box::new(command_token("ValidCmd")));
    let server = server_for(&ctx, &caller, &list_request)
        .await
        .expect("token tools/list needs no database queries");
    let response = server
        .handle_message(list_request)
        .await
        .expect("tools/list request must receive a response");
    let tools = response["result"]["tools"]
        .as_array()
        .expect("tools/list must return a tools array");
    assert_eq!(tools.len(), 1, "valid object tool must be retained");
    assert_eq!(tools[0]["name"], json!("banking-ValidCmd"));
    assert_eq!(tools[0]["description"], json!("Valid command"));
    assert_eq!(tools[0]["inputSchema"], json!({ "type": "object" }));
}
