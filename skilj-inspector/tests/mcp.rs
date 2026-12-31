//! `skilj-inspector mcp` end to end (docs/architecture.md §262): the real
//! binary, spawned with `DATABASE_URL`, spoken to over its standard input
//! and output as an MCP client would, on a database seeded directly through
//! `skilj_core` - the same provisioning (`DATABASE_URL`, else embedded,
//! else skip) as `tests/data.rs`.
#![expect(
    clippy::unwrap_used,
    reason = "integration test helpers; allow-unwrap-in-tests skips only #[test] fns and #[cfg(test)] modules"
)]

use serde_json::{json, Value};
use skilj_core::bootstrap::ContextCreator;
use skilj_core::event_store::{
    BoundedContext, BoundedContextStatus, CommandType, Event, EventOrigin, EventType,
};
use skilj_core::shared::{
    generate_token_id, Metadata, PrivateField, PrivateFieldKind, SensitiveField, Tag, TagMapping,
};
use std::io::{BufRead, BufReader, Write};
use std::process::{Child, ChildStdin, ChildStdout, Command, Stdio};

fn runtime() -> &'static tokio::runtime::Runtime {
    static RUNTIME: std::sync::OnceLock<tokio::runtime::Runtime> = std::sync::OnceLock::new();
    RUNTIME.get_or_init(|| {
        tokio::runtime::Runtime::new().expect("failed to build a tokio runtime for the mcp tests")
    })
}

static TEST_DB: tokio::sync::OnceCell<Option<String>> = tokio::sync::OnceCell::const_new();

async fn test_database_url() -> Option<String> {
    TEST_DB
        .get_or_init(|| async {
            let url = skilj_test_support::database_url("skilj_inspector_mcp_test").await?;
            match skilj_core::db::connect(&url).await {
                Ok(pool) => {
                    skilj_core::db::migrate(&pool)
                        .await
                        .expect("a migration failing is the code under test failing, never a skip");
                    Some(url)
                }
                Err(e) => {
                    eprintln!("skipping: connecting to the test database failed: {e}");
                    None
                }
            }
        })
        .await
        .clone()
}

fn now() -> jiff::Timestamp {
    jiff::Timestamp::now()
        .round(
            jiff::TimestampRound::new()
                .smallest(jiff::Unit::Microsecond)
                .mode(jiff::RoundMode::Trunc),
        )
        .unwrap()
}

fn tag(key: &str, value: &str) -> Tag {
    Tag {
        key: key.to_string(),
        value: Some(value.to_string()),
    }
}

const SENSITIVE_CIPHERTEXT: &str = "stored-ciphertext-of-the-email";
const PRIVATE_PLAINTEXT: &str = "plaintext-of-the-private-note";

fn event_type(bc: &BoundedContext, name: &str, schema: Value) -> EventType {
    EventType {
        bounded_context: bc.clone(),
        name: name.to_string(),
        schema: schema.to_string(),
        schema_version: 1,
        tag_mappings: vec![TagMapping::new("account", "account_id")],
        owner_tag_key: None,
        sensitive_fields: Vec::new(),
        private_fields: Vec::new(),
        blob_fields: Vec::new(),
        external_creation_allowed: false,
        direct_creation_allowed: true,
        system_triggered_allowed: false,
        system_triggered_schedule: None,
        missed_occurrence_policy: None,
        schedule_position: None,
        last_fired_at: None,
        event_read_allowed: true,
    }
}

fn command_type(bc: &BoundedContext, name: &str, tag_mappings: Vec<TagMapping>) -> CommandType {
    CommandType {
        bounded_context: bc.clone(),
        name: name.to_string(),
        schema: json!({
            "type": "object",
            "properties": {
                "account_id": { "type": "string" },
                "email": { "type": "string" },
                "amount": { "type": "integer" }
            },
            "required": []
        })
        .to_string(),
        schema_version: 1,
        tag_mappings,
        owner_tag_key: None,
        sensitive_fields: Vec::new(),
        private_fields: Vec::new(),
        blob_fields: Vec::new(),
        rest_trigger_allowed: true,
    }
}

async fn insert(
    pool: &skilj_core::db::Pool,
    bc: &BoundedContext,
    et: &EventType,
    payload: Value,
    tags: Vec<Tag>,
) -> i64 {
    let sequence = skilj_core::db::next_sequence(pool, &bc.name).await.unwrap();
    let event = Event {
        bounded_context: bc.clone(),
        event_type: et.clone(),
        payload: payload.to_string(),
        metadata: Metadata {
            r#type: et.name.clone(),
            version: et.schema_version,
            client_id: "test".to_string(),
            created_at: now(),
            correlation_id: None,
            causation_id: None,
        },
        sequence,
        tags,
        encryption_keys: Vec::new(),
        origin: EventOrigin::DirectlyCreated,
    };
    skilj_core::db::insert_event(pool, &event, None)
        .await
        .unwrap();
    sequence
}

/// What the seeded bounded context holds.
struct Seeded {
    bounded_context: String,
    opened: i64,
    first_deposit: i64,
    other_account: i64,
    second_deposit: i64,
}

async fn seed(database_url: &str) -> Seeded {
    let pool = skilj_core::db::connect(database_url).await.unwrap();
    let bc = BoundedContext {
        name: format!("mcp_{}", generate_token_id()),
        status: BoundedContextStatus::Active,
        created_at: now(),
        created_by: ContextCreator::SystemCreator,
        template: None,
    };
    skilj_core::db::insert_bounded_context(&pool, &bc)
        .await
        .unwrap();
    let mut opened_type = event_type(
        &bc,
        "AccountOpened",
        json!({"type": "object", "properties": {
            "account_id": {"type": "string"}, "email": {"type": "string"}, "note": {"type": "string"}
        }}),
    );
    opened_type.sensitive_fields = vec![SensitiveField::new("email", "account", "account_id")];
    opened_type.private_fields = vec![PrivateField {
        field: "note".to_string(),
        kind: PrivateFieldKind::Own,
        capability: None,
        addressee_field: None,
    }];
    let deposited = event_type(
        &bc,
        "MoneyDeposited",
        json!({"type": "object", "properties": {
            "account_id": {"type": "string"}, "amount": {"type": "integer"}
        }}),
    );
    skilj_core::db::upsert_event_type(&pool, &opened_type)
        .await
        .unwrap();
    skilj_core::db::upsert_event_type(&pool, &deposited)
        .await
        .unwrap();
    skilj_core::db::upsert_command_type(
        &pool,
        &command_type(
            &bc,
            "WithdrawMoney",
            vec![TagMapping::new("account", "account_id")],
        ),
    )
    .await
    .unwrap();
    // A blind tag, and a command type mapping it: only the application's
    // key derives its value.
    skilj_core::db::register_blind_tag(
        &pool,
        &bc.name,
        &skilj_core::blind::BlindTagDeclaration {
            tag_key: "unique_email".to_string(),
            normalizer_version: 1,
            erasure: skilj_core::blind::Erasure::Keep,
            key_fingerprint: None,
            key_generation: 0,
        },
        now(),
    )
    .await
    .unwrap();
    skilj_core::db::upsert_command_type(
        &pool,
        &command_type(
            &bc,
            "ClaimEmail",
            vec![TagMapping {
                key: "unique_email".to_string(),
                field: "email".to_string(),
                blind: true,
            }],
        ),
    )
    .await
    .unwrap();

    let opened = insert(
        &pool,
        &bc,
        &opened_type,
        json!({"account_id": "a1", "email": SENSITIVE_CIPHERTEXT, "note": PRIVATE_PLAINTEXT}),
        vec![tag("account", "a1")],
    )
    .await;
    let first_deposit = insert(
        &pool,
        &bc,
        &deposited,
        json!({"account_id": "a1", "amount": 10}),
        vec![tag("account", "a1")],
    )
    .await;
    let other_account = insert(
        &pool,
        &bc,
        &deposited,
        json!({"account_id": "a2", "amount": 5}),
        vec![tag("account", "a2")],
    )
    .await;
    let second_deposit = insert(
        &pool,
        &bc,
        &deposited,
        json!({"account_id": "a1", "amount": 7}),
        vec![tag("account", "a1")],
    )
    .await;
    pool.close().await;
    Seeded {
        bounded_context: bc.name,
        opened,
        first_deposit,
        other_account,
        second_deposit,
    }
}

/// An MCP client of a spawned `skilj-inspector mcp`.
struct Client {
    child: Child,
    stdin: Option<ChildStdin>,
    stdout: BufReader<ChildStdout>,
    next_id: i64,
    /// Every line the server wrote, to check nothing leaked.
    transcript: String,
}

impl Client {
    fn spawn(database_url: &str) -> Self {
        let mut child = Command::new(env!("CARGO_BIN_EXE_skilj-inspector"))
            .arg("mcp")
            .env("DATABASE_URL", database_url)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::inherit())
            .spawn()
            .expect("skilj-inspector starts");
        let stdin = child.stdin.take();
        let stdout = BufReader::new(child.stdout.take().unwrap());
        Self {
            child,
            stdin,
            stdout,
            next_id: 0,
            transcript: String::new(),
        }
    }

    fn send(&mut self, message: Value) {
        let stdin = self.stdin.as_mut().unwrap();
        writeln!(stdin, "{message}").unwrap();
        stdin.flush().unwrap();
    }

    fn request(&mut self, method: &str, params: Value) -> Value {
        self.next_id += 1;
        let id = self.next_id;
        self.send(json!({"jsonrpc": "2.0", "id": id, "method": method, "params": params}));
        let mut line = String::new();
        self.stdout.read_line(&mut line).unwrap();
        self.transcript.push_str(&line);
        let answer: Value = serde_json::from_str(&line).unwrap();
        assert_eq!(answer["id"], id, "{answer}");
        answer
    }

    /// A tool's `structuredContent`, and whether it is an error.
    fn call(&mut self, name: &str, arguments: Value) -> (Value, bool) {
        let answer = self.request("tools/call", json!({"name": name, "arguments": arguments}));
        let result = &answer["result"];
        assert!(result.is_object(), "{answer}");
        let text: Value =
            serde_json::from_str(result["content"][0]["text"].as_str().unwrap()).unwrap();
        assert_eq!(text, result["structuredContent"]);
        (
            result["structuredContent"].clone(),
            result["isError"].as_bool().unwrap(),
        )
    }

    /// Closes standard input: the server ends.
    fn close(mut self) -> std::process::ExitStatus {
        drop(self.stdin.take());
        self.child.wait().unwrap()
    }
}

fn sequences(events: &Value) -> Vec<i64> {
    events
        .as_array()
        .unwrap()
        .iter()
        .map(|e| e["sequence"].as_i64().unwrap())
        .collect()
}

#[test]
fn the_database_only_server_answers_its_four_tools_over_stdio() {
    runtime().block_on(async {
        let Some(database_url) = test_database_url().await else {
            return;
        };
        let seeded = seed(&database_url).await;
        let bc = seeded.bounded_context.as_str();
        let mut client = Client::spawn(&database_url);

        let init = client.request(
            "initialize",
            json!({"protocolVersion": "2025-06-18", "capabilities": {},
                   "clientInfo": {"name": "test", "version": "1"}}),
        );
        assert_eq!(init["result"]["protocolVersion"], "2025-06-18");
        assert_eq!(init["result"]["serverInfo"]["name"], "skilj-inspector");
        client.send(json!({"jsonrpc": "2.0", "method": "notifications/initialized"}));

        let tools = client.request("tools/list", json!({}));
        let mut names: Vec<&str> = tools["result"]["tools"]
            .as_array()
            .unwrap()
            .iter()
            .map(|t| t["name"].as_str().unwrap())
            .collect();
        names.sort();
        assert_eq!(
            names,
            [
                "command_history",
                "describe_bounded_context",
                "list_bounded_contexts",
                "read_events"
            ]
        );
        let read_events_tool = tools["result"]["tools"]
            .as_array()
            .unwrap()
            .iter()
            .find(|t| t["name"] == "read_events")
            .unwrap();
        // The markers are named in the description.
        let description = read_events_tool["description"].as_str().unwrap();
        assert!(
            description.contains("[redacted: sensitive]"),
            "{description}"
        );
        assert!(description.contains("[redacted: private]"), "{description}");

        // list_bounded_contexts
        let (listed, is_error) = client.call("list_bounded_contexts", json!({}));
        assert!(!is_error);
        let mine = listed["bounded_contexts"]
            .as_array()
            .unwrap()
            .iter()
            .find(|b| b["name"] == bc)
            .expect("the seeded bounded context is listed")
            .clone();
        assert_eq!(mine["status"], "active");
        assert_eq!(mine["event_types"], 2);
        assert_eq!(mine["command_types"], 2);
        assert_eq!(mine["projections"], 0);

        // describe_bounded_context
        let (described, is_error) =
            client.call("describe_bounded_context", json!({"bounded_context": bc}));
        assert!(!is_error, "{described}");
        let opened = described["event_types"]
            .as_array()
            .unwrap()
            .iter()
            .find(|t| t["name"] == "AccountOpened")
            .unwrap();
        assert_eq!(opened["sensitive_fields"][0]["field"], "email");
        assert_eq!(opened["private_fields"][0]["field"], "note");
        assert_eq!(opened["private_fields"][0]["kind"], "own");
        assert_eq!(
            opened["tag_mappings"],
            json!([{"key": "account", "field": "account_id", "blind": false}])
        );
        assert_eq!(opened["schema"]["properties"]["email"]["type"], "string");
        let claim = described["command_types"]
            .as_array()
            .unwrap()
            .iter()
            .find(|t| t["name"] == "ClaimEmail")
            .unwrap();
        assert_eq!(claim["tag_mappings"][0]["blind"], true);
        let (unknown, is_error) = client.call(
            "describe_bounded_context",
            json!({"bounded_context": "no_such_context"}),
        );
        assert!(is_error);
        assert!(unknown["known_bounded_contexts"]
            .as_array()
            .unwrap()
            .iter()
            .any(|name| name == bc));

        // read_events: newest first, limit, type and tag filters, redacted.
        let (all, is_error) = client.call("read_events", json!({"bounded_context": bc}));
        assert!(!is_error, "{all}");
        assert_eq!(
            sequences(&all["events"]),
            [
                seeded.second_deposit,
                seeded.other_account,
                seeded.first_deposit,
                seeded.opened
            ]
        );
        let (limited, _) = client.call("read_events", json!({"bounded_context": bc, "limit": 2}));
        assert_eq!(
            sequences(&limited["events"]),
            [seeded.second_deposit, seeded.other_account]
        );
        let (by_type, _) = client.call(
            "read_events",
            json!({"bounded_context": bc, "event_types": ["AccountOpened"]}),
        );
        assert_eq!(sequences(&by_type["events"]), [seeded.opened]);
        let opened_event = &by_type["events"][0];
        assert_eq!(opened_event["payload"]["email"], "[redacted: sensitive]");
        assert_eq!(opened_event["payload"]["note"], "[redacted: private]");
        assert_eq!(opened_event["payload"]["account_id"], "a1");
        assert_eq!(
            opened_event["tags"],
            json!([{"key": "account", "value": "a1"}])
        );
        assert_eq!(opened_event["origin"], "directly_created");
        let (by_tag, _) = client.call(
            "read_events",
            json!({"bounded_context": bc, "tags": [{"key": "account", "value": "a2"}]}),
        );
        assert_eq!(sequences(&by_tag["events"]), [seeded.other_account]);
        let (blind_filter, is_error) = client.call(
            "read_events",
            json!({"bounded_context": bc, "tags": [{"key": "unique_email", "value": "x@y"}]}),
        );
        assert!(is_error, "{blind_filter}");
        assert!(blind_filter["error"]
            .as_str()
            .unwrap()
            .contains("blind tag"));
        let bad_limit = client.request(
            "tools/call",
            json!({"name": "read_events", "arguments": {"bounded_context": bc, "limit": 1000}}),
        );
        assert_eq!(bad_limit["error"]["code"], -32602);

        // command_history: the default query of the stored tag mappings.
        let (history, is_error) = client.call(
            "command_history",
            json!({"bounded_context": bc, "command_type": "WithdrawMoney",
                   "payload": {"account_id": "a1", "amount": 3}}),
        );
        assert!(!is_error, "{history}");
        assert_eq!(history["query_source"], "default (stored tag mappings)");
        assert!(history["note"]
            .as_str()
            .unwrap()
            .contains("consistency_query()"));
        assert_eq!(history["exact"], true);
        assert_eq!(history["underivable_tags"], json!([]));
        assert_eq!(
            history["consistency_tags"],
            json!([{"key": "account", "value": "a1"}])
        );
        assert_eq!(
            sequences(&history["events"]),
            [seeded.second_deposit, seeded.first_deposit, seeded.opened]
        );
        // All of them, under the default limit of 50.
        assert_eq!(history["count"], 3);
        assert_eq!(history["total"], 3);
        assert_eq!(history["truncated"], false);
        // A limit shows the newest that many, and says some are left out
        // (CODE-4); one out of range is refused like read_events'.
        let (limited, is_error) = client.call(
            "command_history",
            json!({"bounded_context": bc, "command_type": "WithdrawMoney",
                   "payload": {"account_id": "a1", "amount": 3}, "limit": 2}),
        );
        assert!(!is_error, "{limited}");
        assert_eq!(
            sequences(&limited["events"]),
            [seeded.second_deposit, seeded.first_deposit]
        );
        assert_eq!(limited["count"], 2);
        assert_eq!(limited["total"], 3);
        assert_eq!(limited["truncated"], true);
        for limit in [json!(0), json!(201), json!("ten")] {
            let refused = client.request(
                "tools/call",
                json!({"name": "command_history", "arguments": {
                    "bounded_context": bc, "command_type": "WithdrawMoney",
                    "payload": {"account_id": "a1", "amount": 3}, "limit": limit}}),
            );
            assert_eq!(refused["error"]["code"], -32602, "{refused}");
        }
        let (blind_history, is_error) = client.call(
            "command_history",
            json!({"bounded_context": bc, "command_type": "ClaimEmail",
                   "payload": {"email": "someone@example.test"}}),
        );
        assert!(!is_error, "{blind_history}");
        assert_eq!(blind_history["exact"], false);
        assert_eq!(blind_history["underivable_tags"][0]["key"], "unique_email");
        assert!(blind_history["underivable_tags"][0]["reason"]
            .as_str()
            .unwrap()
            .contains("blind index key"));
        let (off_schema, is_error) = client.call(
            "command_history",
            json!({"bounded_context": bc, "command_type": "WithdrawMoney",
                   "payload": {"amount": "not a number"}}),
        );
        assert!(is_error);
        assert_eq!(off_schema["code"], "payload_does_not_match_schema");
        let (unregistered, is_error) = client.call(
            "command_history",
            json!({"bounded_context": bc, "command_type": "Nope", "payload": {}}),
        );
        assert!(is_error);
        assert_eq!(unregistered["code"], "unregistered_command_type");

        // Neither the stored ciphertext nor the private plaintext was ever
        // sent, nor the database password.
        assert!(!client.transcript.contains(SENSITIVE_CIPHERTEXT));
        assert!(!client.transcript.contains(PRIVATE_PLAINTEXT));
        if let Some(password) = url_password(&database_url) {
            assert!(!client.transcript.contains(&password));
        }

        // The process ends when its input closes.
        assert!(client.close().success());
    });
}

fn url_password(database_url: &str) -> Option<String> {
    let rest = database_url.split_once("://")?.1;
    let userinfo = rest.split('@').next()?;
    let (_, password) = userinfo.split_once(':')?;
    (password.len() >= 4).then(|| password.to_string())
}

/// The servers' pool is read-only: Postgres refuses a write on it.
#[test]
fn a_write_on_the_mcp_pool_is_refused_as_read_only() {
    runtime().block_on(async {
        let Some(database_url) = test_database_url().await else {
            return;
        };
        let pool = skilj_core::db::connect_read_only(
            &database_url,
            skilj_core::db::PgPoolOptions::new().max_connections(1),
            None,
        )
        .await
        .unwrap();
        let refused = skilj_core::db::insert_bounded_context(
            &pool,
            &BoundedContext {
                name: format!("mcp_write_{}", generate_token_id()),
                status: BoundedContextStatus::Active,
                created_at: now(),
                created_by: ContextCreator::SystemCreator,
                template: None,
            },
        )
        .await
        .expect_err("a read-only pool refuses a write");
        let message = format!("{refused:?}");
        assert!(message.contains("read-only transaction"), "{message}");
    });
}
