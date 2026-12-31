//! The demo's `mcp` binary end to end (docs/architecture.md §262): the
//! in-process MCP server, spawned with `DATABASE_URL` on a database the
//! demo's own server setup (`support::setup`) reconciled, spoken to over its
//! standard input and output. Its six tools are called; replay writes
//! nothing; reconciliation_state previews a skipped registration and an
//! incompatible stored schema. The cases needing a type with sensitive
//! fields or a blind tag are skilj's `tests/mcp.rs`, which configures its
//! own types and key.
#![expect(
    clippy::unwrap_used,
    reason = "integration test helpers; allow-unwrap-in-tests skips only #[test] fns and #[cfg(test)] modules"
)]

mod support;

use serde_json::{json, Value};
use skilj_core::access_control::{AccessLevel, Role, RoleAccessMapping, RoleStatus};
use skilj_core::db;
use skilj_core::shared::generate_token_id;
use skilj_demo::banking::BOUNDED_CONTEXT;
use std::io::{BufRead, BufReader, Write};
use std::process::{Child, ChildStdin, ChildStdout, Command, Stdio};
use support::{
    accepted, mapping_for, mint_command_token, runtime, setup, test_db, test_now, trigger,
    unique_name,
};

struct Client {
    child: Child,
    stdin: Option<ChildStdin>,
    stdout: BufReader<ChildStdout>,
    next_id: i64,
}

impl Client {
    fn spawn(database_url: &str, reconciliation_role: &str) -> Self {
        let mut child = Command::new(env!("CARGO_BIN_EXE_mcp"))
            .env("DATABASE_URL", database_url)
            .env("SKILJ_RECONCILIATION_ROLE", reconciliation_role)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::inherit())
            .spawn()
            .expect("the demo's mcp binary starts");
        let stdin = child.stdin.take();
        let stdout = BufReader::new(child.stdout.take().unwrap());
        Self {
            child,
            stdin,
            stdout,
            next_id: 0,
        }
    }

    fn request(&mut self, method: &str, params: Value) -> Value {
        self.next_id += 1;
        let id = self.next_id;
        let stdin = self.stdin.as_mut().unwrap();
        writeln!(
            stdin,
            "{}",
            json!({"jsonrpc": "2.0", "id": id, "method": method, "params": params})
        )
        .unwrap();
        stdin.flush().unwrap();
        let mut line = String::new();
        self.stdout.read_line(&mut line).unwrap();
        let answer: Value = serde_json::from_str(&line).unwrap();
        assert_eq!(answer["id"], id, "{answer}");
        answer
    }

    fn call(&mut self, name: &str, arguments: Value) -> (Value, bool) {
        let answer = self.request("tools/call", json!({"name": name, "arguments": arguments}));
        let result = &answer["result"];
        assert!(result.is_object(), "{answer}");
        (
            result["structuredContent"].clone(),
            result["isError"].as_bool().unwrap(),
        )
    }

    fn close(mut self) -> std::process::ExitStatus {
        drop(self.stdin.take());
        self.child.wait().unwrap()
    }
}

/// The banking bounded context's events and commands as stored: what no
/// tool call may change.
async fn stored(pool: &db::Pool) -> (usize, Option<i64>, usize) {
    let events = db::list_events_for_bounded_context(pool, BOUNDED_CONTEXT)
        .await
        .unwrap();
    let commands = db::list_commands_for_bounded_context(pool, BOUNDED_CONTEXT)
        .await
        .unwrap();
    (
        events.len(),
        events.iter().map(|e| e.sequence).max(),
        commands.len(),
    )
}

/// A role with Admin on banking only: reconciling the demo's courses
/// registrations is skipped for it.
async fn banking_only_role(pool: &db::Pool) -> String {
    let role = Role {
        identity_subject_key: None,
        id: generate_token_id(),
        external_subject: unique_name("banking-only"),
        name: "Banking only".into(),
        superadmin: false,
        status: RoleStatus::Active,
        created_at: test_now(),
        revoked_at: None,
    };
    db::insert_role(pool, &role).await.unwrap();
    let bounded_context = db::get_bounded_context(pool, BOUNDED_CONTEXT)
        .await
        .unwrap()
        .unwrap();
    db::insert_role_access_mapping(
        pool,
        &RoleAccessMapping {
            role: role.clone(),
            bounded_context,
            level: AccessLevel::Admin,
            can_read_sensitive: false,
            scope: None,
            capabilities: Default::default(),
            delegable: Default::default(),
            status: RoleStatus::Active,
            created_at: test_now(),
            revoked_at: None,
        },
    )
    .await
    .unwrap();
    role.external_subject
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
fn the_in_process_server_reads_replays_and_previews_without_writing() {
    runtime().block_on(async {
        let Some((database_url, _)) = test_db().await else {
            return;
        };
        let (skilj, pool, mappings) = setup().await;
        let router = skilj.rest_router();
        let mapping = mapping_for(&mappings, BOUNDED_CONTEXT);
        let account = unique_name("account");
        let deposit = mint_command_token(&pool, mapping, BOUNDED_CONTEXT, "DepositMoney").await;
        for amount in [60, 40] {
            let response = trigger(
                &router,
                &deposit,
                json!({ "account_id": account, "amount": amount }),
            )
            .await;
            assert!(accepted(&response), "{response:?}");
        }
        let role = banking_only_role(&pool).await;
        let before = stored(&pool).await;

        let mut client = Client::spawn(&database_url, &role);
        let init = client.request("initialize", json!({"protocolVersion": "2025-11-25"}));
        assert_eq!(init["result"]["serverInfo"]["name"], "skilj");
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
                "read_events",
                "reconciliation_state",
                "replay_command"
            ]
        );

        let (listed, is_error) = client.call("list_bounded_contexts", json!({}));
        assert!(!is_error);
        assert!(listed["bounded_contexts"]
            .as_array()
            .unwrap()
            .iter()
            .any(|bc| bc["name"] == BOUNDED_CONTEXT));
        let (described, is_error) = client.call(
            "describe_bounded_context",
            json!({"bounded_context": BOUNDED_CONTEXT}),
        );
        assert!(!is_error);
        assert!(described["command_types"]
            .as_array()
            .unwrap()
            .iter()
            .any(|t| t["name"] == "WithdrawMoney"));
        let (recent, is_error) = client.call(
            "read_events",
            json!({"bounded_context": BOUNDED_CONTEXT,
                   "tags": [{"key": "account", "value": account}]}),
        );
        assert!(!is_error, "{recent}");
        assert_eq!(recent["count"], 2);
        assert_eq!(recent["events"][0]["payload"]["amount"], 40);

        // command_history: both WithdrawMoney and DepositMoney use the
        // default query - DepositMoney now folds the account's balance
        // from history to guard against overflow, so it reads the
        // account's own events rather than reading nothing.
        let (history, is_error) = client.call(
            "command_history",
            json!({"bounded_context": BOUNDED_CONTEXT, "command_type": "WithdrawMoney",
                   "payload": {"account_id": account, "amount": 10}}),
        );
        assert!(!is_error, "{history}");
        assert_eq!(history["exact"], true);
        assert!(history["query_source"]
            .as_str()
            .unwrap()
            .starts_with("default"));
        assert_eq!(history["count"], 2);
        assert_eq!(sequences(&history["events"]), sequences(&recent["events"]));
        let (deposit_history, is_error) = client.call(
            "command_history",
            json!({"bounded_context": BOUNDED_CONTEXT, "command_type": "DepositMoney",
                   "payload": {"account_id": account, "amount": 10}}),
        );
        assert!(!is_error, "{deposit_history}");
        assert_eq!(deposit_history["exact"], true);
        assert!(deposit_history["query_source"]
            .as_str()
            .unwrap()
            .starts_with("default"));
        assert_eq!(deposit_history["count"], 2);
        assert_eq!(
            sequences(&deposit_history["events"]),
            sequences(&recent["events"])
        );

        // replay_command: accepted with what it would append, rejected with
        // its reason and kind.
        let (accepted_replay, is_error) = client.call(
            "replay_command",
            json!({"bounded_context": BOUNDED_CONTEXT, "command_type": "WithdrawMoney",
                   "payload": {"account_id": account, "amount": 30}}),
        );
        assert!(!is_error, "{accepted_replay}");
        assert_eq!(accepted_replay["replayed"], true);
        assert_eq!(accepted_replay["outcome"], "accepted");
        assert_eq!(accepted_replay["events"][0]["event_type"], "MoneyWithdrawn");
        assert_eq!(accepted_replay["events"][0]["payload"]["amount"], 30);
        assert_eq!(
            accepted_replay["matching_events"].as_array().unwrap().len(),
            2
        );
        let (rejected_replay, is_error) = client.call(
            "replay_command",
            json!({"bounded_context": BOUNDED_CONTEXT, "command_type": "WithdrawMoney",
                   "payload": {"account_id": account, "amount": 1000}}),
        );
        assert!(!is_error, "{rejected_replay}");
        assert_eq!(rejected_replay["outcome"], "rejected");
        assert_eq!(rejected_replay["kind"], "insufficient_funds");
        assert!(rejected_replay["reason"].as_str().is_some());
        let (unregistered, is_error) = client.call(
            "replay_command",
            json!({"bounded_context": BOUNDED_CONTEXT, "command_type": "Nope", "payload": {}}),
        );
        assert!(is_error);
        assert_eq!(unregistered["code"], "unregistered_command_type");

        // reconciliation_state: the courses registrations are skipped for a
        // role without access there.
        let (state, is_error) = client.call("reconciliation_state", json!({}));
        assert!(!is_error, "{state}");
        assert_eq!(
            state["preview"],
            "what startup would do now, not a record of what the running instance did"
        );
        let skipped = state["findings"]
            .as_array()
            .unwrap()
            .iter()
            .find(|f| f["code"] == "skipped_no_access")
            .unwrap_or_else(|| panic!("no skipped_no_access: {state}"));
        assert_eq!(skipped["bounded_context"], "courses");
        assert!(skipped["hint"].is_string(), "{skipped}");
        assert!(skipped["guide"].is_string(), "{skipped}");

        // Nothing any tool did wrote anything.
        assert_eq!(stored(&pool).await, before);

        // An incompatible stored schema: startup would refuse it.
        let mut deposited = db::list_event_types_for_bounded_context(&pool, BOUNDED_CONTEXT)
            .await
            .unwrap()
            .into_iter()
            .find(|t| t.name == "MoneyDeposited")
            .unwrap();
        let mut schema: Value = serde_json::from_str(&deposited.schema).unwrap();
        schema["properties"]["amount"] = json!({"type": "string"});
        deposited.schema = schema.to_string();
        db::upsert_event_type(&pool, &deposited).await.unwrap();
        let (state, is_error) = client.call("reconciliation_state", json!({}));
        assert!(!is_error, "{state}");
        assert!(
            state["findings"]
                .as_array()
                .unwrap()
                .iter()
                .any(|f| f["code"] == "schema_incompatible" && f["name"] == "MoneyDeposited"),
            "{state}"
        );
        assert_eq!(state["has_errors"], true);

        assert!(client.close().success());
    });
}
