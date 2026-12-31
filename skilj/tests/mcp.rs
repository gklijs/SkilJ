//! `skilj::mcp::run_with` over `tokio::io::duplex` (docs/architecture.md
//! §262), with this test's own `register` and `configure`: the cases the
//! demo's spawned binary can't show, because they need types with
//! sensitive fields or blind tags, and a blind index key the test chooses.
//!
//! A real `Skilj` stores the history first, with the keys an application
//! would have; the MCP server then reads it configured with the same key,
//! another key, no key, a rotated key, and after a stored fingerprint is
//! cleared (OP-4, OP-9, OP-10, OP-11). Replay refuses a command type or a
//! history with sensitive fields, and an accepted decision whose events
//! carry one is answered without them (OP-3).
#![expect(
    clippy::unwrap_used,
    reason = "integration test helpers; allow-unwrap-in-tests skips only #[test] fns and #[cfg(test)] modules"
)]
#![cfg(feature = "mcp")]

use schemars::JsonSchema;
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use skilj::{
    normalize, BlindErasure, BlindIndexKey, BlindTag, CommandType, EventType, KeyService, Skilj,
    SkiljBuilder,
};
use skilj_core::access_control::{AccessLevel, Role, RoleAccessMapping, RoleStatus};
use skilj_core::bootstrap::ContextCreator;
use skilj_core::db::{self, Pool};
use skilj_core::event_cache::EventCache;
use skilj_core::event_store::{BoundedContext, BoundedContextStatus, Event, EventBroadcaster};
use skilj_core::plugin::BoundedContextEvent;
use skilj_core::shared::{
    generate_token_id, CommandDecision, EventSpec, QueryItemMapping, SensitiveField, TagMapping,
};
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};

// --- blind tags ---

struct UniqueEmail;

impl BlindTag for UniqueEmail {
    const TAG_KEY: &'static str = "email";
    const ERASURE: BlindErasure = BlindErasure::Keep;
    fn normalize(value: &str) -> String {
        normalize::email(value)
    }
}

/// Declared only by the MCP server's application, after the stored
/// history: no blind tag of its key is stored.
struct UniqueHandle;

impl BlindTag for UniqueHandle {
    const TAG_KEY: &'static str = "handle";
    const ERASURE: BlindErasure = BlindErasure::Keep;
    fn normalize(value: &str) -> String {
        value.to_lowercase()
    }
}

#[derive(Debug, Serialize, Deserialize, JsonSchema)]
struct EmailPayload {
    customer_id: String,
    email: String,
}

struct EmailClaimed;

impl EventType for EmailClaimed {
    type Payload = EmailPayload;
    const NAME: &'static str = "EmailClaimed";
    fn tag_mappings() -> Vec<TagMapping> {
        vec![
            TagMapping::new("customer", "customer_id"),
            TagMapping::blind::<UniqueEmail>("email"),
        ]
    }
}

struct Claimed;

impl BoundedContextEvent for Claimed {
    fn try_from_event(event: &Event) -> Option<Result<Self, serde_json::Error>> {
        (event.event_type.name == "EmailClaimed").then_some(Ok(Claimed))
    }
}

struct ClaimEmail;

impl CommandType for ClaimEmail {
    type Payload = EmailPayload;
    type Event = Claimed;
    const NAME: &'static str = "ClaimEmail";
    fn tag_mappings() -> Vec<TagMapping> {
        vec![
            TagMapping::new("customer", "customer_id"),
            TagMapping::blind::<UniqueEmail>("email"),
        ]
    }
    fn consistency_query() -> Vec<QueryItemMapping> {
        vec![QueryItemMapping::types(&["EmailClaimed"])
            .tagged(vec![TagMapping::blind::<UniqueEmail>("email")])
            .latest()]
    }
    fn decide(payload: &Self::Payload, events: &[Self::Event]) -> CommandDecision {
        if !events.is_empty() {
            return CommandDecision::Rejected {
                reason: "this email address is taken".into(),
                kind: "email_taken".into(),
            };
        }
        CommandDecision::Accepted {
            events: vec![EventSpec {
                event_type: "EmailClaimed".into(),
                payload: json!({"customer_id": payload.customer_id, "email": payload.email}),
            }],
        }
    }
}

#[derive(Debug, Serialize, Deserialize, JsonSchema)]
struct HandlePayload {
    customer_id: String,
    handle: String,
}

/// As stored: its query reads the customer's claims.
struct CheckHandle;

impl CommandType for CheckHandle {
    type Payload = HandlePayload;
    type Event = Claimed;
    const NAME: &'static str = "CheckHandle";
    fn tag_mappings() -> Vec<TagMapping> {
        vec![TagMapping::new("customer", "customer_id")]
    }
    fn decide(_payload: &Self::Payload, _events: &[Self::Event]) -> CommandDecision {
        CommandDecision::Accepted { events: vec![] }
    }
}

/// The same command type in the MCP server's application: its query now
/// reads a blind tag nothing has stored yet.
struct CheckHandleNow;

impl CommandType for CheckHandleNow {
    type Payload = HandlePayload;
    type Event = Claimed;
    const NAME: &'static str = "CheckHandle";
    fn tag_mappings() -> Vec<TagMapping> {
        vec![TagMapping::new("customer", "customer_id")]
    }
    fn consistency_query() -> Vec<QueryItemMapping> {
        vec![QueryItemMapping::types(&["EmailClaimed"])
            .tagged(vec![TagMapping::blind::<UniqueHandle>("handle")])]
    }
    fn decide(_payload: &Self::Payload, _events: &[Self::Event]) -> CommandDecision {
        CommandDecision::Accepted { events: vec![] }
    }
}

// --- sensitive fields ---

#[derive(Debug, Serialize, Deserialize, JsonSchema)]
struct NotePayload {
    account_id: String,
    note: String,
}

#[derive(Debug, Serialize, Deserialize, JsonSchema)]
struct AmountPayload {
    account_id: String,
    amount: i64,
}

fn account() -> Vec<TagMapping> {
    vec![TagMapping::new("account", "account_id")]
}

fn secret_note() -> Vec<SensitiveField> {
    vec![SensitiveField::new("note", "account", "account_id")]
}

struct NoteAdded;

impl EventType for NoteAdded {
    type Payload = NotePayload;
    const NAME: &'static str = "NoteAdded";
    fn tag_mappings() -> Vec<TagMapping> {
        account()
    }
    fn sensitive_fields() -> Vec<SensitiveField> {
        secret_note()
    }
}

struct Deposited;

impl EventType for Deposited {
    type Payload = AmountPayload;
    const NAME: &'static str = "Deposited";
    fn tag_mappings() -> Vec<TagMapping> {
        account()
    }
}

struct Anything;

impl BoundedContextEvent for Anything {
    fn try_from_event(_event: &Event) -> Option<Result<Self, serde_json::Error>> {
        Some(Ok(Anything))
    }
}

/// Sensitive itself.
struct AddNote;

impl CommandType for AddNote {
    type Payload = NotePayload;
    type Event = Anything;
    const NAME: &'static str = "AddNote";
    fn tag_mappings() -> Vec<TagMapping> {
        account()
    }
    fn sensitive_fields() -> Vec<SensitiveField> {
        secret_note()
    }
    fn decide(payload: &Self::Payload, _events: &[Self::Event]) -> CommandDecision {
        CommandDecision::Accepted {
            events: vec![EventSpec {
                event_type: "NoteAdded".into(),
                payload: json!({"account_id": payload.account_id, "note": payload.note}),
            }],
        }
    }
}

/// Not sensitive, and appends a plain event.
struct Deposit;

impl CommandType for Deposit {
    type Payload = AmountPayload;
    type Event = Anything;
    const NAME: &'static str = "Deposit";
    fn tag_mappings() -> Vec<TagMapping> {
        account()
    }
    fn decide(payload: &Self::Payload, _events: &[Self::Event]) -> CommandDecision {
        CommandDecision::Accepted {
            events: vec![EventSpec {
                event_type: "Deposited".into(),
                payload: json!({"account_id": payload.account_id, "amount": payload.amount}),
            }],
        }
    }
}

/// Not sensitive, and appends a sensitive event.
struct Welcome;

impl CommandType for Welcome {
    type Payload = AmountPayload;
    type Event = Anything;
    const NAME: &'static str = "Welcome";
    fn tag_mappings() -> Vec<TagMapping> {
        account()
    }
    fn decide(payload: &Self::Payload, _events: &[Self::Event]) -> CommandDecision {
        CommandDecision::Accepted {
            events: vec![EventSpec {
                event_type: "NoteAdded".into(),
                payload: json!({"account_id": payload.account_id, "note": "welcome"}),
            }],
        }
    }
}

// --- a decide() that panics ---

/// Its decide() panics, as one unwrapping what isn't there does.
struct Explode;

impl CommandType for Explode {
    type Payload = AmountPayload;
    type Event = Anything;
    const NAME: &'static str = "Explode";
    fn tag_mappings() -> Vec<TagMapping> {
        account()
    }
    fn decide(payload: &Self::Payload, _events: &[Self::Event]) -> CommandDecision {
        panic!("decide() found no balance for {}", payload.account_id)
    }
}

// --- harness ---

fn runtime() -> &'static tokio::runtime::Runtime {
    static RUNTIME: std::sync::OnceLock<tokio::runtime::Runtime> = std::sync::OnceLock::new();
    RUNTIME.get_or_init(|| tokio::runtime::Runtime::new().unwrap())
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

fn master_key() -> KeyService {
    KeyService::new(skilj_core::encryption::InMemoryKeyProvider::from_bytes(
        [7; 32],
    ))
}

const RIGHT_KEY: [u8; 32] = [11; 32];
const WRONG_KEY: [u8; 32] = [12; 32];
const ROTATED_KEY: [u8; 32] = [13; 32];

static TEST_DB: tokio::sync::OnceCell<Option<(String, Pool)>> = tokio::sync::OnceCell::const_new();

async fn test_db() -> Option<(String, Pool)> {
    TEST_DB
        .get_or_init(|| async {
            let database_url = skilj_test_support::database_url("skilj_mcp").await?;
            let pool = match db::connect(&database_url).await {
                Ok(pool) => pool,
                Err(e) => {
                    eprintln!("skipping: connecting to the test database failed: {e}");
                    return None;
                }
            };
            db::migrate(&pool)
                .await
                .expect("a migration failing is the code under test failing, never a skip");
            Some((database_url, pool))
        })
        .await
        .clone()
}

/// A fresh bounded context, and the subject of a role with Admin on it.
async fn bounded_context(pool: &Pool, prefix: &str) -> (String, String) {
    let subject = format!("subject_{}", generate_token_id());
    let role = Role {
        identity_subject_key: None,
        id: generate_token_id(),
        external_subject: subject.clone(),
        name: "Reconciliation Role".to_string(),
        superadmin: false,
        status: RoleStatus::Active,
        created_at: now(),
        revoked_at: None,
    };
    db::insert_role(pool, &role).await.unwrap();
    let name = format!("{prefix}_{}", generate_token_id());
    let bc = BoundedContext {
        name: name.clone(),
        status: BoundedContextStatus::Active,
        created_at: now(),
        created_by: ContextCreator::SystemCreator,
        template: None,
    };
    db::insert_bounded_context(pool, &bc).await.unwrap();
    db::insert_role_access_mapping(
        pool,
        &RoleAccessMapping {
            role,
            bounded_context: bc,
            level: AccessLevel::Admin,
            can_read_sensitive: false,
            scope: None,
            capabilities: Default::default(),
            delegable: Default::default(),
            status: RoleStatus::Active,
            created_at: now(),
            revoked_at: None,
        },
    )
    .await
    .unwrap();
    (name, subject)
}

async fn submit(skilj: &Skilj, pool: &Pool, bc: &str, name: &str, payload: Value) -> String {
    let command_type = db::get_command_type(pool, bc, name).await.unwrap().unwrap();
    let outcome = db::decide_and_submit_command(
        pool,
        &*skilj.command_dispatcher(),
        &*skilj.projection_dispatcher(),
        &*skilj.snapshot_dispatcher(),
        &EventBroadcaster::new(16),
        &EventCache::new(100),
        &command_type,
        &payload.to_string(),
        "client",
        None,
        None,
        Some(&master_key()),
        now(),
        None,
        None,
    )
    .await
    .unwrap();
    format!("{outcome:?}")
}

/// One MCP client of `run_with`, which `run` drives: its requests are
/// answered by a server configured with `register` and `configure`.
type Configure = Box<
    dyn Fn(&skilj::dev::Setup, SkiljBuilder) -> Result<SkiljBuilder, Box<dyn std::error::Error>>
        + Send
        + Sync,
>;

/// Calls each of `calls` - a tool and its arguments - on a server for
/// `database_url` with `register` and `configure`, and answers each call's
/// `structuredContent` and whether it is an error, with every line the
/// server wrote. A JSON-RPC error answer is `{"protocol_error": <error>}`
/// and an error.
async fn serve(
    database_url: &str,
    register: impl Fn(SkiljBuilder) -> SkiljBuilder + Send + Sync + 'static,
    configure: Configure,
    calls: Vec<(&str, Value)>,
) -> (Vec<(Value, bool)>, String) {
    let (client, server) = tokio::io::duplex(1 << 20);
    let (server_read, server_write) = tokio::io::split(server);
    let (client_read, mut client_write) = tokio::io::split(client);
    let vars: std::collections::HashMap<&str, String> =
        [("DATABASE_URL", database_url.to_string())].into();
    let mut err = Vec::new();
    let server = skilj::mcp::run_with(
        Vec::<String>::new(),
        |name| vars.get(name).map(std::ffi::OsString::from),
        &[],
        register,
        configure,
        BufReader::new(server_read),
        server_write,
        &mut err,
    );
    let client = async move {
        let mut lines = BufReader::new(client_read).lines();
        let mut transcript = String::new();
        let mut results = Vec::new();
        for (id, (name, arguments)) in calls.into_iter().enumerate() {
            let request = json!({"jsonrpc": "2.0", "id": id, "method": "tools/call",
                                 "params": {"name": name, "arguments": arguments}});
            client_write
                .write_all(format!("{request}\n").as_bytes())
                .await
                .unwrap();
            let line = lines.next_line().await.unwrap().expect("an answer");
            transcript.push_str(&line);
            let answer: Value = serde_json::from_str(&line).unwrap();
            if answer.get("error").is_some() {
                results.push((json!({ "protocol_error": answer["error"] }), true));
                continue;
            }
            let result = &answer["result"];
            assert!(result.is_object(), "{answer}");
            results.push((
                result["structuredContent"].clone(),
                result["isError"].as_bool().unwrap(),
            ));
        }
        client_write.shutdown().await.unwrap();
        (results, transcript)
    };
    let (status, outcome) = tokio::join!(server, client);
    assert_eq!(status, 0, "{}", String::from_utf8_lossy(&err));
    outcome
}

fn sequences(events: &Value) -> Vec<i64> {
    events
        .as_array()
        .unwrap_or_else(|| panic!("no events: {events}"))
        .iter()
        .map(|e| e["sequence"].as_i64().unwrap())
        .collect()
}

/// The blind index key cases (OP-4, OP-9, OP-10, OP-11): only a configured
/// key matching the stored fingerprint derives a stored blind tag, also
/// after a rotation; a tag with nothing stored is derived with the key.
#[test]
fn a_blind_tag_is_derived_only_with_a_key_matching_the_stored_one() {
    runtime().block_on(async {
        let Some((database_url, pool)) = test_db().await else {
            return;
        };
        let (bc, subject) = bounded_context(&pool, "mcp_blind").await;
        let (skilj, _) = Skilj::builder(database_url.clone())
            .pool_options(skilj_core::db::PgPoolOptions::new().max_connections(4))
            .reconciliation_role(&subject)
            .bounded_context(&bc)
            .event_type::<EmailClaimed>()
            .command_type::<ClaimEmail>()
            .command_type::<CheckHandle>()
            .blind_tag::<UniqueEmail>()
            .blind_index_key(BlindIndexKey::from_bytes(RIGHT_KEY))
            .build()
            .await
            .unwrap();
        let claim = |customer: &str, email: &str| json!({"customer_id": customer, "email": email});
        submit(
            &skilj,
            &pool,
            &bc,
            "ClaimEmail",
            claim("c1", "taken@example.test"),
        )
        .await;
        submit(
            &skilj,
            &pool,
            &bc,
            "ClaimEmail",
            claim("c2", "other@example.test"),
        )
        .await;
        let taken = db::list_events_for_bounded_context(&pool, &bc)
            .await
            .unwrap()[0]
            .sequence;

        let register = {
            let bc = bc.clone();
            move |builder: SkiljBuilder| {
                builder
                    .bounded_context(&bc)
                    .event_type::<EmailClaimed>()
                    .command_type::<ClaimEmail>()
                    .command_type::<CheckHandleNow>()
                    .blind_tag::<UniqueEmail>()
                    .blind_tag::<UniqueHandle>()
            }
        };
        let with_key = |key: Option<[u8; 32]>, previous: Vec<[u8; 32]>| -> Configure {
            Box::new(move |_setup, builder| {
                let builder = builder.previous_blind_index_keys(
                    previous
                        .iter()
                        .map(|bytes| BlindIndexKey::from_bytes(*bytes)),
                );
                Ok(match key {
                    Some(bytes) => builder.blind_index_key(BlindIndexKey::from_bytes(bytes)),
                    None => builder,
                })
            })
        };
        let history = json!({"bounded_context": bc, "command_type": "ClaimEmail",
                             "payload": claim("c3", "Taken@Example.test")});
        let handle = json!({"bounded_context": bc, "command_type": "CheckHandle",
                            "payload": {"customer_id": "c3", "handle": "someone"}});
        let calls = || {
            vec![
                ("command_history", history.clone()),
                ("replay_command", history.clone()),
                ("command_history", handle.clone()),
            ]
        };

        // The right key: exactly the claim of that address; replay decides.
        let (right, _) = serve(
            &database_url,
            register.clone(),
            with_key(Some(RIGHT_KEY), vec![]),
            calls(),
        )
        .await;
        assert!(!right[0].1, "{}", right[0].0);
        assert_eq!(right[0].0["exact"], true, "{}", right[0].0);
        assert_eq!(right[0].0["query_source"], "registered consistency_query()");
        assert_eq!(sequences(&right[0].0["events"]), [taken]);
        assert_eq!(right[1].0["replayed"], true, "{}", right[1].0);
        assert_eq!(right[1].0["outcome"], "rejected");
        assert_eq!(right[1].0["kind"], "email_taken");
        // A blind tag nothing has stored is derived with the key.
        assert_eq!(right[2].0["exact"], true, "{}", right[2].0);
        assert_eq!(right[2].0["count"], 0);

        // Another key, and no key: flagged, and not replayed.
        for (configure, reason) in [
            (with_key(Some(WRONG_KEY), vec![]), "doesn't match"),
            (with_key(None, vec![]), "no key"),
        ] {
            let (results, _) = serve(&database_url, register.clone(), configure, calls()).await;
            let history = &results[0].0;
            assert!(!results[0].1, "{history}");
            assert_eq!(history["exact"], false, "{history}");
            assert_eq!(history["underivable_tags"][0]["key"], "email");
            assert!(
                history["underivable_tags"][0]["reason"]
                    .as_str()
                    .unwrap()
                    .contains(reason),
                "{history}"
            );
            assert_eq!(results[1].0["replayed"], false, "{}", results[1].0);
            assert_eq!(results[1].0["history"]["exact"], false);
            if reason == "no key" {
                // Nothing stored, and still no key to derive with.
                assert_eq!(results[2].0["exact"], false, "{}", results[2].0);
                assert_eq!(results[2].0["underivable_tags"][0]["key"], "handle");
            }
        }

        // After a rotation, before startup rewrapped the stored tags: the
        // previous key derives the stored generation's tags.
        let (rotated, _) = serve(
            &database_url,
            register.clone(),
            with_key(Some(ROTATED_KEY), vec![RIGHT_KEY]),
            calls(),
        )
        .await;
        assert_eq!(rotated[0].0["exact"], true, "{}", rotated[0].0);
        assert_eq!(sequences(&rotated[0].0["events"]), [taken]);
        assert_eq!(rotated[1].0["outcome"], "rejected", "{}", rotated[1].0);

        // A stored tag without a recorded fingerprint: the key can't be
        // shown to be the one it was stored with.
        sqlx::query(sqlx::AssertSqlSafe(format!(
            "UPDATE \"bc_{bc}\".blind_tags SET key_fingerprint = NULL"
        )))
        .execute(&pool)
        .await
        .unwrap();
        let (unrecorded, _) = serve(
            &database_url,
            register,
            with_key(Some(RIGHT_KEY), vec![]),
            calls(),
        )
        .await;
        assert_eq!(unrecorded[0].0["exact"], false, "{}", unrecorded[0].0);
        assert!(unrecorded[0].0["underivable_tags"][0]["reason"]
            .as_str()
            .unwrap()
            .contains("no key fingerprint"));
        assert_eq!(unrecorded[1].0["replayed"], false);
        skilj.shutdown(std::time::Duration::from_secs(10)).await;
    });
}

/// Replay never decides on decrypted data (brief Q3, OP-3): refused for a
/// sensitive command type and for a history with a sensitive event, and an
/// accepted decision whose events carry a sensitive field is answered
/// without them. The history is shown redacted throughout.
#[test]
fn replay_is_refused_where_sensitive_fields_would_be_decrypted() {
    runtime().block_on(async {
        let Some((database_url, pool)) = test_db().await else {
            return;
        };
        let (bc, subject) = bounded_context(&pool, "mcp_sensitive").await;
        let register = {
            let bc = bc.clone();
            move |builder: SkiljBuilder| {
                builder
                    .bounded_context(&bc)
                    .event_type::<NoteAdded>()
                    .event_type::<Deposited>()
                    .command_type::<AddNote>()
                    .command_type::<Deposit>()
                    .command_type::<Welcome>()
            }
        };
        let (skilj, _) = register(
            Skilj::builder(database_url.clone())
                .pool_options(skilj_core::db::PgPoolOptions::new().max_connections(4))
                .reconciliation_role(&subject),
        )
        .key_service(master_key())
        .build()
        .await
        .unwrap();
        let secret = "the-plaintext-of-a-secret-note";
        submit(
            &skilj,
            &pool,
            &bc,
            "AddNote",
            json!({"account_id": "noted", "note": secret}),
        )
        .await;
        submit(
            &skilj,
            &pool,
            &bc,
            "Deposit",
            json!({"account_id": "plain", "amount": 5}),
        )
        .await;
        let before = db::list_events_for_bounded_context(&pool, &bc)
            .await
            .unwrap()
            .len();

        let call = |command: &str, payload: Value| {
            json!({"bounded_context": bc, "command_type": command, "payload": payload})
        };
        let (results, transcript) = serve(
            &database_url,
            register,
            // The application's configure gives it a key provider; the MCP
            // server never uses it.
            Box::new(|_setup, builder| Ok(builder.key_service(master_key()))),
            vec![
                (
                    "replay_command",
                    call("AddNote", json!({"account_id": "plain", "note": "x"})),
                ),
                (
                    "replay_command",
                    call("Deposit", json!({"account_id": "noted", "amount": 1})),
                ),
                (
                    "replay_command",
                    call("Welcome", json!({"account_id": "fresh", "amount": 1})),
                ),
                (
                    "replay_command",
                    call("Deposit", json!({"account_id": "plain", "amount": 1})),
                ),
                (
                    "command_history",
                    call("Deposit", json!({"account_id": "noted", "amount": 1})),
                ),
            ],
        )
        .await;
        let sensitive_command = &results[0].0;
        assert_eq!(sensitive_command["replayed"], false, "{sensitive_command}");
        assert!(sensitive_command["reason"]
            .as_str()
            .unwrap()
            .contains("never decrypted"));
        assert_eq!(
            sensitive_command["sensitive_fields"][0]["command_type"],
            "AddNote"
        );
        let sensitive_history = &results[1].0;
        assert_eq!(sensitive_history["replayed"], false, "{sensitive_history}");
        assert_eq!(
            sensitive_history["sensitive_fields"][0]["event_type"],
            "NoteAdded"
        );
        assert_eq!(
            sensitive_history["history"]["events"][0]["payload"]["note"],
            "[redacted: sensitive]"
        );
        let sensitive_events = &results[2].0;
        assert_eq!(sensitive_events["replayed"], true, "{sensitive_events}");
        assert_eq!(sensitive_events["outcome"], "accepted");
        assert_eq!(sensitive_events["events"], Value::Null);
        assert!(sensitive_events["note"]
            .as_str()
            .unwrap()
            .contains("sensitive"));
        let plain = &results[3].0;
        assert_eq!(plain["outcome"], "accepted", "{plain}");
        assert_eq!(plain["events"][0]["event_type"], "Deposited");
        let history = &results[4].0;
        assert_eq!(history["count"], 1, "{history}");
        assert_eq!(
            history["events"][0]["payload"]["note"],
            "[redacted: sensitive]"
        );
        assert!(!transcript.contains(secret));

        // Nothing was written.
        assert_eq!(
            db::list_events_for_bounded_context(&pool, &bc)
                .await
                .unwrap()
                .len(),
            before
        );
        skilj.shutdown(std::time::Duration::from_secs(10)).await;
    });
}

/// A bounded context with `Deposited`, `Deposit` and `Explode` stored, and
/// three deposits to account `a`: its name, the deposits' sequences in
/// order, the register for an MCP server, and the `Skilj` that stored them.
async fn deposits(
    database_url: &str,
    pool: &Pool,
    prefix: &str,
) -> (
    String,
    Vec<i64>,
    impl Fn(SkiljBuilder) -> SkiljBuilder + Send + Sync + Clone + 'static,
    Skilj,
) {
    let (bc, subject) = bounded_context(pool, prefix).await;
    let register = {
        let bc = bc.clone();
        move |builder: SkiljBuilder| {
            builder
                .bounded_context(&bc)
                .event_type::<Deposited>()
                .command_type::<Deposit>()
                .command_type::<Explode>()
        }
    };
    let (skilj, _) = register(
        Skilj::builder(database_url.to_string())
            .pool_options(skilj_core::db::PgPoolOptions::new().max_connections(4))
            .reconciliation_role(&subject),
    )
    .build()
    .await
    .unwrap();
    for amount in [1, 2, 3] {
        submit(
            &skilj,
            pool,
            &bc,
            "Deposit",
            json!({"account_id": "a", "amount": amount}),
        )
        .await;
    }
    let mut sequences: Vec<i64> = db::list_events_for_bounded_context(pool, &bc)
        .await
        .unwrap()
        .iter()
        .map(|e| e.sequence)
        .collect();
    sequences.sort();
    (bc, sequences, register, skilj)
}

/// CODE-1: a decide() that panics during replay_command answers an error
/// result with the panic's text, and the server answers the calls after it.
#[test]
fn a_decide_that_panics_answers_an_error_result_and_serving_goes_on() {
    runtime().block_on(async {
        let Some((database_url, pool)) = test_db().await else {
            return;
        };
        let (bc, _, register, skilj) = deposits(&database_url, &pool, "mcp_panic").await;
        let call = |command: &str| {
            json!({"bounded_context": bc, "command_type": command,
                   "payload": {"account_id": "a", "amount": 1}})
        };
        let (results, _) = serve(
            &database_url,
            register,
            Box::new(|_setup, builder| Ok(builder)),
            vec![
                ("replay_command", call("Explode")),
                ("replay_command", call("Deposit")),
                ("replay_command", call("Explode")),
                ("command_history", call("Explode")),
            ],
        )
        .await;
        let (panicked, is_error) = &results[0];
        assert!(is_error, "{panicked}");
        assert_eq!(
            panicked["error"],
            "replay_command panicked: decide() found no balance for a"
        );
        let (accepted, is_error) = &results[1];
        assert!(!is_error, "{accepted}");
        assert_eq!(accepted["outcome"], "accepted");
        assert!(results[2].1, "{}", results[2].0);
        let (history, is_error) = &results[3];
        assert!(!is_error, "{history}");
        assert_eq!(history["total"], 3, "{history}");
        skilj.shutdown(std::time::Duration::from_secs(10)).await;
    });
}

/// CODE-4: the in-process command_history shows the newest `limit` of the
/// matching events (50 when left out), with how many match and whether
/// some are left out; a limit out of range is refused like read_events'.
#[test]
fn the_in_process_command_history_shows_the_newest_limit_of_the_history() {
    runtime().block_on(async {
        let Some((database_url, pool)) = test_db().await else {
            return;
        };
        let (bc, deposited, register, skilj) = deposits(&database_url, &pool, "mcp_limit").await;
        let history = |limit: Value| {
            let mut arguments = json!({"bounded_context": bc, "command_type": "Deposit",
                                       "payload": {"account_id": "a", "amount": 1}});
            if !limit.is_null() {
                arguments["limit"] = limit;
            }
            ("command_history", arguments)
        };
        let (results, _) = serve(
            &database_url,
            register,
            Box::new(|_setup, builder| Ok(builder)),
            vec![
                history(json!(2)),
                history(Value::Null),
                history(json!(0)),
                history(json!(201)),
                history(json!(200)),
            ],
        )
        .await;
        let limited = &results[0].0;
        assert!(!results[0].1, "{limited}");
        assert_eq!(limited["count"], 2, "{limited}");
        assert_eq!(limited["total"], 3);
        assert_eq!(limited["truncated"], true);
        assert_eq!(sequences(&limited["events"]), [deposited[2], deposited[1]]);
        let whole = &results[1].0;
        assert_eq!(whole["count"], 3, "{whole}");
        assert_eq!(whole["total"], 3);
        assert_eq!(whole["truncated"], false);
        for refused in &results[2..4] {
            assert!(refused.1);
            assert_eq!(refused.0["protocol_error"]["code"], -32602, "{}", refused.0);
            assert!(refused.0["protocol_error"]["message"]
                .as_str()
                .unwrap()
                .contains("limit is an integer from 1 to 200"));
        }
        assert_eq!(results[4].0["count"], 3, "{}", results[4].0);
        skilj.shutdown(std::time::Duration::from_secs(10)).await;
    });
}
