//! A worked example of an AI agent issuing commands (issue #230): who did
//! what (provenance), and a person approving what the agent proposes. The
//! guide for an application author's agent is
//! `skilj/agent-guides/skilj-agents/SKILL.md`; the page for people is
//! docs/ai-agents.md.
//!
//! The domain is a support bot refunding orders. A person pays an order
//! (`PayOrder`, not a tool). The bot, a Role of its own (JWT subject
//! `support-bot`) with a write grant, notes an order (`NoteOrder`, a tool
//! with no approval) and proposes refunds (`RefundOrder`, a tool that
//! requires approval; `UrgentRefund`, the same with a one-hour deadline).
//! A person with an Admin grant approves or rejects the proposals over
//! GraphQL, and can take an approved refund back (`RetractRefund`, a
//! correction command emitting a retraction, docs/architecture.md §235).
//!
//! - **Provenance.** skilj stamps the credential's id - here the bot's Role
//!   id - as `client_id` on every command, event and proposal; an approved
//!   proposal's command and events carry the proposer's, and the approver
//!   is the proposal's `decidedByRoleId`. Over GraphQL and REST the bot can
//!   also supply a `correlationId` (its run) and a `causationId` (its tool
//!   call); over MCP it can supply neither.
//! - **Propose, then approve.** A proposal answers `pending_approval` with
//!   a proposal id; a retry with the same idempotency key answers the same
//!   id while the proposal is open, and the approved outcome afterwards.
//!   The bot can't list or withdraw its proposals (both need an Admin
//!   grant), so it learns the outcome from `RefundStatus`, a projection
//!   keyed by the refund id it chose.
//!
//! The tests share one fixture per test binary (`refunds()`): one database,
//! one bounded context, one `Skilj`, and the two Roles. Every order and
//! refund id is unique per test.
#![expect(
    clippy::unwrap_used,
    reason = "integration test helpers; allow-unwrap-in-tests skips only #[test] fns and #[cfg(test)] modules"
)]

mod support;

use axum::body::Body;
use axum::http::{Request, StatusCode};
use http_body_util::BodyExt;
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use skilj::retraction::{
    claim_query, retract, standing, Retractable, RetractionGround, RETRACTED_EVENT_TYPE,
};
use skilj::{CommandType, EventType, IdpConfig, Projection, SigningAlgorithm, Skilj};
use skilj_core::access_control::{AccessLevel, Role, RoleAccessMapping, RoleStatus};
use skilj_core::approvals::ProposalDecision;
use skilj_core::bootstrap::ContextCreator;
use skilj_core::db::{self, Pool};
use skilj_core::event_store::{BoundedContext, BoundedContextStatus, Event};
use skilj_core::plugin::BoundedContextEvent;
use skilj_core::shared::{
    generate_token_id, CommandDecision, EventSpec, QueryItemMapping, TagMapping,
};
use support::{runtime, serve_jwks, sign_jwt, test_now, TEST_AUDIENCE, TEST_ISSUER};
use tower::ServiceExt;

const BOUNDED_CONTEXT: &str = "skilj_demo_refunds";
/// The bounded context's Postgres schema (`db::schema_ident`), for the one
/// direct `UPDATE` the expiry test makes.
const SCHEMA: &str = "\"bc_skilj_demo_refunds\"";
/// The agent endpoint's public URL: the bot's JWT carries it as `aud`
/// next to GraphQL's audience.
const ENDPOINT: &str = "http://localhost:8080/v1/mcp";
const BOT_SUBJECT: &str = "support-bot";
const APPROVER_SUBJECT: &str = "approver-ana";

// --- the domain ---

fn order() -> TagMapping {
    TagMapping::new("order", "order_id")
}

fn refund() -> TagMapping {
    TagMapping::new("refund", "refund_id")
}

#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema)]
struct Payment {
    order_id: String,
    amount: i64,
}

/// A refund of part or all of what was paid for an order. `refund_id` is
/// chosen by the caller, so it can look the refund up afterwards.
#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema)]
struct Refund {
    refund_id: String,
    order_id: String,
    amount: i64,
}

#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema)]
struct Note {
    order_id: String,
    note: String,
}

#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema)]
struct RefundCorrection {
    refund_id: String,
    reason: String,
}

struct OrderPaid;

impl EventType for OrderPaid {
    type Payload = Payment;
    const NAME: &'static str = "OrderPaid";
    const BOUNDED_CONTEXT: &'static str = BOUNDED_CONTEXT;
    fn tag_mappings() -> Vec<TagMapping> {
        vec![order()]
    }
}

struct OrderRefunded;

impl EventType for OrderRefunded {
    type Payload = Refund;
    const NAME: &'static str = "OrderRefunded";
    const BOUNDED_CONTEXT: &'static str = BOUNDED_CONTEXT;
    fn tag_mappings() -> Vec<TagMapping> {
        vec![order(), refund()]
    }
}

struct OrderNoted;

impl EventType for OrderNoted {
    type Payload = Note;
    const NAME: &'static str = "OrderNoted";
    const BOUNDED_CONTEXT: &'static str = BOUNDED_CONTEXT;
    fn tag_mappings() -> Vec<TagMapping> {
        vec![order()]
    }
}

enum OrderEvent {
    Paid(Payment),
    Refunded(Refund),
    Noted,
}

impl BoundedContextEvent for OrderEvent {
    fn try_from_event(event: &Event) -> Option<Result<Self, serde_json::Error>> {
        let payload = &event.payload;
        match event.event_type.name.as_str() {
            "OrderPaid" => Some(serde_json::from_str(payload).map(OrderEvent::Paid)),
            "OrderRefunded" => Some(serde_json::from_str(payload).map(OrderEvent::Refunded)),
            "OrderNoted" => Some(Ok(OrderEvent::Noted)),
            _ => None,
        }
    }
}

fn spec(event_type: &str, payload: &impl Serialize) -> EventSpec {
    EventSpec {
        event_type: event_type.into(),
        payload: serde_json::to_value(payload).unwrap(),
    }
}

/// People only: no `agent_callable`.
struct PayOrder;

impl CommandType for PayOrder {
    type Payload = Payment;
    type Event = OrderEvent;
    const NAME: &'static str = "PayOrder";
    const BOUNDED_CONTEXT: &'static str = BOUNDED_CONTEXT;
    fn tag_mappings() -> Vec<TagMapping> {
        vec![order()]
    }
    fn consistency_query() -> Vec<QueryItemMapping> {
        vec![QueryItemMapping::nothing()]
    }
    fn decide(payload: &Payment, _: &[OrderEvent]) -> CommandDecision {
        CommandDecision::Accepted {
            events: vec![spec("OrderPaid", payload)],
        }
    }
}

const REFUND_DESCRIPTION: &str = "Refunds part or all of what was paid for an order. A person \
     approves every refund first; choose a new refund_id and keep it to follow the refund.";

/// What was paid for the order minus the refunds still standing, decided at
/// approval time: a refund approved after another may no longer fit.
fn decide_refund(payload: &Refund, events: &[Retractable<OrderEvent>]) -> CommandDecision {
    let mut left = 0;
    for event in standing(events) {
        match event.event {
            OrderEvent::Paid(paid) => left += paid.amount,
            OrderEvent::Refunded(refunded) => left -= refunded.amount,
            OrderEvent::Noted => {}
        }
    }
    if payload.amount > left {
        return CommandDecision::Rejected {
            reason: format!(
                "order {} has {left} left to refund, not {}",
                payload.order_id, payload.amount
            ),
            kind: "exceeds_paid".into(),
        };
    }
    CommandDecision::Accepted {
        events: vec![spec("OrderRefunded", payload)],
    }
}

/// An agent tool that needs a person's approval.
struct RefundOrder;

impl CommandType for RefundOrder {
    type Payload = Refund;
    type Event = Retractable<OrderEvent>;
    const NAME: &'static str = "RefundOrder";
    const BOUNDED_CONTEXT: &'static str = BOUNDED_CONTEXT;
    fn tag_mappings() -> Vec<TagMapping> {
        vec![order(), refund()]
    }
    fn consistency_query() -> Vec<QueryItemMapping> {
        claim_query(&["OrderPaid", "OrderRefunded"], order())
    }
    fn requires_approval() -> bool {
        true
    }
    fn agent_callable() -> bool {
        true
    }
    fn description() -> Option<&'static str> {
        Some(REFUND_DESCRIPTION)
    }
    fn rejection_kinds() -> &'static [&'static str] {
        &["exceeds_paid"]
    }
    fn decide(payload: &Refund, events: &[Self::Event]) -> CommandDecision {
        decide_refund(payload, events)
    }
}

/// `RefundOrder` with an approval deadline. Only the expiry test uses it, so
/// no other test's proposal can expire.
struct UrgentRefund;

impl CommandType for UrgentRefund {
    type Payload = Refund;
    type Event = Retractable<OrderEvent>;
    const NAME: &'static str = "UrgentRefund";
    const BOUNDED_CONTEXT: &'static str = BOUNDED_CONTEXT;
    fn tag_mappings() -> Vec<TagMapping> {
        vec![order(), refund()]
    }
    fn consistency_query() -> Vec<QueryItemMapping> {
        claim_query(&["OrderPaid", "OrderRefunded"], order())
    }
    fn requires_approval() -> bool {
        true
    }
    fn approval_deadline_seconds() -> Option<i64> {
        Some(3600)
    }
    fn agent_callable() -> bool {
        true
    }
    fn description() -> Option<&'static str> {
        Some("Refunds an order; a person must approve it within the hour.")
    }
    fn rejection_kinds() -> &'static [&'static str] {
        &["exceeds_paid"]
    }
    fn decide(payload: &Refund, events: &[Self::Event]) -> CommandDecision {
        decide_refund(payload, events)
    }
}

/// An agent tool without approval.
struct NoteOrder;

impl CommandType for NoteOrder {
    type Payload = Note;
    type Event = OrderEvent;
    const NAME: &'static str = "NoteOrder";
    const BOUNDED_CONTEXT: &'static str = BOUNDED_CONTEXT;
    fn tag_mappings() -> Vec<TagMapping> {
        vec![order()]
    }
    fn consistency_query() -> Vec<QueryItemMapping> {
        vec![QueryItemMapping::nothing()]
    }
    fn agent_callable() -> bool {
        true
    }
    fn description() -> Option<&'static str> {
        Some("Adds a note to an order.")
    }
    fn decide(payload: &Note, _: &[OrderEvent]) -> CommandDecision {
        CommandDecision::Accepted {
            events: vec![spec("OrderNoted", payload)],
        }
    }
}

/// People only: takes an approved refund back with a retraction.
struct RetractRefund;

impl CommandType for RetractRefund {
    type Payload = RefundCorrection;
    type Event = Retractable<OrderEvent>;
    const NAME: &'static str = "RetractRefund";
    const BOUNDED_CONTEXT: &'static str = BOUNDED_CONTEXT;
    fn tag_mappings() -> Vec<TagMapping> {
        vec![refund()]
    }
    fn consistency_query() -> Vec<QueryItemMapping> {
        claim_query(&["OrderRefunded"], refund())
    }
    fn decide(payload: &RefundCorrection, events: &[Self::Event]) -> CommandDecision {
        let Some(refunded) = standing(events).first().map(|event| event.position) else {
            return CommandDecision::Rejected {
                reason: format!("no standing refund {}", payload.refund_id),
                kind: "no_such_refund".into(),
            };
        };
        CommandDecision::Accepted {
            events: vec![retract(
                refunded,
                RetractionGround::ProcessedWrongly,
                payload.reason.clone(),
            )],
        }
    }
}

#[derive(Debug, Default, Serialize, Deserialize, JsonSchema, PartialEq)]
struct RefundStatusState {
    refunded: bool,
    retracted: bool,
    amount: i64,
    /// The `OrderRefunded` event's sequence, to recognise its retraction.
    position: i64,
}

/// What the agent reads to learn what became of a refund it proposed: a
/// rejected or expired proposal leaves no event, so the default state.
struct RefundStatus;

impl Projection for RefundStatus {
    type State = RefundStatusState;
    type Event = Retractable<OrderEvent>;
    const NAME: &'static str = "RefundStatus";
    const BOUNDED_CONTEXT: &'static str = BOUNDED_CONTEXT;
    fn consumed_event_types() -> Vec<&'static str> {
        vec!["OrderRefunded", RETRACTED_EVENT_TYPE]
    }
    fn sync() -> bool {
        true
    }
    fn keys(event: &Self::Event) -> Vec<String> {
        // A retraction carries the tags of what it retracts, so the same key.
        let (Retractable::Event { tags, .. } | Retractable::Retraction { tags, .. }) = event else {
            return Vec::new();
        };
        tags.iter()
            .filter(|tag| tag.key == "refund")
            .filter_map(|tag| tag.value.clone())
            .collect()
    }
    fn project(state: &mut Self::State, event: &Self::Event, _key: &str) {
        match event {
            Retractable::Event {
                position,
                event: OrderEvent::Refunded(refunded),
                ..
            } => {
                state.refunded = true;
                state.amount = refunded.amount;
                state.position = *position;
            }
            Retractable::Retraction { retraction, .. } if retraction.position == state.position => {
                state.retracted = true;
            }
            _ => {}
        }
    }
}

// --- the shared fixture ---

struct Refunds {
    /// Kept for the rest of the binary: every test uses its routers, and its
    /// background tasks run on the shared runtime.
    _skilj: Skilj,
    pool: Pool,
    graphql: axum::Router,
    agent: axum::Router,
    /// The bot: a Role with a write grant.
    bot: Role,
    bot_jwt: String,
    /// The person approving: a Role with an Admin grant, also the
    /// reconciliation role.
    approver: Role,
    approver_jwt: String,
}

/// One fixture per test binary. `skilj_test_support::database_url` drops
/// and re-creates its database, and a bounded context is inserted once, so
/// the tests can't each set up their own. Every `#[test]` runs on
/// `support::runtime()`, one runtime for the binary, so the pool, the JWKS
/// server and the background tasks made here outlive the test that made
/// them.
static REFUNDS: tokio::sync::OnceCell<Option<Refunds>> = tokio::sync::OnceCell::const_new();

async fn refunds() -> Option<&'static Refunds> {
    REFUNDS.get_or_init(set_up).await.as_ref()
}

async fn role(pool: &Pool, subject: &str, name: &str, level: AccessLevel) -> Role {
    let role = Role {
        identity_subject_key: None,
        id: generate_token_id(),
        external_subject: subject.to_string(),
        name: name.to_string(),
        superadmin: false,
        status: RoleStatus::Active,
        created_at: test_now(),
        revoked_at: None,
    };
    db::insert_role(pool, &role).await.unwrap();
    db::insert_role_access_mapping(
        pool,
        &RoleAccessMapping {
            role: role.clone(),
            bounded_context: db::get_bounded_context(pool, BOUNDED_CONTEXT)
                .await
                .unwrap()
                .unwrap(),
            level,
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
    role
}

async fn set_up() -> Option<Refunds> {
    let database_url = skilj_test_support::database_url("skilj_demo_agent_refunds_test").await?;
    let pool = db::connect(&database_url).await.unwrap();
    db::migrate(&pool).await.unwrap();
    db::insert_bounded_context(
        &pool,
        &BoundedContext {
            name: BOUNDED_CONTEXT.to_string(),
            status: BoundedContextStatus::Active,
            created_at: test_now(),
            created_by: ContextCreator::SystemCreator,
            template: None,
        },
    )
    .await
    .unwrap();
    let approver = role(
        &pool,
        APPROVER_SUBJECT,
        "Refund approver",
        AccessLevel::Admin,
    )
    .await;
    let bot = role(&pool, BOT_SUBJECT, "Support bot", AccessLevel::Write).await;
    let jwks_url = serve_jwks().await;
    let (skilj, _) = Skilj::builder(database_url)
        .reconciliation_role(APPROVER_SUBJECT)
        .identity_provider(IdpConfig::new(
            jwks_url.parse().unwrap(),
            TEST_ISSUER,
            TEST_AUDIENCE,
            SigningAlgorithm::Rs256,
        ))
        .agent_endpoint_url(ENDPOINT)
        .bounded_context(BOUNDED_CONTEXT)
        .retractions()
        .event_type::<OrderPaid>()
        .event_type::<OrderRefunded>()
        .event_type::<OrderNoted>()
        .command_type::<PayOrder>()
        .command_type::<RefundOrder>()
        .command_type::<UrgentRefund>()
        .command_type::<NoteOrder>()
        .command_type::<RetractRefund>()
        .projection::<RefundStatus>()
        .build()
        .await
        .unwrap();
    let graphql = skilj.graphql_router().await.unwrap();
    let agent = skilj.agent_router();
    Some(Refunds {
        _skilj: skilj,
        pool,
        graphql,
        agent,
        bot,
        bot_jwt: sign_jwt(BOT_SUBJECT, &[TEST_AUDIENCE, ENDPOINT]),
        approver,
        approver_jwt: sign_jwt(APPROVER_SUBJECT, &[TEST_AUDIENCE]),
    })
}

/// Held for reading by every GraphQL call, and for writing by the expiry
/// test while it shows a proposal past its deadline still answering a keyed
/// retry: expiry is lazy, and an Admin's `commandProposals`,
/// `approveCommand` or `rejectCommand` in another test would mark every
/// proposal of the bounded context past its deadline expired.
static EXPIRY_SWEEPS: tokio::sync::RwLock<()> = tokio::sync::RwLock::const_new(());

fn unique(prefix: &str) -> String {
    format!("{prefix}-{}", generate_token_id())
}

// --- the surfaces ---

async fn send(router: &axum::Router, uri: &str, jwt: &str, body: Value) -> Value {
    let request = Request::builder()
        .method("POST")
        .uri(uri)
        .header("authorization", format!("Bearer {jwt}"))
        .header("content-type", "application/json")
        .body(Body::from(body.to_string()))
        .unwrap();
    let response = router.clone().oneshot(request).await.unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    let bytes = response.into_body().collect().await.unwrap().to_bytes();
    serde_json::from_slice(&bytes).unwrap()
}

async fn graphql(fixture: &Refunds, jwt: &str, query: &str, variables: Value) -> Value {
    let _sweeps = EXPIRY_SWEEPS.read().await;
    send(
        &fixture.graphql,
        "/graphql",
        jwt,
        json!({ "query": query, "variables": variables }),
    )
    .await
}

/// `data.<field>`, failing on any GraphQL error.
async fn graphql_data(fixture: &Refunds, jwt: &str, query: &str, variables: Value) -> Value {
    let answer = graphql(fixture, jwt, query, variables).await;
    assert!(answer.get("errors").is_none(), "{answer}");
    let data = answer["data"].as_object().unwrap();
    assert_eq!(data.len(), 1, "{answer}");
    data.values().next().unwrap().clone()
}

/// The code of the GraphQL error `query` answers.
async fn graphql_error(fixture: &Refunds, jwt: &str, query: &str, variables: Value) -> String {
    let answer = graphql(fixture, jwt, query, variables).await;
    answer["errors"][0]["extensions"]["code"]
        .as_str()
        .unwrap_or_else(|| panic!("expected an error: {answer}"))
        .to_string()
}

const SUBMIT: &str = "mutation($bc: String!, $name: String!, $payload: String!, \
     $key: String, $correlation: String, $causation: String) { \
     submitCommand(boundedContext: $bc, commandTypeName: $name, payload: $payload, \
         idempotencyKey: $key, correlationId: $correlation, causationId: $causation) { \
     accepted pendingApproval proposalId correlationId rejectionKind triggeredEventSequences } }";

async fn submit(
    fixture: &Refunds,
    jwt: &str,
    command: &str,
    payload: Value,
    extra: Value,
) -> Value {
    let mut variables = json!({
        "bc": BOUNDED_CONTEXT,
        "name": command,
        "payload": payload.to_string(),
    });
    variables
        .as_object_mut()
        .unwrap()
        .extend(extra.as_object().unwrap().clone());
    graphql_data(fixture, jwt, SUBMIT, variables).await
}

async fn pay(fixture: &Refunds, order_id: &str, amount: i64) {
    let paid = submit(
        fixture,
        &fixture.approver_jwt,
        "PayOrder",
        json!({ "order_id": order_id, "amount": amount }),
        json!({}),
    )
    .await;
    assert_eq!(paid["accepted"], true, "{paid}");
}

const PROPOSAL_FIELDS: &str = "id status proposedBy decidedByRoleId rejectionReason \
     rejectionKind commandId";

async fn approve(fixture: &Refunds, proposal_id: &str) -> Value {
    graphql_data(
        fixture,
        &fixture.approver_jwt,
        &format!(
            "mutation($bc: String!, $id: ID!) {{ approveCommand(boundedContext: $bc, \
             proposalId: $id) {{ accepted rejectionKind triggeredEventSequences \
             proposal {{ {PROPOSAL_FIELDS} }} }} }}"
        ),
        json!({ "bc": BOUNDED_CONTEXT, "id": proposal_id }),
    )
    .await
}

fn reject_mutation() -> String {
    format!(
        "mutation($bc: String!, $id: ID!, $reason: String) {{ rejectCommand(boundedContext: $bc, \
         proposalId: $id, reason: $reason) {{ accepted rejectionKind \
         proposal {{ {PROPOSAL_FIELDS} }} }} }}"
    )
}

fn proposals_query() -> String {
    format!(
        "query($bc: String!) {{ commandProposals(boundedContext: $bc) {{ {PROPOSAL_FIELDS} }} }}"
    )
}

/// The proposal `id` as an Admin's `commandProposals` lists it.
async fn listed_proposal(fixture: &Refunds, id: &str) -> Value {
    let mut after: Option<String> = None;
    loop {
        let page = graphql_data(
            fixture,
            &fixture.approver_jwt,
            &format!(
                "query($bc: String!, $after: String) {{ commandProposals(boundedContext: $bc, \
                 after: $after) {{ {PROPOSAL_FIELDS} cursor }} }}"
            ),
            json!({ "bc": BOUNDED_CONTEXT, "after": after }),
        )
        .await;
        let page = page.as_array().unwrap();
        if let Some(found) = page.iter().find(|p| p["id"] == id) {
            return found.clone();
        }
        let Some(last) = page.last() else {
            panic!("no proposal {id}");
        };
        after = Some(last["cursor"].as_str().unwrap().to_string());
    }
}

/// The bot's view of a refund: `RefundStatus`, read over GraphQL with its
/// write grant.
async fn refund_status(fixture: &Refunds, refund_id: &str) -> Value {
    graphql_data(
        fixture,
        &fixture.bot_jwt,
        "query($bc: String!, $key: String) { projection(boundedContext: $bc, \
         name: \"RefundStatus\", key: $key) { \
         ... on skilj_demo_refunds_RefundStatus { refunded retracted amount } } }",
        json!({ "bc": BOUNDED_CONTEXT, "key": refund_id }),
    )
    .await
}

/// What the bot's MCP `tools/call` of `command` answers: the result's
/// `structuredContent`.
async fn call_tool(fixture: &Refunds, command: &str, arguments: Value) -> Value {
    let answer = send(
        &fixture.agent,
        "/v1/mcp",
        &fixture.bot_jwt,
        json!({
            "jsonrpc": "2.0", "id": 1, "method": "tools/call",
            "params": { "name": format!("{BOUNDED_CONTEXT}-{command}"), "arguments": arguments },
        }),
    )
    .await;
    answer["result"]["structuredContent"].clone()
}

async fn propose_over_mcp(
    fixture: &Refunds,
    command: &str,
    refund: &Value,
    key: &str,
) -> (Value, String) {
    let answer = call_tool(
        fixture,
        command,
        json!({ "payload": refund, "idempotency_key": key }),
    )
    .await;
    assert_eq!(answer["outcome"], "pending_approval", "{answer}");
    let id = answer["proposal_id"].as_str().unwrap().to_string();
    (answer, id)
}

fn refund_payload(refund_id: &str, order_id: &str, amount: i64) -> Value {
    json!({ "refund_id": refund_id, "order_id": order_id, "amount": amount })
}

async fn event_at(pool: &Pool, sequence: i64) -> Event {
    db::list_events_for_bounded_context(pool, BOUNDED_CONTEXT)
        .await
        .unwrap()
        .into_iter()
        .find(|event| event.sequence == sequence)
        .unwrap_or_else(|| panic!("no event {sequence}"))
}

/// A command's metadata, which no surface shows: read from the database by
/// its id, the `causation_id` of each event it triggered.
async fn command_of(pool: &Pool, event: &Event) -> skilj_core::event_store::Command {
    let command_id = event.metadata.causation_id.as_deref().unwrap();
    db::get_command_by_external_id(pool, BOUNDED_CONTEXT, command_id)
        .await
        .unwrap()
        .expect("the command that triggered the event")
}

/// The stored status of `id`, read without the expiry sweep an Admin's list
/// would run.
async fn stored_status(pool: &Pool, id: &str) -> String {
    sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
        "SELECT status FROM {SCHEMA}.command_proposals WHERE id = $1"
    )))
    .bind(id)
    .fetch_one(pool)
    .await
    .unwrap()
}

async fn proposals_with_key(pool: &Pool, key: &str) -> i64 {
    sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
        "SELECT count(*) FROM {SCHEMA}.command_proposals WHERE idempotency_key = $1"
    )))
    .bind(key)
    .fetch_one(pool)
    .await
    .unwrap()
}

// --- the tests ---

/// (1) Who, which run, which tool call: the bot's Role id on the command and
/// its event, the run as `correlationId` and the tool call as `causationId`
/// over GraphQL; over MCP only the Role id, and a generated correlation id.
#[test]
fn provenance_of_an_agent_s_command() {
    runtime().block_on(async {
        let Some(fixture) = refunds().await else {
            return;
        };
        let order_id = unique("order");
        let note = json!({ "order_id": order_id, "note": "customer called about a refund" });
        let submitted = submit(
            fixture,
            &fixture.bot_jwt,
            "NoteOrder",
            note.clone(),
            json!({ "correlation": "support-bot/run-7", "causation": "toolu_01" }),
        )
        .await;
        assert_eq!(submitted["accepted"], true, "{submitted}");
        assert_eq!(submitted["correlationId"], "support-bot/run-7");
        let sequence = submitted["triggeredEventSequences"][0].as_i64().unwrap();

        // An Admin finds the run's events by its correlation id, and sees
        // the ids on each.
        let found = graphql_data(
            fixture,
            &fixture.approver_jwt,
            "query($bc: String!) { queryEvents(boundedContext: $bc, eventTypes: [\"OrderNoted\"], \
             correlationId: \"support-bot/run-7\") { sequence } }",
            json!({ "bc": BOUNDED_CONTEXT }),
        )
        .await;
        assert_eq!(found, json!([{ "sequence": sequence }]));
        let inspected = graphql_data(
            fixture,
            &fixture.approver_jwt,
            "query($bc: String!, $seq: Int!) { inspectEvent(boundedContext: $bc, sequence: $seq) { \
             event { correlationId causationId } retractedBy } }",
            json!({ "bc": BOUNDED_CONTEXT, "seq": sequence }),
        )
        .await;
        assert_eq!(inspected["event"]["correlationId"], "support-bot/run-7");

        // The event: the bot's Role, the run, and its command as cause.
        let event = event_at(&fixture.pool, sequence).await;
        assert_eq!(event.metadata.client_id, fixture.bot.id);
        assert_eq!(
            event.metadata.correlation_id.as_deref(),
            Some("support-bot/run-7")
        );
        let command = command_of(&fixture.pool, &event).await;
        assert_eq!(inspected["event"]["causationId"], json!(command.id));
        // The command: the bot's Role, the run and the tool call, as supplied.
        assert_eq!(command.metadata.client_id, fixture.bot.id);
        assert_eq!(
            command.metadata.correlation_id.as_deref(),
            Some("support-bot/run-7")
        );
        assert_eq!(command.metadata.causation_id.as_deref(), Some("toolu_01"));

        // An id over 200 characters is refused.
        let too_long = graphql_error(
            fixture,
            &fixture.bot_jwt,
            SUBMIT,
            json!({
                "bc": BOUNDED_CONTEXT, "name": "NoteOrder", "payload": note.to_string(),
                "correlation": "r".repeat(201),
            }),
        )
        .await;
        assert_eq!(too_long, "correlation_id_too_long");

        // Over MCP: no ids of the caller's, a generated correlation id, and
        // the bot's Role on the event.
        let answer = call_tool(fixture, "NoteOrder", json!({ "payload": note })).await;
        assert_eq!(answer["outcome"], "accepted", "{answer}");
        let correlation_id = answer["correlation_id"].as_str().unwrap();
        let sequence = answer["triggered_event_sequences"][0].as_i64().unwrap();
        let event = event_at(&fixture.pool, sequence).await;
        assert_eq!(event.metadata.client_id, fixture.bot.id);
        assert_eq!(
            event.metadata.correlation_id.as_deref(),
            Some(correlation_id)
        );
        assert_eq!(
            command_of(&fixture.pool, &event)
                .await
                .metadata
                .causation_id,
            None
        );
    });
}

/// (2) The bot proposes a refund over MCP, retries it, a person approves it,
/// and the bot sees it refunded; the same key afterwards answers the
/// approved outcome. A proposal made over GraphQL keeps its correlation and
/// causation ids through approval; one made over MCP has none to keep.
#[test]
fn an_agent_proposes_and_a_person_approves() {
    runtime().block_on(async {
        let Some(fixture) = refunds().await else {
            return;
        };
        let order_id = unique("order");
        pay(fixture, &order_id, 100).await;
        let refund_id = unique("refund");
        let refund = refund_payload(&refund_id, &order_id, 30);
        let key = unique("key");

        let (answer, proposal_id) = propose_over_mcp(fixture, "RefundOrder", &refund, &key).await;
        assert_eq!(
            answer,
            json!({ "outcome": "pending_approval", "proposal_id": proposal_id })
        );
        let (_, again) = propose_over_mcp(fixture, "RefundOrder", &refund, &key).await;
        assert_eq!(
            again, proposal_id,
            "a keyed retry answers the same proposal"
        );

        let pending = listed_proposal(fixture, &proposal_id).await;
        assert_eq!(pending["status"], "PENDING");
        assert_eq!(pending["proposedBy"], json!(fixture.bot.id));
        assert_eq!(pending["decidedByRoleId"], Value::Null);
        assert_eq!(refund_status(fixture, &refund_id).await["refunded"], false);
        // A proposal made over MCP stores no correlation or causation id.
        let stored = db::get_command_proposal(&fixture.pool, BOUNDED_CONTEXT, &proposal_id)
            .await
            .unwrap()
            .expect("the stored proposal");
        assert_eq!(stored.metadata.client_id, fixture.bot.id);
        assert_eq!(stored.metadata.correlation_id, None);
        assert_eq!(stored.metadata.causation_id, None);

        let approved = approve(fixture, &proposal_id).await;
        assert_eq!(approved["accepted"], true, "{approved}");
        assert_eq!(approved["proposal"]["status"], "APPROVED");
        assert_eq!(approved["proposal"]["proposedBy"], json!(fixture.bot.id));
        assert_eq!(
            approved["proposal"]["decidedByRoleId"],
            json!(fixture.approver.id)
        );
        let sequences = approved["triggeredEventSequences"].clone();
        let event = event_at(&fixture.pool, sequences[0].as_i64().unwrap()).await;
        assert_eq!(event.event_type.name, "OrderRefunded");
        assert_eq!(event.metadata.client_id, fixture.bot.id, "the proposer's");
        let command = command_of(&fixture.pool, &event).await;
        assert_eq!(approved["proposal"]["commandId"], json!(command.id));
        assert_eq!(command.metadata.client_id, fixture.bot.id);
        // A correlation id generated at approval, which the agent was never
        // given: its answers carried only the proposal id.
        let generated = event.metadata.correlation_id.as_deref().unwrap();
        assert_eq!(command.metadata.correlation_id.as_deref(), Some(generated));
        assert_ne!(generated, proposal_id);
        assert_ne!(generated, key);
        assert_eq!(command.metadata.causation_id, None);

        assert_eq!(
            refund_status(fixture, &refund_id).await,
            json!({ "refunded": true, "retracted": false, "amount": 30 })
        );

        let after = call_tool(
            fixture,
            "RefundOrder",
            json!({ "payload": refund, "idempotency_key": key }),
        )
        .await;
        assert_eq!(
            after,
            json!({ "outcome": "accepted", "deduplicated": true,
                    "triggered_event_sequences": sequences })
        );
        assert_eq!(proposals_with_key(&fixture.pool, &key).await, 1);

        // Over GraphQL the bot can say which run and which tool call.
        let refund_id = unique("refund");
        let proposed = submit(
            fixture,
            &fixture.bot_jwt,
            "RefundOrder",
            refund_payload(&refund_id, &order_id, 20),
            json!({ "key": unique("key"), "correlation": "support-bot/run-8",
                    "causation": "toolu_02" }),
        )
        .await;
        assert_eq!(proposed["pendingApproval"], true, "{proposed}");
        let approved = approve(fixture, proposed["proposalId"].as_str().unwrap()).await;
        assert_eq!(approved["accepted"], true, "{approved}");
        let sequence = approved["triggeredEventSequences"][0].as_i64().unwrap();
        let event = event_at(&fixture.pool, sequence).await;
        assert_eq!(event.metadata.client_id, fixture.bot.id);
        assert_eq!(
            event.metadata.correlation_id.as_deref(),
            Some("support-bot/run-8")
        );
        let command = command_of(&fixture.pool, &event).await;
        assert_eq!(
            command.metadata.correlation_id.as_deref(),
            Some("support-bot/run-8")
        );
        assert_eq!(command.metadata.causation_id.as_deref(), Some("toolu_02"));
    });
}

/// (2b) A proposal's ids are only checked when it is approved: a
/// `correlationId` over 200 characters is stored with the proposal, every
/// approval then fails with `correlation_id_too_long`, and the proposal
/// stays pending.
#[test]
fn a_proposal_with_an_over_long_correlation_id() {
    runtime().block_on(async {
        let Some(fixture) = refunds().await else {
            return;
        };
        let order_id = unique("order");
        pay(fixture, &order_id, 100).await;
        let refund_id = unique("refund");
        let too_long = "r".repeat(201);
        let proposed = submit(
            fixture,
            &fixture.bot_jwt,
            "RefundOrder",
            refund_payload(&refund_id, &order_id, 10),
            json!({ "key": unique("key"), "correlation": too_long }),
        )
        .await;
        assert_eq!(proposed["pendingApproval"], true, "{proposed}");
        let proposal_id = proposed["proposalId"].as_str().unwrap().to_string();
        let stored = db::get_command_proposal(&fixture.pool, BOUNDED_CONTEXT, &proposal_id)
            .await
            .unwrap()
            .expect("the stored proposal");
        assert_eq!(stored.metadata.correlation_id.as_deref(), Some(&*too_long));

        let approve_mutation = "mutation($bc: String!, $id: ID!) { approveCommand(\
             boundedContext: $bc, proposalId: $id) { accepted } }";
        let ids = json!({ "bc": BOUNDED_CONTEXT, "id": proposal_id });
        for _ in 0..2 {
            let code = graphql_error(
                fixture,
                &fixture.approver_jwt,
                approve_mutation,
                ids.clone(),
            )
            .await;
            assert_eq!(code, "correlation_id_too_long");
            assert_eq!(stored_status(&fixture.pool, &proposal_id).await, "pending");
        }
        assert_eq!(
            listed_proposal(fixture, &proposal_id).await["status"],
            "PENDING"
        );
        assert_eq!(refund_status(fixture, &refund_id).await["refunded"], false);
    });
}

/// (3) While a person's approval is running (the proposal claimed), a keyed
/// retry still answers the same proposal (#219).
#[test]
fn a_retry_while_approving_answers_the_same_proposal() {
    runtime().block_on(async {
        let Some(fixture) = refunds().await else {
            return;
        };
        let order_id = unique("order");
        pay(fixture, &order_id, 100).await;
        let refund = refund_payload(&unique("refund"), &order_id, 10);
        let key = unique("key");
        let (_, proposal_id) = propose_over_mcp(fixture, "RefundOrder", &refund, &key).await;

        // No public surface leaves a claim open, so this one call is core's.
        let mapping = db::get_active_role_access_mapping(
            &fixture.pool,
            &fixture.approver.id,
            BOUNDED_CONTEXT,
        )
        .await
        .unwrap()
        .unwrap();
        {
            let _sweeps = EXPIRY_SWEEPS.read().await;
            db::claim_command_proposal(
                &fixture.pool,
                BOUNDED_CONTEXT,
                &proposal_id,
                &mapping,
                ProposalDecision::Approve,
                jiff::Timestamp::now(),
            )
            .await
            .unwrap();
        }
        assert_eq!(
            stored_status(&fixture.pool, &proposal_id).await,
            "approving"
        );

        let (_, again) = propose_over_mcp(fixture, "RefundOrder", &refund, &key).await;
        assert_eq!(again, proposal_id);
        assert_eq!(proposals_with_key(&fixture.pool, &key).await, 1);
    });
}

/// (4) A bot with a write grant can neither list nor withdraw its own
/// proposal: both need an Admin grant, and with none anywhere its schema
/// doesn't carry either field (docs/architecture.md §265), so each fails
/// validation as an unknown field. A person can reject it.
#[test]
fn a_write_only_agent_can_t_withdraw_its_proposal() {
    runtime().block_on(async {
        let Some(fixture) = refunds().await else {
            return;
        };
        let order_id = unique("order");
        pay(fixture, &order_id, 100).await;
        let refund = refund_payload(&unique("refund"), &order_id, 10);
        let (_, proposal_id) =
            propose_over_mcp(fixture, "RefundOrder", &refund, &unique("key")).await;

        let withdraw = json!({ "bc": BOUNDED_CONTEXT, "id": proposal_id, "reason": "wrong order" });
        let unknown_field = |answer: &Value, field: &str| {
            assert!(answer["data"].is_null(), "{answer}");
            assert!(
                answer["errors"][0]["extensions"]["code"].is_null(),
                "{answer}"
            );
            assert!(
                answer["errors"][0]["message"]
                    .as_str()
                    .unwrap_or_default()
                    .contains(&format!("Unknown field \"{field}\"")),
                "{answer}"
            );
        };
        let answer = graphql(
            fixture,
            &fixture.bot_jwt,
            &reject_mutation(),
            withdraw.clone(),
        )
        .await;
        unknown_field(&answer, "rejectCommand");
        let answer = graphql(
            fixture,
            &fixture.bot_jwt,
            &proposals_query(),
            json!({ "bc": BOUNDED_CONTEXT }),
        )
        .await;
        unknown_field(&answer, "commandProposals");
        assert_eq!(stored_status(&fixture.pool, &proposal_id).await, "pending");

        let rejected =
            graphql_data(fixture, &fixture.approver_jwt, &reject_mutation(), withdraw).await;
        assert_eq!(rejected["proposal"]["status"], "REJECTED", "{rejected}");
    });
}

/// (5) A person rejects the proposal: no event, so the bot's projection is
/// unchanged; the same key afterwards makes a new proposal.
#[test]
fn a_proposal_rejected_by_the_approver() {
    runtime().block_on(async {
        let Some(fixture) = refunds().await else {
            return;
        };
        let order_id = unique("order");
        pay(fixture, &order_id, 100).await;
        let refund_id = unique("refund");
        let refund = refund_payload(&refund_id, &order_id, 10);
        let key = unique("key");
        let (_, proposal_id) = propose_over_mcp(fixture, "RefundOrder", &refund, &key).await;

        let rejected = graphql_data(
            fixture,
            &fixture.approver_jwt,
            &reject_mutation(),
            json!({ "bc": BOUNDED_CONTEXT, "id": proposal_id, "reason": "outside the policy" }),
        )
        .await;
        assert_eq!(rejected["accepted"], false);
        assert_eq!(rejected["rejectionKind"], "rejected_by_approver");
        let proposal = &rejected["proposal"];
        assert_eq!(proposal["status"], "REJECTED");
        assert_eq!(proposal["rejectionReason"], "outside the policy");
        assert_eq!(proposal["rejectionKind"], Value::Null, "not stored");
        assert_eq!(proposal["decidedByRoleId"], json!(fixture.approver.id));
        assert_eq!(proposal["commandId"], Value::Null);

        assert_eq!(
            refund_status(fixture, &refund_id).await,
            json!({ "refunded": false, "retracted": false, "amount": 0 })
        );
        assert!(db::get_projection_state(
            &fixture.pool,
            BOUNDED_CONTEXT,
            "RefundStatus",
            &refund_id
        )
        .await
        .unwrap()
        .is_none());

        let (_, again) = propose_over_mcp(fixture, "RefundOrder", &refund, &key).await;
        assert_ne!(again, proposal_id, "a new proposal for the same refund");
        assert_eq!(proposals_with_key(&fixture.pool, &key).await, 2);
    });
}

/// (6) Approval decides on the state at approval time: of two refunds that
/// each fit when proposed, the second no longer does once the first is
/// approved.
#[test]
fn a_proposal_rejected_by_decide_at_approval() {
    runtime().block_on(async {
        let Some(fixture) = refunds().await else {
            return;
        };
        let order_id = unique("order");
        pay(fixture, &order_id, 100).await;
        let first = unique("refund");
        let second = unique("refund");
        let (_, first_proposal) = propose_over_mcp(
            fixture,
            "RefundOrder",
            &refund_payload(&first, &order_id, 60),
            &unique("key"),
        )
        .await;
        let (_, second_proposal) = propose_over_mcp(
            fixture,
            "RefundOrder",
            &refund_payload(&second, &order_id, 60),
            &unique("key"),
        )
        .await;

        assert_eq!(approve(fixture, &first_proposal).await["accepted"], true);
        let approved = approve(fixture, &second_proposal).await;
        assert_eq!(approved["accepted"], false, "{approved}");
        assert_eq!(approved["rejectionKind"], "exceeds_paid");
        assert_eq!(approved["proposal"]["status"], "REJECTED");
        assert_eq!(approved["proposal"]["rejectionKind"], "exceeds_paid");

        assert_eq!(refund_status(fixture, &first).await["refunded"], true);
        assert_eq!(refund_status(fixture, &second).await["refunded"], false);
    });
}

/// (7) Expiry is lazy: past its deadline a proposal stays pending, and a
/// keyed retry answers its id, until an Admin's list, approval or rejection
/// marks it expired. After that the same key makes a new proposal.
#[test]
fn an_expired_proposal() {
    runtime().block_on(async {
        let Some(fixture) = refunds().await else {
            return;
        };
        let order_id = unique("order");
        pay(fixture, &order_id, 100).await;
        let refund_id = unique("refund");
        let refund = refund_payload(&refund_id, &order_id, 10);
        let key = unique("key");
        let (_, proposal_id) = propose_over_mcp(fixture, "UrgentRefund", &refund, &key).await;
        assert!(listed_proposal(fixture, &proposal_id).await["status"] == "PENDING");

        {
            // No Admin call anywhere until the retry has answered.
            let _sweeps = EXPIRY_SWEEPS.write().await;
            sqlx::query(sqlx::AssertSqlSafe(format!(
                "UPDATE {SCHEMA}.command_proposals SET expires_at = now() - interval '1 second' \
                 WHERE id = $1"
            )))
            .bind(&proposal_id)
            .execute(&fixture.pool)
            .await
            .unwrap();
            let (_, stale) = propose_over_mcp(fixture, "UrgentRefund", &refund, &key).await;
            assert_eq!(stale, proposal_id, "still pending until an Admin looks");
            assert_eq!(stored_status(&fixture.pool, &proposal_id).await, "pending");
        }

        let code = graphql_error(
            fixture,
            &fixture.approver_jwt,
            "mutation($bc: String!, $id: ID!) { approveCommand(boundedContext: $bc, \
             proposalId: $id) { accepted } }",
            json!({ "bc": BOUNDED_CONTEXT, "id": proposal_id }),
        )
        .await;
        assert_eq!(code, "command_proposal_expired");
        assert_eq!(stored_status(&fixture.pool, &proposal_id).await, "expired");
        assert_eq!(refund_status(fixture, &refund_id).await["refunded"], false);

        let (_, fresh) = propose_over_mcp(fixture, "UrgentRefund", &refund, &key).await;
        assert_ne!(fresh, proposal_id, "a new proposal under the same key");
    });
}

/// (8) A person takes an approved refund back with a retraction: the bot's
/// projection shows it retracted, and an Admin sees who retracted it.
#[test]
fn an_approved_refund_retracted_by_a_person() {
    runtime().block_on(async {
        let Some(fixture) = refunds().await else {
            return;
        };
        let order_id = unique("order");
        pay(fixture, &order_id, 100).await;
        let refund_id = unique("refund");
        let (_, proposal_id) = propose_over_mcp(
            fixture,
            "RefundOrder",
            &refund_payload(&refund_id, &order_id, 40),
            &unique("key"),
        )
        .await;
        let approved = approve(fixture, &proposal_id).await;
        let refunded = approved["triggeredEventSequences"][0].as_i64().unwrap();

        let retracted = submit(
            fixture,
            &fixture.approver_jwt,
            "RetractRefund",
            json!({ "refund_id": refund_id, "reason": "refunded to the wrong card" }),
            json!({}),
        )
        .await;
        assert_eq!(retracted["accepted"], true, "{retracted}");
        let retraction = retracted["triggeredEventSequences"][0].as_i64().unwrap();

        assert_eq!(
            refund_status(fixture, &refund_id).await,
            json!({ "refunded": true, "retracted": true, "amount": 40 })
        );
        let inspected = graphql_data(
            fixture,
            &fixture.approver_jwt,
            "query($bc: String!, $seq: Int!) { inspectEvent(boundedContext: $bc, sequence: $seq) { \
             retractedBy } }",
            json!({ "bc": BOUNDED_CONTEXT, "seq": refunded }),
        )
        .await;
        assert_eq!(inspected["retractedBy"], json!(retraction));

        // The retracted refund no longer counts: the whole amount fits again.
        let (_, again) = propose_over_mcp(
            fixture,
            "RefundOrder",
            &refund_payload(&unique("refund"), &order_id, 100),
            &unique("key"),
        )
        .await;
        assert_eq!(approve(fixture, &again).await["accepted"], true);
    });
}
