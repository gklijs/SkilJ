//! End-to-end tests for `skilj-graphql`'s Phase 3 - `EventQuery`,
//! `CommandQuery`, `CommandSubmission`. Same real-HTTP-through-
//! `Skilj::graphql_router()`, real-JWKS-server harness as
//! `skilj/tests/graphql_admin_console.rs`/`graphql_type_registration.rs`,
//! see either's own doc comment for the details, duplicated here rather
//! than extracted into shared test-support (the same call every prior
//! pass in this project already made).
#![expect(
    clippy::unwrap_used,
    reason = "integration test helpers; allow-unwrap-in-tests skips only #[test] fns and #[cfg(test)] modules"
)]

use axum::body::Body;
use axum::http::{Request, StatusCode};
use http_body_util::BodyExt;
use jiff_sqlx::ToSqlx;
use jsonwebtoken::{EncodingKey, Header};
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};
use serde_json::json;
use skilj::{
    requires_role, CommandType, EventType, IdpConfig, Projection, SigningAlgorithm, Skilj, Snapshot,
};
use skilj_core::access_control::{AccessLevel, Role, RoleAccessMapping, RoleStatus};
use skilj_core::bootstrap::ContextCreator;
use skilj_core::db::{self, Pool};
use skilj_core::event_store::{BoundedContext, BoundedContextStatus, Event};
use skilj_core::plugin::BoundedContextEvent;
use skilj_core::shared::{generate_token_id, CommandDecision, EventSpec, TagMapping};
use tower::ServiceExt;

const TEST_PRIVATE_KEY_PEM: &str = "-----BEGIN PRIVATE KEY-----
MIIEvQIBADANBgkqhkiG9w0BAQEFAASCBKcwggSjAgEAAoIBAQDPHVFsUHiWXSbG
/TCig1cTQHNT6FnoYoZtMEjvDiQArsOL/dFoM9pmGRM9CfEtQGNum4TsimPtgJec
awfdPnW0uJCRlIF9wGmYdh2mYNBKw8jqxwp664Gd5uqH5L6A4pN8bfGO7+2niD6p
8t0cNeyYOd0PusbAEDcpzCUZmr6KQyM5i8/wk5oO98gntp+ZpMjUZabAD6R8DyhM
IZmV645jo5NPJG7zuSz+3dmKkNY0/GXz8YwvZ2swqmmOANRZHHfN1vgP2ycK02WZ
4yihx6EiuQCDseddBw+xit9KSvSq6GwmwnV1qVpMVNlSGGOeVX7v7JQ3z/BNbQ85
5p6s/FjhAgMBAAECggEAFu8fKghLIhNUjOpSbVxv0vDrFFqBQitOyV50ZQxCzlSL
0L+dZZWAVJfoOnUUYLdli0TrVioI4K7Bmw97AnO9IvLhB03TfPJGfxxtMhQ8XFsL
r3u03GGhq7N7OusIcUslm7ys5/AHd+qtTbJX65zJAx49LVW4VmI1SYqSfSBWgway
8uGYaXyCfwuxQ+xB4fQd6llm/+9dqS+U36LVSMWgEmVjceorYFhPVLfuX4A1wHjF
mDl40AwPBqzVbOIzFDMDikk4heFi6wlt6N3LGDtyBUUuzEg5TBhyiirvNvTjW+4V
Z4MZs3tez+IqM0+F4EsgAEQUU12YQxa4lobm8/zgZQKBgQD81FMzymNR6xWhUSwY
4RtkVntfMBOMp1rVGcVyBxOLKxEXF6ctk2rV38krfUI50h/lWzrbpl+zJvEe8D1H
vZjYj28sL3wf0CSnPYUeGANTxrW1dTiz1HVzzChfbAEWj3fsVrlghNcnHBkDDhqz
L/rPEfp//fB0SyLAEAJt87cgFwKBgQDRtjtH1gIkGn5GCS3u0FAbxV+qrUlTvu4t
Di1GcEw32jootQQSMZN1PxEvLuehaBlaASEL2OZzZlQ4q60LV1Jisvd7wqv5EYnG
o+sKtrCS5iXKfkxqTmg+JS7OZazggyvgBnv4GXT0US6/G4nw7C9JaS2jyOvPGIPS
K8dsWDIxxwKBgQCgr4FBxTticPqKUECqf0cdeilm0fNazXJZRcvLMNwm8vQlrQ6/
VJXt4BDG5xEUFovXBShfOVpRTkqo0x7fXYyq9l49wuAsh+kDsYHNIo3azMvny9yB
zmHnerWeD9KROBWLy4J96W+kl6L94hTuFWxd9psyhX4xKx+m2YXxw5d7eQKBgFB2
I86PHOkvRQ2oDfiX8nSFSQxaSk0Yb5fX3aUuBwBS+YeO1E4KuXH9zaEV1QeHwlpX
Ho/GG71hIKVRsSYtzc1Sr0PL0GHSydLuJ4tHxv3F0fAcf0M2bCaT656DQk4t5dKh
ikUJt2baEx59+XH3nLkE4t75gwhFdqZX5775I+EXAoGAfnpHlLZdGW48rl9Cl887
hRDjXDm/gP/ljCrvxxiWselEgaLj2o4NiT28QAfq7KgtOIpAeLAGzIBP6vkE7KFp
nAF+t4gRpooXXSI5oXCBcGI9a26q68UV3iDEmQGiP8kVHOsdzcOKY0qk1ulNAIV4
fU919gnTKorSq3FdV6zGZ8s=
-----END PRIVATE KEY-----
";

const TEST_MODULUS_N: &str = "zx1RbFB4ll0mxv0wooNXE0BzU-hZ6GKGbTBI7w4kAK7Di_3RaDPaZhkTPQnxLUBjbpuE7Ipj7YCXnGsH3T51tLiQkZSBfcBpmHYdpmDQSsPI6scKeuuBnebqh-S-gOKTfG3xju_tp4g-qfLdHDXsmDndD7rGwBA3KcwlGZq-ikMjOYvP8JOaDvfIJ7afmaTI1GWmwA-kfA8oTCGZleuOY6OTTyRu87ks_t3ZipDWNPxl8_GML2drMKppjgDUWRx3zdb4D9snCtNlmeMoocehIrkAg7HnXQcPsYrfSkr0quhsJsJ1dalaTFTZUhhjnlV-7-yUN8_wTW0POeaerPxY4Q";
const TEST_EXPONENT_E: &str = "AQAB";
const TEST_KID: &str = "test-key-1";
const TEST_ISSUER: &str = "https://idp.example.test/";
/// The `aud` this deployment's tokens carry - `IdpConfig` requires one.
const TEST_AUDIENCE: &str = "skilj-test-client";

// --- fixtures ---

#[derive(Debug, Serialize, Deserialize, JsonSchema)]
struct MoneyDepositedPayload {
    amount: i64,
}

struct MoneyDeposited;

impl EventType for MoneyDeposited {
    type Payload = MoneyDepositedPayload;
    const NAME: &'static str = "MoneyDeposited";
    fn direct_creation_allowed() -> bool {
        true
    }
}

enum BankingEvent {
    #[allow(
        dead_code,
        reason = "the event enum's shape needs this variant; this test never reads its payload"
    )]
    MoneyDeposited(MoneyDepositedPayload),
}

impl BoundedContextEvent for BankingEvent {
    fn try_from_event(event: &Event) -> Option<Result<Self, serde_json::Error>> {
        match event.event_type.name.as_str() {
            "MoneyDeposited" => {
                Some(serde_json::from_str(&event.payload).map(BankingEvent::MoneyDeposited))
            }
            _ => None,
        }
    }
}

#[derive(Debug, Serialize, Deserialize, JsonSchema)]
struct WithdrawPayload {
    amount: i64,
}

struct WithdrawMoney;

impl CommandType for WithdrawMoney {
    type Payload = WithdrawPayload;
    type Event = BankingEvent;
    const NAME: &'static str = "WithdrawMoney";
    fn decide(payload: &Self::Payload, _matching_events: &[Self::Event]) -> CommandDecision {
        if payload.amount > 1000 {
            CommandDecision::Rejected {
                reason: "insufficient funds".to_string(),
                kind: "insufficient_funds".to_string(),
            }
        } else {
            CommandDecision::Accepted {
                events: vec![EventSpec {
                    event_type: "MoneyDeposited".to_string(),
                    payload: serde_json::json!({ "amount": payload.amount }),
                }],
            }
        }
    }
}

#[derive(Debug, Serialize, Deserialize, JsonSchema)]
struct CloseAccountPayload {}

struct CloseAccount;

#[requires_role("treasury_officer")]
impl CommandType for CloseAccount {
    type Payload = CloseAccountPayload;
    type Event = BankingEvent;
    const NAME: &'static str = "CloseAccount";
    fn decide(_payload: &Self::Payload, _matching_events: &[Self::Event]) -> CommandDecision {
        CommandDecision::Accepted { events: vec![] }
    }
}

// --- issue #98: a command type whose submissions are proposals.

#[derive(Debug, Serialize, Deserialize, JsonSchema)]
struct TransferMoneyPayload {
    amount: i64,
}

struct TransferMoney;

impl CommandType for TransferMoney {
    type Payload = TransferMoneyPayload;
    type Event = BankingEvent;
    const NAME: &'static str = "TransferMoney";
    fn requires_approval() -> bool {
        true
    }
    // These tests approve with the same Role that proposed, so this type
    // opts in; the default (off) is covered by
    // `self_approval_is_refused_by_default`, which overrides the policy.
    fn approval_allows_self_approval() -> bool {
        true
    }
    fn decide(payload: &Self::Payload, _matching_events: &[Self::Event]) -> CommandDecision {
        CommandDecision::Accepted {
            events: vec![EventSpec {
                event_type: "MoneyDeposited".to_string(),
                payload: serde_json::json!({ "amount": payload.amount }),
            }],
        }
    }
}

// --- a small, separate fixture for the private-field mechanism
// (docs/architecture.md's own write-up of this pass) - `note` is an
// `own`-kind private field, visible by default only to whoever submitted
// the `AddTicketNote` command that created it.

#[derive(Debug, Serialize, Deserialize, JsonSchema)]
struct TicketNoteAddedPayload {
    note: String,
}

struct TicketNoteAdded;

impl EventType for TicketNoteAdded {
    type Payload = TicketNoteAddedPayload;
    const NAME: &'static str = "TicketNoteAdded";
    fn direct_creation_allowed() -> bool {
        true
    }
    fn event_read_allowed() -> bool {
        true
    }
    fn private_fields() -> Vec<skilj_core::shared::PrivateField> {
        vec![skilj_core::shared::PrivateField {
            field: "note".to_string(),
            kind: skilj_core::shared::PrivateFieldKind::Own,
            capability: None,
            addressee_field: None,
        }]
    }
}

enum TicketNoteEvent {
    TicketNoteAdded(TicketNoteAddedPayload),
}

impl BoundedContextEvent for TicketNoteEvent {
    fn try_from_event(event: &Event) -> Option<Result<Self, serde_json::Error>> {
        match event.event_type.name.as_str() {
            "TicketNoteAdded" => {
                Some(serde_json::from_str(&event.payload).map(TicketNoteEvent::TicketNoteAdded))
            }
            _ => None,
        }
    }
}

#[derive(Debug, Serialize, Deserialize, JsonSchema)]
struct AddTicketNotePayload {
    note: String,
}

struct AddTicketNote;

impl CommandType for AddTicketNote {
    type Payload = AddTicketNotePayload;
    type Event = TicketNoteEvent;
    const NAME: &'static str = "AddTicketNote";
    fn decide(payload: &Self::Payload, _matching_events: &[Self::Event]) -> CommandDecision {
        CommandDecision::Accepted {
            events: vec![EventSpec {
                event_type: "TicketNoteAdded".to_string(),
                payload: serde_json::json!({ "note": payload.note }),
            }],
        }
    }
}

/// Keeps the latest ticket note - including its `own`-kind private
/// `note`, which reaches `project()` unredacted (docs/architecture.md
/// §177). `sync()` so it's current the moment the command commits.
#[derive(Debug, Default, Serialize, Deserialize, JsonSchema)]
struct LatestTicketNoteState {
    note: String,
}

struct LatestTicketNote;

impl Projection for LatestTicketNote {
    type State = LatestTicketNoteState;
    type Event = TicketNoteEvent;
    const NAME: &'static str = "LatestTicketNote";
    fn consumed_event_types() -> Vec<&'static str> {
        vec!["TicketNoteAdded"]
    }
    fn sync() -> bool {
        true
    }
    fn project(state: &mut Self::State, event: &Self::Event, _key: &str) {
        let TicketNoteEvent::TicketNoteAdded(payload) = event;
        state.note = payload.note.clone();
    }
}

// --- a small, separate fixture for inspectSnapshot (docs/architecture.md
// §19) - not `BankingEvent`/`WithdrawMoney` above, deliberately: those
// carry no tags at all, and `Snapshot` needs a real one to scope
// against. `skilj-demo/tests/snapshot.rs` already proves `decide_from_snapshot`
// itself end to end (including a tampered-row proof); this fixture's
// whole job is exercising `inspectSnapshot` - Admin-gated, `null` when
// cold, a real error for an unregistered name.

#[derive(Debug, Serialize, Deserialize, JsonSchema)]
struct ThingHappenedPayload {
    thing_id: String,
    amount: i64,
}

struct ThingHappened;

impl EventType for ThingHappened {
    type Payload = ThingHappenedPayload;
    const NAME: &'static str = "ThingHappened";
    fn direct_creation_allowed() -> bool {
        true
    }
    fn tag_mappings() -> Vec<TagMapping> {
        vec![TagMapping {
            key: "thing".to_string(),
            field: "thing_id".to_string(),
            blind: false,
        }]
    }
}

enum ThingEvent {
    ThingHappened(ThingHappenedPayload),
}

impl BoundedContextEvent for ThingEvent {
    fn try_from_event(event: &Event) -> Option<Result<Self, serde_json::Error>> {
        match event.event_type.name.as_str() {
            "ThingHappened" => {
                Some(serde_json::from_str(&event.payload).map(ThingEvent::ThingHappened))
            }
            _ => None,
        }
    }
}

#[derive(Debug, Default, Serialize, Deserialize, JsonSchema)]
struct ThingTotalState {
    total: i64,
}

struct ThingTotalSnapshot;

impl Snapshot for ThingTotalSnapshot {
    type State = ThingTotalState;
    type Event = ThingEvent;
    const NAME: &'static str = "ThingTotalSnapshot";
    const TAG_KEY: &'static str = "thing";
    const VERSION: u64 = 1;
    fn fold(state: &mut Self::State, event: &Self::Event) {
        match event {
            ThingEvent::ThingHappened(p) => state.total += p.amount,
        }
    }
}

#[derive(Debug, Serialize, Deserialize, JsonSchema)]
struct DoThingFastPayload {
    thing_id: String,
    amount: i64,
}

struct DoThingFast;

impl CommandType for DoThingFast {
    type Payload = DoThingFastPayload;
    type Event = ThingEvent;
    const NAME: &'static str = "DoThingFast";
    fn tag_mappings() -> Vec<TagMapping> {
        vec![TagMapping {
            key: "thing".to_string(),
            field: "thing_id".to_string(),
            blind: false,
        }]
    }
    fn snapshot() -> Option<&'static str> {
        Some("ThingTotalSnapshot")
    }
    fn decide(payload: &Self::Payload, matching_events: &[Self::Event]) -> CommandDecision {
        let total = matching_events.iter().fold(0i64, |t, e| match e {
            ThingEvent::ThingHappened(p) => t + p.amount,
        });
        do_thing_decision(payload, total)
    }
    fn decide_from_snapshot(
        payload: &Self::Payload,
        snapshot_state_json: &str,
        events_since_snapshot: &[Self::Event],
        _context: &skilj_core::plugin::DecisionContext,
    ) -> CommandDecision {
        let snapshot: ThingTotalState =
            serde_json::from_str(snapshot_state_json).unwrap_or_default();
        let total = events_since_snapshot
            .iter()
            .fold(snapshot.total, |t, e| match e {
                ThingEvent::ThingHappened(p) => t + p.amount,
            });
        do_thing_decision(payload, total)
    }
}

fn do_thing_decision(payload: &DoThingFastPayload, _total: i64) -> CommandDecision {
    CommandDecision::Accepted {
        events: vec![EventSpec {
            event_type: "ThingHappened".to_string(),
            payload: serde_json::json!({ "thing_id": payload.thing_id, "amount": payload.amount }),
        }],
    }
}

// --- a second, separate fixture for `inspectSnapshot`'s own owner-tag
// scoping (cross-tenant read fix, docs/architecture.md's own write-up of
// these passes) - not `ThingHappened`/`ThingTotalSnapshot` above,
// deliberately: those carry only one tag ("thing", the snapshot's own
// `TAG_KEY`), and owner-scoping needs a *second*, distinct tag key to
// prove the derivation doesn't just default to `TAG_KEY` itself.

#[derive(Debug, Serialize, Deserialize, JsonSchema)]
struct TicketOpenedPayload {
    ticket_id: String,
    company_id: String,
    amount: i64,
}

struct TicketOpened;

impl EventType for TicketOpened {
    type Payload = TicketOpenedPayload;
    const NAME: &'static str = "TicketOpened";
    fn direct_creation_allowed() -> bool {
        true
    }
    fn tag_mappings() -> Vec<TagMapping> {
        vec![
            TagMapping {
                key: "ticket".to_string(),
                field: "ticket_id".to_string(),
                blind: false,
            },
            TagMapping {
                key: "company".to_string(),
                field: "company_id".to_string(),
                blind: false,
            },
        ]
    }
}

enum TicketEvent {
    TicketOpened(TicketOpenedPayload),
}

impl BoundedContextEvent for TicketEvent {
    fn try_from_event(event: &Event) -> Option<Result<Self, serde_json::Error>> {
        match event.event_type.name.as_str() {
            "TicketOpened" => {
                Some(serde_json::from_str(&event.payload).map(TicketEvent::TicketOpened))
            }
            _ => None,
        }
    }
}

#[derive(Debug, Default, Serialize, Deserialize, JsonSchema)]
struct TicketTotalState {
    total: i64,
}

struct TicketTotalSnapshot;

impl Snapshot for TicketTotalSnapshot {
    type State = TicketTotalState;
    type Event = TicketEvent;
    const NAME: &'static str = "TicketTotalSnapshot";
    const TAG_KEY: &'static str = "ticket";
    const OWNER_TAG_KEY: Option<&'static str> = Some("company");
    const VERSION: u64 = 1;
    fn fold(state: &mut Self::State, event: &Self::Event) {
        match event {
            TicketEvent::TicketOpened(p) => state.total += p.amount,
        }
    }
}

#[derive(Debug, Serialize, Deserialize, JsonSchema)]
struct OpenTicketPayload {
    ticket_id: String,
    company_id: String,
    amount: i64,
}

struct OpenTicket;

impl CommandType for OpenTicket {
    type Payload = OpenTicketPayload;
    type Event = TicketEvent;
    const NAME: &'static str = "OpenTicket";
    fn decide(payload: &Self::Payload, _matching_events: &[Self::Event]) -> CommandDecision {
        CommandDecision::Accepted {
            events: vec![EventSpec {
                event_type: "TicketOpened".to_string(),
                payload: serde_json::json!({
                    "ticket_id": payload.ticket_id,
                    "company_id": payload.company_id,
                    "amount": payload.amount,
                }),
            }],
        }
    }
}

// --- a fixture for `matchingEvents`' own scoping, redaction and cap
// (docs/architecture.md §118): notes on a support case, owned by the
// company the case is for, each note an `own`-kind private field. Closing
// a case is rejected while it has notes - so the notes are the matching
// events a rejection shows.

#[derive(Debug, Serialize, Deserialize, JsonSchema)]
struct CaseNotePayload {
    case_id: String,
    company_id: String,
    note: String,
}

fn case_tag_mappings() -> Vec<TagMapping> {
    vec![
        TagMapping {
            key: "case".to_string(),
            field: "case_id".to_string(),
            blind: false,
        },
        TagMapping {
            key: "company".to_string(),
            field: "company_id".to_string(),
            blind: false,
        },
    ]
}

struct CaseNoteAdded;

impl EventType for CaseNoteAdded {
    type Payload = CaseNotePayload;
    const NAME: &'static str = "CaseNoteAdded";
    fn tag_mappings() -> Vec<TagMapping> {
        case_tag_mappings()
    }
    fn owner_tag_key() -> Option<&'static str> {
        Some("company")
    }
    fn private_fields() -> Vec<skilj_core::shared::PrivateField> {
        vec![skilj_core::shared::PrivateField {
            field: "note".to_string(),
            kind: skilj_core::shared::PrivateFieldKind::Own,
            capability: None,
            addressee_field: None,
        }]
    }
}

enum CaseEvent {
    #[allow(
        dead_code,
        reason = "the event enum's shape needs this variant; this test never reads its payload"
    )]
    CaseNoteAdded(CaseNotePayload),
}

impl BoundedContextEvent for CaseEvent {
    fn try_from_event(event: &Event) -> Option<Result<Self, serde_json::Error>> {
        match event.event_type.name.as_str() {
            "CaseNoteAdded" => {
                Some(serde_json::from_str(&event.payload).map(CaseEvent::CaseNoteAdded))
            }
            _ => None,
        }
    }
}

struct AddCaseNote;

impl CommandType for AddCaseNote {
    type Payload = CaseNotePayload;
    type Event = CaseEvent;
    const NAME: &'static str = "AddCaseNote";
    fn tag_mappings() -> Vec<TagMapping> {
        case_tag_mappings()
    }
    fn private_fields() -> Vec<skilj_core::shared::PrivateField> {
        vec![skilj_core::shared::PrivateField {
            field: "note".to_string(),
            kind: skilj_core::shared::PrivateFieldKind::Own,
            capability: None,
            addressee_field: None,
        }]
    }
    fn owner_tag_key() -> Option<&'static str> {
        Some("company")
    }
    fn decide(payload: &Self::Payload, _matching_events: &[Self::Event]) -> CommandDecision {
        CommandDecision::Accepted {
            events: vec![EventSpec {
                event_type: "CaseNoteAdded".to_string(),
                payload: serde_json::to_value(payload).unwrap(),
            }],
        }
    }
}

/// `AddCaseNote` held for approval - an approval-required type with an
/// owner dimension, for the scoped-approver test.
struct ProposeCaseNote;

impl CommandType for ProposeCaseNote {
    type Payload = CaseNotePayload;
    type Event = CaseEvent;
    const NAME: &'static str = "ProposeCaseNote";
    fn tag_mappings() -> Vec<TagMapping> {
        case_tag_mappings()
    }
    fn owner_tag_key() -> Option<&'static str> {
        Some("company")
    }
    fn requires_approval() -> bool {
        true
    }
    fn decide(payload: &Self::Payload, _matching_events: &[Self::Event]) -> CommandDecision {
        CommandDecision::Accepted {
            events: vec![EventSpec {
                event_type: "CaseNoteAdded".to_string(),
                payload: serde_json::to_value(payload).unwrap(),
            }],
        }
    }
}

#[derive(Debug, Serialize, Deserialize, JsonSchema)]
struct CloseCasePayload {
    case_id: String,
    company_id: String,
}

struct CloseCase;

impl CommandType for CloseCase {
    type Payload = CloseCasePayload;
    type Event = CaseEvent;
    const NAME: &'static str = "CloseCase";
    fn tag_mappings() -> Vec<TagMapping> {
        case_tag_mappings()
    }
    fn owner_tag_key() -> Option<&'static str> {
        Some("company")
    }
    fn decide(_payload: &Self::Payload, matching_events: &[Self::Event]) -> CommandDecision {
        if matching_events.is_empty() {
            CommandDecision::Accepted { events: vec![] }
        } else {
            CommandDecision::Rejected {
                reason: "the case still has notes".to_string(),
                kind: "case_has_notes".to_string(),
            }
        }
    }
}

// --- a ledger for `dryRunCommand` (issue #47): credits tagged by
// account, capped at 100 per account, so `decide()` reads history. Each
// credit names its holder, whose name is a sensitive field, and carries an
// `own`-kind private memo. `CreditGhost` decides an event type nobody
// registered.

#[derive(Debug, Serialize, Deserialize, JsonSchema)]
struct LedgerCreditPayload {
    account_id: String,
    holder_id: String,
    holder_name: String,
    memo: String,
    amount: i64,
}

fn account_tag() -> Vec<TagMapping> {
    vec![TagMapping {
        key: "account".into(),
        field: "account_id".into(),
        blind: false,
    }]
}

struct LedgerCredited;

impl EventType for LedgerCredited {
    type Payload = LedgerCreditPayload;
    const NAME: &'static str = "LedgerCredited";
    fn tag_mappings() -> Vec<TagMapping> {
        account_tag()
    }
    fn sensitive_fields() -> Vec<skilj_core::shared::SensitiveField> {
        vec![skilj_core::shared::SensitiveField {
            field: "holder_name".to_string(),
            subject_key: "holder".to_string(),
            subject_field: "holder_id".to_string(),
        }]
    }
    fn private_fields() -> Vec<skilj_core::shared::PrivateField> {
        vec![skilj_core::shared::PrivateField {
            field: "memo".to_string(),
            kind: skilj_core::shared::PrivateFieldKind::Own,
            capability: None,
            addressee_field: None,
        }]
    }
}

enum LedgerEvent {
    LedgerCredited(LedgerCreditPayload),
}

impl BoundedContextEvent for LedgerEvent {
    fn try_from_event(event: &Event) -> Option<Result<Self, serde_json::Error>> {
        match event.event_type.name.as_str() {
            "LedgerCredited" => {
                Some(serde_json::from_str(&event.payload).map(LedgerEvent::LedgerCredited))
            }
            _ => None,
        }
    }
}

struct CreditLedger;

impl CommandType for CreditLedger {
    type Payload = LedgerCreditPayload;
    type Event = LedgerEvent;
    const NAME: &'static str = "CreditLedger";
    fn tag_mappings() -> Vec<TagMapping> {
        account_tag()
    }
    fn decide(payload: &Self::Payload, matching_events: &[Self::Event]) -> CommandDecision {
        let balance: i64 = matching_events
            .iter()
            .map(|LedgerEvent::LedgerCredited(c)| c.amount)
            .sum();
        if balance + payload.amount > 100 {
            return CommandDecision::Rejected {
                reason: format!("balance {balance} would pass 100"),
                kind: "over_limit".to_string(),
            };
        }
        CommandDecision::Accepted {
            events: vec![EventSpec {
                event_type: "LedgerCredited".to_string(),
                payload: serde_json::to_value(payload).unwrap(),
            }],
        }
    }
}

struct CreditGhost;

impl CommandType for CreditGhost {
    type Payload = LedgerCreditPayload;
    type Event = LedgerEvent;
    const NAME: &'static str = "CreditGhost";
    fn decide(_payload: &Self::Payload, _matching_events: &[Self::Event]) -> CommandDecision {
        CommandDecision::Accepted {
            events: vec![EventSpec {
                event_type: "GhostCredited".to_string(),
                payload: serde_json::json!({}),
            }],
        }
    }
}

// --- provisioning: DATABASE_URL, else embedded Postgres, else skip ---

struct TestDb {
    database_url: String,
}

static TEST_DB: tokio::sync::OnceCell<Option<TestDb>> = tokio::sync::OnceCell::const_new();

fn runtime() -> &'static tokio::runtime::Runtime {
    static RUNTIME: std::sync::OnceLock<tokio::runtime::Runtime> = std::sync::OnceLock::new();
    RUNTIME.get_or_init(|| {
        tokio::runtime::Runtime::new()
            .expect("failed to build a tokio runtime for graphql_business_surfaces tests")
    })
}

async fn test_database_url() -> Option<String> {
    TEST_DB
        .get_or_init(|| provision("skilj_graphql_business_surfaces_test"))
        .await
        .as_ref()
        .map(|db| db.database_url.clone())
}

async fn check_reachable(database_url: &str, label: &str) -> bool {
    match skilj_core::db::connect(database_url).await {
        Ok(pool) => {
            skilj_core::db::migrate(&pool)
                .await
                .unwrap_or_else(|e| panic!("migrating {label}: {e} (a migration failing is the code under test failing, never a skip)"));
            pool.close().await;
            true
        }
        Err(e) => {
            eprintln!("skipping: connecting to {label} failed: {e}");
            false
        }
    }
}

async fn provision(database_name: &str) -> Option<TestDb> {
    let url = skilj_test_support::database_url(database_name).await?;
    if !check_reachable(&url, "the test database").await {
        return None;
    }
    Some(TestDb { database_url: url })
}

fn unique_name(prefix: &str) -> String {
    format!("{prefix}_{}", generate_token_id())
}

fn test_now() -> jiff::Timestamp {
    jiff::Timestamp::now()
        .round(
            jiff::TimestampRound::new()
                .smallest(jiff::Unit::Microsecond)
                .mode(jiff::RoundMode::Trunc),
        )
        .unwrap()
}

// --- JWKS test server + JWT signing ---

async fn serve_jwks() -> String {
    let jwks = json!({
        "keys": [{
            "kty": "RSA",
            "use": "sig",
            "alg": "RS256",
            "kid": TEST_KID,
            "n": TEST_MODULUS_N,
            "e": TEST_EXPONENT_E,
        }]
    });
    let app = axum::Router::new().route(
        "/jwks.json",
        axum::routing::get(move || {
            let jwks = jwks.clone();
            async move { axum::Json(jwks) }
        }),
    );
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("failed to bind an ephemeral port for the JWKS test server");
    let addr = listener
        .local_addr()
        .expect("a bound listener always has a local address");
    tokio::spawn(async move {
        axum::serve(listener, app)
            .await
            .expect("the JWKS test server stopped unexpectedly");
    });
    format!("http://{addr}/jwks.json")
}

fn sign_jwt(subject: &str) -> String {
    let mut header = Header::new(jsonwebtoken::Algorithm::RS256);
    header.kid = Some(TEST_KID.to_string());
    let claims = json!({
        "sub": subject,
        "iss": TEST_ISSUER,
        "aud": TEST_AUDIENCE,
        "exp": (jiff::Timestamp::now() + jiff::SignedDuration::from_hours(1)).as_second(),
    });
    let key = EncodingKey::from_rsa_pem(TEST_PRIVATE_KEY_PEM.as_bytes())
        .expect("the test private key PEM is well-formed");
    jsonwebtoken::encode(&header, &claims, &key).expect("signing a well-formed JWT never fails")
}

/// Builds a fully reconciled `Skilj` (`MoneyDeposited`/`WithdrawMoney`/
/// `CloseAccount` registered), a real admin-level Role + grant on a
/// fresh bounded context (admin level satisfies both `AdminAccess`'s own
/// requirement and `CommandSubmission`'s `Write | Admin` check), and that
/// Role's own signed JWT.
async fn setup() -> (Skilj, Pool, String, String, Role) {
    setup_with(|builder| builder).await
}

/// `setup()`, with a hook to adjust the builder before `build()`.
async fn setup_with(
    configure: impl FnOnce(skilj::SkiljBuilder) -> skilj::SkiljBuilder,
) -> (Skilj, Pool, String, String, Role) {
    let database_url = test_database_url()
        .await
        .expect("test_database_url() must be Some - caller already checked");
    setup_in_database(&database_url, configure).await
}

async fn setup_in_database(
    database_url: &str,
    configure: impl FnOnce(skilj::SkiljBuilder) -> skilj::SkiljBuilder,
) -> (Skilj, Pool, String, String, Role) {
    let jwks_url = serve_jwks().await;

    let pool = skilj_core::db::connect(database_url).await.unwrap();

    let admin_subject = unique_name("admin");
    let role = Role {
        identity_subject_key: None,
        id: generate_token_id(),
        external_subject: admin_subject.clone(),
        name: "Admin".to_string(),
        superadmin: false,
        status: RoleStatus::Active,
        created_at: test_now(),
        revoked_at: None,
    };
    skilj_core::db::insert_role(&pool, &role).await.unwrap();

    let bc_name = unique_name("banking");
    let bc = BoundedContext {
        name: bc_name.clone(),
        status: BoundedContextStatus::Active,
        created_at: test_now(),
        created_by: ContextCreator::SystemCreator,
        template: None,
    };
    skilj_core::db::insert_bounded_context(&pool, &bc)
        .await
        .unwrap();

    let mapping = RoleAccessMapping {
        role: role.clone(),
        bounded_context: bc.clone(),
        level: AccessLevel::Admin,
        can_read_sensitive: false,
        scope: None,
        capabilities: Default::default(),
        delegable: Default::default(),
        status: RoleStatus::Active,
        created_at: test_now(),
        revoked_at: None,
    };
    skilj_core::db::insert_role_access_mapping(&pool, &mapping)
        .await
        .unwrap();

    // Small per-instance pool: every test leaks a live `Skilj`, so the default
    // 10-connection pools of ~10 tests exhaust the shared embedded Postgres's
    // 100 connections and the last `build()` fails with `PoolTimedOut`.
    let builder = Skilj::builder(database_url)
        .pool_options(skilj_core::db::PgPoolOptions::new().max_connections(2))
        .identity_provider(IdpConfig::new(
            jwks_url.parse().unwrap(),
            TEST_ISSUER,
            TEST_AUDIENCE,
            SigningAlgorithm::Rs256,
        ))
        .bounded_context(bc_name.clone())
        .event_type::<MoneyDeposited>()
        .command_type::<WithdrawMoney>()
        .command_type::<CloseAccount>()
        .command_type::<TransferMoney>()
        .event_type::<TicketNoteAdded>()
        .command_type::<AddTicketNote>()
        .projection::<LatestTicketNote>()
        .event_type::<ThingHappened>()
        .snapshot::<ThingTotalSnapshot>()
        .command_type::<DoThingFast>()
        .event_type::<TicketOpened>()
        .snapshot::<TicketTotalSnapshot>()
        .command_type::<OpenTicket>()
        .reconciliation_role(admin_subject);
    let (skilj, report) = configure(builder).build().await.unwrap();
    assert_eq!(report.skipped_no_access, Vec::<String>::new());

    let jwt = sign_jwt(&role.external_subject);
    (skilj, pool, bc_name, jwt, role)
}

/// A field outside the caller's tier is not in its schema
/// (docs/architecture.md §265): validation refuses it as an unknown field,
/// with no data and no error code, before any resolver runs.
fn assert_unknown_field(response: &serde_json::Value, field: &str) {
    assert!(response["data"].is_null(), "{response}");
    let error = &response["errors"][0];
    assert!(error["extensions"]["code"].is_null(), "{response}");
    assert!(
        error["message"]
            .as_str()
            .unwrap_or_default()
            .contains(&format!("Unknown field \"{field}\"")),
        "{response}"
    );
}

async fn graphql_request(
    router: &axum::Router,
    jwt: Option<&str>,
    query: &str,
    variables: serde_json::Value,
) -> serde_json::Value {
    let mut request = Request::builder().method("POST").uri("/graphql");
    if let Some(jwt) = jwt {
        request = request.header("authorization", format!("Bearer {jwt}"));
    }
    let request = request
        .header("content-type", "application/json")
        .body(Body::from(
            json!({ "query": query, "variables": variables }).to_string(),
        ))
        .unwrap();

    let response = router.clone().oneshot(request).await.unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    let body = response.into_body().collect().await.unwrap().to_bytes();
    serde_json::from_slice(&body).unwrap()
}

const SUBMIT_COMMAND_MUTATION: &str = "\
    mutation($bc: String!, $name: String!, $payload: String!) { \
        submitCommand(boundedContext: $bc, commandTypeName: $name, payload: $payload) { \
            accepted triggeredEventSequences rejectionReason rejectionKind \
        } \
    }";

#[derive(Debug, Serialize, Deserialize, JsonSchema)]
struct SayAboutAnEventPayload {
    position: i64,
    action: String,
}

/// Retracts, doubts or lifts the doubt about any position.
struct SayAboutAnEvent;

impl CommandType for SayAboutAnEvent {
    type Payload = SayAboutAnEventPayload;
    type Event = BankingEvent;
    const NAME: &'static str = "SayAboutAnEvent";
    fn consistency_query() -> Vec<skilj_core::shared::QueryItemMapping> {
        vec![skilj_core::shared::QueryItemMapping::nothing()]
    }
    fn decide(payload: &Self::Payload, _events: &[Self::Event]) -> CommandDecision {
        use skilj::retraction::{doubt, lift_doubt, retract, RetractionGround};
        let event = match payload.action.as_str() {
            "doubt" => doubt(payload.position, "under investigation"),
            "lift" => lift_doubt(payload.position, "fine after all"),
            _ => retract(
                payload.position,
                RetractionGround::ProcessedWrongly,
                "wrong",
            ),
        };
        CommandDecision::Accepted {
            events: vec![event],
        }
    }
}

/// docs/architecture.md §236: `inspectEvent` says what has been said about the
/// event, the one thing about it `queryEvents` leaves out.
#[test]
fn inspect_event_says_whether_it_is_retracted_or_in_doubt() {
    runtime().block_on(async {
        if test_database_url().await.is_none() {
            return;
        }
        // Its own bounded context: `setup()`'s has a command using `snapshot()`,
        // which `build()` refuses next to retractions and doubts.
        let database_url = test_database_url().await.unwrap();
        let pool = skilj_core::db::connect(&database_url).await.unwrap();
        let role = Role {
            identity_subject_key: None,
            id: generate_token_id(),
            external_subject: unique_name("admin"),
            name: "Admin".to_string(),
            superadmin: false,
            status: RoleStatus::Active,
            created_at: test_now(),
            revoked_at: None,
        };
        skilj_core::db::insert_role(&pool, &role).await.unwrap();
        let bc_name = unique_name("accounts");
        let bounded_context = BoundedContext {
            name: bc_name.clone(),
            status: BoundedContextStatus::Active,
            created_at: test_now(),
            created_by: ContextCreator::SystemCreator,
            template: None,
        };
        skilj_core::db::insert_bounded_context(&pool, &bounded_context)
            .await
            .unwrap();
        skilj_core::db::insert_role_access_mapping(
            &pool,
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
        let (skilj, _) = Skilj::builder(database_url.clone())
            .pool_options(skilj_core::db::PgPoolOptions::new().max_connections(4))
            .identity_provider(IdpConfig::new(
                serve_jwks().await.parse().unwrap(),
                TEST_ISSUER,
                TEST_AUDIENCE,
                SigningAlgorithm::Rs256,
            ))
            .bounded_context(bc_name.clone())
            .retractions()
            .doubts()
            .event_type::<MoneyDeposited>()
            .command_type::<WithdrawMoney>()
            .command_type::<SayAboutAnEvent>()
            .reconciliation_role(role.external_subject.clone())
            .build()
            .await
            .unwrap();
        let jwt = sign_jwt(&role.external_subject);
        let router = skilj.graphql_router().await.unwrap();
        let submit = |name: &'static str, payload: String| {
            let (router, jwt, bc_name) = (router.clone(), jwt.clone(), bc_name.clone());
            async move {
                let response = graphql_request(
                    &router,
                    Some(&jwt),
                    SUBMIT_COMMAND_MUTATION,
                    json!({ "bc": bc_name, "name": name, "payload": payload }),
                )
                .await;
                assert_eq!(
                    response["data"]["submitCommand"]["accepted"], true,
                    "{response:?}"
                );
                response["data"]["submitCommand"]["triggeredEventSequences"][0]
                    .as_i64()
                    .unwrap()
            }
        };
        let say = |position: i64, action: &'static str| {
            submit(
                "SayAboutAnEvent",
                json!({ "position": position, "action": action }).to_string(),
            )
        };
        let inspect = |position: i64| {
            let (router, jwt, bc_name) = (router.clone(), jwt.clone(), bc_name.clone());
            async move {
                let response = graphql_request(
                    &router,
                    Some(&jwt),
                    "query($bc: String!, $seq: Int!) { \
                        inspectEvent(boundedContext: $bc, sequence: $seq) { \
                            retractedBy doubtedBy \
                        } \
                    }",
                    json!({ "bc": bc_name, "seq": position }),
                )
                .await;
                assert!(response.get("errors").is_none(), "{response:?}");
                (
                    response["data"]["inspectEvent"]["retractedBy"].as_i64(),
                    response["data"]["inspectEvent"]["doubtedBy"].as_i64(),
                )
            }
        };

        let position = submit("WithdrawMoney", r#"{"amount":20}"#.to_string()).await;
        assert_eq!(inspect(position).await, (None, None));
        let doubt = say(position, "doubt").await;
        assert_eq!(inspect(position).await, (None, Some(doubt)));
        say(position, "lift").await;
        assert_eq!(inspect(position).await, (None, None));
        say(position, "doubt").await;
        let retraction = say(position, "retract").await;
        assert_eq!(inspect(position).await, (Some(retraction), None));
    });
}

#[test]
fn full_business_surfaces_lifecycle_end_to_end() {
    runtime().block_on(async {
        if test_database_url().await.is_none() {
            return;
        }
        let (skilj, _pool, bc_name, jwt, _admin_role) = setup().await;
        let router = skilj.graphql_router().await.unwrap();

        // submitCommand - accepted path.
        let response = graphql_request(
            &router,
            Some(&jwt),
            SUBMIT_COMMAND_MUTATION,
            json!({ "bc": bc_name, "name": "WithdrawMoney", "payload": r#"{"amount":20}"# }),
        )
        .await;
        assert!(
            response.get("errors").is_none(),
            "unexpected errors: {response:?}"
        );
        assert_eq!(response["data"]["submitCommand"]["accepted"], true);
        let sequences = response["data"]["submitCommand"]["triggeredEventSequences"]
            .as_array()
            .unwrap();
        assert_eq!(sequences.len(), 1);
        let first_sequence = sequences[0].as_i64().unwrap();

        // submitCommand - a second, later command, for pagination below.
        let response = graphql_request(
            &router,
            Some(&jwt),
            SUBMIT_COMMAND_MUTATION,
            json!({ "bc": bc_name, "name": "WithdrawMoney", "payload": r#"{"amount":30}"# }),
        )
        .await;
        assert!(response.get("errors").is_none(), "unexpected errors: {response:?}");
        let second_sequence =
            response["data"]["submitCommand"]["triggeredEventSequences"][0].as_i64().unwrap();

        // submitCommand - rejected path renders as 200-shaped typed data,
        // not a GraphQL error (§5.4/§7.3).
        let response = graphql_request(
            &router,
            Some(&jwt),
            SUBMIT_COMMAND_MUTATION,
            json!({ "bc": bc_name, "name": "WithdrawMoney", "payload": r#"{"amount":5000}"# }),
        )
        .await;
        assert!(response.get("errors").is_none(), "unexpected errors: {response:?}");
        assert_eq!(response["data"]["submitCommand"]["accepted"], false);
        assert_eq!(response["data"]["submitCommand"]["rejectionKind"], "insufficient_funds");

        // submitCommand against a #[requires_role("treasury_officer")]
        // command type - rejected: the admin Role's own name is "Admin",
        // not "treasury_officer".
        let response = graphql_request(
            &router,
            Some(&jwt),
            SUBMIT_COMMAND_MUTATION,
            json!({ "bc": bc_name, "name": "CloseAccount", "payload": "{}" }),
        )
        .await;
        assert_eq!(
            response["errors"][0]["extensions"]["code"],
            "insufficient_role"
        );

        // The same command type succeeds for a Role actually named
        // "treasury_officer" - still needs its own admin grant.
        let officer_subject = unique_name("officer");
        let officer_role = Role {
            identity_subject_key: None,
            id: generate_token_id(),
            external_subject: officer_subject.clone(),
            name: "treasury_officer".to_string(),
            superadmin: false,
            status: RoleStatus::Active,
            created_at: test_now(),
            revoked_at: None,
        };
        skilj_core::db::insert_role(&_pool, &officer_role).await.unwrap();
        let officer_mapping = RoleAccessMapping {
            role: officer_role,
            bounded_context: skilj_core::db::get_bounded_context(&_pool, &bc_name)
                .await
                .unwrap()
                .unwrap(),
            level: AccessLevel::Admin,
            can_read_sensitive: false,
            scope: None,
            capabilities: Default::default(),
            delegable: Default::default(),
            status: RoleStatus::Active,
            created_at: test_now(),
            revoked_at: None,
        };
        skilj_core::db::insert_role_access_mapping(&_pool, &officer_mapping)
            .await
            .unwrap();
        let officer_jwt = sign_jwt(&officer_subject);

        let response = graphql_request(
            &router,
            Some(&officer_jwt),
            SUBMIT_COMMAND_MUTATION,
            json!({ "bc": bc_name, "name": "CloseAccount", "payload": "{}" }),
        )
        .await;
        assert!(response.get("errors").is_none(), "unexpected errors: {response:?}");
        assert_eq!(response["data"]["submitCommand"]["accepted"], true);

        // queryEvents - real pagination via afterSequence.
        let response = graphql_request(
            &router,
            Some(&jwt),
            "query($bc: String!, $after: Int) { \
                queryEvents(boundedContext: $bc, eventTypes: [], afterSequence: $after) { \
                    sequence payload \
                } \
            }",
            json!({ "bc": bc_name, "after": first_sequence }),
        )
        .await;
        assert!(response.get("errors").is_none(), "unexpected errors: {response:?}");
        let events = response["data"]["queryEvents"].as_array().unwrap();
        assert_eq!(events.len(), 1);
        assert_eq!(events[0]["sequence"], second_sequence);
        assert_eq!(events[0]["payload"], r#"{"amount":30}"#);

        // countEvents.
        let response = graphql_request(
            &router,
            Some(&jwt),
            "query($bc: String!) { countEvents(boundedContext: $bc, eventTypes: []) }",
            json!({ "bc": bc_name }),
        )
        .await;
        assert!(response.get("errors").is_none(), "unexpected errors: {response:?}");
        assert_eq!(response["data"]["countEvents"], 2);

        // inspectEvent.
        let response = graphql_request(
            &router,
            Some(&jwt),
            "query($bc: String!, $seq: Int!) { \
                inspectEvent(boundedContext: $bc, sequence: $seq) { \
                    renderedPayload event { origin { kind } } \
                } \
            }",
            json!({ "bc": bc_name, "seq": first_sequence }),
        )
        .await;
        assert!(response.get("errors").is_none(), "unexpected errors: {response:?}");
        assert_eq!(
            response["data"]["inspectEvent"]["renderedPayload"],
            r#"{"amount":20}"#
        );
        assert_eq!(
            response["data"]["inspectEvent"]["event"]["origin"]["kind"],
            "COMMAND_TRIGGERED"
        );

        // fetchCommands.
        let response = graphql_request(
            &router,
            Some(&jwt),
            "query($bc: String!) { fetchCommands(boundedContext: $bc, commandTypes: [\"WithdrawMoney\"]) { id payload } }",
            json!({ "bc": bc_name }),
        )
        .await;
        assert!(response.get("errors").is_none(), "unexpected errors: {response:?}");
        let commands = response["data"]["fetchCommands"].as_array().unwrap();
        assert_eq!(commands.len(), 2);

        // issue #18 - submitCommand echoes back the correlationId
        // it actually stored (the caller's own, verbatim), and both
        // queryEvents and fetchCommands can be scoped to exactly that one
        // transaction via their own new correlationId argument.
        let response = graphql_request(
            &router,
            Some(&jwt),
            "mutation($bc: String!, $name: String!, $payload: String!, $corr: String) { \
                submitCommand(boundedContext: $bc, commandTypeName: $name, payload: $payload, \
                    correlationId: $corr) { \
                    accepted triggeredEventSequences correlationId \
                } \
            }",
            json!({
                "bc": bc_name,
                "name": "WithdrawMoney",
                "payload": r#"{"amount":1}"#,
                "corr": "test-correlation-42",
            }),
        )
        .await;
        assert!(response.get("errors").is_none(), "unexpected errors: {response:?}");
        assert_eq!(response["data"]["submitCommand"]["accepted"], true);
        assert_eq!(
            response["data"]["submitCommand"]["correlationId"],
            "test-correlation-42"
        );
        let correlated_sequence = response["data"]["submitCommand"]["triggeredEventSequences"][0]
            .as_i64()
            .unwrap();

        let response = graphql_request(
            &router,
            Some(&jwt),
            "query($bc: String!, $corr: String) { \
                queryEvents(boundedContext: $bc, eventTypes: [], correlationId: $corr) { \
                    sequence \
                } \
            }",
            json!({ "bc": bc_name, "corr": "test-correlation-42" }),
        )
        .await;
        assert!(response.get("errors").is_none(), "unexpected errors: {response:?}");
        let correlated_events = response["data"]["queryEvents"].as_array().unwrap();
        assert_eq!(correlated_events.len(), 1);
        assert_eq!(correlated_events[0]["sequence"], correlated_sequence);

        let response = graphql_request(
            &router,
            Some(&jwt),
            "query($bc: String!, $corr: String) { \
                fetchCommands(boundedContext: $bc, commandTypes: [], correlationId: $corr) { payload } \
            }",
            json!({ "bc": bc_name, "corr": "test-correlation-42" }),
        )
        .await;
        assert!(response.get("errors").is_none(), "unexpected errors: {response:?}");
        let correlated_commands = response["data"]["fetchCommands"].as_array().unwrap();
        assert_eq!(
            correlated_commands,
            &vec![json!({ "payload": r#"{"amount":1}"# })]
        );

        // Gating: no caller at all is rejected for submitCommand, before
        // anything runs.
        let response = graphql_request(
            &router,
            None,
            SUBMIT_COMMAND_MUTATION,
            json!({ "bc": bc_name, "name": "WithdrawMoney", "payload": r#"{"amount":1}"# }),
        )
        .await;
        assert_eq!(response["errors"][0]["extensions"]["code"], "unauthenticated");
    });
}

const SUBMIT_COMMAND_WITH_IDEMPOTENCY_KEY_MUTATION: &str = "\
    mutation($bc: String!, $name: String!, $payload: String!, $key: String) { \
        submitCommand(boundedContext: $bc, commandTypeName: $name, payload: $payload, \
            idempotencyKey: $key) { \
            accepted triggeredEventSequences deduplicated \
        } \
    }";

/// issue #12, real end-to-end over GraphQL: a genuine retry
/// with the same `idempotencyKey` returns the identical
/// `triggeredEventSequences` and `deduplicated: true` - and only one
/// event actually exists, not just that the response looks right.
#[test]
fn an_external_read_token_never_sees_a_private_field() {
    runtime().block_on(async {
        if test_database_url().await.is_none() {
            return;
        }
        let (skilj, pool, bc_name, jwt, role) = setup().await;
        let graphql = skilj.graphql_router().await.unwrap();
        let submitted = graphql_request(
            &graphql,
            Some(&jwt),
            SUBMIT_COMMAND_MUTATION,
            json!({
                "bc": bc_name,
                "name": "AddTicketNote",
                "payload": json!({ "note": "do not leak" }).to_string()
            }),
        )
        .await;
        assert_eq!(submitted["errors"], serde_json::Value::Null, "{submitted}");
        assert_eq!(submitted["data"]["submitCommand"]["accepted"], json!(true));

        let mapping = skilj_core::db::get_active_role_access_mapping(&pool, &role.id, &bc_name)
            .await
            .unwrap()
            .expect("the setup admin mapping is active");
        let event_type = skilj_core::db::get_event_type(&pool, &bc_name, "TicketNoteAdded")
            .await
            .unwrap()
            .unwrap();
        let token = skilj_core::access_control::create_event_read_token(
            &mapping,
            &event_type,
            generate_token_id(),
            skilj_core::shared::generate_token_secret(),
            None,
            None,
            None,
            None,
            test_now(),
        )
        .unwrap();
        skilj_core::db::insert_event_read_token(&pool, &token)
            .await
            .unwrap();

        let request = Request::builder()
            .method("GET")
            .uri("/v1/events")
            .header(
                "authorization",
                format!("Bearer {}.{}", token.id, token.secret),
            )
            .body(Body::empty())
            .unwrap();
        let response = skilj.rest_router().oneshot(request).await.unwrap();
        assert_eq!(response.status(), StatusCode::OK);
        let body = response.into_body().collect().await.unwrap().to_bytes();
        let body: serde_json::Value = serde_json::from_slice(&body).unwrap();
        let events = body["events"].as_array().unwrap();
        assert_eq!(events.len(), 1, "{body}");
        assert_eq!(
            events[0]["payload"]["note"],
            serde_json::Value::Null,
            "{body}"
        );
        // The read token has no way to grant private visibility, and the
        // REST track redacts unconditionally rather than trusting the
        // stored payload to be ciphertext.
        assert!(!body.to_string().contains("do not leak"));
    });
}

#[test]
fn command_approval_lifecycle_end_to_end() {
    runtime().block_on(async {
        // This test recreates legacy duplicates. Startup in another test
        // would see them because it scans every bounded context in its database.
        let Some(db) = provision("skilj_graphql_approval_lifecycle_test").await else {
            return;
        };
        let (skilj, pool, bc_name, jwt, role) = setup_in_database(&db.database_url, |builder| {
            builder.concurrent_index_interval(None)
        })
        .await;
        let router = skilj.graphql_router().await.unwrap();
        let payload = json!({ "amount": 42 }).to_string();

        let command_type = db::get_command_type(&pool, &bc_name, "TransferMoney")
            .await.unwrap().unwrap();
        let stale_routing = db::approval_routing(&pool, &command_type, &role.id, &["transfer-1"])
            .await.unwrap();
        let retry_from_initial_miss = || {
            let authorised = skilj_core::event_store::CommandAuthorised {
                command_type: command_type.clone(),
                payload: payload.clone(),
                client_id: role.id.clone(),
                correlation_id: None,
                causation_id: None,
            };
            let pool = &pool;
            let routing = &stale_routing;
            async move {
                db::route_approval_submission_with(
                    pool, &authorised, Some("transfer-1"), None,
                    skilj_core::payload_limits::PayloadLimits::default(),
                    jiff::Timestamp::now(), routing,
                ).await.unwrap()
            }
        };
        let submitted = graphql_request(
            &router,
            Some(&jwt),
            "mutation($bc: String!, $name: String!, $payload: String!, $key: String) { \
                submitCommand(boundedContext: $bc, commandTypeName: $name, payload: $payload, idempotencyKey: $key) { \
                    accepted pendingApproval proposalId deduplicated rejectionReason \
                } \
            }",
            json!({
                "bc": bc_name,
                "name": "TransferMoney",
                "payload": payload,
                "key": "transfer-1"
            }),
        )
        .await;
        assert_eq!(submitted["errors"], serde_json::Value::Null, "{submitted}");
        let result = &submitted["data"]["submitCommand"];
        assert_eq!(result["accepted"], json!(false));
        assert_eq!(result["pendingApproval"], json!(true));
        let proposal_id = result["proposalId"]
            .as_str()
            .expect("a pending submission returns its proposal id")
            .to_string();

        // A repeated pending submission with the same key is the same
        // proposal, not a second one.
        let repeated = graphql_request(
            &router,
            Some(&jwt),
            SUBMIT_COMMAND_MUTATION_WITH_PROPOSAL,
            json!({
                "bc": bc_name,
                "name": "TransferMoney",
                "payload": payload,
                "key": "transfer-1"
            }),
        )
        .await;
        assert_eq!(repeated["errors"], serde_json::Value::Null, "{repeated}");
        assert_eq!(
            repeated["data"]["submitCommand"]["proposalId"],
            json!(proposal_id)
        );

        // Nothing was decided or stored as a command yet.
        let commands = graphql_request(
            &router,
            Some(&jwt),
            "query($bc: String!) { fetchCommands(boundedContext: $bc, commandTypes: [\"TransferMoney\"]) { id payload } }",
            json!({ "bc": bc_name }),
        )
        .await;
        assert_eq!(commands["errors"], serde_json::Value::Null, "{commands}");
        assert_eq!(
            commands["data"]["fetchCommands"]
                .as_array()
                .unwrap()
                .len(),
            0
        );

        let pending = graphql_request(
            &router,
            Some(&jwt),
            "query($bc: String!) { commandProposals(boundedContext: $bc, status: PENDING) { \
                id status commandTypeName payload proposedBy commandId \
            } }",
            json!({ "bc": bc_name }),
        )
        .await;
        assert_eq!(pending["errors"], serde_json::Value::Null, "{pending}");
        let list = pending["data"]["commandProposals"].as_array().unwrap();
        assert_eq!(list.len(), 1, "{pending}");
        assert_eq!(list[0]["id"], json!(proposal_id));
        assert_eq!(list[0]["status"], json!("PENDING"));
        assert_eq!(list[0]["commandTypeName"], json!("TransferMoney"));
        assert_eq!(list[0]["proposedBy"], json!(role.id));
        assert_eq!(list[0]["payload"], json!(payload));
        assert_eq!(list[0]["commandId"], serde_json::Value::Null);

        let mapping = db::get_active_role_access_mapping(&pool, &role.id, &bc_name)
            .await.unwrap().unwrap();
        db::claim_command_proposal(
            &pool, &bc_name, &proposal_id, &mapping,
            skilj_core::approvals::ProposalDecision::Approve, jiff::Timestamp::now(),
        ).await.unwrap();
        let approving = graphql_request(
            &router, Some(&jwt), SUBMIT_COMMAND_MUTATION_WITH_PROPOSAL,
            json!({"bc": bc_name, "name": "TransferMoney", "payload": payload, "key": "transfer-1"}),
        ).await;
        assert_eq!(approving["data"]["submitCommand"]["proposalId"], json!(proposal_id), "{approving}");
        let proposals = db::list_command_proposals(&pool, &bc_name, None, None, None, jiff::Timestamp::now())
            .await.unwrap();
        assert_eq!(proposals.len(), 1);
        assert_eq!(proposals[0].status, skilj_core::approvals::CommandProposalStatus::Approving);
        leave_claim_behind(&pool, &bc_name, &proposal_id, jiff::SignedDuration::from_mins(11)).await;

        let approved = graphql_request(
            &router,
            Some(&jwt),
            "mutation($bc: String!, $id: ID!) { approveCommand(boundedContext: $bc, proposalId: $id) { \
                accepted triggeredEventSequences proposal { id status commandId decidedByRoleId } \
            } }",
            json!({ "bc": bc_name, "id": proposal_id }),
        )
        .await;
        assert_eq!(approved["errors"], serde_json::Value::Null, "{approved}");
        let approved = &approved["data"]["approveCommand"];
        assert_eq!(approved["accepted"], json!(true));
        assert_eq!(
            approved["triggeredEventSequences"].as_array().unwrap().len(),
            1
        );
        assert_eq!(approved["proposal"]["status"], json!("APPROVED"));
        assert!(approved["proposal"]["commandId"].is_string());
        assert_eq!(approved["proposal"]["decidedByRoleId"], json!(role.id));

        let commands = graphql_request(
            &router,
            Some(&jwt),
            "query($bc: String!) { fetchCommands(boundedContext: $bc, commandTypes: [\"TransferMoney\"]) { id payload } }",
            json!({ "bc": bc_name }),
        )
        .await;
        assert_eq!(commands["errors"], serde_json::Value::Null, "{commands}");
        let commands = commands["data"]["fetchCommands"].as_array().unwrap();
        assert_eq!(commands.len(), 1);
        assert_eq!(commands[0]["payload"], json!(payload));

        let again = graphql_request(
            &router,
            Some(&jwt),
            "mutation($bc: String!, $id: ID!) { approveCommand(boundedContext: $bc, proposalId: $id) { accepted } }",
            json!({ "bc": bc_name, "id": proposal_id }),
        )
        .await;
        assert_eq!(
            again["errors"][0]["extensions"]["code"],
            json!("command_proposal_not_pending"),
            "{again}"
        );

        // The command has committed. Simulate a crash before finalization
        // and assert that the visible open proposal still wins.
        leave_claim_behind(&pool, &bc_name, &proposal_id, jiff::SignedDuration::from_mins(11)).await;
        let before_finalization = graphql_request(
            &router, Some(&jwt), SUBMIT_COMMAND_MUTATION_WITH_PROPOSAL,
            json!({"bc": bc_name, "name": "TransferMoney", "payload": payload, "key": "transfer-1"}),
        ).await;
        assert_eq!(before_finalization["data"]["submitCommand"]["proposalId"], json!(proposal_id), "{before_finalization}");
        assert!(matches!(
            retry_from_initial_miss().await,
            db::ApprovalSubmission::Proposal(id) if id == proposal_id
        ));
        let settled = graphql_request(
            &router, Some(&jwt), APPROVE_MUTATION,
            json!({"bc": bc_name, "id": proposal_id}),
        ).await;
        assert_eq!(settled["data"]["approveCommand"]["proposal"]["status"], json!("APPROVED"), "{settled}");
        assert_eq!(transfer_command_count(&router, &jwt, &bc_name).await, 1);

        assert!(matches!(
            retry_from_initial_miss().await,
            db::ApprovalSubmission::Deduplicated(sequences)
                if json!(sequences) == approved["triggeredEventSequences"]
        ));
        assert_eq!(db::list_command_proposals(
            &pool, &bc_name, None, None, None, jiff::Timestamp::now(),
        ).await.unwrap().len(), 1);
        // The key that proposal was submitted under now names an accepted
        // command: the duplicate returns the retained result directly.
        let duplicate = graphql_request(
            &router,
            Some(&jwt),
            SUBMIT_COMMAND_MUTATION_WITH_PROPOSAL,
            json!({
                "bc": bc_name,
                "name": "TransferMoney",
                "payload": payload,
                "key": "transfer-1"
            }),
        )
        .await;
        assert_eq!(duplicate["errors"], serde_json::Value::Null, "{duplicate}");
        assert_eq!(
            duplicate["data"]["submitCommand"]["pendingApproval"],
            json!(false)
        );
        assert_eq!(
            duplicate["data"]["submitCommand"]["deduplicated"],
            json!(true)
        );
        assert_eq!(
            duplicate["data"]["submitCommand"]["accepted"],
            json!(true)
        );

        // A proposal an approver rejects never becomes a command.
        let second = graphql_request(
            &router,
            Some(&jwt),
            "mutation($bc: String!, $name: String!, $payload: String!) { \
                submitCommand(boundedContext: $bc, commandTypeName: $name, payload: $payload) { \
                    proposalId \
                } \
            }",
            json!({ "bc": bc_name, "name": "TransferMoney", "payload": payload }),
        )
        .await;
        let second_id = second["data"]["submitCommand"]["proposalId"]
            .as_str()
            .unwrap()
            .to_string();
        let rejected = graphql_request(
            &router,
            Some(&jwt),
            "mutation($bc: String!, $id: ID!) { rejectCommand(boundedContext: $bc, proposalId: $id, reason: \"not today\") { \
                accepted rejectionReason proposal { status rejectionReason } \
            } }",
            json!({ "bc": bc_name, "id": second_id }),
        )
        .await;
        assert_eq!(rejected["errors"], serde_json::Value::Null, "{rejected}");
        let rejected = &rejected["data"]["rejectCommand"];
        assert_eq!(rejected["accepted"], json!(false));
        assert_eq!(rejected["proposal"]["status"], json!("REJECTED"));
        assert_eq!(rejected["proposal"]["rejectionReason"], json!("not today"));

        let commands = graphql_request(
            &router,
            Some(&jwt),
            "query($bc: String!) { fetchCommands(boundedContext: $bc, commandTypes: [\"TransferMoney\"]) { id } }",
            json!({ "bc": bc_name }),
        )
        .await;
        assert_eq!(
            commands["data"]["fetchCommands"].as_array().unwrap().len(),
            1,
            "a rejected proposal must not create a command"
        );

        // The approval policy is visible on the command type too.
        let command_type = graphql_request(
            &router,
            Some(&jwt),
            "query($bc: String!) { commandTypes(boundedContext: $bc) { \
                name requiresApproval approvalPolicy { approverRole deadlineSeconds allowsSelfApproval } \
            } }",
            json!({ "bc": bc_name }),
        )
        .await;
        assert_eq!(
            command_type["errors"], serde_json::Value::Null,
            "{command_type}"
        );
        let transfer = command_type["data"]["commandTypes"]
            .as_array()
            .unwrap()
            .iter()
            .find(|ct| ct["name"] == json!("TransferMoney"))
            .expect("TransferMoney is registered");
        assert_eq!(transfer["requiresApproval"], json!(true));
        assert_eq!(transfer["approvalPolicy"]["approverRole"], serde_json::Value::Null);
        assert_eq!(transfer["approvalPolicy"]["deadlineSeconds"], serde_json::Value::Null);
        assert_eq!(transfer["approvalPolicy"]["allowsSelfApproval"], json!(true));

        // Re-create a group the 0.4 pending-only index permitted. The
        // shared key already names the one command that committed above.
        let schema = format!("\"bc_{bc_name}\"");
        sqlx::raw_sql(sqlx::AssertSqlSafe(format!(
            "DROP INDEX {schema}.command_proposals_open_idempotency;
             CREATE UNIQUE INDEX command_proposals_pending_idempotency ON {schema}.command_proposals
                (command_type_name, metadata_client_id, idempotency_key)
             WHERE status = 'pending' AND idempotency_key IS NOT NULL"
        ))).execute(&pool).await.unwrap();
        leave_claim_behind(&pool, &bc_name, &proposal_id, jiff::SignedDuration::from_mins(11)).await;
        sqlx::query(sqlx::AssertSqlSafe(format!(
            "INSERT INTO {schema}.command_proposals
                 (id, command_type_name, payload, metadata_version, metadata_client_id,
                  metadata_created_at, status, idempotency_key, created_at, expires_at, decided_at)
             SELECT sibling.id, proposal.command_type_name, proposal.payload, proposal.metadata_version,
                 proposal.metadata_client_id, proposal.metadata_created_at, sibling.status,
                 proposal.idempotency_key, proposal.created_at, now() - interval '1 second',
                 now() - interval '11 minutes'
             FROM {schema}.command_proposals proposal CROSS JOIN
                 (VALUES ('expired-sibling', 'pending'), ('stale-sibling', 'approving')) AS sibling(id, status)
             WHERE proposal.id = $1"
        ))).bind(&proposal_id).execute(&pool).await.unwrap();
        let ids = [proposal_id.as_str(), "expired-sibling", "stale-sibling"];
        use skilj_core::approvals::{CommandProposalStatus, Error as ApprovalError};
        for (id, status) in ids.into_iter().zip([
            CommandProposalStatus::Approved,
            CommandProposalStatus::Expired,
            CommandProposalStatus::Approved,
        ]) {
            let result = db::reject_command_proposal(
                &pool, &bc_name, id, &mapping, Some("legacy sibling"), jiff::Timestamp::now(),
            ).await;
            match status {
                CommandProposalStatus::Approved => assert!(matches!(
                    result, Err(skilj_core::Error::Approvals(ApprovalError::ProposalNotPending { status: "approved" }))
                ), "{result:?}"),
                CommandProposalStatus::Expired => assert!(matches!(
                    result, Err(skilj_core::Error::Approvals(ApprovalError::ProposalExpired))
                ), "{result:?}"),
                _ => unreachable!("the retained-key settlement has one of two outcomes"),
            }
            let proposal = db::get_command_proposal(&pool, &bc_name, id).await.unwrap().unwrap();
            assert_eq!(proposal.status, status);
        }
        assert_eq!(db::delete_expired_idempotency_keys(
            &pool, &bc_name, jiff::Timestamp::now() + jiff::SignedDuration::from_secs(1), 100,
        ).await.unwrap(), 1);
        assert_eq!(transfer_command_count(&router, &jwt, &bc_name).await, 1);
        assert_eq!(db::list_events_for_bounded_context(&pool, &bc_name).await.unwrap().len(), 1);
        db::build_concurrent_indexes(&pool, &bc_name).await.unwrap();
    });
}

#[test]
fn command_approval_rejects_an_expired_proposal() {
    runtime().block_on(async {
        if test_database_url().await.is_none() {
            return;
        }
        let (skilj, pool, bc_name, jwt, _) = setup().await;
        // Self-approval on: this test is about expiry, approved by its proposer.
        let policy = skilj_core::approvals::CommandApprovalPolicy::new(None, Some(1))
            .allowing_self_approval(true);
        skilj_core::db::set_command_approval_policy(
            &pool,
            &bc_name,
            "TransferMoney",
            Some(&policy),
        )
        .await
        .unwrap();
        let router = skilj.graphql_router().await.unwrap();
        let submitted = graphql_request(
            &router,
            Some(&jwt),
            SUBMIT_COMMAND_MUTATION_WITH_PROPOSAL,
            json!({
                "bc": bc_name,
                "name": "TransferMoney",
                "payload": json!({ "amount": 1 }).to_string()
            }),
        )
        .await;
        let id = submitted["data"]["submitCommand"]["proposalId"]
            .as_str()
            .unwrap()
            .to_string();

        tokio::time::sleep(std::time::Duration::from_millis(1100)).await;
        let approved = graphql_request(
            &router,
            Some(&jwt),
            "mutation($bc: String!, $id: ID!) { approveCommand(boundedContext: $bc, proposalId: $id) { accepted } }",
            json!({ "bc": bc_name, "id": id }),
        )
        .await;
        assert_eq!(
            approved["errors"][0]["extensions"]["code"],
            json!("command_proposal_expired"),
            "{approved}"
        );

        let listed = graphql_request(
            &router,
            Some(&jwt),
            "query($bc: String!) { commandProposals(boundedContext: $bc) { id status } }",
            json!({ "bc": bc_name }),
        )
        .await;
        assert_eq!(listed["errors"], serde_json::Value::Null, "{listed}");
        assert_eq!(
            listed["data"]["commandProposals"][0]["status"],
            json!("EXPIRED")
        );
    });
}

/// An approval deadline above [`MAX_APPROVAL_DEADLINE_SECONDS`] is refused at
/// the policy gate with `invalid_approval_policy`, the upper-bound mirror of
/// the existing `<= 0` refusal. The boundary itself is accepted: the cap is
/// the largest value `now + deadline` can never overflow `jiff::Timestamp`
/// for, which is what `write_proposal` stamps onto `expires_at`.
#[test]
fn set_command_approval_policy_rejects_an_unbounded_deadline() {
    runtime().block_on(async {
        if test_database_url().await.is_none() {
            return;
        }
        let (_skilj, pool, bc_name, _jwt, _role) = setup().await;
        use skilj_core::approvals::{
            CommandApprovalPolicy, Error as ApprovalError, MAX_APPROVAL_DEADLINE_SECONDS,
        };
        use skilj_core::error::SkiljRejection;
        let cap = MAX_APPROVAL_DEADLINE_SECONDS;

        // i64::MAX: the value a compiled-in `approval_deadline_seconds()` impl
        // or an unenforced GraphQL `Int` argument can deliver. Previously
        // stored, later panicking every proposal write.
        let huge = CommandApprovalPolicy::new(None, Some(i64::MAX));
        let err = db::set_command_approval_policy(&pool, &bc_name, "TransferMoney", Some(&huge))
            .await
            .unwrap_err();
        assert!(
            matches!(
                err,
                skilj_core::Error::Approvals(ApprovalError::InvalidApprovalPolicy)
            ),
            "{err:?}"
        );
        assert_eq!(err.code(), "invalid_approval_policy");

        // One second over the cap: refused.
        let over = CommandApprovalPolicy::new(None, Some(cap + 1));
        let err = db::set_command_approval_policy(&pool, &bc_name, "TransferMoney", Some(&over))
            .await
            .unwrap_err();
        assert_eq!(err.code(), "invalid_approval_policy");

        // Exactly the cap: accepted, and the lower bound still holds (zero is
        // refused). `None` (no deadline) is accepted too.
        let at_cap = CommandApprovalPolicy::new(None, Some(cap)).allowing_self_approval(true);
        db::set_command_approval_policy(&pool, &bc_name, "TransferMoney", Some(&at_cap))
            .await
            .unwrap();
        let zero = CommandApprovalPolicy::new(None, Some(0));
        assert_eq!(
            db::set_command_approval_policy(&pool, &bc_name, "TransferMoney", Some(&zero))
                .await
                .unwrap_err()
                .code(),
            "invalid_approval_policy"
        );
        db::set_command_approval_policy(&pool, &bc_name, "TransferMoney", None)
            .await
            .unwrap();
    });
}

/// A stored deadline that overflows `now + deadline` no longer panics
/// `write_proposal`: the checked arithmetic surfaces `invalid_approval_policy`
/// instead. This is the defense-in-depth for a value that bypassed the
/// registration gate (an existing row from before the bound, or a direct DB
/// write past the CHECK). `propose_command` carries the policy directly, so a
/// huge deadline reaches `write_proposal` without ever touching the table.
#[test]
fn write_proposal_does_not_panic_on_an_overflowing_deadline() {
    runtime().block_on(async {
        if test_database_url().await.is_none() {
            return;
        }
        let (_skilj, pool, bc_name, _jwt, role) = setup().await;
        use skilj_core::approvals::{CommandApprovalPolicy, Error as ApprovalError};
        let command_type = db::get_command_type(&pool, &bc_name, "TransferMoney")
            .await
            .unwrap()
            .unwrap();
        let authorised = skilj_core::event_store::CommandAuthorised {
            command_type: command_type.clone(),
            payload: r#"{"amount":1}"#.to_string(),
            client_id: role.id.clone(),
            correlation_id: None,
            causation_id: None,
        };
        // A deadline of `i64::MAX` seconds: `now + SignedDuration::from_secs`
        // overflows `jiff::Timestamp`, which jiff 0.2's panicking `+` would
        // turn into a panic that drops the connection on every submission.
        let huge = CommandApprovalPolicy::new(None, Some(i64::MAX)).allowing_self_approval(true);
        let result = db::propose_command(
            &pool,
            &command_type,
            &authorised,
            &huge,
            Some("overflowing-deadline"),
            None,
            skilj_core::payload_limits::PayloadLimits::default(),
            jiff::Timestamp::now(),
        )
        .await;
        assert!(
            matches!(result, Err(skilj_core::Error::Approvals(ApprovalError::InvalidApprovalPolicy))),
            "an overflowing deadline must surface as invalid_approval_policy, not panic; got {result:?}"
        );
        // No proposal was written, so the bounded context's queue is clean.
        let now = jiff::Timestamp::now();
        let proposals = db::list_command_proposals(&pool, &bc_name, None, None, None, now)
            .await
            .unwrap();
        assert!(
            proposals.iter().all(|p| p.idempotency_key.as_deref() != Some("overflowing-deadline")),
            "no proposal should have been written for the overflowing deadline: {proposals:?}"
        );
    });
}

const SUBMIT_COMMAND_MUTATION_WITH_PROPOSAL: &str = "\
    mutation($bc: String!, $name: String!, $payload: String!, $key: String) { \
        submitCommand(boundedContext: $bc, commandTypeName: $name, payload: $payload, idempotencyKey: $key) { \
            accepted pendingApproval proposalId deduplicated \
        } \
    }";

#[test]
fn submit_command_deduplicates_a_repeated_idempotency_key_over_graphql() {
    runtime().block_on(async {
        if test_database_url().await.is_none() {
            return;
        }
        let (skilj, pool, bc_name, jwt, _admin_role) = setup().await;
        let router = skilj.graphql_router().await.unwrap();

        let variables = json!({
            "bc": bc_name,
            "name": "WithdrawMoney",
            "payload": r#"{"amount":20}"#,
            "key": "retry-1",
        });

        let first = graphql_request(
            &router,
            Some(&jwt),
            SUBMIT_COMMAND_WITH_IDEMPOTENCY_KEY_MUTATION,
            variables.clone(),
        )
        .await;
        assert!(
            first.get("errors").is_none(),
            "unexpected errors: {first:?}"
        );
        assert_eq!(first["data"]["submitCommand"]["accepted"], true);
        assert_eq!(first["data"]["submitCommand"]["deduplicated"], false);
        let first_sequences = first["data"]["submitCommand"]["triggeredEventSequences"].clone();

        let second = graphql_request(
            &router,
            Some(&jwt),
            SUBMIT_COMMAND_WITH_IDEMPOTENCY_KEY_MUTATION,
            variables,
        )
        .await;
        assert!(
            second.get("errors").is_none(),
            "unexpected errors: {second:?}"
        );
        assert_eq!(second["data"]["submitCommand"]["accepted"], true);
        assert_eq!(
            second["data"]["submitCommand"]["deduplicated"], true,
            "a repeated idempotencyKey must be reported as deduplicated"
        );
        assert_eq!(
            second["data"]["submitCommand"]["triggeredEventSequences"], first_sequences,
            "a dedup hit must return the *original* sequences, not a fresh decision"
        );

        let events = skilj_core::db::list_events_for_bounded_context(&pool, &bc_name)
            .await
            .unwrap();
        assert_eq!(
            events.len(),
            1,
            "a deduplicated retry must not double-apply the command"
        );
    });
}

/// Security-review finding on `CrossContextRoute` (docs/architecture.md
/// [§36](../../docs/architecture.md#cross-context-route)): a caller-supplied `idempotencyKey` using the reserved
/// `skilj-cross-context-route:` prefix must be rejected outright, not
/// silently accepted into the same shared `idempotency_keys` table
/// `CrossContextRoute`'s own background task writes into - see
/// `skilj_core::event_store::reject_reserved_idempotency_key`'s own doc
/// comment for why this matters.
#[test]
fn submit_command_rejects_a_reserved_idempotency_key_prefix_over_graphql() {
    runtime().block_on(async {
        if test_database_url().await.is_none() {
            return;
        }
        let (skilj, pool, bc_name, jwt, _admin_role) = setup().await;
        let router = skilj.graphql_router().await.unwrap();

        let variables = json!({
            "bc": bc_name,
            "name": "WithdrawMoney",
            "payload": r#"{"amount":20}"#,
            "key": "skilj-cross-context-route:some-other-route:42",
        });

        let response = graphql_request(
            &router,
            Some(&jwt),
            SUBMIT_COMMAND_WITH_IDEMPOTENCY_KEY_MUTATION,
            variables,
        )
        .await;
        assert_eq!(
            response["errors"][0]["extensions"]["code"],
            "reserved_idempotency_key_prefix"
        );

        // Nothing was written under that key, or at all.
        let events = skilj_core::db::list_events_for_bounded_context(&pool, &bc_name)
            .await
            .unwrap();
        assert_eq!(events.len(), 0);
    });
}

/// A rejection's `matchingEvents` (issue #7's DCB conflict
/// visualizer) is full raw event content - the same visibility
/// `queryEvents`/`countEvents`/`inspectEvent` require `Admin` level for.
/// `CommandSubmission` itself faces `WriteAccess` (any write-level grant
/// can submit), but a Write-level caller must not use a deliberately
/// forced rejection as a read side channel into event history they have
/// no query access to - `MatchingEventsRequiresAdminLevel` in
/// `specs/skilj.allium`.
#[test]
fn matching_events_is_only_returned_to_an_admin_level_caller() {
    runtime().block_on(async {
        if test_database_url().await.is_none() {
            return;
        }
        let (skilj, pool, bc_name, admin_jwt, _admin_role) = setup().await;
        let router = skilj.graphql_router().await.unwrap();

        const SUBMIT_COMMAND_WITH_MATCHING_EVENTS: &str = "\
            mutation($bc: String!, $name: String!, $payload: String!) { \
                submitCommand(boundedContext: $bc, commandTypeName: $name, payload: $payload) { \
                    accepted rejectionKind \
                    matchingEvents { sequence eventTypeName payload } \
                } \
            }";

        // Admin-level caller: a rejection returns matchingEvents - Some
        // even though this file's own WithdrawMoney fixture declares no
        // tags (so the set is empty), matching submit_command's own
        // "Some even when empty" contract (see command_submission.rs's
        // doc comment) - the point under test is presence vs absence of
        // the field by access level, not its contents.
        let response = graphql_request(
            &router,
            Some(&admin_jwt),
            SUBMIT_COMMAND_WITH_MATCHING_EVENTS,
            json!({ "bc": bc_name, "name": "WithdrawMoney", "payload": r#"{"amount":5000}"# }),
        )
        .await;
        assert!(response.get("errors").is_none(), "unexpected errors: {response:?}");
        assert_eq!(response["data"]["submitCommand"]["accepted"], false);
        assert_eq!(response["data"]["submitCommand"]["rejectionKind"], "insufficient_funds");
        assert!(
            response["data"]["submitCommand"]["matchingEvents"].is_array(),
            "an Admin-level caller's rejection must carry matchingEvents (even if empty): {response:?}"
        );

        // Write-level caller, same bounded context: submission itself
        // still succeeds (this surface faces WriteAccess), but the
        // identical rejection's matchingEvents is withheld.
        let write_subject = unique_name("write-only");
        let write_role = Role {
            identity_subject_key: None,
            id: generate_token_id(),
            external_subject: write_subject.clone(),
            name: "WriteOnly".to_string(),
            superadmin: false,
            status: RoleStatus::Active,
            created_at: test_now(),
            revoked_at: None,
        };
        skilj_core::db::insert_role(&pool, &write_role).await.unwrap();
        let write_mapping = RoleAccessMapping {
            role: write_role,
            bounded_context: skilj_core::db::get_bounded_context(&pool, &bc_name)
                .await
                .unwrap()
                .unwrap(),
            level: AccessLevel::Write,
            can_read_sensitive: false,
            scope: None,
            capabilities: Default::default(),
            delegable: Default::default(),
            status: RoleStatus::Active,
            created_at: test_now(),
            revoked_at: None,
        };
        skilj_core::db::insert_role_access_mapping(&pool, &write_mapping)
            .await
            .unwrap();
        let write_jwt = sign_jwt(&write_subject);

        let response = graphql_request(
            &router,
            Some(&write_jwt),
            SUBMIT_COMMAND_WITH_MATCHING_EVENTS,
            json!({ "bc": bc_name, "name": "WithdrawMoney", "payload": r#"{"amount":5000}"# }),
        )
        .await;
        assert!(response.get("errors").is_none(), "unexpected errors: {response:?}");
        assert_eq!(response["data"]["submitCommand"]["accepted"], false);
        assert_eq!(response["data"]["submitCommand"]["rejectionKind"], "insufficient_funds");
        assert!(
            response["data"]["submitCommand"]["matchingEvents"].is_null(),
            "a Write-level caller must not receive matchingEvents: {response:?}"
        );
    });
}

/// `inspectSnapshot` ([docs/architecture.md §19](../../docs/architecture.md#optional-snapshotting-matching-events)) - Admin-gated, `null`
/// for a real, registered snapshot that's simply never had a row
/// written yet (cold, not an error), and a real error for a
/// `snapshotName` that isn't registered at all.
/// `skilj-demo/tests/snapshot.rs` already proves `decide_from_snapshot`
/// itself end to end against real, tampered data - this test's own job
/// is the inspection endpoint alone.
#[test]
fn inspect_snapshot_is_admin_gated_null_when_cold_and_a_real_error_when_unregistered() {
    runtime().block_on(async {
        if test_database_url().await.is_none() {
            return;
        }
        let (skilj, _pool, bc_name, jwt, _admin_role) = setup().await;
        let router = skilj.graphql_router().await.unwrap();

        const INSPECT_SNAPSHOT: &str = "\
            query($bc: String!, $name: String!, $tagValue: String!) { \
                inspectSnapshot(boundedContext: $bc, snapshotName: $name, tagValue: $tagValue) { \
                    tagKey tagValue version asOfSequence state \
                } \
            }";

        let thing_id = unique_name("thing");

        // Cold: a real, registered snapshot, but nothing has ever been
        // written for this tag value.
        let response = graphql_request(
            &router,
            Some(&jwt),
            INSPECT_SNAPSHOT,
            json!({ "bc": bc_name, "name": "ThingTotalSnapshot", "tagValue": thing_id }),
        )
        .await;
        assert!(response.get("errors").is_none(), "unexpected errors: {response:?}");
        assert!(
            response["data"]["inspectSnapshot"].is_null(),
            "a real snapshot with nothing written yet must be null, not an error: {response:?}"
        );

        // Trigger a real DoThingFast, then force the background catch-up
        // tick a real deployment's own poll interval would eventually
        // run, so a real row exists to inspect.
        let response = graphql_request(
            &router,
            Some(&jwt),
            SUBMIT_COMMAND_MUTATION,
            json!({ "bc": bc_name, "name": "DoThingFast", "payload": format!(r#"{{"thing_id":"{thing_id}","amount":7}}"#) }),
        )
        .await;
        assert!(response.get("errors").is_none(), "unexpected errors: {response:?}");
        assert_eq!(response["data"]["submitCommand"]["accepted"], true);

        skilj_core::db::catch_up_snapshots(&_pool, &bc_name, skilj.snapshot_dispatcher().as_ref())
            .await
            .unwrap();

        let response = graphql_request(
            &router,
            Some(&jwt),
            INSPECT_SNAPSHOT,
            json!({ "bc": bc_name, "name": "ThingTotalSnapshot", "tagValue": thing_id }),
        )
        .await;
        assert!(response.get("errors").is_none(), "unexpected errors: {response:?}");
        assert_eq!(response["data"]["inspectSnapshot"]["tagKey"], "thing");
        assert_eq!(response["data"]["inspectSnapshot"]["tagValue"], thing_id);
        assert_eq!(response["data"]["inspectSnapshot"]["version"], 1);
        assert!(response["data"]["inspectSnapshot"]["asOfSequence"].as_i64().unwrap() >= 0);
        let state: serde_json::Value =
            serde_json::from_str(response["data"]["inspectSnapshot"]["state"].as_str().unwrap())
                .unwrap();
        assert_eq!(state["total"], 7);

        // An unregistered snapshot name is a real error, not null - the
        // caller named something that doesn't exist, distinguishable
        // from a real one that's simply cold.
        let response = graphql_request(
            &router,
            Some(&jwt),
            INSPECT_SNAPSHOT,
            json!({ "bc": bc_name, "name": "NoSuchSnapshot", "tagValue": thing_id }),
        )
        .await;
        assert_eq!(response["errors"][0]["extensions"]["code"], "Snapshot_not_found");

        // Admin-gated: a Write-level caller (mirroring the officer
        // fixture pattern already used above in this file) is rejected
        // before ever reaching the snapshot table.
        let write_subject = unique_name("write-only");
        let write_role = Role {
            identity_subject_key: None,
            id: generate_token_id(),
            external_subject: write_subject.clone(),
            name: "WriteOnly".to_string(),
            superadmin: false,
            status: RoleStatus::Active,
            created_at: test_now(),
            revoked_at: None,
        };
        skilj_core::db::insert_role(&_pool, &write_role).await.unwrap();
        let write_mapping = RoleAccessMapping {
            role: write_role,
            bounded_context: skilj_core::db::get_bounded_context(&_pool, &bc_name)
                .await
                .unwrap()
                .unwrap(),
            level: AccessLevel::Write,
            can_read_sensitive: false,
            scope: None,
            capabilities: Default::default(),
            delegable: Default::default(),
            status: RoleStatus::Active,
            created_at: test_now(),
            revoked_at: None,
        };
        skilj_core::db::insert_role_access_mapping(&_pool, &write_mapping)
            .await
            .unwrap();
        let write_jwt = sign_jwt(&write_subject);

        let response = graphql_request(
            &router,
            Some(&write_jwt),
            INSPECT_SNAPSHOT,
            json!({ "bc": bc_name, "name": "ThingTotalSnapshot", "tagValue": thing_id }),
        )
        .await;
        // With no admin grant anywhere, inspectSnapshot isn't in its schema.
        assert_unknown_field(&response, "inspectSnapshot");
    });
}

/// `inspectSnapshot`'s own owner-tag scoping (cross-tenant read fix,
/// docs/architecture.md's own write-up of these passes) - the real
/// vulnerability this whole pass fixes, end to end: before
/// `RoleAccessMapping.scope`/`Snapshot::OWNER_TAG_KEY` existed, any
/// active admin-level grant on this bounded context - `company-b`'s own
/// included - could inspect `company-a`'s own ticket snapshot by
/// `tagValue` alone. Uses `TicketTotalSnapshot` (`TAG_KEY: "ticket"`,
/// `OWNER_TAG_KEY: Some("company")`) - a distinct owner tag from the
/// snapshot's own keying tag, proving the derivation reads the *right*
/// one, not just `TAG_KEY` by coincidence.
#[test]
fn inspect_snapshot_scopes_by_owner_tag_and_fails_closed_on_an_unproven_one() {
    runtime().block_on(async {
        if test_database_url().await.is_none() {
            return;
        }
        let (skilj, pool, bc_name, admin_jwt, _admin_role) = setup().await;
        let router = skilj.graphql_router().await.unwrap();
        let bc = skilj_core::db::get_bounded_context(&pool, &bc_name)
            .await
            .unwrap()
            .unwrap();

        const INSPECT_SNAPSHOT: &str = "\
            query($bc: String!, $name: String!, $tagValue: String!) { \
                inspectSnapshot(boundedContext: $bc, snapshotName: $name, tagValue: $tagValue) { \
                    state \
                } \
            }";

        let ticket_id = unique_name("ticket");

        // A real TicketOpened for company-a, then force the background
        // catch-up tick, so a real row exists to inspect.
        let response = graphql_request(
            &router,
            Some(&admin_jwt),
            SUBMIT_COMMAND_MUTATION,
            json!({ "bc": bc_name, "name": "OpenTicket", "payload": format!(
                r#"{{"ticket_id":"{ticket_id}","company_id":"company-a","amount":100}}"#
            ) }),
        )
        .await;
        assert!(response.get("errors").is_none(), "unexpected errors: {response:?}");
        assert_eq!(response["data"]["submitCommand"]["accepted"], true);

        skilj_core::db::catch_up_snapshots(&pool, &bc_name, skilj.snapshot_dispatcher().as_ref())
            .await
            .unwrap();

        // Helper: a fresh Role with its own admin-level RoleAccessMapping
        // at the given `scope`, mirroring this file's own officer/write-only
        // fixture pattern.
        async fn scoped_admin_jwt(pool: &Pool, bc: &BoundedContext, scope: Option<&str>) -> String {
            let subject = unique_name("scoped-admin");
            let role = Role {
                identity_subject_key: None,
                id: generate_token_id(),
                external_subject: subject.clone(),
                name: "ScopedAdmin".to_string(),
                superadmin: false,
                status: RoleStatus::Active,
                created_at: test_now(),
                revoked_at: None,
            };
            skilj_core::db::insert_role(pool, &role).await.unwrap();
            let mapping = RoleAccessMapping {
                role,
                bounded_context: bc.clone(),
                level: AccessLevel::Admin,
                can_read_sensitive: false,
                scope: scope.map(str::to_string),
                capabilities: Default::default(),
                delegable: Default::default(),
                status: RoleStatus::Active,
                created_at: test_now(),
                revoked_at: None,
            };
            skilj_core::db::insert_role_access_mapping(pool, &mapping)
                .await
                .unwrap();
            sign_jwt(&subject)
        }

        // Its own company: allowed, real state.
        let company_a_jwt = scoped_admin_jwt(&pool, &bc, Some("company-a")).await;
        let response = graphql_request(
            &router,
            Some(&company_a_jwt),
            INSPECT_SNAPSHOT,
            json!({ "bc": bc_name, "name": "TicketTotalSnapshot", "tagValue": ticket_id }),
        )
        .await;
        assert!(response.get("errors").is_none(), "unexpected errors: {response:?}");
        let state: serde_json::Value =
            serde_json::from_str(response["data"]["inspectSnapshot"]["state"].as_str().unwrap())
                .unwrap();
        assert_eq!(state["total"], 100);

        // Company B's ticket: rejected - the concrete cross-tenant read
        // this pass closes.
        let company_b_jwt = scoped_admin_jwt(&pool, &bc, Some("company-b")).await;
        let response = graphql_request(
            &router,
            Some(&company_b_jwt),
            INSPECT_SNAPSHOT,
            json!({ "bc": bc_name, "name": "TicketTotalSnapshot", "tagValue": ticket_id }),
        )
        .await;
        assert_eq!(
            response["errors"][0]["extensions"]["code"],
            "grant_scope_mismatch"
        );

        // A never-touched tag_value: fail-closed the same way, not the
        // ordinary "cold" null - a scoped caller can't tell the two
        // apart (see SnapshotInspection's own GrantScopedToOwnerWhenDeclared).
        let response = graphql_request(
            &router,
            Some(&company_a_jwt),
            INSPECT_SNAPSHOT,
            json!({ "bc": bc_name, "name": "TicketTotalSnapshot", "tagValue": unique_name("never-touched") }),
        )
        .await;
        assert_eq!(
            response["errors"][0]["extensions"]["code"],
            "grant_scope_mismatch"
        );

        // An unscoped admin grant is unrestricted, deliberately - the
        // original admin fixture from setup().
        let response = graphql_request(
            &router,
            Some(&admin_jwt),
            INSPECT_SNAPSHOT,
            json!({ "bc": bc_name, "name": "TicketTotalSnapshot", "tagValue": ticket_id }),
        )
        .await;
        assert!(response.get("errors").is_none(), "unexpected errors: {response:?}");
        let state: serde_json::Value =
            serde_json::from_str(response["data"]["inspectSnapshot"]["state"].as_str().unwrap())
                .unwrap();
        assert_eq!(state["total"], 100);
    });
}

/// The private-field mechanism's own real end-to-end proof
/// (docs/architecture.md's own write-up of this pass): an `own`-kind
/// field defaults to visible only to its creator; a colleague sees it
/// only after a real `grantPrivateFieldAccessForEvent`, loses it again
/// after `revokePrivateFieldAccess`, and `listPrivateFieldGrants` reads
/// both states back.
#[test]
fn private_field_grant_lifecycle_end_to_end() {
    runtime().block_on(async {
        if test_database_url().await.is_none() {
            return;
        }
        let (skilj, pool, bc_name, creator_jwt, creator_role) = setup().await;
        let router = skilj.graphql_router().await.unwrap();
        let bc = skilj_core::db::get_bounded_context(&pool, &bc_name)
            .await
            .unwrap()
            .unwrap();

        // A second, ordinary Role on the same bounded context - the
        // colleague this test shares (and stops sharing) the note with.
        let colleague_subject = unique_name("colleague");
        let colleague_role = Role {
            identity_subject_key: None,
            id: generate_token_id(),
            external_subject: colleague_subject.clone(),
            name: "Colleague".to_string(),
            superadmin: false,
            status: RoleStatus::Active,
            created_at: test_now(),
            revoked_at: None,
        };
        skilj_core::db::insert_role(&pool, &colleague_role)
            .await
            .unwrap();
        let colleague_mapping = RoleAccessMapping {
            role: colleague_role.clone(),
            bounded_context: bc,
            level: AccessLevel::Admin,
            can_read_sensitive: false,
            scope: None,
            capabilities: Default::default(),
            delegable: Default::default(),
            status: RoleStatus::Active,
            created_at: test_now(),
            revoked_at: None,
        };
        skilj_core::db::insert_role_access_mapping(&pool, &colleague_mapping)
            .await
            .unwrap();
        let colleague_jwt = sign_jwt(&colleague_subject);

        const INSPECT_EVENT: &str = "\
            query($bc: String!, $seq: Int!) { \
                inspectEvent(boundedContext: $bc, sequence: $seq) { renderedPayload } \
            }";

        // The creator submits the command that creates the note.
        let response = graphql_request(
            &router,
            Some(&creator_jwt),
            SUBMIT_COMMAND_MUTATION,
            json!({ "bc": bc_name, "name": "AddTicketNote", "payload": r#"{"note":"call back Monday"}"# }),
        )
        .await;
        assert!(response.get("errors").is_none(), "unexpected errors: {response:?}");
        assert_eq!(response["data"]["submitCommand"]["accepted"], true);
        let sequence = response["data"]["submitCommand"]["triggeredEventSequences"][0]
            .as_i64()
            .unwrap();

        // The creator reads its own note back in full.
        let response = graphql_request(
            &router,
            Some(&creator_jwt),
            INSPECT_EVENT,
            json!({ "bc": bc_name, "seq": sequence }),
        )
        .await;
        assert!(response.get("errors").is_none(), "unexpected errors: {response:?}");
        assert_eq!(
            response["data"]["inspectEvent"]["renderedPayload"],
            r#"{"note":"call back Monday"}"#
        );

        // The colleague, with no grant yet, gets the record with the
        // private leaf redacted to null - not withheld, not an error.
        let response = graphql_request(
            &router,
            Some(&colleague_jwt),
            INSPECT_EVENT,
            json!({ "bc": bc_name, "seq": sequence }),
        )
        .await;
        assert!(response.get("errors").is_none(), "unexpected errors: {response:?}");
        assert_eq!(
            response["data"]["inspectEvent"]["renderedPayload"],
            r#"{"note":null}"#
        );

        // docs/architecture.md §177, the boundary: a private field is
        // redacted when the *event* is read, not before a projection folds
        // it. `LatestTicketNote` keeps the note in its state, so the same
        // colleague reads it there in full - which `build()` warns about.
        let type_name =
            skilj_graphql::projection_types::graphql_type_name(&bc_name, "LatestTicketNote");
        let response = graphql_request(
            &router,
            Some(&colleague_jwt),
            &format!(
                "query($bc: String!) {{ projection(boundedContext: $bc, name: \"LatestTicketNote\") \
                 {{ ... on {type_name} {{ note }} }} }}"
            ),
            json!({ "bc": bc_name }),
        )
        .await;
        assert!(response.get("errors").is_none(), "unexpected errors: {response:?}");
        assert_eq!(
            response["data"]["projection"]["note"], "call back Monday",
            "a projection's state is not redacted per reader"
        );

        // The creator shares this one record with the colleague.
        const GRANT_FOR_EVENT: &str = "\
            mutation($bc: String!, $grantee: ID!, $seq: Int!) { \
                grantPrivateFieldAccessForEvent(boundedContext: $bc, granteeRoleId: $grantee, eventSequence: $seq) { \
                    id status grantee { id } \
                } \
            }";
        let response = graphql_request(
            &router,
            Some(&creator_jwt),
            GRANT_FOR_EVENT,
            json!({ "bc": bc_name, "grantee": colleague_role.id, "seq": sequence }),
        )
        .await;
        assert!(response.get("errors").is_none(), "unexpected errors: {response:?}");
        assert_eq!(
            response["data"]["grantPrivateFieldAccessForEvent"]["status"],
            "ACTIVE"
        );
        assert_eq!(
            response["data"]["grantPrivateFieldAccessForEvent"]["grantee"]["id"],
            colleague_role.id
        );
        let grant_id = response["data"]["grantPrivateFieldAccessForEvent"]["id"]
            .as_str()
            .unwrap()
            .to_string();

        // The colleague now reads the note in full.
        let response = graphql_request(
            &router,
            Some(&colleague_jwt),
            INSPECT_EVENT,
            json!({ "bc": bc_name, "seq": sequence }),
        )
        .await;
        assert!(response.get("errors").is_none(), "unexpected errors: {response:?}");
        assert_eq!(
            response["data"]["inspectEvent"]["renderedPayload"],
            r#"{"note":"call back Monday"}"#
        );

        // The creator lists its own outgoing grants and finds it, active.
        const LIST_GRANTS: &str = "\
            query($bc: String!) { \
                listPrivateFieldGrants(boundedContext: $bc) { id status grantee { id } } \
            }";
        let response = graphql_request(
            &router,
            Some(&creator_jwt),
            LIST_GRANTS,
            json!({ "bc": bc_name }),
        )
        .await;
        assert!(response.get("errors").is_none(), "unexpected errors: {response:?}");
        let grants = response["data"]["listPrivateFieldGrants"].as_array().unwrap();
        assert_eq!(grants.len(), 1);
        assert_eq!(grants[0]["id"], grant_id);
        assert_eq!(grants[0]["status"], "ACTIVE");

        // The creator revokes it.
        const REVOKE_GRANT: &str = "\
            mutation($bc: String!, $id: ID!) { \
                revokePrivateFieldAccess(boundedContext: $bc, grantId: $id) { status } \
            }";
        let response = graphql_request(
            &router,
            Some(&creator_jwt),
            REVOKE_GRANT,
            json!({ "bc": bc_name, "id": grant_id }),
        )
        .await;
        assert!(response.get("errors").is_none(), "unexpected errors: {response:?}");
        assert_eq!(
            response["data"]["revokePrivateFieldAccess"]["status"],
            "REVOKED"
        );

        // Both changes are in the access trail, naming the grantee and
        // acting as the grantor (docs/architecture.md §229).
        let recorded: Vec<String> = skilj_core::db::list_events_for_bounded_context(
            &pool,
            skilj_core::bootstrap::ADMIN_BOUNDED_CONTEXT_NAME,
        )
        .await
        .unwrap()
        .into_iter()
        .filter(|event| event.payload.contains(&grant_id))
        .map(|event| {
            let payload: serde_json::Value = serde_json::from_str(&event.payload).unwrap();
            assert_eq!(payload["role_id"], colleague_role.id.as_str());
            assert_eq!(payload["actor_role_id"], creator_role.id.as_str());
            event.event_type.name.clone()
        })
        .collect();
        assert_eq!(
            recorded,
            vec!["PrivateFieldAccessGranted", "PrivateFieldAccessRevoked"]
        );

        // The colleague is redacted again - the same fail-closed answer
        // as before any grant ever existed.
        let response = graphql_request(
            &router,
            Some(&colleague_jwt),
            INSPECT_EVENT,
            json!({ "bc": bc_name, "seq": sequence }),
        )
        .await;
        assert!(response.get("errors").is_none(), "unexpected errors: {response:?}");
        assert_eq!(
            response["data"]["inspectEvent"]["renderedPayload"],
            r#"{"note":null}"#
        );

        // A grant may name the one field it shares (issue #155), and the
        // name comes back on the grant.
        const GRANT_FIELD: &str = "\
            mutation($bc: String!, $grantee: ID!, $seq: Int!, $field: String) { \
                grantPrivateFieldAccessForEvent(boundedContext: $bc, granteeRoleId: $grantee, eventSequence: $seq, field: $field) { \
                    id field \
                } \
            }";
        let response = graphql_request(
            &router,
            Some(&creator_jwt),
            GRANT_FIELD,
            json!({ "bc": bc_name, "grantee": colleague_role.id, "seq": sequence, "field": "note" }),
        )
        .await;
        assert!(response.get("errors").is_none(), "unexpected errors: {response:?}");
        let field_grant_id = response["data"]["grantPrivateFieldAccessForEvent"]["id"]
            .as_str()
            .unwrap()
            .to_string();
        assert_eq!(response["data"]["grantPrivateFieldAccessForEvent"]["field"], "note");
        let response = graphql_request(
            &router,
            Some(&colleague_jwt),
            INSPECT_EVENT,
            json!({ "bc": bc_name, "seq": sequence }),
        )
        .await;
        assert_eq!(
            response["data"]["inspectEvent"]["renderedPayload"],
            r#"{"note":"call back Monday"}"#
        );
        // Read back from the table, and recorded in the access trail.
        let stored = skilj_core::db::get_private_field_grant(&pool, &bc_name, &field_grant_id)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(stored.field.as_deref(), Some("note"));
        let trail = skilj_core::db::list_events_for_bounded_context(
            &pool,
            skilj_core::bootstrap::ADMIN_BOUNDED_CONTEXT_NAME,
        )
        .await
        .unwrap()
        .into_iter()
        .find(|event| event.payload.contains(&field_grant_id))
        .unwrap();
        let payload: serde_json::Value = serde_json::from_str(&trail.payload).unwrap();
        assert_eq!(payload["field"], "note");
        // A name the type doesn't declare private is refused, not recorded.
        let response = graphql_request(
            &router,
            Some(&creator_jwt),
            GRANT_FIELD,
            json!({ "bc": bc_name, "grantee": colleague_role.id, "seq": sequence, "field": "not_declared" }),
        )
        .await;
        assert_eq!(
            response["errors"][0]["extensions"]["code"],
            "private_field_not_declared",
            "{response:?}"
        );
        let response = graphql_request(
            &router,
            Some(&creator_jwt),
            REVOKE_GRANT,
            json!({ "bc": bc_name, "id": field_grant_id }),
        )
        .await;
        assert!(response.get("errors").is_none(), "unexpected errors: {response:?}");

        // A colleague with no grant of their own may not revoke - a
        // grantor-only action - nor may they list someone else's grants
        // without admin level, even though this colleague happens to
        // hold Admin here: naming a different grantor still requires it,
        // and this colleague is not that grantor's own admin.
        let response = graphql_request(
            &router,
            Some(&colleague_jwt),
            LIST_GRANTS,
            json!({ "bc": bc_name }),
        )
        .await;
        assert!(response.get("errors").is_none(), "unexpected errors: {response:?}");
        // The colleague's own outgoing grants: none made.
        assert_eq!(
            response["data"]["listPrivateFieldGrants"]
                .as_array()
                .unwrap()
                .len(),
            0
        );

        // Naming the creator as grantor from the colleague's own
        // (admin-level) mapping succeeds - any admin may audit any
        // grantor in its own bounded context.
        const LIST_GRANTS_FOR: &str = "\
            query($bc: String!, $grantor: ID!) { \
                listPrivateFieldGrants(boundedContext: $bc, grantorRoleId: $grantor) { id status } \
            }";
        let response = graphql_request(
            &router,
            Some(&colleague_jwt),
            LIST_GRANTS_FOR,
            json!({ "bc": bc_name, "grantor": creator_role.id }),
        )
        .await;
        assert!(response.get("errors").is_none(), "unexpected errors: {response:?}");
        let grants = response["data"]["listPrivateFieldGrants"].as_array().unwrap();
        assert_eq!(grants.len(), 2);
        assert!(grants.iter().all(|grant| grant["status"] == "REVOKED"));
    });
}

/// AC2 owner-scope enforcement end to end: records from two owners are created
/// by one unrestricted caller, whose mapping is then narrowed to `"acme"`.
/// Denied named-event, named-command, and blanket shares return
/// `grant_scope_mismatch`, write no grant rows or `PrivateFieldAccessGranted`
/// trail events, and leave rendered event and command payloads redacted for an
/// unrestricted grantee.
#[test]
fn private_field_grants_respect_owner_scope() {
    runtime().block_on(async {
        if test_database_url().await.is_none() {
            return;
        }
        let (skilj, pool, bc_name, creator_jwt, creator_role) = setup_with(|builder| {
            builder
                .event_type::<CaseNoteAdded>()
                .command_type::<AddCaseNote>()
        })
        .await;
        let router = skilj.graphql_router().await.unwrap();
        let bc = db::get_bounded_context(&pool, &bc_name)
            .await
            .unwrap()
            .unwrap();

        let grantee_subject = unique_name("grantee");
        let grantee_role = Role {
            identity_subject_key: None,
            id: generate_token_id(),
            external_subject: grantee_subject.clone(),
            name: "Grantee".to_string(),
            superadmin: false,
            status: RoleStatus::Active,
            created_at: test_now(),
            revoked_at: None,
        };
        db::insert_role(&pool, &grantee_role).await.unwrap();
        db::insert_role_access_mapping(
            &pool,
            &RoleAccessMapping {
                role: grantee_role.clone(),
                bounded_context: bc.clone(),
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
        let grantee_jwt = sign_jwt(&grantee_subject);

        let submit_case = |company: &str, note: &str| {
            let router = router.clone();
            let creator_jwt = creator_jwt.clone();
            let bc_name = bc_name.clone();
            let payload = json!({ "case_id": "c1", "company_id": company, "note": note });
            async move {
                let response = graphql_request(
                    &router,
                    Some(&creator_jwt),
                    SUBMIT_COMMAND_MUTATION,
                    json!({ "bc": bc_name, "name": "AddCaseNote", "payload": payload.to_string() }),
                )
                .await;
                assert!(response.get("errors").is_none(), "{response:?}");
                assert_eq!(response["data"]["submitCommand"]["accepted"], true);
                response["data"]["submitCommand"]["triggeredEventSequences"][0]
                    .as_i64()
                    .unwrap()
            }
        };
        let acme_seq = submit_case("acme", "acme-secret").await;
        let globex_seq = submit_case("globex", "globex-secret").await;

        let commands = db::list_commands_for_bounded_context(&pool, &bc_name)
            .await
            .unwrap();
        let acme_cmd_id = commands
            .iter()
            .find(|c| c.command_type.name == "AddCaseNote" && c.payload.contains("\"acme\""))
            .unwrap()
            .id
            .clone();
        let globex_cmd_id = commands
            .iter()
            .find(|c| c.command_type.name == "AddCaseNote" && c.payload.contains("\"globex\""))
            .unwrap()
            .id
            .clone();

        // Narrow the creator's active mapping from unscoped to "acme".
        db::revoke_role_access_mapping_with_trail(
            &pool,
            &creator_role.id,
            &bc_name,
            test_now(),
            &creator_role.id,
        )
        .await
        .unwrap();
        db::grant_role_access_mapping_with_trail(
            &pool,
            &RoleAccessMapping {
                role: creator_role.clone(),
                bounded_context: bc,
                level: AccessLevel::Admin,
                can_read_sensitive: false,
                scope: Some("acme".to_string()),
                capabilities: Default::default(),
                delegable: Default::default(),
                status: RoleStatus::Active,
                created_at: test_now(),
                revoked_at: None,
            },
            Some(&creator_role.id),
        )
        .await
        .unwrap();

        let code = |response: &serde_json::Value| {
            response["errors"][0]["extensions"]["code"]
                .as_str()
                .map(str::to_string)
        };
        const GRANT_EVENT: &str = "\
            mutation($bc: String!, $grantee: ID!, $seq: Int, $field: String) { \
                grantPrivateFieldAccessForEvent( \
                    boundedContext: $bc, granteeRoleId: $grantee, eventSequence: $seq, field: $field \
                ) { id status field } \
            }";
        const GRANT_COMMAND: &str = "\
            mutation($bc: String!, $grantee: ID!, $cmd: ID, $field: String) { \
                grantPrivateFieldAccessForCommand( \
                    boundedContext: $bc, granteeRoleId: $grantee, commandId: $cmd, field: $field \
                ) { id status field } \
            }";
        const INSPECT_EVENT: &str = "\
            query($bc: String!, $seq: Int!) { \
                inspectEvent(boundedContext: $bc, sequence: $seq) { \
                    renderedPayload event { origin { triggeringCommandPayload } } \
                } \
            }";
        const FETCH_COMMANDS: &str = "\
            query($bc: String!) { \
                fetchCommands(boundedContext: $bc, commandTypes: [\"AddCaseNote\"]) { id payload } \
            }";

        for field in [serde_json::Value::Null, json!("note")] {
            // Denied foreign event grant.
            let response = graphql_request(
                &router,
                Some(&creator_jwt),
                GRANT_EVENT,
                json!({ "bc": bc_name, "grantee": grantee_role.id, "seq": globex_seq, "field": field }),
            )
            .await;
            assert_eq!(
                code(&response).as_deref(),
                Some("grant_scope_mismatch"),
                "{response:?}"
            );

            // Denied foreign command grant.
            let response = graphql_request(
                &router,
                Some(&creator_jwt),
                GRANT_COMMAND,
                json!({ "bc": bc_name, "grantee": grantee_role.id, "cmd": globex_cmd_id, "field": field }),
            )
            .await;
            assert_eq!(
                code(&response).as_deref(),
                Some("grant_scope_mismatch"),
                "{response:?}"
            );

            // Denied blanket event grant from scoped caller.
            let response = graphql_request(
                &router,
                Some(&creator_jwt),
                GRANT_EVENT,
                json!({ "bc": bc_name, "grantee": grantee_role.id, "seq": null, "field": field }),
            )
            .await;
            assert_eq!(
                code(&response).as_deref(),
                Some("grant_scope_mismatch"),
                "{response:?}"
            );

            // Denied blanket command grant from scoped caller.
            let response = graphql_request(
                &router,
                Some(&creator_jwt),
                GRANT_COMMAND,
                json!({ "bc": bc_name, "grantee": grantee_role.id, "cmd": null, "field": field }),
            )
            .await;
            assert_eq!(
                code(&response).as_deref(),
                Some("grant_scope_mismatch"),
                "{response:?}"
            );
        }

        // Denied writes must persist zero grant rows and zero trail events.
        assert!(
            db::list_private_field_grants_for_context(&pool, &bc_name)
                .await
                .unwrap()
                .is_empty(),
            "denied shares persisted a grant row"
        );
        let granted_trail_count = db::list_events_for_bounded_context(
            &pool,
            skilj_core::bootstrap::ADMIN_BOUNDED_CONTEXT_NAME,
        )
        .await
        .unwrap()
        .into_iter()
        .filter(|e| e.event_type.name == "PrivateFieldAccessGranted")
        .filter(|e| {
            let p: serde_json::Value = serde_json::from_str(&e.payload).unwrap();
            p["bounded_context"] == bc_name.as_str() && p["role_id"] == grantee_role.id.as_str()
        })
        .count();
        assert_eq!(granted_trail_count, 0);

        let inspect_note = |seq: i64| {
            let router = router.clone();
            let grantee_jwt = grantee_jwt.clone();
            let bc_name = bc_name.clone();
            async move {
                let response = graphql_request(
                    &router,
                    Some(&grantee_jwt),
                    INSPECT_EVENT,
                    json!({ "bc": bc_name, "seq": seq }),
                )
                .await;
                assert!(response.get("errors").is_none(), "{response:?}");
                let parse = |v: &serde_json::Value| {
                    serde_json::from_str::<serde_json::Value>(v.as_str().unwrap()).unwrap()["note"]
                        .clone()
                };
                let inspected = &response["data"]["inspectEvent"];
                (
                    parse(&inspected["renderedPayload"]),
                    parse(&inspected["event"]["origin"]["triggeringCommandPayload"]),
                )
            }
        };
        let command_note = |cmd_id: &str| {
            let router = router.clone();
            let grantee_jwt = grantee_jwt.clone();
            let bc_name = bc_name.clone();
            let cmd_id = cmd_id.to_string();
            async move {
                let response = graphql_request(
                    &router,
                    Some(&grantee_jwt),
                    FETCH_COMMANDS,
                    json!({ "bc": bc_name }),
                )
                .await;
                assert!(response.get("errors").is_none(), "{response:?}");
                let payload = response["data"]["fetchCommands"]
                    .as_array()
                    .unwrap()
                    .iter()
                    .find(|c| c["id"] == cmd_id.as_str())
                    .unwrap()["payload"]
                    .as_str()
                    .unwrap();
                serde_json::from_str::<serde_json::Value>(payload).unwrap()["note"].clone()
            }
        };

        assert_eq!(inspect_note(globex_seq).await, (json!(null), json!(null)));
        assert_eq!(command_note(&globex_cmd_id).await, json!(null));
        assert_eq!(command_note(&acme_cmd_id).await, json!(null));

        // Same-owner event and command shares still succeed and unredact only "acme".
        let response = graphql_request(
            &router,
            Some(&creator_jwt),
            GRANT_EVENT,
            json!({ "bc": bc_name, "grantee": grantee_role.id, "seq": acme_seq, "field": null }),
        )
        .await;
        assert!(response.get("errors").is_none(), "{response:?}");
        let response = graphql_request(
            &router,
            Some(&creator_jwt),
            GRANT_COMMAND,
            json!({ "bc": bc_name, "grantee": grantee_role.id, "cmd": acme_cmd_id, "field": null }),
        )
        .await;
        assert!(response.get("errors").is_none(), "{response:?}");

        assert_eq!(
            inspect_note(acme_seq).await,
            (json!("acme-secret"), json!("acme-secret"))
        );
        assert_eq!(inspect_note(globex_seq).await, (json!(null), json!(null)));
        assert_eq!(command_note(&acme_cmd_id).await, json!("acme-secret"));
        assert_eq!(command_note(&globex_cmd_id).await, json!(null));

        skilj.shutdown(std::time::Duration::from_secs(10)).await;
        pool.close().await;
    });
}

/// AC2 oversight matrix for `listPrivateFieldGrants`: cross-grantor queries
/// authorize before looking up the foreign role id, so a scoped admin gets
/// `unscoped_admin_required` and a non-admin gets `insufficient_access_level`
/// for both existing and nonexistent foreign ids, while self-listing works for
/// every active caller and an unscoped admin keeps full oversight (receiving
/// `Role_not_found` for a missing grantor).
#[test]
fn private_field_grant_listing_authorizes_before_role_lookup() {
    runtime().block_on(async {
        if test_database_url().await.is_none() {
            return;
        }
        let (skilj, pool, bc_name, unscoped_admin_jwt, _unscoped_admin_role) =
            setup_with(|builder| {
                builder
                    .event_type::<CaseNoteAdded>()
                    .command_type::<AddCaseNote>()
            })
            .await;
        let router = skilj.graphql_router().await.unwrap();
        let bc = db::get_bounded_context(&pool, &bc_name)
            .await
            .unwrap()
            .unwrap();

        let seed_member = |prefix: &str, level: AccessLevel, scope: Option<&str>| {
            let pool = pool.clone();
            let bc = bc.clone();
            let prefix = prefix.to_string();
            let subject = unique_name(&prefix);
            let scope = scope.map(str::to_string);
            async move {
                let role = Role {
                    identity_subject_key: None,
                    id: generate_token_id(),
                    external_subject: subject.clone(),
                    name: prefix,
                    superadmin: false,
                    status: RoleStatus::Active,
                    created_at: test_now(),
                    revoked_at: None,
                };
                db::insert_role(&pool, &role).await.unwrap();
                db::insert_role_access_mapping(
                    &pool,
                    &RoleAccessMapping {
                        role: role.clone(),
                        bounded_context: bc,
                        level,
                        can_read_sensitive: false,
                        scope,
                        capabilities: Default::default(),
                        delegable: Default::default(),
                        status: RoleStatus::Active,
                        created_at: test_now(),
                        revoked_at: None,
                    },
                )
                .await
                .unwrap();
                (role, sign_jwt(&subject))
            }
        };

        let (other_grantor, other_jwt) =
            seed_member("other-grantor", AccessLevel::Write, Some("acme")).await;
        let (scoped_admin, scoped_admin_jwt) =
            seed_member("scoped-admin", AccessLevel::Admin, Some("acme")).await;
        let (scoped_reader, scoped_reader_jwt) =
            seed_member("scoped-reader", AccessLevel::Read, Some("acme")).await;
        let (unscoped_writer, unscoped_writer_jwt) =
            seed_member("unscoped-writer", AccessLevel::Write, None).await;
        let (grantee, _grantee_jwt) = seed_member("grantee", AccessLevel::Read, None).await;

        let share_acme_note = |jwt: &str, note: &str| {
            let router = router.clone();
            let jwt = jwt.to_string();
            let bc_name = bc_name.clone();
            let grantee_id = grantee.id.clone();
            let payload = json!({ "case_id": "c1", "company_id": "acme", "note": note });
            async move {
                let submitted = graphql_request(
                    &router,
                    Some(&jwt),
                    SUBMIT_COMMAND_MUTATION,
                    json!({ "bc": bc_name, "name": "AddCaseNote", "payload": payload.to_string() }),
                )
                .await;
                let seq = submitted["data"]["submitCommand"]["triggeredEventSequences"][0]
                    .as_i64()
                    .unwrap();
                let granted = graphql_request(
                    &router,
                    Some(&jwt),
                    "mutation($bc: String!, $grantee: ID!, $seq: Int!) { \
                        grantPrivateFieldAccessForEvent( \
                            boundedContext: $bc, granteeRoleId: $grantee, eventSequence: $seq \
                        ) { id } \
                    }",
                    json!({ "bc": bc_name, "grantee": grantee_id, "seq": seq }),
                )
                .await;
                assert!(granted.get("errors").is_none(), "{granted:?}");
                granted["data"]["grantPrivateFieldAccessForEvent"]["id"]
                    .as_str()
                    .unwrap()
                    .to_string()
            }
        };
        let other_grant_id = share_acme_note(&other_jwt, "other-note").await;
        let scoped_admin_grant_id = share_acme_note(&scoped_admin_jwt, "admin-note").await;

        const LIST_OMITTED: &str = "\
            query($bc: String!) { listPrivateFieldGrants(boundedContext: $bc) { id } }";
        const LIST_FOR: &str = "\
            query($bc: String!, $grantor: ID!) { \
                listPrivateFieldGrants(boundedContext: $bc, grantorRoleId: $grantor) { id } \
            }";
        let code = |response: &serde_json::Value| {
            response["errors"][0]["extensions"]["code"]
                .as_str()
                .map(str::to_string)
        };
        let missing_id = "missing-role-id";

        // Scoped admin is denied before foreign role lookup.
        for target in [other_grantor.id.as_str(), missing_id] {
            let response = graphql_request(
                &router,
                Some(&scoped_admin_jwt),
                LIST_FOR,
                json!({ "bc": bc_name, "grantor": target }),
            )
            .await;
            assert_eq!(
                code(&response).as_deref(),
                Some("unscoped_admin_required"),
                "target={target} response={response:?}"
            );
        }

        // Non-admins are denied with insufficient_access_level before foreign role lookup.
        for jwt in [&scoped_reader_jwt, &unscoped_writer_jwt] {
            for target in [other_grantor.id.as_str(), missing_id] {
                let response = graphql_request(
                    &router,
                    Some(jwt),
                    LIST_FOR,
                    json!({ "bc": bc_name, "grantor": target }),
                )
                .await;
                assert_eq!(
                    code(&response).as_deref(),
                    Some("insufficient_access_level"),
                    "target={target} response={response:?}"
                );
            }
        }

        // Self-listing (omitted and explicit) works for every active caller.
        for (role, jwt, expected_ids) in [
            (&scoped_reader, &scoped_reader_jwt, vec![]),
            (&unscoped_writer, &unscoped_writer_jwt, vec![]),
            (
                &scoped_admin,
                &scoped_admin_jwt,
                vec![scoped_admin_grant_id.as_str()],
            ),
        ] {
            for (query, vars) in [
                (LIST_OMITTED, json!({ "bc": bc_name })),
                (LIST_FOR, json!({ "bc": bc_name, "grantor": role.id })),
            ] {
                let response = graphql_request(&router, Some(jwt), query, vars).await;
                assert!(response.get("errors").is_none(), "{response:?}");
                let ids: Vec<&str> = response["data"]["listPrivateFieldGrants"]
                    .as_array()
                    .unwrap()
                    .iter()
                    .map(|g| g["id"].as_str().unwrap())
                    .collect();
                assert_eq!(ids, expected_ids);
            }
        }

        // Unscoped admin lists another grantor and gets Role_not_found for a missing one.
        let response = graphql_request(
            &router,
            Some(&unscoped_admin_jwt),
            LIST_FOR,
            json!({ "bc": bc_name, "grantor": other_grantor.id }),
        )
        .await;
        assert!(response.get("errors").is_none(), "{response:?}");
        let ids: Vec<&str> = response["data"]["listPrivateFieldGrants"]
            .as_array()
            .unwrap()
            .iter()
            .map(|g| g["id"].as_str().unwrap())
            .collect();
        assert_eq!(ids, vec![other_grant_id.as_str()]);

        let response = graphql_request(
            &router,
            Some(&unscoped_admin_jwt),
            LIST_FOR,
            json!({ "bc": bc_name, "grantor": missing_id }),
        )
        .await;
        assert_eq!(
            code(&response).as_deref(),
            Some("Role_not_found"),
            "{response:?}"
        );

        skilj.shutdown(std::time::Duration::from_secs(10)).await;
        pool.close().await;
    });
}

/// `queryEvents` serves at most `max_events_per_read` events (3 here),
/// oldest first, and a caller pages on with `afterSequence` = the last
/// one's `sequence`. With a two-event cache window, the early pages come
/// from the bounded-context-wide Postgres read, `LIMIT`ed per chunk.
#[test]
fn query_events_serves_bounded_pages_over_graphql() {
    runtime().block_on(async {
        if test_database_url().await.is_none() {
            return;
        }
        let (skilj, _pool, bc_name, jwt, _role) = setup_with(|builder| {
            builder
                .max_events_per_read(3)
                .event_cache_warm_up_count(2)
        })
        .await;
        let router = skilj.graphql_router().await.unwrap();
        for amount in 1..=7 {
            let response = graphql_request(
                &router,
                Some(&jwt),
                SUBMIT_COMMAND_MUTATION,
                json!({
                    "bc": bc_name,
                    "name": "WithdrawMoney",
                    "payload": format!(r#"{{"amount":{amount}}}"#),
                }),
            )
            .await;
            assert_eq!(response["data"]["submitCommand"]["accepted"], true, "{response:?}");
        }

        let mut after: Option<i64> = None;
        let mut pages = Vec::new();
        loop {
            let response = graphql_request(
                &router,
                Some(&jwt),
                "query($bc: String!, $after: Int) { \
                    queryEvents(boundedContext: $bc, eventTypes: [\"MoneyDeposited\"], afterSequence: $after) \
                    { sequence payload } }",
                json!({ "bc": bc_name, "after": after }),
            )
            .await;
            assert!(response.get("errors").is_none(), "{response:?}");
            let events = response["data"]["queryEvents"].as_array().unwrap().clone();
            if events.is_empty() {
                break;
            }
            after = events.last().unwrap()["sequence"].as_i64();
            pages.push(
                events
                    .iter()
                    .map(|e| {
                        serde_json::from_str::<serde_json::Value>(e["payload"].as_str().unwrap())
                            .unwrap()["amount"]
                            .as_i64()
                            .unwrap()
                    })
                    .collect::<Vec<_>>(),
            );
        }
        assert_eq!(pages, vec![vec![1, 2, 3], vec![4, 5, 6], vec![7]]);

        // countEvents stays a total over everything - summed across the
        // same three chunks, not capped at one.
        let response = graphql_request(
            &router,
            Some(&jwt),
            "query($bc: String!) { countEvents(boundedContext: $bc, eventTypes: [\"MoneyDeposited\"]) }",
            json!({ "bc": bc_name }),
        )
        .await;
        assert_eq!(response["data"]["countEvents"], 7, "{response:?}");
    });
}

/// docs/architecture.md §108: a tag-filtered `queryEvents` pages the same
/// way, reading through the tag index a chunk at a time, and a
/// tag-filtered `countEvents` sums over every chunk. Another tag's events,
/// interleaved, are never served or counted.
#[test]
fn tagged_query_events_serves_bounded_pages_over_graphql() {
    runtime().block_on(async {
        if test_database_url().await.is_none() {
            return;
        }
        let (skilj, _pool, bc_name, jwt, _role) =
            setup_with(|builder| builder.max_events_per_read(3)).await;
        let router = skilj.graphql_router().await.unwrap();
        for amount in 1..=7 {
            for thing in ["t1", "t2"] {
                let response = graphql_request(
                    &router,
                    Some(&jwt),
                    SUBMIT_COMMAND_MUTATION,
                    json!({
                        "bc": bc_name,
                        "name": "DoThingFast",
                        "payload": format!(r#"{{"thing_id":"{thing}","amount":{amount}}}"#),
                    }),
                )
                .await;
                assert_eq!(response["data"]["submitCommand"]["accepted"], true, "{response:?}");
            }
        }

        let mut after: Option<i64> = None;
        let mut pages = Vec::new();
        loop {
            let response = graphql_request(
                &router,
                Some(&jwt),
                "query($bc: String!, $after: Int) { \
                    queryEvents(boundedContext: $bc, eventTypes: [\"ThingHappened\"], \
                    tags: [{ key: \"thing\", value: \"t1\" }], afterSequence: $after) \
                    { sequence payload } }",
                json!({ "bc": bc_name, "after": after }),
            )
            .await;
            assert!(response.get("errors").is_none(), "{response:?}");
            let events = response["data"]["queryEvents"].as_array().unwrap().clone();
            if events.is_empty() {
                break;
            }
            after = events.last().unwrap()["sequence"].as_i64();
            pages.push(
                events
                    .iter()
                    .map(|e| {
                        let payload: serde_json::Value =
                            serde_json::from_str(e["payload"].as_str().unwrap()).unwrap();
                        assert_eq!(payload["thing_id"], "t1");
                        payload["amount"].as_i64().unwrap()
                    })
                    .collect::<Vec<_>>(),
            );
        }
        assert_eq!(pages, vec![vec![1, 2, 3], vec![4, 5, 6], vec![7]]);

        let response = graphql_request(
            &router,
            Some(&jwt),
            "query($bc: String!) { countEvents(boundedContext: $bc, eventTypes: [\"ThingHappened\"], \
                tags: [{ key: \"thing\", value: \"t1\" }]) }",
            json!({ "bc": bc_name }),
        )
        .await;
        assert_eq!(response["data"]["countEvents"], 7, "{response:?}");
    });
}

/// `fetchCommands` serves at most `max_events_per_read` commands (3
/// here) in the order they were recorded, and a caller pages on with
/// `afterCommandId` = the last one's `id`. An unknown `afterCommandId` is
/// `Command_not_found`, not a silent restart from the beginning.
#[test]
fn fetch_commands_serves_bounded_pages_over_graphql() {
    runtime().block_on(async {
        if test_database_url().await.is_none() {
            return;
        }
        let (skilj, _pool, bc_name, jwt, _role) =
            setup_with(|builder| builder.max_events_per_read(3)).await;
        let router = skilj.graphql_router().await.unwrap();
        for amount in 1..=7 {
            let response = graphql_request(
                &router,
                Some(&jwt),
                SUBMIT_COMMAND_MUTATION,
                json!({
                    "bc": bc_name,
                    "name": "WithdrawMoney",
                    "payload": format!(r#"{{"amount":{amount}}}"#),
                }),
            )
            .await;
            assert_eq!(response["data"]["submitCommand"]["accepted"], true, "{response:?}");
        }

        let query = "query($bc: String!, $after: String) { \
            fetchCommands(boundedContext: $bc, commandTypes: [\"WithdrawMoney\"], afterCommandId: $after) \
            { id createdAt payload } }";
        let mut after: Option<String> = None;
        let mut pages = Vec::new();
        loop {
            let response =
                graphql_request(&router, Some(&jwt), query, json!({ "bc": bc_name, "after": after }))
                    .await;
            assert!(response.get("errors").is_none(), "{response:?}");
            let commands = response["data"]["fetchCommands"].as_array().unwrap().clone();
            if commands.is_empty() {
                break;
            }
            assert!(commands.iter().all(|c| c["createdAt"].is_string()));
            after = commands.last().unwrap()["id"].as_str().map(str::to_string);
            pages.push(
                commands
                    .iter()
                    .map(|c| {
                        serde_json::from_str::<serde_json::Value>(c["payload"].as_str().unwrap())
                            .unwrap()["amount"]
                            .as_i64()
                            .unwrap()
                    })
                    .collect::<Vec<_>>(),
            );
        }
        assert_eq!(pages, vec![vec![1, 2, 3], vec![4, 5, 6], vec![7]]);

        let response = graphql_request(
            &router,
            Some(&jwt),
            query,
            json!({ "bc": bc_name, "after": "no-such-command" }),
        )
        .await;
        assert_eq!(
            response["errors"][0]["extensions"]["code"], "Command_not_found",
            "{response:?}"
        );
    });
}

/// The standard full introspection query (graphql-js `getIntrospectionQuery`),
/// what GraphiQL and codegen tools send - must stay within every limit.
const FULL_INTROSPECTION_QUERY: &str = r#"
query IntrospectionQuery {
  __schema {
    queryType { name } mutationType { name } subscriptionType { name }
    types { ...FullType }
    directives { name description locations args { ...InputValue } }
  }
}
fragment FullType on __Type {
  kind name description
  fields(includeDeprecated: true) {
    name description args { ...InputValue } type { ...TypeRef } isDeprecated deprecationReason
  }
  inputFields { ...InputValue }
  interfaces { ...TypeRef }
  enumValues(includeDeprecated: true) { name description isDeprecated deprecationReason }
  possibleTypes { ...TypeRef }
}
fragment InputValue on __InputValue { name description type { ...TypeRef } defaultValue }
fragment TypeRef on __Type {
  kind name
  ofType { kind name ofType { kind name ofType { kind name ofType { kind name
    ofType { kind name ofType { kind name ofType { kind name ofType { kind name } } } } } } } }
}
"#;

/// `/graphql` is bounded before anything else runs: an oversized body is
/// refused with 413 even unauthenticated (the body used to be read whole,
/// with no cap, before the handler's auth check); a query aliasing an
/// expensive list field many times is refused (each alias would otherwise
/// get its own full page, multiplying `max_events_per_read`); and so is a
/// query nested absurdly deep. The standard introspection query still
/// passes all of it.
#[test]
fn graphql_requests_are_bounded_in_size_depth_and_expensive_fields() {
    runtime().block_on(async {
        if test_database_url().await.is_none() {
            return;
        }
        let (skilj, _pool, bc_name, jwt, _role) = setup().await;
        let router = skilj.graphql_router().await.unwrap();

        let huge = json!({
            "query": "{ __typename }",
            "variables": { "padding": "x".repeat(3 * 1024 * 1024) },
        })
        .to_string();
        let response = router
            .clone()
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri("/graphql")
                    .header("content-type", "application/json")
                    .body(Body::from(huge))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::PAYLOAD_TOO_LARGE);

        let aliases: String = (0..20)
            .map(|i| format!(r#"c{i}: countEvents(boundedContext: $bc, eventTypes: []) "#))
            .collect();
        let response = graphql_request(
            &router,
            Some(&jwt),
            &format!("query($bc: String!) {{ {aliases} }}"),
            json!({ "bc": bc_name }),
        )
        .await;
        assert_eq!(
            response["errors"][0]["extensions"]["code"], "query_too_expensive",
            "{response:?}"
        );

        // `dryRunCommand` reads stored history per call, so aliasing it past
        // the budget must be refused the same way `countEvents` is - the
        // budget check runs before validation, so the arguments need only
        // parse, not resolve.
        let dry_aliases: String = (0..20)
            .map(|i| {
                format!(
                    "d{i}: dryRunCommand(boundedContext: $bc, commandTypeName: $name, \
                     payload: $payload) {{ accepted }} "
                )
            })
            .collect();
        let response = graphql_request(
            &router,
            Some(&jwt),
            &format!("query($bc: String!, $name: String!, $payload: String!) {{ {dry_aliases} }}"),
            json!({ "bc": bc_name, "name": "CreditLedger", "payload": "{}" }),
        )
        .await;
        assert_eq!(
            response["errors"][0]["extensions"]["code"], "query_too_expensive",
            "{response:?}"
        );

        let deep = format!(
            "{{ __schema {{ types {{ fields {{ type {}name{} }} }} }} }}",
            "{ ofType ".repeat(30),
            " }".repeat(30)
        );
        let response = graphql_request(&router, Some(&jwt), &deep, json!({})).await;
        assert!(response.get("errors").is_some(), "{response:?}");

        let response =
            graphql_request(&router, Some(&jwt), FULL_INTROSPECTION_QUERY, json!({})).await;
        assert!(response.get("errors").is_none(), "{response:?}");
        assert!(
            response["data"]["__schema"]["types"]
                .as_array()
                .unwrap()
                .len()
                > 10
        );
    });
}

/// `matchingEvents` is served the way `queryEvents` serves events
/// (docs/architecture.md §118). It used to return every matching event
/// raw: private fields in plaintext to any Admin, events of other owners
/// to a scope-restricted one, and no bound on how many. Three notes on one
/// case - two for globex, one for acme - and a cap of 2:
/// - their author sees the latest two in full, marked truncated;
/// - an unscoped Admin without a grant sees the same two, notes redacted;
/// - an Admin scoped to acme sees only acme's note, redacted, untruncated,
///   though the decision itself was made against all three.
#[test]
fn matching_events_are_scoped_redacted_and_capped() {
    runtime().block_on(async {
        if test_database_url().await.is_none() {
            return;
        }
        let (skilj, pool, bc_name, author_jwt, _author_role) = setup_with(|builder| {
            builder
                .max_events_per_read(2)
                .event_type::<CaseNoteAdded>()
                .command_type::<AddCaseNote>()
                .command_type::<CloseCase>()
        })
        .await;
        let router = skilj.graphql_router().await.unwrap();
        let bc = skilj_core::db::get_bounded_context(&pool, &bc_name)
            .await
            .unwrap()
            .unwrap();

        let admin_jwt = |name: &str, scope: Option<&str>| {
            let (pool, bc) = (pool.clone(), bc.clone());
            let subject = unique_name(name);
            let scope = scope.map(str::to_string);
            async move {
                let role = Role {
                    identity_subject_key: None,
                    id: generate_token_id(),
                    external_subject: subject.clone(),
                    name: "Colleague".to_string(),
                    superadmin: false,
                    status: RoleStatus::Active,
                    created_at: test_now(),
                    revoked_at: None,
                };
                skilj_core::db::insert_role(&pool, &role).await.unwrap();
                skilj_core::db::insert_role_access_mapping(
                    &pool,
                    &RoleAccessMapping {
                        role,
                        bounded_context: bc,
                        level: AccessLevel::Admin,
                        can_read_sensitive: false,
                        scope,
                        capabilities: Default::default(),
                        delegable: Default::default(),
                        status: RoleStatus::Active,
                        created_at: test_now(),
                        revoked_at: None,
                    },
                )
                .await
                .unwrap();
                sign_jwt(&subject)
            }
        };
        let colleague_jwt = admin_jwt("colleague", None).await;
        let acme_jwt = admin_jwt("acme-admin", Some("acme")).await;

        for (company, note) in [("globex", "g1"), ("acme", "a1"), ("globex", "g2")] {
            let payload = json!({ "case_id": "c1", "company_id": company, "note": note });
            let response = graphql_request(
                &router,
                Some(&author_jwt),
                SUBMIT_COMMAND_MUTATION,
                json!({ "bc": bc_name, "name": "AddCaseNote", "payload": payload.to_string() }),
            )
            .await;
            assert_eq!(response["data"]["submitCommand"]["accepted"], true, "{response:?}");
        }

        let close = |jwt: String, company: &'static str| {
            let (router, bc_name) = (router.clone(), bc_name.clone());
            async move {
                let payload = json!({ "case_id": "c1", "company_id": company });
                let response = graphql_request(
                    &router,
                    Some(&jwt),
                    "mutation($bc: String!, $payload: String!) { \
                        submitCommand(boundedContext: $bc, commandTypeName: \"CloseCase\", payload: $payload) { \
                            accepted rejectionKind matchingEventsTruncated \
                            matchingEvents { eventTypeName payload } \
                        } \
                    }",
                    json!({ "bc": bc_name, "payload": payload.to_string() }),
                )
                .await;
                assert!(response.get("errors").is_none(), "{response:?}");
                let result = &response["data"]["submitCommand"];
                assert_eq!(result["rejectionKind"], "case_has_notes", "{response:?}");
                let payloads: Vec<serde_json::Value> = result["matchingEvents"]
                    .as_array()
                    .unwrap()
                    .iter()
                    .map(|e| serde_json::from_str(e["payload"].as_str().unwrap()).unwrap())
                    .collect();
                (payloads, result["matchingEventsTruncated"].clone())
            }
        };
        let note = |company: &str, note: serde_json::Value| {
            json!({ "case_id": "c1", "company_id": company, "note": note })
        };

        let (seen, truncated) = close(author_jwt.clone(), "globex").await;
        assert_eq!(seen, [note("acme", json!("a1")), note("globex", json!("g2"))]);
        assert_eq!(truncated, true);

        let (seen, truncated) = close(colleague_jwt, "globex").await;
        assert_eq!(seen, [note("acme", json!(null)), note("globex", json!(null))]);
        assert_eq!(truncated, true);

        let (seen, truncated) = close(acme_jwt, "acme").await;
        assert_eq!(seen, [note("acme", json!(null))]);
        assert_eq!(truncated, false);
    });
}

/// `inspectEvent` renders an event's payload for the caller, but its
/// `origin.triggeringCommandPayload` - the command that produced it - went
/// out as stored, so a private field on the command was plaintext to any
/// Admin. It is rendered as `fetchCommands` renders it
/// (docs/architecture.md §120).
#[test]
fn an_inspected_events_originating_command_is_rendered_for_the_caller() {
    runtime().block_on(async {
        if test_database_url().await.is_none() {
            return;
        }
        let (skilj, pool, bc_name, author_jwt, _author_role) = setup_with(|builder| {
            builder
                .event_type::<CaseNoteAdded>()
                .command_type::<AddCaseNote>()
        })
        .await;
        let router = skilj.graphql_router().await.unwrap();

        let colleague_subject = unique_name("colleague");
        let colleague = Role {
            identity_subject_key: None,
            id: generate_token_id(),
            external_subject: colleague_subject.clone(),
            name: "Colleague".to_string(),
            superadmin: false,
            status: RoleStatus::Active,
            created_at: test_now(),
            revoked_at: None,
        };
        skilj_core::db::insert_role(&pool, &colleague).await.unwrap();
        skilj_core::db::insert_role_access_mapping(
            &pool,
            &RoleAccessMapping {
                role: colleague,
                bounded_context: skilj_core::db::get_bounded_context(&pool, &bc_name)
                    .await
                    .unwrap()
                    .unwrap(),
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

        let payload = json!({ "case_id": "c1", "company_id": "acme", "note": "secret" });
        let response = graphql_request(
            &router,
            Some(&author_jwt),
            SUBMIT_COMMAND_MUTATION,
            json!({ "bc": bc_name, "name": "AddCaseNote", "payload": payload.to_string() }),
        )
        .await;
        let sequence = response["data"]["submitCommand"]["triggeredEventSequences"][0]
            .as_i64()
            .unwrap();

        let origin_payload = |jwt: String| {
            let (router, bc_name) = (router.clone(), bc_name.clone());
            async move {
                let response = graphql_request(
                    &router,
                    Some(&jwt),
                    "query($bc: String!, $seq: Int!) { inspectEvent(boundedContext: $bc, sequence: $seq) { \
                        renderedPayload event { origin { triggeringCommandPayload } } } }",
                    json!({ "bc": bc_name, "seq": sequence }),
                )
                .await;
                assert!(response.get("errors").is_none(), "{response:?}");
                let inspected = &response["data"]["inspectEvent"];
                let parse = |v: &serde_json::Value| {
                    serde_json::from_str::<serde_json::Value>(v.as_str().unwrap()).unwrap()
                };
                (
                    parse(&inspected["renderedPayload"])["note"].clone(),
                    parse(&inspected["event"]["origin"]["triggeringCommandPayload"])["note"]
                        .clone(),
                )
            }
        };
        assert_eq!(origin_payload(author_jwt).await, (json!("secret"), json!("secret")));
        assert_eq!(
            origin_payload(sign_jwt(&colleague_subject)).await,
            (json!(null), json!(null))
        );
    });
}

/// More than 32 tags in one `queryEvents` is refused before the
/// tag-index query runs (docs/architecture.md §122).
#[test]
fn query_events_refuses_more_than_32_tags() {
    runtime().block_on(async {
        if test_database_url().await.is_none() {
            return;
        }
        let (skilj, _pool, bc_name, jwt, _role) = setup().await;
        let router = skilj.graphql_router().await.unwrap();
        let tags = |n: usize| {
            (0..n)
                .map(|i| json!({ "key": "thing", "value": i.to_string() }))
                .collect::<Vec<_>>()
        };
        let query = "query($bc: String!, $tags: [TagInput!]) { \
            queryEvents(boundedContext: $bc, eventTypes: [], tags: $tags) { sequence } }";

        let response = graphql_request(
            &router,
            Some(&jwt),
            query,
            json!({ "bc": bc_name, "tags": tags(32) }),
        )
        .await;
        assert!(response.get("errors").is_none(), "{response:?}");

        let response = graphql_request(
            &router,
            Some(&jwt),
            query,
            json!({ "bc": bc_name, "tags": tags(33) }),
        )
        .await;
        assert_eq!(
            response["errors"][0]["extensions"]["code"], "too_many_tags",
            "{response:?}"
        );
    });
}

/// Rendering for a reader consults only that reader's active grants, so
/// reads load just those, through the grantee index, in a fixed handful
/// of queries - not every grant in the context at two-plus queries each
/// (docs/architecture.md §124). The batched conversion keeps what the
/// per-row one did: grantor and grantee Roles, a command grant's external
/// command id.
#[test]
fn a_readers_grants_are_its_own_active_ones_with_their_records_resolved() {
    runtime().block_on(async {
        if test_database_url().await.is_none() {
            return;
        }
        let (skilj, pool, bc_name, author_jwt, author) = setup().await;
        let router = skilj.graphql_router().await.unwrap();
        let bc = skilj_core::db::get_bounded_context(&pool, &bc_name)
            .await
            .unwrap()
            .unwrap();
        let response = graphql_request(
            &router,
            Some(&author_jwt),
            SUBMIT_COMMAND_MUTATION,
            json!({ "bc": bc_name, "name": "AddTicketNote", "payload": r#"{"note":"n"}"# }),
        )
        .await;
        let sequence = response["data"]["submitCommand"]["triggeredEventSequences"][0]
            .as_i64()
            .unwrap();
        let command_id = skilj_core::db::list_commands_for_bounded_context(&pool, &bc_name)
            .await
            .unwrap()
            .into_iter()
            .find(|c| c.command_type.name == "AddTicketNote")
            .unwrap()
            .id;

        let role = |name: &str| Role {
            identity_subject_key: None,
            id: generate_token_id(),
            external_subject: unique_name(name),
            name: name.to_string(),
            superadmin: false,
            status: RoleStatus::Active,
            created_at: test_now(),
            revoked_at: None,
        };
        let (reader, other) = (role("reader"), role("other"));
        for r in [&reader, &other] {
            skilj_core::db::insert_role(&pool, r).await.unwrap();
        }
        let grant = |grantee: &Role,
                     event_sequence: Option<i64>,
                     command_id: Option<String>,
                     revoked: bool| {
            skilj_core::access_control::PrivateFieldGrant {
                id: generate_token_id(),
                bounded_context: bc.clone(),
                grantor: author.clone(),
                grantee: grantee.clone(),
                event_sequence,
                command_id,
                field: None,
                status: if revoked {
                    skilj_core::access_control::TokenStatus::Revoked
                } else {
                    skilj_core::access_control::TokenStatus::Active
                },
                created_at: test_now(),
                revoked_at: revoked.then(test_now),
            }
        };
        let grants = [
            grant(&reader, Some(sequence), None, false),
            grant(&reader, None, Some(command_id.clone()), false),
            grant(&reader, None, None, true),
            grant(&other, Some(sequence), None, false),
        ];
        for g in &grants {
            skilj_core::db::insert_private_field_grant(&pool, g)
                .await
                .unwrap();
        }

        let mut readers =
            skilj_core::db::list_active_private_field_grants_for_grantee(&pool, &bc_name, &reader)
                .await
                .unwrap();
        readers.sort_by_key(|g| g.command_id.is_some());
        assert_eq!(readers, grants[..2]);

        let mut all = skilj_core::db::list_private_field_grants_for_context(&pool, &bc_name)
            .await
            .unwrap();
        let mut expected = grants.to_vec();
        all.sort_by(|a, b| a.id.cmp(&b.id));
        expected.sort_by(|a, b| a.id.cmp(&b.id));
        assert_eq!(all, expected);
    });
}

/// A bounded context's active grants - shown with every context GraphQL
/// returns, `boundedContexts` included - are read for that context alone,
/// not by listing every grant in the deployment and filtering at two
/// queries per grant (docs/architecture.md §126). They must be exactly
/// what that filter gave, across several Roles and contexts and with a
/// revoked grant in the mix, and the full listing must be unchanged.
#[test]
fn a_contexts_grants_are_read_for_that_context_alone() {
    runtime().block_on(async {
        if test_database_url().await.is_none() {
            return;
        }
        let (skilj, pool, bc_name, _admin_jwt, _admin) = setup().await;
        let bc = skilj_core::db::get_bounded_context(&pool, &bc_name)
            .await
            .unwrap()
            .unwrap();
        let other = BoundedContext {
            name: unique_name("other"),
            status: BoundedContextStatus::Active,
            created_at: test_now(),
            created_by: ContextCreator::SystemCreator,
            template: None,
        };
        skilj_core::db::insert_bounded_context(&pool, &other)
            .await
            .unwrap();
        for (i, context) in [&bc, &bc, &other, &bc].into_iter().enumerate() {
            let role = Role {
                identity_subject_key: None,
                id: generate_token_id(),
                external_subject: unique_name("grantee"),
                name: format!("grantee-{i}"),
                superadmin: false,
                status: RoleStatus::Active,
                created_at: test_now(),
                revoked_at: None,
            };
            skilj_core::db::insert_role(&pool, &role).await.unwrap();
            skilj_core::db::insert_role_access_mapping(
                &pool,
                &RoleAccessMapping {
                    role: role.clone(),
                    bounded_context: context.clone(),
                    level: AccessLevel::Read,
                    can_read_sensitive: i == 1,
                    scope: (i == 0).then(|| "acme".to_string()),
                    capabilities: Default::default(),
                    delegable: Default::default(),
                    status: RoleStatus::Active,
                    created_at: test_now(),
                    revoked_at: None,
                },
            )
            .await
            .unwrap();
            if i == 3 {
                skilj_core::db::revoke_active_role_access_mapping(
                    &pool,
                    &role.id,
                    &bc.name,
                    test_now(),
                )
                .await
                .unwrap();
            }
        }

        let all = skilj_core::db::list_role_access_mappings(&pool)
            .await
            .unwrap();
        let filtered: Vec<_> = all
            .iter()
            .filter(|m| m.bounded_context.name == bc.name && m.status == RoleStatus::Active)
            .cloned()
            .collect();
        assert_eq!(filtered.len(), 3, "the admin plus two grantees");
        let mut scoped =
            skilj_core::db::list_active_role_access_mappings_for_bounded_context(&pool, &bc)
                .await
                .unwrap();
        let key = |m: &RoleAccessMapping| m.role.id.clone();
        let mut filtered = filtered;
        scoped.sort_by_key(key);
        filtered.sort_by_key(key);
        assert_eq!(scoped, filtered);

        // The directory is a superadmin's.
        let superadmin = Role {
            identity_subject_key: None,
            id: generate_token_id(),
            external_subject: unique_name("superadmin"),
            name: "Superadmin".to_string(),
            superadmin: true,
            status: RoleStatus::Active,
            created_at: test_now(),
            revoked_at: None,
        };
        skilj_core::db::insert_role(&pool, &superadmin)
            .await
            .unwrap();
        let router = skilj.graphql_router().await.unwrap();
        let response = graphql_request(
            &router,
            Some(&sign_jwt(&superadmin.external_subject)),
            "query { boundedContexts { name accessMappings { role { name } } } }",
            json!({}),
        )
        .await;
        assert!(response.get("errors").is_none(), "{response:?}");
        let listed = response["data"]["boundedContexts"]
            .as_array()
            .unwrap()
            .iter()
            .find(|c| c["name"] == bc.name.as_str())
            .unwrap()["accessMappings"]
            .as_array()
            .unwrap()
            .len();
        assert_eq!(listed, 3);
    });
}

/// An idempotency key longer than 255 characters is refused before
/// anything runs (docs/architecture.md §134): one is stored per accepted
/// command.
#[test]
fn submit_command_refuses_an_overlong_idempotency_key() {
    runtime().block_on(async {
        if test_database_url().await.is_none() {
            return;
        }
        let (skilj, pool, bc_name, jwt, _admin_role) = setup().await;
        let router = skilj.graphql_router().await.unwrap();
        let response = graphql_request(
            &router,
            Some(&jwt),
            SUBMIT_COMMAND_WITH_IDEMPOTENCY_KEY_MUTATION,
            json!({
                "bc": bc_name,
                "name": "WithdrawMoney",
                "payload": r#"{"amount":20}"#,
                "key": "k".repeat(256),
            }),
        )
        .await;
        assert_eq!(
            response["errors"][0]["extensions"]["code"], "idempotency_key_too_long",
            "{response:?}"
        );
        let events = skilj_core::db::list_events_for_bounded_context(&pool, &bc_name)
            .await
            .unwrap();
        assert_eq!(events.len(), 0);
    });
}

const DRY_RUN_COMMAND_QUERY: &str = "\
    query($bc: String!, $name: String!, $payload: String!) { \
        dryRunCommand(boundedContext: $bc, commandTypeName: $name, payload: $payload) { \
            accepted rejectionReason rejectionKind \
            events { eventTypeName payload } \
            matchingEvents { sequence eventTypeName payload } \
            matchingEventsTruncated \
        } \
    }";

fn ledger_credit(account: &str, holder: &str, amount: i64) -> String {
    json!({
        "account_id": account,
        "holder_id": holder,
        "holder_name": "Ada",
        "memo": "for rent",
        "amount": amount,
    })
    .to_string()
}

fn with_ledger_types(builder: skilj::SkiljBuilder) -> skilj::SkiljBuilder {
    builder
        .event_type::<LedgerCredited>()
        .command_type::<CreditLedger>()
        .command_type::<CreditGhost>()
}

fn with_ledger(builder: skilj::SkiljBuilder) -> skilj::SkiljBuilder {
    with_ledger_types(builder).key_provider(
        skilj_core::encryption::InMemoryKeyProvider::from_bytes([7u8; 32]),
    )
}

/// issue #47, `rule DryRunCommand`: what `decide()` would say,
/// with the would-be events and the matching events, rendered under the
/// read rules - and nothing persisted. One real credit of 60 first, so the
/// dry-runs have history to decide from.
#[test]
fn dry_run_command_shows_the_decision_and_persists_nothing() {
    runtime().block_on(async {
        if test_database_url().await.is_none() {
            return;
        }
        let (skilj, pool, bc_name, jwt, admin_role) = setup_with(with_ledger).await;
        let router = skilj.graphql_router().await.unwrap();
        let account = unique_name("account");

        let response = graphql_request(
            &router,
            Some(&jwt),
            SUBMIT_COMMAND_MUTATION,
            json!({ "bc": bc_name, "name": "CreditLedger", "payload": ledger_credit(&account, "h1", 60) }),
        )
        .await;
        assert_eq!(response["data"]["submitCommand"]["accepted"], true, "{response:?}");
        let events_before = skilj_core::db::list_events_for_bounded_context(&pool, &bc_name)
            .await
            .unwrap();
        let commands_before = skilj_core::db::list_commands_for_bounded_context(&pool, &bc_name)
            .await
            .unwrap();

        // Accepted, for a holder with no encryption key yet. The caller
        // (can_read_sensitive: false) isn't that holder, so the sensitive
        // name is null - there's no ciphertext to show. The memo is
        // `own`-kind and the would-be event would be the caller's own.
        let new_holder = unique_name("holder");
        let response = graphql_request(
            &router,
            Some(&jwt),
            DRY_RUN_COMMAND_QUERY,
            json!({ "bc": bc_name, "name": "CreditLedger", "payload": ledger_credit(&account, &new_holder, 30) }),
        )
        .await;
        assert!(response.get("errors").is_none(), "unexpected errors: {response:?}");
        let dry_run = &response["data"]["dryRunCommand"];
        assert_eq!(dry_run["accepted"], true);
        assert!(dry_run["rejectionKind"].is_null());
        let events = dry_run["events"].as_array().unwrap();
        assert_eq!(events.len(), 1);
        assert_eq!(events[0]["eventTypeName"], "LedgerCredited");
        let payload: serde_json::Value =
            serde_json::from_str(events[0]["payload"].as_str().unwrap()).unwrap();
        assert_eq!(payload["amount"], 30);
        assert_eq!(payload["memo"], "for rent");
        assert!(payload["holder_name"].is_null(), "{payload}");
        let matching = dry_run["matchingEvents"].as_array().unwrap();
        assert_eq!(matching.len(), 1);
        assert_eq!(matching[0]["sequence"], events_before[0].sequence);
        assert_eq!(dry_run["matchingEventsTruncated"], false);

        // The caller is the holder: granted, so the name is shown.
        let response = graphql_request(
            &router,
            Some(&jwt),
            DRY_RUN_COMMAND_QUERY,
            json!({
                "bc": bc_name,
                "name": "CreditLedger",
                "payload": ledger_credit(&account, &admin_role.external_subject, 30),
            }),
        )
        .await;
        let payload: serde_json::Value = serde_json::from_str(
            response["data"]["dryRunCommand"]["events"][0]["payload"]
                .as_str()
                .unwrap(),
        )
        .unwrap();
        assert_eq!(payload["holder_name"], "Ada", "{response:?}");

        // Rejected: decide() read the 60 already credited.
        let response = graphql_request(
            &router,
            Some(&jwt),
            DRY_RUN_COMMAND_QUERY,
            json!({ "bc": bc_name, "name": "CreditLedger", "payload": ledger_credit(&account, "h1", 50) }),
        )
        .await;
        let dry_run = &response["data"]["dryRunCommand"];
        assert_eq!(dry_run["accepted"], false, "{response:?}");
        assert_eq!(dry_run["rejectionKind"], "over_limit");
        assert_eq!(dry_run["rejectionReason"], "balance 60 would pass 100");
        assert_eq!(dry_run["events"], json!([]));
        assert_eq!(dry_run["matchingEvents"].as_array().unwrap().len(), 1);

        // Nothing was written: no event, no command, no key for the new
        // holder.
        let events_after = skilj_core::db::list_events_for_bounded_context(&pool, &bc_name)
            .await
            .unwrap();
        assert_eq!(events_after.len(), events_before.len());
        assert_eq!(
            skilj_core::db::list_commands_for_bounded_context(&pool, &bc_name)
                .await
                .unwrap()
                .len(),
            commands_before.len()
        );
        assert!(
            skilj_core::db::get_active_encryption_key(&pool, &bc_name, "holder", &new_holder)
                .await
                .unwrap()
                .is_none(),
            "a dry-run must not provision an encryption key"
        );

        // And the real submission still decides from the same history.
        let response = graphql_request(
            &router,
            Some(&jwt),
            SUBMIT_COMMAND_MUTATION,
            json!({ "bc": bc_name, "name": "CreditLedger", "payload": ledger_credit(&account, "h1", 30) }),
        )
        .await;
        assert_eq!(response["data"]["submitCommand"]["accepted"], true, "{response:?}");
        assert_eq!(
            response["data"]["submitCommand"]["triggeredEventSequences"],
            json!([events_before.last().unwrap().sequence + 1])
        );
    });
}

/// `dryRunCommand` refuses what `submitCommand` refuses, plus a caller
/// below admin level: a write-level caller may submit but not dry-run.
#[test]
fn dry_run_command_requires_admin_level_and_the_command_types_checks() {
    runtime().block_on(async {
        if test_database_url().await.is_none() {
            return;
        }
        let (skilj, pool, bc_name, admin_jwt, _admin_role) = setup_with(with_ledger).await;
        let router = skilj.graphql_router().await.unwrap();
        let account = unique_name("account");
        let error_code = |response: &serde_json::Value| {
            response["errors"][0]["extensions"]["code"]
                .as_str()
                .unwrap_or_else(|| panic!("expected an error: {response:?}"))
                .to_string()
        };

        let write_subject = unique_name("write-only");
        let write_role = Role {
            identity_subject_key: None,
            id: generate_token_id(),
            external_subject: write_subject.clone(),
            name: "WriteOnly".to_string(),
            superadmin: false,
            status: RoleStatus::Active,
            created_at: test_now(),
            revoked_at: None,
        };
        skilj_core::db::insert_role(&pool, &write_role).await.unwrap();
        skilj_core::db::insert_role_access_mapping(
            &pool,
            &RoleAccessMapping {
                role: write_role,
                bounded_context: skilj_core::db::get_bounded_context(&pool, &bc_name)
                    .await
                    .unwrap()
                    .unwrap(),
                level: AccessLevel::Write,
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
        let write_jwt = sign_jwt(&write_subject);
        let credit = json!({ "bc": bc_name, "name": "CreditLedger", "payload": ledger_credit(&account, "h1", 10) });

        let response =
            graphql_request(&router, Some(&write_jwt), DRY_RUN_COMMAND_QUERY, credit.clone()).await;
        // With no admin grant anywhere, dryRunCommand isn't in its schema.
        assert_unknown_field(&response, "dryRunCommand");
        // The same caller may submit it.
        let response =
            graphql_request(&router, Some(&write_jwt), SUBMIT_COMMAND_MUTATION, credit).await;
        assert_eq!(response["data"]["submitCommand"]["accepted"], true, "{response:?}");

        // #[requires_role("treasury_officer")], and this Role is "Admin".
        let response = graphql_request(
            &router,
            Some(&admin_jwt),
            DRY_RUN_COMMAND_QUERY,
            json!({ "bc": bc_name, "name": "CloseAccount", "payload": "{}" }),
        )
        .await;
        assert_eq!(error_code(&response), "insufficient_role");

        let response = graphql_request(
            &router,
            Some(&admin_jwt),
            DRY_RUN_COMMAND_QUERY,
            json!({ "bc": bc_name, "name": "CreditLedger", "payload": r#"{"amount":"x"}"# }),
        )
        .await;
        assert_eq!(error_code(&response), "payload_does_not_match_schema");

        // An accepted decision naming an unregistered event type fails, as
        // a real submission would.
        let response = graphql_request(
            &router,
            Some(&admin_jwt),
            DRY_RUN_COMMAND_QUERY,
            json!({ "bc": bc_name, "name": "CreditGhost", "payload": ledger_credit(&account, "h1", 1) }),
        )
        .await;
        assert_eq!(error_code(&response), "unregistered_event_type");
    });
}

/// Without an `encryption_master_key`, a submission whose events have a
/// sensitive field to encrypt fails before writing, and a dry-run says so
/// rather than promising an acceptance the submission can't deliver.
#[test]
fn dry_run_command_fails_like_the_submission_without_a_master_key() {
    runtime().block_on(async {
        if test_database_url().await.is_none() {
            return;
        }
        let (skilj, _pool, bc_name, jwt, _admin_role) = setup_with(with_ledger_types).await;
        let router = skilj.graphql_router().await.unwrap();
        let variables = json!({
            "bc": bc_name,
            "name": "CreditLedger",
            "payload": ledger_credit(&unique_name("account"), "h1", 10),
        });
        for query in [SUBMIT_COMMAND_MUTATION, DRY_RUN_COMMAND_QUERY] {
            let response = graphql_request(&router, Some(&jwt), query, variables.clone()).await;
            assert_eq!(
                response["errors"][0]["extensions"]["code"], "encryption_master_key_not_configured",
                "{response:?}"
            );
        }
    });
}

/// Submits one `TransferMoney` proposal and returns its id.
async fn propose_transfer(router: &axum::Router, jwt: &str, bc_name: &str) -> String {
    let submitted = graphql_request(
        router,
        Some(jwt),
        SUBMIT_COMMAND_MUTATION_WITH_PROPOSAL,
        json!({
            "bc": bc_name,
            "name": "TransferMoney",
            "payload": json!({ "amount": 7 }).to_string()
        }),
    )
    .await;
    assert_eq!(submitted["errors"], serde_json::Value::Null, "{submitted}");
    submitted["data"]["submitCommand"]["proposalId"]
        .as_str()
        .expect("a pending submission returns its proposal id")
        .to_string()
}

/// Puts a proposal back into `approving` with a claim made `age` ago -
/// what a crash mid-approval leaves behind.
async fn leave_claim_behind(pool: &Pool, bc_name: &str, id: &str, age: jiff::SignedDuration) {
    sqlx::query(sqlx::AssertSqlSafe(format!(
        "UPDATE \"bc_{bc_name}\".command_proposals \
         SET status = 'approving', decided_at = $2, command_external_id = NULL WHERE id = $1"
    )))
    .bind(id)
    .bind((jiff::Timestamp::now() - age).to_sqlx())
    .execute(pool)
    .await
    .unwrap();
}

async fn transfer_command_count(router: &axum::Router, jwt: &str, bc_name: &str) -> usize {
    let commands = graphql_request(
        router,
        Some(jwt),
        "query($bc: String!) { fetchCommands(boundedContext: $bc, commandTypes: [\"TransferMoney\"]) { id } }",
        json!({ "bc": bc_name }),
    )
    .await;
    assert_eq!(commands["errors"], serde_json::Value::Null, "{commands}");
    commands["data"]["fetchCommands"].as_array().unwrap().len()
}

const APPROVE_MUTATION: &str = "mutation($bc: String!, $id: ID!) { \
    approveCommand(boundedContext: $bc, proposalId: $id) { accepted proposal { status } } }";
const REJECT_MUTATION: &str = "mutation($bc: String!, $id: ID!) { \
    rejectCommand(boundedContext: $bc, proposalId: $id, reason: \"no\") { proposal { status } } }";

/// A crash between claiming a proposal and running it leaves the proposal
/// `approving`. A fresh claim is still protected, but once it is older than
/// `APPROVAL_CLAIM_STALE_AFTER` another approval takes it over and runs the
/// command - instead of the proposal being stuck forever.
#[test]
fn a_stale_approval_claim_is_taken_over() {
    runtime().block_on(async {
        if test_database_url().await.is_none() {
            return;
        }
        let (skilj, pool, bc_name, jwt, _) = setup().await;
        let router = skilj.graphql_router().await.unwrap();
        let id = propose_transfer(&router, &jwt, &bc_name).await;

        leave_claim_behind(&pool, &bc_name, &id, jiff::SignedDuration::from_secs(5)).await;
        let fresh = graphql_request(
            &router,
            Some(&jwt),
            APPROVE_MUTATION,
            json!({ "bc": bc_name, "id": id }),
        )
        .await;
        assert_eq!(
            fresh["errors"][0]["extensions"]["code"],
            json!("command_proposal_not_pending"),
            "a claim younger than the stale window still belongs to its approver: {fresh}"
        );

        leave_claim_behind(&pool, &bc_name, &id, jiff::SignedDuration::from_mins(11)).await;
        let approved = graphql_request(
            &router,
            Some(&jwt),
            APPROVE_MUTATION,
            json!({ "bc": bc_name, "id": id }),
        )
        .await;
        assert_eq!(approved["errors"], serde_json::Value::Null, "{approved}");
        assert_eq!(approved["data"]["approveCommand"]["accepted"], json!(true));
        assert_eq!(
            approved["data"]["approveCommand"]["proposal"]["status"],
            json!("APPROVED")
        );
        assert_eq!(transfer_command_count(&router, &jwt, &bc_name).await, 1);
    });
}

/// A crash *after* the approved command committed, before the proposal was
/// marked approved. Taking the stale claim over must settle it as approved:
/// a rejection would contradict the command that exists, and an approval
/// must not run it a second time.
#[test]
fn a_stale_claim_whose_command_committed_settles_as_approved() {
    runtime().block_on(async {
        if test_database_url().await.is_none() {
            return;
        }
        let (skilj, pool, bc_name, jwt, _) = setup().await;
        let router = skilj.graphql_router().await.unwrap();
        let id = propose_transfer(&router, &jwt, &bc_name).await;
        let approved = graphql_request(
            &router,
            Some(&jwt),
            APPROVE_MUTATION,
            json!({ "bc": bc_name, "id": id }),
        )
        .await;
        assert_eq!(
            approved["data"]["approveCommand"]["accepted"],
            json!(true),
            "{approved}"
        );

        leave_claim_behind(&pool, &bc_name, &id, jiff::SignedDuration::from_mins(11)).await;
        let rejected = graphql_request(
            &router,
            Some(&jwt),
            REJECT_MUTATION,
            json!({ "bc": bc_name, "id": id }),
        )
        .await;
        assert_eq!(
            rejected["errors"][0]["extensions"]["code"],
            json!("command_proposal_not_pending"),
            "{rejected}"
        );
        let listed = graphql_request(
            &router,
            Some(&jwt),
            "query($bc: String!) { commandProposals(boundedContext: $bc) { id status } }",
            json!({ "bc": bc_name }),
        )
        .await;
        assert_eq!(
            listed["data"]["commandProposals"][0]["status"],
            json!("APPROVED"),
            "{listed}"
        );

        leave_claim_behind(&pool, &bc_name, &id, jiff::SignedDuration::from_mins(11)).await;
        let again = graphql_request(
            &router,
            Some(&jwt),
            APPROVE_MUTATION,
            json!({ "bc": bc_name, "id": id }),
        )
        .await;
        assert_eq!(again["errors"], serde_json::Value::Null, "{again}");
        assert_eq!(
            again["data"]["approveCommand"]["proposal"]["status"],
            json!("APPROVED")
        );
        assert_eq!(
            transfer_command_count(&router, &jwt, &bc_name).await,
            1,
            "the command must not run twice"
        );
    });
}

/// Removing a command type's approval policy must not strand the proposals
/// already waiting: an admin can still reject or approve them.
#[test]
fn proposals_stay_decidable_after_their_policy_is_removed() {
    runtime().block_on(async {
        if test_database_url().await.is_none() {
            return;
        }
        let (skilj, pool, bc_name, jwt, _) = setup().await;
        let router = skilj.graphql_router().await.unwrap();
        let to_reject = propose_transfer(&router, &jwt, &bc_name).await;
        let to_approve = propose_transfer(&router, &jwt, &bc_name).await;
        skilj_core::db::set_command_approval_policy(&pool, &bc_name, "TransferMoney", None)
            .await
            .unwrap();

        let rejected = graphql_request(
            &router,
            Some(&jwt),
            REJECT_MUTATION,
            json!({ "bc": bc_name, "id": to_reject }),
        )
        .await;
        assert_eq!(rejected["errors"], serde_json::Value::Null, "{rejected}");
        assert_eq!(
            rejected["data"]["rejectCommand"]["proposal"]["status"],
            json!("REJECTED")
        );
        // Without a policy the safe default applies: no self-approval.
        let own = graphql_request(
            &router,
            Some(&jwt),
            APPROVE_MUTATION,
            json!({ "bc": bc_name, "id": to_approve }),
        )
        .await;
        assert_eq!(
            own["errors"][0]["extensions"]["code"],
            json!("self_approval_not_allowed"),
            "{own}"
        );
        let other = second_admin(&pool, &bc_name).await;
        let approved = graphql_request(
            &router,
            Some(&other),
            APPROVE_MUTATION,
            json!({ "bc": bc_name, "id": to_approve }),
        )
        .await;
        assert_eq!(approved["errors"], serde_json::Value::Null, "{approved}");
        assert_eq!(approved["data"]["approveCommand"]["accepted"], json!(true));
    });
}

/// A second admin on `bc_name`, returning its bearer token - an approver
/// other than the Role `setup()` proposes with. `subject` lets the caller
/// pick the human: the default (off) path of `check_self_approval`
/// compares `external_subject`, so passing the proposer's own subject
/// builds the two-Roles-one-human case.
async fn second_admin_with_subject(pool: &Pool, bc_name: &str, subject: String) -> String {
    let role = Role {
        identity_subject_key: None,
        id: generate_token_id(),
        external_subject: subject.clone(),
        name: "Approver".to_string(),
        superadmin: false,
        status: RoleStatus::Active,
        created_at: test_now(),
        revoked_at: None,
    };
    skilj_core::db::insert_role(pool, &role).await.unwrap();
    let bounded_context = skilj_core::db::get_bounded_context(pool, bc_name)
        .await
        .unwrap()
        .unwrap();
    skilj_core::db::insert_role_access_mapping(
        pool,
        &RoleAccessMapping {
            role,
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
    sign_jwt(&subject)
}

/// A second admin on `bc_name`, returning its bearer token - an approver
/// other than the Role `setup()` proposes with.
async fn second_admin(pool: &Pool, bc_name: &str) -> String {
    second_admin_with_subject(pool, bc_name, unique_name("approver")).await
}

/// Self-approval is off unless a type opts in: the account that proposed
/// may not approve its own proposal (the proposal stays pending), but may
/// still withdraw it by rejecting, and a different human may approve.
/// "Account" is the human (`external_subject`), not the Role row: a
/// second Role with the same subject is still refused.
#[test]
fn self_approval_is_refused_by_default() {
    runtime().block_on(async {
        if test_database_url().await.is_none() {
            return;
        }
        let (skilj, pool, bc_name, jwt, _) = setup().await;
        // The fixture type opts in; put it back to the default.
        let default_policy = skilj_core::approvals::CommandApprovalPolicy::new(None, None);
        assert!(!default_policy.allow_self_approval);
        skilj_core::db::set_command_approval_policy(
            &pool,
            &bc_name,
            "TransferMoney",
            Some(&default_policy),
        )
        .await
        .unwrap();
        let router = skilj.graphql_router().await.unwrap();

        let id = propose_transfer(&router, &jwt, &bc_name).await;
        let own = graphql_request(
            &router,
            Some(&jwt),
            APPROVE_MUTATION,
            json!({ "bc": bc_name, "id": id }),
        )
        .await;
        assert_eq!(
            own["errors"][0]["extensions"]["code"],
            json!("self_approval_not_allowed"),
            "{own}"
        );
        let listed = graphql_request(
            &router,
            Some(&jwt),
            "query($bc: String!) { commandProposals(boundedContext: $bc) { id status } }",
            json!({ "bc": bc_name }),
        )
        .await;
        assert_eq!(
            listed["data"]["commandProposals"][0]["status"],
            json!("PENDING"),
            "a refused self-approval must not claim the proposal: {listed}"
        );
        assert_eq!(transfer_command_count(&router, &jwt, &bc_name).await, 0);

        let other = second_admin(&pool, &bc_name).await;
        let approved = graphql_request(
            &router,
            Some(&other),
            APPROVE_MUTATION,
            json!({ "bc": bc_name, "id": id }),
        )
        .await;
        assert_eq!(approved["errors"], serde_json::Value::Null, "{approved}");
        assert_eq!(approved["data"]["approveCommand"]["accepted"], json!(true));

        // A second Role row for the same human is still self-approval: the
        // gate compares `external_subject`, not the Role id. Revoking the
        // proposing Role and re-registering its subject under a fresh id
        // must not launder the proposer into an approver. (Two active
        // Roles can never share a subject -
        // `roles_unique_active_external_subject` - so the rotation goes
        // through revocation, the only way this state arises.)
        let rotated = propose_transfer(&router, &jwt, &bc_name).await;
        let proposer = skilj_core::db::get_command_proposal(&pool, &bc_name, &rotated)
            .await
            .unwrap()
            .expect("the proposal just created exists");
        let proposer_role = skilj_core::db::get_role(&pool, &proposer.metadata.client_id)
            .await
            .unwrap()
            .expect("a GraphQL proposal's client_id is its Role's id");
        let at = test_now();
        let revoked_role = Role {
            status: RoleStatus::Revoked,
            revoked_at: Some(at),
            ..proposer_role.clone()
        };
        skilj_core::db::revoke_role_and_mappings(&pool, &revoked_role, &revoked_role.id)
            .await
            .unwrap();
        let laundered =
            second_admin_with_subject(&pool, &bc_name, proposer_role.external_subject.clone())
                .await;
        let laundered_attempt = graphql_request(
            &router,
            Some(&laundered),
            APPROVE_MUTATION,
            json!({ "bc": bc_name, "id": rotated }),
        )
        .await;
        assert_eq!(
            laundered_attempt["errors"][0]["extensions"]["code"],
            json!("self_approval_not_allowed"),
            "a fresh Role row for the same subject is still the proposer: {laundered_attempt}"
        );

        let withdrawn = propose_transfer(&router, &laundered, &bc_name).await;
        let rejected = graphql_request(
            &router,
            Some(&laundered),
            REJECT_MUTATION,
            json!({ "bc": bc_name, "id": withdrawn }),
        )
        .await;
        assert_eq!(rejected["errors"], serde_json::Value::Null, "{rejected}");
        assert_eq!(
            rejected["data"]["rejectCommand"]["proposal"]["status"],
            json!("REJECTED")
        );
    });
}

/// A JWT for a fresh Role with an admin grant on `bc_name` confined to
/// the owner `scope`.
async fn scoped_admin_jwt(pool: &Pool, bc_name: &str, scope: &str) -> String {
    let bc = skilj_core::db::get_bounded_context(pool, bc_name)
        .await
        .unwrap()
        .unwrap();
    let subject = unique_name(&format!("{scope}-approver"));
    let role = Role {
        identity_subject_key: None,
        id: generate_token_id(),
        external_subject: subject.clone(),
        name: "Approver".to_string(),
        superadmin: false,
        status: RoleStatus::Active,
        created_at: test_now(),
        revoked_at: None,
    };
    skilj_core::db::insert_role(pool, &role).await.unwrap();
    skilj_core::db::insert_role_access_mapping(
        pool,
        &RoleAccessMapping {
            role,
            bounded_context: bc,
            level: AccessLevel::Admin,
            can_read_sensitive: false,
            scope: Some(scope.to_string()),
            capabilities: Default::default(),
            delegable: Default::default(),
            status: RoleStatus::Active,
            created_at: test_now(),
            revoked_at: None,
        },
    )
    .await
    .unwrap();
    sign_jwt(&subject)
}

/// An admin grant scoped to one owner confines approvals the way it
/// confines `fetchCommands`: a proposal for another owner is left out of
/// `commandProposals`, and approving or rejecting it answers
/// `command_proposal_not_found` - the same as an id that does not exist.
#[test]
fn a_scoped_approver_only_sees_and_decides_its_own_owners_proposals() {
    runtime().block_on(async {
        if test_database_url().await.is_none() {
            return;
        }
        let (skilj, pool, bc_name, author_jwt, _author_role) = setup_with(|builder| {
            builder
                .event_type::<CaseNoteAdded>()
                .command_type::<ProposeCaseNote>()
        })
        .await;
        let router = skilj.graphql_router().await.unwrap();
        let acme_jwt = scoped_admin_jwt(&pool, &bc_name, "acme").await;

        let mut proposals = std::collections::HashMap::new();
        for company in ["acme", "globex"] {
            let payload = json!({ "case_id": "c1", "company_id": company, "note": company });
            let submitted = graphql_request(
                &router,
                Some(&author_jwt),
                SUBMIT_COMMAND_MUTATION_WITH_PROPOSAL,
                json!({ "bc": bc_name, "name": "ProposeCaseNote", "payload": payload.to_string() }),
            )
            .await;
            assert_eq!(submitted["errors"], serde_json::Value::Null, "{submitted}");
            let id = submitted["data"]["submitCommand"]["proposalId"]
                .as_str()
                .expect("a pending submission returns its proposal id")
                .to_string();
            proposals.insert(company, id);
        }

        let listed = graphql_request(
            &router,
            Some(&acme_jwt),
            "query($bc: String!) { commandProposals(boundedContext: $bc) { id } }",
            json!({ "bc": bc_name }),
        )
        .await;
        assert_eq!(listed["errors"], serde_json::Value::Null, "{listed}");
        assert_eq!(
            listed["data"]["commandProposals"],
            json!([{ "id": proposals["acme"] }]),
            "only the acme proposal is visible to an acme-scoped approver"
        );

        for mutation in [APPROVE_MUTATION, REJECT_MUTATION] {
            let refused = graphql_request(
                &router,
                Some(&acme_jwt),
                mutation,
                json!({ "bc": bc_name, "id": proposals["globex"] }),
            )
            .await;
            assert_eq!(
                refused["errors"][0]["extensions"]["code"],
                json!("command_proposal_not_found"),
                "{refused}"
            );
        }

        let approved = graphql_request(
            &router,
            Some(&acme_jwt),
            APPROVE_MUTATION,
            json!({ "bc": bc_name, "id": proposals["acme"] }),
        )
        .await;
        assert_eq!(approved["errors"], serde_json::Value::Null, "{approved}");
        assert_eq!(approved["data"]["approveCommand"]["accepted"], json!(true));

        // The unscoped author still sees both, globex's untouched.
        let listed = graphql_request(
            &router,
            Some(&author_jwt),
            "query($bc: String!) { commandProposals(boundedContext: $bc, status: PENDING) { id } }",
            json!({ "bc": bc_name }),
        )
        .await;
        assert_eq!(
            listed["data"]["commandProposals"],
            json!([{ "id": proposals["globex"] }]),
            "{listed}"
        );
    });
}

/// `commandProposals` serves at most `max_events_per_read` proposals (2
/// here), oldest first, and pages on with the last one's `cursor` - which
/// stays valid when that proposal is decided between pages and so leaves
/// a `status: PENDING` listing. A scoped approver's pages are filled past
/// the proposals it may not see. Before, one call returned every
/// proposal ever made.
#[test]
fn command_proposals_are_served_in_bounded_stable_pages() {
    runtime().block_on(async {
        if test_database_url().await.is_none() {
            return;
        }
        let (skilj, pool, bc_name, author_jwt, _author_role) = setup_with(|builder| {
            builder
                .event_type::<CaseNoteAdded>()
                .command_type::<ProposeCaseNote>()
                .max_events_per_read(2)
        })
        .await;
        let router = skilj.graphql_router().await.unwrap();
        let acme_jwt = scoped_admin_jwt(&pool, &bc_name, "acme").await;

        let companies = ["acme", "globex", "globex", "acme", "globex", "acme"];
        let mut ids = Vec::new();
        for (i, company) in companies.iter().enumerate() {
            let payload = json!({ "case_id": "c1", "company_id": company, "note": i.to_string() });
            let submitted = graphql_request(
                &router,
                Some(&author_jwt),
                SUBMIT_COMMAND_MUTATION_WITH_PROPOSAL,
                json!({ "bc": bc_name, "name": "ProposeCaseNote", "payload": payload.to_string() }),
            )
            .await;
            assert_eq!(submitted["errors"], serde_json::Value::Null, "{submitted}");
            ids.push(
                submitted["data"]["submitCommand"]["proposalId"]
                    .as_str()
                    .unwrap()
                    .to_string(),
            );
        }

        let page = |jwt: String, after: Option<String>| {
            let router = router.clone();
            let bc_name = bc_name.clone();
            async move {
                let response = graphql_request(
                    &router,
                    Some(&jwt),
                    "query($bc: String!, $after: String) { \
                        commandProposals(boundedContext: $bc, status: PENDING, after: $after) { id cursor } }",
                    json!({ "bc": bc_name, "after": after }),
                )
                .await;
                assert_eq!(response["errors"], serde_json::Value::Null, "{response}");
                let rows = response["data"]["commandProposals"].as_array().unwrap();
                let page_ids: Vec<String> = rows
                    .iter()
                    .map(|row| row["id"].as_str().unwrap().to_string())
                    .collect();
                let cursor = rows
                    .last()
                    .map(|row| row["cursor"].as_str().unwrap().to_string());
                (page_ids, cursor)
            }
        };

        let (first, cursor) = page(author_jwt.clone(), None).await;
        assert_eq!(first, ids[0..2]);
        // Deciding the page's last proposal takes it out of the PENDING
        // listing; its cursor still marks the position.
        let rejected = graphql_request(
            &router,
            Some(&author_jwt),
            REJECT_MUTATION,
            json!({ "bc": bc_name, "id": ids[1] }),
        )
        .await;
        assert_eq!(rejected["errors"], serde_json::Value::Null, "{rejected}");
        let (second, cursor) = page(author_jwt.clone(), cursor).await;
        assert_eq!(second, ids[2..4]);
        let (third, cursor) = page(author_jwt.clone(), cursor).await;
        assert_eq!(third, ids[4..6]);
        let (fourth, _) = page(author_jwt.clone(), cursor).await;
        assert!(fourth.is_empty(), "{fourth:?}");

        // The acme approver's first page skips globex's two to reach
        // acme's second proposal; the next holds the last one.
        let (first, cursor) = page(acme_jwt.clone(), None).await;
        assert_eq!(first, vec![ids[0].clone(), ids[3].clone()]);
        let (second, _) = page(acme_jwt.clone(), cursor).await;
        assert_eq!(second, vec![ids[5].clone()]);

        let refused = graphql_request(
            &router,
            Some(&author_jwt),
            "query($bc: String!) { commandProposals(boundedContext: $bc, after: \"nope\") { id } }",
            json!({ "bc": bc_name }),
        )
        .await;
        assert_eq!(
            refused["errors"][0]["extensions"]["code"],
            json!("invalid_cursor"),
            "{refused}"
        );
    });
}

const SUBMIT_COMMANDS_MUTATION: &str = "\
    mutation($bc: String!, $commands: [SubmitCommandInput!]!) { \
        submitCommands(boundedContext: $bc, commands: $commands) { \
            result { accepted triggeredEventSequences rejectionKind deduplicated correlationId } \
            error { code message } \
        } \
    }";

/// docs/architecture.md §227: `submitCommands` answers each command in
/// order as `submitCommand` would - accepted, rejected, refused for an
/// unknown type, deduplicated by a key an earlier command of the batch
/// was accepted under - and a refused command doesn't stop the rest.
#[test]
fn submit_commands_answers_each_command_in_order() {
    runtime().block_on(async {
        if test_database_url().await.is_none() {
            return;
        }
        let (skilj, pool, bc_name, jwt, _admin_role) = setup().await;
        let router = skilj.graphql_router().await.unwrap();

        let response = graphql_request(
            &router,
            Some(&jwt),
            SUBMIT_COMMANDS_MUTATION,
            json!({ "bc": bc_name, "commands": [
                { "commandTypeName": "WithdrawMoney", "payload": r#"{"amount":20}"#, "idempotencyKey": "g-1" },
                { "commandTypeName": "WithdrawMoney", "payload": r#"{"amount":5000}"# },
                { "commandTypeName": "NoSuchCommand", "payload": "{}" },
                { "commandTypeName": "WithdrawMoney", "payload": r#"{"amount":20}"#, "idempotencyKey": "g-1" },
                { "commandTypeName": "WithdrawMoney", "payload": r#"{"amount":30}"#, "correlationId": "g-corr" },
            ]}),
        )
        .await;
        assert!(response.get("errors").is_none(), "{response}");
        let items = response["data"]["submitCommands"].as_array().unwrap();
        assert_eq!(items.len(), 5, "{response}");
        assert_eq!(items[0]["result"]["accepted"], true);
        assert_eq!(items[0]["error"], serde_json::Value::Null);
        assert_eq!(items[1]["result"]["rejectionKind"], "insufficient_funds");
        assert_eq!(items[2]["result"], serde_json::Value::Null);
        assert_eq!(items[2]["error"]["code"], "CommandType_not_found", "{response}");
        assert_eq!(items[3]["result"]["deduplicated"], true);
        assert_eq!(
            items[3]["result"]["triggeredEventSequences"],
            items[0]["result"]["triggeredEventSequences"]
        );
        assert_eq!(items[4]["result"]["accepted"], true);
        assert_eq!(items[4]["result"]["correlationId"], "g-corr");

        let events = skilj_core::db::list_events_for_bounded_context(&pool, &bc_name)
            .await
            .unwrap();
        let payloads: Vec<&str> = events.iter().map(|e| e.payload.as_str()).collect();
        assert_eq!(payloads, vec![r#"{"amount":20}"#, r#"{"amount":30}"#]);
    });
}

/// A caller without a grant on the bounded context is refused whole,
/// before any command is looked at (docs/architecture.md §227), and
/// nothing is processed - the grant lookup stays a whole-call one now
/// that the agent tools share it (§263).
#[test]
fn submit_commands_without_a_grant_is_refused_whole() {
    runtime().block_on(async {
        if test_database_url().await.is_none() {
            return;
        }
        let (skilj, pool, bc_name, _jwt, _admin_role) = setup().await;
        let router = skilj.graphql_router().await.unwrap();

        let subject = unique_name("ungranted");
        let role = Role {
            identity_subject_key: None,
            id: generate_token_id(),
            external_subject: subject.clone(),
            name: "Ungranted".to_string(),
            superadmin: false,
            status: RoleStatus::Active,
            created_at: test_now(),
            revoked_at: None,
        };
        skilj_core::db::insert_role(&pool, &role).await.unwrap();

        let response = graphql_request(
            &router,
            Some(&sign_jwt(&subject)),
            SUBMIT_COMMANDS_MUTATION,
            json!({ "bc": bc_name, "commands": [
                { "commandTypeName": "WithdrawMoney", "payload": r#"{"amount":1}"# },
                { "commandTypeName": "NoSuchCommand", "payload": "{}" },
            ]}),
        )
        .await;
        assert_eq!(
            response["errors"][0]["extensions"]["code"], "grant_not_active",
            "{response}"
        );
        assert_eq!(response["data"], serde_json::Value::Null, "{response}");
        assert!(
            skilj_core::db::list_events_for_bounded_context(&pool, &bc_name)
                .await
                .unwrap()
                .is_empty()
        );
    });
}

/// Over `max_items_per_batch` the call is refused whole and nothing is
/// processed; an empty batch is answered with no items.
#[test]
fn submit_commands_over_the_limit_is_refused_whole() {
    runtime().block_on(async {
        if test_database_url().await.is_none() {
            return;
        }
        let (skilj, pool, bc_name, jwt, _admin_role) =
            setup_with(|builder| builder.max_items_per_batch(2)).await;
        let router = skilj.graphql_router().await.unwrap();
        let command = json!({ "commandTypeName": "WithdrawMoney", "payload": r#"{"amount":1}"# });

        let response = graphql_request(
            &router,
            Some(&jwt),
            SUBMIT_COMMANDS_MUTATION,
            json!({ "bc": bc_name, "commands": [command, command, command] }),
        )
        .await;
        assert_eq!(
            response["errors"][0]["extensions"]["code"], "batch_too_large",
            "{response}"
        );

        let response = graphql_request(
            &router,
            Some(&jwt),
            SUBMIT_COMMANDS_MUTATION,
            json!({ "bc": bc_name, "commands": [] }),
        )
        .await;
        assert_eq!(response["data"]["submitCommands"], json!([]), "{response}");

        assert!(
            skilj_core::db::list_events_for_bounded_context(&pool, &bc_name)
                .await
                .unwrap()
                .is_empty()
        );
    });
}

/// AC2 snapshot-isolation test for `listPrivateFieldGrants` (`CLAUDE-2`, `OP-5`,
/// `CODE-7`, `CONC-3`): proves `list_private_field_grants_snapshot` runs inside
/// `REPEATABLE READ READ ONLY` using connection-local `pg_temp` views requiring
/// `transaction_isolation = 'repeatable read'` and `transaction_read_only = 'on'`
/// (plain `READ COMMITTED` returns 0 rows), and uses `pg_temp.pause_on_second_stmt`
/// with an advisory-lock gate to prove one coherent MVCC snapshot across a
/// concurrent admin narrowing and new foreign grant commit.
#[test]
fn private_field_grant_listing_uses_one_snapshot() {
    runtime().block_on(async {
        use sqlx::Connection as _;

        if test_database_url().await.is_none() {
            return;
        }
        let (skilj, pool, bc_name, _jwt, admin) = setup_with(|builder| {
            builder
                .event_type::<CaseNoteAdded>()
                .command_type::<AddCaseNote>()
        })
        .await;
        let bc = db::get_bounded_context(&pool, &bc_name)
            .await
            .unwrap()
            .unwrap();
        let seed_role = |name: &str| {
            let pool = pool.clone();
            let name = name.to_string();
            async move {
                let role = Role {
                    identity_subject_key: None,
                    id: generate_token_id(),
                    external_subject: unique_name(&name),
                    name,
                    superadmin: false,
                    status: RoleStatus::Active,
                    created_at: test_now(),
                    revoked_at: None,
                };
                db::insert_role(&pool, &role).await.unwrap();
                role
            }
        };
        let grantor = seed_role("snap-grantor").await;
        let grantee = seed_role("snap-grantee").await;
        db::insert_role_access_mapping(
            &pool,
            &RoleAccessMapping {
                role: grantor.clone(),
                bounded_context: bc.clone(),
                level: AccessLevel::Write,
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
        let grant_1 = skilj_core::access_control::PrivateFieldGrant {
            id: generate_token_id(),
            bounded_context: bc.clone(),
            grantor: grantor.clone(),
            grantee: grantee.clone(),
            event_sequence: None,
            command_id: None,
            field: None,
            status: skilj_core::access_control::TokenStatus::Active,
            created_at: test_now(),
            revoked_at: None,
        };
        db::grant_private_field_access_with_trail(&pool, &grant_1)
            .await
            .unwrap();

        let opts = (*pool.connect_options()).clone();
        let snap_pool = sqlx::postgres::PgPoolOptions::new()
            .max_connections(1)
            .min_connections(1)
            .connect_with(opts.clone())
            .await
            .unwrap();

        // 1. Prove the real `list_private_field_grants_snapshot` wrapper runs
        // inside REPEATABLE READ READ ONLY using session-local temp views.
        sqlx::query(
            "CREATE TEMP VIEW pg_temp.roles AS \
             SELECT * FROM public.roles \
             WHERE current_setting('transaction_isolation') = 'repeatable read' \
               AND current_setting('transaction_read_only') = 'on'",
        )
        .execute(&snap_pool)
        .await
        .unwrap();
        sqlx::query(
            "CREATE TEMP VIEW pg_temp.role_access_mappings AS \
             SELECT * FROM public.role_access_mappings \
             WHERE current_setting('transaction_isolation') = 'repeatable read' \
               AND current_setting('transaction_read_only') = 'on'",
        )
        .execute(&snap_pool)
        .await
        .unwrap();
        let (rc_mappings,): (i64,) = sqlx::query_as("SELECT count(*) FROM role_access_mappings")
            .fetch_one(&snap_pool)
            .await
            .unwrap();
        assert_eq!(
            rc_mappings, 0,
            "plain READ COMMITTED read must see 0 rows through temp view"
        );

        let snap_check = db::list_private_field_grants_snapshot(
            &snap_pool,
            &admin.id,
            &bc_name,
            Some(&grantor.id),
        )
        .await
        .expect("list_private_field_grants_snapshot must run REPEATABLE READ READ ONLY")
        .unwrap();
        assert_eq!(
            snap_check.into_iter().map(|g| g.id).collect::<Vec<_>>(),
            vec![grant_1.id.clone()]
        );

        // 2. Prove mid-flight MVCC snapshot coherence on the real snapshot wrapper
        // across concurrent narrowing + grant_2.
        let pre_admin = db::get_active_role_access_mapping(&pool, &admin.id, &bc_name)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(pre_admin.scope, None);

        let lock_key: i64 = 0x3350_0003;
        sqlx::query(
            "CREATE FUNCTION pg_temp.pause_on_second_stmt(lock_key bigint) \
             RETURNS boolean LANGUAGE plpgsql AS $$ \
             BEGIN \
               IF coalesce(current_setting('skilj_test.first_stmt', true), '') = '' THEN \
                 PERFORM set_config('skilj_test.first_stmt', statement_timestamp()::text, true); \
                 PERFORM pg_sleep(0.005); \
                 RETURN true; \
               END IF; \
               IF current_setting('skilj_test.first_stmt', true) <> statement_timestamp()::text THEN \
                 PERFORM pg_advisory_xact_lock_shared(lock_key); \
               END IF; \
               RETURN true; \
             END $$",
        )
        .execute(&snap_pool)
        .await
        .unwrap();
        sqlx::query(sqlx::AssertSqlSafe(format!(
            "CREATE OR REPLACE TEMP VIEW pg_temp.roles AS \
             SELECT * FROM public.roles \
             WHERE current_setting('transaction_isolation') = 'repeatable read' \
               AND current_setting('transaction_read_only') = 'on' \
               AND pg_temp.pause_on_second_stmt({lock_key})"
        )))
        .execute(&snap_pool)
        .await
        .unwrap();

        let mut gate_conn = sqlx::PgConnection::connect_with(&opts).await.unwrap();
        sqlx::query("SELECT pg_advisory_lock($1)")
            .bind(lock_key)
            .execute(&mut gate_conn)
            .await
            .unwrap();

        let list_task = {
            let snap_pool = snap_pool.clone();
            let admin_id = admin.id.clone();
            let bc_name = bc_name.clone();
            let grantor_id = grantor.id.clone();
            tokio::spawn(async move {
                db::list_private_field_grants_snapshot(
                    &snap_pool,
                    &admin_id,
                    &bc_name,
                    Some(&grantor_id),
                )
                .await
            })
        };

        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(5);
        loop {
            let waiting: Option<(i32,)> = sqlx::query_as(
                "SELECT pid FROM pg_locks \
                 WHERE locktype = 'advisory' \
                   AND objsubid = 1 \
                   AND ((classid::bigint << 32) | objid::bigint) = $1 \
                   AND NOT granted \
                 LIMIT 1",
            )
            .bind(lock_key)
            .fetch_optional(&pool)
            .await
            .unwrap();
            if waiting.is_some() {
                break;
            }
            if std::time::Instant::now() >= deadline {
                let _ = sqlx::query("SELECT pg_advisory_unlock($1)")
                    .bind(lock_key)
                    .execute(&mut gate_conn)
                    .await;
                panic!("list_private_field_grants_snapshot did not pause on second statement");
            }
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        }

        db::revoke_active_role_access_mapping(&pool, &admin.id, &bc_name, test_now())
            .await
            .unwrap();
        db::insert_role_access_mapping(
            &pool,
            &RoleAccessMapping {
                role: admin.clone(),
                bounded_context: bc.clone(),
                level: AccessLevel::Admin,
                can_read_sensitive: false,
                scope: Some("acme".into()),
                capabilities: Default::default(),
                delegable: Default::default(),
                status: RoleStatus::Active,
                created_at: test_now(),
                revoked_at: None,
            },
        )
        .await
        .unwrap();
        let grant_2 = skilj_core::access_control::PrivateFieldGrant {
            id: generate_token_id(),
            bounded_context: bc,
            grantor: grantor.clone(),
            grantee,
            event_sequence: None,
            command_id: None,
            field: None,
            status: skilj_core::access_control::TokenStatus::Active,
            created_at: test_now(),
            revoked_at: None,
        };
        db::grant_private_field_access_with_trail(&pool, &grant_2)
            .await
            .unwrap();

        sqlx::query("SELECT pg_advisory_unlock($1)")
            .bind(lock_key)
            .execute(&mut gate_conn)
            .await
            .unwrap();

        let listed = tokio::time::timeout(std::time::Duration::from_secs(10), list_task)
            .await
            .expect("in-flight private-field grant listing must finish")
            .unwrap()
            .unwrap()
            .unwrap();
        let listed_ids: std::collections::BTreeSet<String> =
            listed.into_iter().map(|g| g.id).collect();
        assert_eq!(listed_ids, [grant_1.id].into_iter().collect());
        assert!(!listed_ids.contains(&grant_2.id));

        snap_pool.close().await;
        gate_conn.close().await.unwrap();

        use skilj_core::error::SkiljRejection as _;
        let err =
            db::list_private_field_grants_snapshot(&pool, &admin.id, &bc_name, Some(&grantor.id))
                .await
                .unwrap_err();
        assert_eq!(
            err.code(),
            skilj_core::access_control::Error::UnscopedAdminRequired.code()
        );

        skilj.shutdown(std::time::Duration::from_secs(10)).await;
        pool.close().await;
    });
}

/// AC2 role-lock race regression placed under `graphql_business_surfaces
/// private_field_grant` so `P3` exercises concurrent narrowing end to end.
#[test]
fn private_field_grants_recheck_concurrent_narrowing() {
    runtime().block_on(async {
        if test_database_url().await.is_none() {
            return;
        }
        let (skilj, pool, bc_name, grantor_jwt, grantor) = setup_with(|builder| {
            builder
                .event_type::<CaseNoteAdded>()
                .command_type::<AddCaseNote>()
        })
        .await;
        let router = skilj.graphql_router().await.unwrap();
        let bc = db::get_bounded_context(&pool, &bc_name)
            .await
            .unwrap()
            .unwrap();
        let grantee = Role {
            identity_subject_key: None,
            id: generate_token_id(),
            external_subject: unique_name("race-grantee"),
            name: "race-grantee".into(),
            superadmin: false,
            status: RoleStatus::Active,
            created_at: test_now(),
            revoked_at: None,
        };
        db::insert_role(&pool, &grantee).await.unwrap();

        let submit = graphql_request(
            &router,
            Some(&grantor_jwt),
            SUBMIT_COMMAND_MUTATION,
            json!({
                "bc": bc_name,
                "name": "AddCaseNote",
                "payload": r#"{"case_id":"case-1","company_id":"tenant-a","note":"secret"}"#,
            }),
        )
        .await;
        assert!(submit.get("errors").is_none(), "{submit:?}");
        let events = db::list_events_for_bounded_context(&pool, &bc_name)
            .await
            .unwrap();
        let ev_seq = events[0].sequence;

        let single = |pool: &skilj_core::db::Pool| {
            let opts = (*pool.connect_options()).clone();
            async move {
                let sp = sqlx::postgres::PgPoolOptions::new()
                    .max_connections(1)
                    .min_connections(1)
                    .connect_with(opts)
                    .await
                    .unwrap();
                let (pid,): (i32,) = sqlx::query_as("SELECT pg_backend_pid()")
                    .fetch_one(&sp)
                    .await
                    .unwrap();
                (sp, pid)
            }
        };
        let (blocker_pool, _) = single(&pool).await;
        let (writer_pool, writer_pid) = single(&pool).await;
        let mut blocker_tx = blocker_pool.begin().await.unwrap();
        sqlx::query("SELECT id FROM roles WHERE id = $1 FOR UPDATE")
            .bind(&grantor.id)
            .fetch_one(&mut *blocker_tx)
            .await
            .unwrap();

        let grant = skilj_core::access_control::PrivateFieldGrant {
            id: generate_token_id(),
            bounded_context: bc.clone(),
            grantor: grantor.clone(),
            grantee: grantee.clone(),
            event_sequence: Some(ev_seq),
            command_id: None,
            field: Some("note".into()),
            status: skilj_core::access_control::TokenStatus::Active,
            created_at: test_now(),
            revoked_at: None,
        };
        let grant_id = grant.id.clone();
        let writer_task_pool = writer_pool.clone();
        let writer = tokio::spawn(async move {
            db::grant_private_field_access_with_trail(&writer_task_pool, &grant).await
        });

        for attempt in 0.. {
            let waiting: Option<(i32,)> = sqlx::query_as(
                "SELECT pid FROM pg_stat_activity \
                 WHERE wait_event_type = 'Lock' AND pid = $1 AND query LIKE '%FROM roles WHERE id = ANY%'",
            )
            .bind(writer_pid)
            .fetch_optional(&pool)
            .await
            .unwrap();
            if waiting.is_some() {
                break;
            }
            assert!(attempt < 1500, "writer never blocked on roles lock");
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        }

        assert!(db::revoke_active_role_access_mapping(
            &mut *blocker_tx,
            &grantor.id,
            &bc_name,
            test_now()
        )
        .await
        .unwrap());
        db::insert_role_access_mapping(
            &mut *blocker_tx,
            &RoleAccessMapping {
                role: grantor,
                bounded_context: bc,
                level: AccessLevel::Write,
                can_read_sensitive: false,
                scope: Some("tenant-b".into()),
                capabilities: Default::default(),
                delegable: Default::default(),
                status: RoleStatus::Active,
                created_at: test_now(),
                revoked_at: None,
            },
        )
        .await
        .unwrap();
        db::commit(blocker_tx).await.unwrap();

        use skilj_core::error::SkiljRejection as _;
        let err = writer
            .await
            .unwrap()
            .expect_err("narrowed grantor must refuse stale private-field share");
        assert_eq!(
            err.code(),
            skilj_core::access_control::Error::GrantScopeMismatch.code()
        );
        assert!(db::get_private_field_grant(&pool, &bc_name, &grant_id)
            .await
            .unwrap()
            .is_none());
        let trail = db::list_events_for_bounded_context(
            &pool,
            skilj_core::bootstrap::ADMIN_BOUNDED_CONTEXT_NAME,
        )
        .await
        .unwrap();
        assert!(!trail.iter().any(|e| e.payload.contains(&grant_id)));

        blocker_pool.close().await;
        writer_pool.close().await;
        skilj.shutdown(std::time::Duration::from_secs(10)).await;
        pool.close().await;
    });
}
