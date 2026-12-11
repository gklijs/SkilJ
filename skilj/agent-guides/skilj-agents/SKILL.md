---
name: skilj-agents
description: >
  An application whose commands an AI agent issues - over the MCP agent
  endpoint, GraphQL or REST - and the two things that come with it:
  provenance (which agent, model, run or conversation and tool call
  caused a command and its events, and how to find them afterwards) and
  propose-then-approve (the agent proposes a command that requires
  approval and a person approves or rejects it). Triggers on "AI agent",
  "LLM", "MCP tool", "agent_callable", "provenance", "audit which
  agent/model/run did this", "tool call id", "trace an agent's
  commands", "human in the loop", "propose then approve", "a person
  approves what the agent does", "pending_approval", "proposal_id",
  "requires_approval", "the agent retried", "how does the agent learn
  the outcome". Do NOT use for: marking a command as a tool or setting up
  the endpoint alone (docs/ai-agents.md, and the `skilj` skill's
  command-type reference), or an ordinary event type, command type or
  projection (the `skilj` skill).
---

# skilj behind an AI agent: provenance and approval

An agent issues commands like any other caller: the same pipeline, the same
authorization, the same answers. This guide is about two things an
application with an agent needs on top: knowing afterwards what the agent
did, and letting a person approve what it proposes. Everything here is
skilj as it is; nothing needs an extension, and what has no place yet is
said at the end.

The worked example is `skilj-demo/tests/agent_refunds.rs`: a support bot
that notes orders and proposes refunds, and a person who approves or
rejects them, with a test for each outcome below. docs/ai-agents.md marks
commands as tools and turns on the endpoint.

## Who the agent is

The agent is its credential. skilj stamps the credential's id as
`client_id` on every command it submits, on every event those commands
trigger, and on every proposal it makes:

- **A Role of its own** (recommended): a Role whose `external_subject` is
  the subject of the agent's JWT, with only the grants it needs (a write
  grant to submit; docs/authorization.md §9 creates one). `client_id` is
  the Role's id. One Role per agent, not per person or session.
- **A `CommandToken`**: minted for one command type; `client_id` is the
  token's id. At the agent endpoint the command must also allow REST
  triggering. A command token reads nothing back.

An approved proposal runs as its proposer: the command and its events
carry the agent's `client_id`, not the approver's. The approver is
recorded on the proposal, `decided_by_role_id`.

## Recording provenance

| What | Where it goes | How |
|---|---|---|
| The agent | Its Role (or token) | `client_id`, stamped by skilj from the credential |
| The run or conversation | `correlationId` | Supplied on `submitCommand`, `submitCommands` (GraphQL) and `POST /v1/commands/trigger` and its batch (REST); kept on the command, every event it triggers, and a proposal and the command its approval runs |
| The tool call | `causationId` | Supplied on the same calls; kept on the command and a proposal |
| The model | Nowhere yet | See "What isn't possible yet" |

- Both ids are opaque strings of at most 200 characters, stored as
  supplied and compared for equality only. A command with a longer one is
  refused with `correlation_id_too_long`, but a proposal isn't checked
  until it is approved: then every approval fails with that code and the
  proposal stays pending. Keep them short. Without a correlation id, skilj
  generates one and answers it (`correlationId` on GraphQL's
  `SubmitCommandPayload`).
- An event's `causation_id` is not the tool call: it is the id of the
  command that triggered it. The tool call is one hop back, on that
  command.
- **Over MCP neither id can be supplied.** A tool call takes only
  `{payload, idempotency_key?}`. An accepted call answers the generated
  `correlation_id`; a proposal made over MCP stores none, and the command
  its approval runs gets a new one the agent never sees. An agent that
  must record its run uses GraphQL or REST.
- Not the payload, not tags: they are the domain's, and an id in them
  would end up in decisions, projections and consistency queries. Not the
  Role's name either: the Role says who, not with which model.

## Finding what an agent did

Each of these needs a Role with an Admin grant on the bounded context,
unless it says otherwise:

- `queryEvents` and `countEvents` with `correlationId`: the events of a run.
- `inspectEvent`: one event's `correlationId` and `causationId` (the
  command's id), the type and payload of the command that triggered it,
  and `retractedBy`.
- `fetchCommands` with `correlationId`: the commands' ids and payloads, but
  not their metadata. No surface shows a command's `client_id` or
  `causationId`; they are in the bounded context's `commands` table.
- `commandProposals`: each proposal's `proposedBy` (the proposer's
  `client_id`), `status`, `decidedByRoleId` (set once an approver claims or
  decides it), `rejectionReason`, `rejectionKind` and `commandId`.
- REST `GET /v1/events`, with an `EventReadToken`: every event's metadata,
  its client, correlation and causation ids among it, and a
  `correlationId` filter.
- The read-only debugging MCP server (docs/ai-agents.md): `read_events`
  shows `client_id`, `correlation_id` and `causation_id`.

Nothing filters by `client_id`, and GraphQL's events don't show it.

## Letting a person approve

On the command type, in Rust (a `.skilj.toml` has no key for it: a command
that needs approval is hand-written):

```rust
impl CommandType for RefundOrder {
    // ...
    fn requires_approval() -> bool {
        true
    }
    fn approval_role() -> Option<&'static str> {
        Some("Refund approver") // optional: the approver's Role.name
    }
    fn approval_deadline_seconds() -> Option<i64> {
        Some(86_400) // optional
    }
    fn agent_callable() -> bool {
        true
    }
    fn rejection_kinds() -> &'static [&'static str] {
        &["exceeds_paid"]
    }
}
```

A submission then runs no `decide()`: it is stored as a proposal and
answered `{outcome: "pending_approval", proposal_id}` over MCP
(`pendingApproval: true` and `proposalId` over GraphQL and REST). A person
with an Admin grant (and the `approval_role`, when set) lists proposals
with `commandProposals` and decides them with `approveCommand` or
`rejectCommand` over GraphQL. The agent can't approve its own: approval by
the proposer is refused unless `approval_allows_self_approval()` says so.

Approval runs the ordinary submission against the state at approval time,
so `decide()` can still reject it: write `decide()` for that moment, not
for the moment of proposing. Two proposals that each fit alone may not both
fit; the second is rejected with its kind.

**Retries.** Pass an `idempotency_key` with every proposal and reuse it
only to retry after a transport failure, never to poll:

- while the proposal is open (pending, or being approved), the same key
  answers the same `proposal_id`;
- once approved, it answers `outcome: "accepted"`, `deduplicated: true`,
  with the approved command's events - but only while the key is kept,
  `idempotency_key_retention` (48 hours by default); after that it makes a
  second proposal for work already done;
- once rejected, by the approver or by `decide()`, it makes a new proposal;
- past its deadline a proposal stays pending until an Admin lists
  proposals or tries to approve or reject one, so until then the same key
  answers the old `proposal_id`, which nobody can approve; afterwards it
  makes a new proposal. To propose again after a deadline, use a new key.

## What the agent sees

An agent with only a write grant can't list proposals or read events:
`commandProposals`, `queryEvents`, `inspectEvent` and `fetchCommands` all
need an Admin grant. What it can read is a projection, with any grant on
the bounded context. So give it one keyed by an id it chooses when it
proposes - in the example, `RefundStatus` keyed by the `refund_id` in the
payload - and let it read that over GraphQL. A rejected or expired proposal
leaves no event, so the projection simply has no row for it (its default
state).

| What happened | What the agent sees | What an Admin sees |
|---|---|---|
| Proposed, waiting | `pending_approval`, a `proposal_id`; the projection unchanged | `commandProposals`: `PENDING`, `proposedBy` the agent |
| Approved | The projection updated; its key answers `deduplicated: true` | `APPROVED`, `decidedByRoleId`, `commandId`; the events carry the agent's `client_id` |
| Rejected by the approver | The projection unchanged | `REJECTED`, `rejectionReason`; `rejectCommand` answers `rejectionKind` `rejected_by_approver`, which isn't stored |
| Rejected by `decide()` at approval | The projection unchanged | `REJECTED`, with `decide()`'s `rejectionKind` and reason |
| Expired | The projection unchanged | `EXPIRED`; `approveCommand` answers `command_proposal_expired` |
| Approved, then retracted by a person | The projection takes it out, if it folds retractions | `inspectEvent`: `retractedBy` |

A person takes back an approved command's event with a correction command
of their own that emits a retraction (`skilj::retraction::retract`, opt in
with `.retractions()`): the event stays in the history and stops counting
for decisions. A projection doesn't recompute on a retraction, so the one
the agent reads must consume `EventRetracted` and undo what the event did,
as `RefundStatus` and the `skilj` skill's "When an event was wrong" do.

A GraphQL token for the agent must carry GraphQL's audience. With
`agent_endpoint_url` set, the endpoint accepts only tokens for its URL, so
an agent that uses both needs a token with both audiences
(docs/ai-agents.md).

## Withdrawing

Withdrawing a pending proposal is `rejectCommand`, which needs an Admin
grant on the bounded context and the `approval_role` when one is set,
proposer or not. An agent with a write grant can't withdraw its own
proposal, and the proposal stays pending: with no admin grant anywhere,
its GraphQL schema has no `rejectCommand` or `commandProposals`, so
calling one fails validation as an unknown field (no error code); an
admin of another bounded context gets `grant_not_active`. Ask a person to
reject it.

## What isn't possible yet

- No place for the model, and no first-class one for the run or the tool
  call: there is no free-form metadata on a command or an event.
- No correlation or causation id over MCP.
- No length check on a proposal's ids until it is approved.
- No way for a proposer to read its own proposals or withdraw one.
- No filter on `client_id`, and GraphQL doesn't show it on events or
  commands; a command's `causationId` is shown nowhere.
