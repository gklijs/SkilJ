# Scoped, auditable AI-agent writes via MCP

Exposing domain writes to an LLM agent usually means maintaining separate
tool schemas, retry logic, approval queues, and audit plumbing. SkilJ turns
commands you explicitly opt into into MCP tools served through the same
authorization, consistency, and persistence pipeline as GraphQL and REST.

This is a concise pre-selection overview. For full wire formats, OAuth
discovery, and OpenAI/Gemini function-calling schemas, see
[skilj behind an AI agent](ai-agents.md) and the
[`skilj-agents` agent guide](../skilj/agent-guides/skilj-agents/SKILL.md).

## Opt-in tool exposure

No command is exposed unless you mark it:

- `CommandType::agent_callable()` (default `false`) publishes the command as a
  tool named `<bounded_context>-<CommandName>`.
- `description()` (default `None`) provides tool documentation; otherwise
  SkilJ falls back to the payload type's doc comment, then generic text.
- `rejection_kinds()` (default `&[]`) lists stable business rejection kinds
  the agent can read and react to (documentation only; not verified against
  `decide()`).

Behind the `mcp` feature, `Skilj::agent_router()` serves stateless Streamable
HTTP at `POST /v1/mcp`: one JSON-RPC message per `POST`, no SSE streams, no
sessions, and no browser clients (`Origin` headers are refused with `403`;
`GET` and `DELETE` return `405`). For non-MCP function-calling loops,
`SkiljBuilder::agent_tool_definitions()` — or `cargo run --bin mcp --
agent-tools` inside a generated project (`templates/skilj-template/src/bin/mcp.rs`) —
emits the same self-contained JSON schemas (with `$ref` inlined and no
`$defs`/`$schema`).

## Structured outcomes and idempotent retries

Every tool call returns one of five shapes:

- **Accepted:** `{outcome: "accepted", deduplicated: false, triggered_event_sequences, correlation_id}`.
- **Accepted earlier under the same key:** `{outcome: "accepted", deduplicated: true, triggered_event_sequences}`.
- **Needs approval:** `{outcome: "pending_approval", proposal_id}`.
- **Rejected by `decide()`:** `isError: true` with `{outcome: "rejected", kind, reason, error}` — the agent branches on stable `kind`.
- **Refused by SkilJ:** `isError: true` with `{code, error, hint?, guide?}` from [`skilj/src/error_codes.md`](../skilj/src/error_codes.md); internal errors and panics are logged, never returned.

The tool schema accepts an explicit `idempotency_key` argument (never derived
from the JSON-RPC request ID). Keys are scoped per command type and caller,
remember accepted outcomes only, and expire after `idempotency_key_retention`
(48 hours by default). Retry only after a transport failure, never to poll:

- **Open proposal:** returns the same `proposal_id`.
- **Approved proposal (within retention):** returns `deduplicated: true`.
- **Rejected proposal:** creates a new proposal.
- **Expired but not yet swept:** returns the old `proposal_id` until an Admin
  lists or decides it (use a new key to propose again).

## Human-in-the-loop approvals

Mark a command with `requires_approval()` (Rust-only; `.skilj.toml` has no key
for it), plus optional `approval_role()`, `approval_deadline_seconds()`, and
`approval_allows_self_approval()`. Calling it stores a proposal and returns
`pending_approval` without running `decide()`. An Admin approves against the
state **at approval time**, so `decide()` may still reject.

A write-only agent learns outcomes from a projection keyed by an ID it chooses
in the payload. It cannot list or withdraw its own proposal: `rejectCommand`
requires an Admin grant (and `approval_role`, if set), and is absent from a
non-admin caller's GraphQL schema
([`docs/architecture.md` §265](architecture.md#root-field-tiers)).

## Credential scoping, retractions, and doubts

Every `POST /v1/mcp` request carries a bearer credential matching the two
tracks in [authorization flows](authorization.md):

- **Dedicated `Role` (JWT):** authorized exactly like GraphQL
  `submitCommand`. Setting `agent_endpoint_url` enables RFC 9728 OAuth
  discovery and restricts JWT `aud` to that exact URL.
- **`CommandToken`:** lists and calls only its one command, and requires
  `rest_trigger_allowed` too.

Tools the credential cannot use are hidden from `tools/list` and return
`-32602` (`"unknown tool"`) on `tools/call` without running `decide()`.

Nothing an agent causes is deleted. With `.retractions()` enabled, a
correction command emits `skilj::retraction::retract` so the event stops
counting for decisions and snapshots — projections must consume
`EventRetracted` and undo their contributions themselves
([§235](architecture.md#retractions)). With `.doubts()`, `doubt` and
`lift_doubt` flag an event as under investigation without reversing it
([§236](architecture.md#doubt)).

## Provenance boundaries

Be aware of what SkilJ records today and where:

- **`client_id` is stamped from credentials everywhere** (the `Role` or
  `CommandToken` ID) on every command, event, and proposal. An approved
  proposal runs as the proposer's `client_id` and records the approver in
  `decidedByRoleId`.
- **`correlationId` and `causationId`** (opaque, max 200 characters;
  `correlation_id_too_long`, checked at approval time for proposals so invalid
  ones stay pending) are supplied over GraphQL (`submitCommand`,
  `submitCommands`) and REST (`POST /v1/commands/trigger` and its batch) —
  **not over `/v1/mcp`**. An accepted MCP call returns a newly generated
  `correlation_id`.
- **One hop to the tool call (GraphQL/REST only):** an event's `causationId`
  is its command's ID; when supplied through GraphQL or REST, the tool call ID
  lives on the command row. Calls over `/v1/mcp` do not accept `correlationId`
  or `causationId`, so the command row does not retain an MCP caller's
  tool-call ID — correlate MCP writes using the generated `correlation_id`
  returned on acceptance or your own payload/projection identifier.
- **Current gaps:** there is no dedicated field for the LLM model yet, no
  filter on `client_id`, GraphQL does not display `client_id` on events or
  commands, and a command's `causationId` is shown nowhere outside the
  database.

## Minimal Rust snippet

```rust
impl CommandType for RefundOrder {
    // ... Payload, Event, NAME, tag_mappings, decide()
    fn agent_callable() -> bool {
        true
    }
    fn description() -> Option<&'static str> {
        Some("Proposes a refund for an order, subject to human approval.")
    }
    fn rejection_kinds() -> &'static [&'static str] {
        &["exceeds_paid"]
    }
    fn requires_approval() -> bool {
        true // Rust-only; no .skilj.toml key
    }
}

// Merge the opt-in MCP endpoint alongside REST and GraphQL (`mcp` feature):
let app = skilj
    .rest_router()
    .merge(skilj.graphql_router().await?)
    .merge(skilj.agent_router());
```

## Further reading

- [skilj behind an AI agent](ai-agents.md) — full wire format, OAuth discovery, and OpenAI/Gemini function-calling schemas.
- [`skilj-agents` agent guide](../skilj/agent-guides/skilj-agents/SKILL.md) — provenance, propose-then-approve workflows, and withdrawal limits.
- [Authorization flows](authorization.md) — grants, scopes, tokens, and approval state transitions.
- [`skilj-demo/tests/agent_refunds.rs`](../skilj-demo/tests/agent_refunds.rs) — end-to-end tests covering every proposal outcome.
