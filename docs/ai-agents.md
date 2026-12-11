# skilj behind an AI agent

An AI agent can submit an application's commands as tools: skilj generates a
tool per command type you mark, serves them over MCP at `POST /v1/mcp`, and
submits each call through the same pipeline and authorization as GraphQL's
`submitCommand` and REST's `POST /v1/commands/trigger`. No tool is written or
kept in step by hand. The design and its reasoning are in
[architecture.md §263](architecture.md#agent-tools).

What makes skilj safe behind an agent is what it already does for any caller:
a rejection has a stable `kind` the agent can recover from, a retry with the
same idempotency key isn't applied twice, the credential decides what the
agent may submit, a command can need a person's approval, and a wrong event
can be retracted or doubted afterwards.

## Marking commands

Nothing is a tool unless you mark it. On the `CommandType`:

```rust
impl CommandType for WithdrawMoney {
    // ...
    fn agent_callable() -> bool {
        true
    }
    fn description() -> Option<&'static str> {
        Some("Withdraws an amount from an account, when its balance covers it.")
    }
    fn rejection_kinds() -> &'static [&'static str] {
        &["invalid_amount", "insufficient_funds"]
    }
}
```

Or in a `.skilj.toml`:

```toml
[[command_type]]
name = "WithdrawMoney"
agent_callable = true
description = "Withdraws an amount from an account, when its balance covers it."
rejection_kinds = ["invalid_amount", "insufficient_funds"]
```

- `agent_callable` (default `false`) offers the command as a tool.
- `description` is what the tool says it does. Without one, the payload
  type's doc comment is used (its schema's `description`), then a generic
  sentence.
- `rejection_kinds` lists the kinds `decide()` may reject with. They are
  documentation for the agent: skilj doesn't check them against what
  `decide()` returns, so keep them in step yourself.

All three are code only: nothing is stored, the database schema doesn't
change, and a deploy that removes a mark simply stops offering the tool.

## The tools

Each marked command is one tool:

- **name**: `<bounded_context>-<CommandName>`, e.g. `banking-WithdrawMoney`.
  For a bounded context made from a template, the tenant's name:
  `<tenant>-<CommandName>`.
- **description**: the description, then a blank line and
  `Rejection kinds: invalid_amount, insufficient_funds.` when kinds are
  declared.
- **inputSchema**: `{payload: <the payload's JSON Schema>, idempotency_key?:
  string}`. The schema is self-contained: every `$ref` is inlined and there
  is no `$defs` or `$schema`, so strict function-calling APIs accept it.

A tool name must match `^[a-zA-Z0-9_-]{1,64}$`. `build()` refuses a marked
command whose name would be longer, or whose payload refers to itself (a
`Vec<Self>` can't be inlined), with `agent_tool_refused` naming it: remove
the mark or the recursion. A tenant whose name makes a tool name too long
gets no tool for it, with a warning in the log.

## Turning on the endpoint

The endpoint is in skilj's `mcp` feature, and serves nothing until you merge
its router:

```rust
let app = skilj
    .rest_router()
    .merge(skilj.graphql_router().await?)
    .merge(skilj.agent_router());
```

`agent_router()` serves MCP's Streamable HTTP transport at `/v1/mcp`: one
JSON-RPC message per `POST`, answered with JSON. There is no SSE stream and
no session; every request is authenticated on its own, `initialize` and
`ping` included. `GET` and `DELETE` answer `405`. A request with an `Origin`
header is refused with `403`: agents send none, a browser does, and the MCP
transport spec asks servers to refuse what could be DNS rebinding. Browser
clients aren't supported.

The same `mcp` feature also holds the read-only debugging server
(`skilj::mcp::run`, [§262](architecture.md#mcp-server)), which runs only when
your `mcp` binary runs it. Neither runs unless you use it.

## Clients

Give a client the endpoint's URL and a bearer credential (below). With
Claude Code:

```sh
claude mcp add --transport http skilj https://api.example.com/v1/mcp \
  --header "Authorization: Bearer <credential>"
```

With Codex, in `~/.codex/config.toml`:

```toml
[mcp_servers.skilj]
url = "https://api.example.com/v1/mcp"
bearer_token_env_var = "SKILJ_AGENT_TOKEN"
```

Other MCP clients that speak Streamable HTTP take the same URL and an
`Authorization` header. (Checked on 2026-12-09 against Claude Code's MCP
documentation and Codex's MCP documentation.)

skilj-demo serves the endpoint: `cargo run -p skilj-demo --bin server`
prints a JWT that works at `/graphql` and at `/v1/mcp`, and command tokens.

## Who the agent is

Every request carries `Authorization: Bearer <credential>`, one of two kinds,
the same two as the rest of skilj ([authorization.md](authorization.md)):

- **A JWT** from your identity provider, verified exactly as GraphQL verifies
  one, resolving to a `Role`. The agent is that Role: `tools/list` lists the
  marked commands it may submit, and a call is authorized exactly as
  `submitCommand`: a write- or admin-level grant on the bounded context,
  `#[requires_role]` when the command names a role, the grant's owner scope
  for the payload, and the approval gate. Give an agent a Role of its own with
  only the grants it needs.
- **A `CommandToken`**, minted by an admin for one command type. It lists and
  calls only that command, and only if the command type is marked *and*
  allows REST triggering (`rest_trigger_allowed`), authorized exactly as
  `POST /v1/commands/trigger`, owner scope included.

A missing or invalid credential is `401` before anything is listed. A tool
the credential may not use isn't listed, and calling it answers `-32602`
"unknown tool" without running `decide()`, the same as a tool that doesn't
exist. What depends on the payload is refused when called, as an `isError`
result with its code: a payload that doesn't match the schema
(`payload_does_not_match_schema`), one outside the grant's owner scope
(`grant_scope_mismatch`), an archived bounded context.

### OAuth discovery

MCP clients that do OAuth can find your identity provider by themselves. Set
the endpoint's public URL:

```rust
Skilj::builder(database_url)
    .identity_provider(idp)
    .agent_endpoint_url("https://api.example.com/v1/mcp")
```

The endpoint then serves its protected-resource metadata (RFC 9728) at
`/.well-known/oauth-protected-resource/v1/mcp`, without a credential, naming
the identity provider's issuer as its authorization server, and every `401`
names that metadata in `WWW-Authenticate: Bearer resource_metadata="..."`
(with `error="invalid_token"` when a credential was presented and rejected).
With Claude Code, `claude mcp add --transport http skilj <url>`, then `/mcp`
inside Claude Code to sign in.

- **The URL** is absolute and written in its normal form (a lowercase scheme
  and host, no `..`, no default port, nothing to percent-encode: the text is
  the metadata's resource and the audience), https (plain http only to
  `localhost`, `127.0.0.1` or `[::1]`), with no query, fragment or user
  information, and
  its path ends with exactly `/v1/mcp`, no trailing slash; `build()` refuses
  anything else (`agent_endpoint_url_invalid`), and refuses the URL without
  an identity provider (`agent_endpoint_needs_identity_provider`).
- **Behind a proxy** that adds a prefix (`https://x.example/api/v1/mcp`), the
  challenge names `https://x.example/.well-known/oauth-protected-resource/api/v1/mcp`:
  route that to the application's `/.well-known/oauth-protected-resource/v1/mcp`.
  The root `/.well-known/oauth-protected-resource` isn't served; it stays
  yours.
- **Tokens must be issued for the endpoint.** With the URL set, the endpoint
  accepts a JWT only if its `aud` includes exactly that URL, compared as a
  string (no trailing slash; the public URL, proxy prefix included), as MCP's
  authorization spec requires. GraphQL keeps its own audiences, so a GraphQL
  token doesn't work at the endpoint, and an endpoint token doesn't work at
  GraphQL unless you add the URL to the identity provider's audiences. An
  identity provider that can't issue a token with a URL audience can't use
  discovery: leave `agent_endpoint_url` unset and give clients a static
  header.
- **The issuer** is used as the authorization server's identifier, so your
  tokens' `iss` must equal the issuer the identity provider's discovery
  document names. That holds for the common providers (Auth0, Keycloak, Okta,
  Microsoft Entra v2).
- **Registering the agent client** with the identity provider, dynamically or
  in advance, is the identity provider's job; skilj advertises no scopes,
  since a Role's grants decide what it may do.

Without `agent_endpoint_url`, nothing about discovery is served, the `401` is
a plain `WWW-Authenticate: Bearer`, and the endpoint accepts JWTs for the
identity provider's configured audiences, as GraphQL does.

## Reading a result

A call answers with one of:

| Outcome | Result |
| --- | --- |
| Accepted | `{outcome: "accepted", deduplicated: false, triggered_event_sequences, correlation_id}` |
| Accepted before, under the same key | `{outcome: "accepted", deduplicated: true, triggered_event_sequences}` |
| Needs approval | `{outcome: "pending_approval", proposal_id}` |
| Rejected by `decide()` | `isError: true`, `{outcome: "rejected", kind, reason, error}` |
| Refused by skilj | `isError: true`, `{code, error, hint?, guide?}` |

The results are in `structuredContent`, and as JSON text in `content`.

## Rejection kinds and recovering from them

A rejection is a business outcome, not a failure: `decide()` looked at the
events and said no, with a `kind` your code chose and a `reason` for people.
The tool's description lists the kinds, so the agent can plan: fix the
payload and try again (`invalid_amount`), or stop and tell the user
(`insufficient_funds`). The kinds are stable; the reason's wording isn't.

A refusal by skilj itself has a `code` from
[the table of codes](../skilj/src/error_codes.md), with a `hint` and `guide`
when a guide explains it: the payload doesn't match the schema, the grant
doesn't cover the owner, the bounded context is archived. An internal failure
answers only `internal error` with its code; the details go to the
application's log, never to the agent, and so does a `decide()` that panics.

A command that needs approval (`requires_approval`) answers
`pending_approval`: a person approves or rejects the proposal later over
GraphQL ([authorization.md §6](authorization.md#6-commands-that-need-approval)).
The agent shouldn't submit it again: a retry with the same key answers the
same proposal while it is open, but after a rejection the same key makes a
new proposal. The agent can't list its proposals, so it learns the outcome
from a projection; see [A person approves what an agent proposes](#a-person-approves-what-an-agent-proposes).

## Idempotency

Agents retry: after a timeout, a dropped connection, a crash. Pass an
`idempotency_key` you choose, and reuse it when you retry the same command:

- an accepted command retried with its key appends nothing again, and
  answers the original events with `deduplicated: true`;
- only accepted outcomes are remembered. A rejected command persists nothing,
  and a retry is decided again on the state at that time;
- keys are per command type and caller (the Role or token), and expire after
  `idempotency_key_retention` (48 hours by default, §87);
- use a new key for a new command. The key is never derived from the JSON-RPC
  request id, which clients reuse across sessions.

The details are in architecture.md §21 and §37.

## Correcting what an agent did

An event an agent caused stays in the history: nothing is deleted. To take
one back, a correction command of yours emits a retraction (opt in with
`.retractions()`; `decide()` emits `skilj::retraction::retract(position,
ground, reason)`), and the event stops counting for decisions and
snapshots. To mark one as under investigation without
taking it back, `.doubts()` adds `doubt` and `lift_doubt`. A correction
command can itself be a tool, or kept for people. Retractions are designed in
§235, doubts in §236.

## The tool definitions as plain JSON

For an agent framework that calls functions directly rather than through MCP,
the definitions are available without a server or database:

```rust
let tools = skilj_demo::register(Skilj::builder(String::new())).agent_tool_definitions()?;
```

or from the application's `mcp` binary:

```sh
cargo run --bin mcp -- agent-tools > tools.json
```

Both give exactly the `tools` array `tools/list` answers,
`[{name, description, inputSchema}]`, for the declared bounded contexts
(tenants exist only at runtime). Mapping it onto a provider's shape:

- **OpenAI Responses API**: `{type: "function", name, description,
  parameters: inputSchema}`; add `strict: true` if your schema meets strict
  mode's rules (every property required, `additionalProperties: false` on
  every object), which a payload with optional fields doesn't.
- **OpenAI Chat Completions**: `{type: "function", function: {name,
  description, parameters: inputSchema}}`.
- **Gemini**: each definition as one of `tools: [{functionDeclarations:
  [...]}]`, `{name, description, parametersJsonSchema: inputSchema}`. Use
  `parametersJsonSchema` (JSON Schema), not `parameters` (an OpenAPI
  subset whose `type` is a single value). Not verified: an optional payload
  field's schema is `{"type": ["string", "null"]}`, as schemars writes an
  `Option`, and Gemini's reference doesn't say whether
  `parametersJsonSchema` accepts a `type` array; try your payloads before
  relying on it.

(The OpenAI and Gemini shapes were checked on 2026-12-09 against OpenAI's
function calling guide and Chat Completions reference, and Gemini's API
reference for `FunctionDeclaration`.)

A call the model makes then carries `{payload, idempotency_key?}`: submit
`payload` as the command's payload and the key as its idempotency key, over
REST or GraphQL.

## Provenance: who, which run, which tool call

Afterwards you'll want to know which agent did something, in which run or
conversation, from which tool call, and with which model. Here is where
each goes today:

| What | Where | How |
| --- | --- | --- |
| The agent | Its credential | skilj stamps the Role's (or `CommandToken`'s) id as `client_id` on every command, every event it triggers, and every proposal |
| The run or conversation | `correlationId` | Supplied by the caller over GraphQL (`submitCommand`, `submitCommands`) and REST (`POST /v1/commands/trigger` and its batch); kept on the command, its events, and a proposal and its approved command |
| The tool call | `causationId` | Supplied on the same calls; kept on the command and a proposal |
| The model | Nowhere yet | |

- Give each agent a Role of its own, so `client_id` names it. A proposal
  that a person approves still runs as the agent: the command and its
  events carry the agent's `client_id`, and the approver is the proposal's
  `decidedByRoleId`.
- Both ids are opaque, at most 200 characters (`correlation_id_too_long`
  otherwise; a proposal is only checked when it is approved, and then stays
  pending, so keep them short). Without a `correlationId` skilj generates
  one. An event's
  `causationId` is the id of its command, so the tool call is one hop back,
  on the command.
- Over MCP the agent can supply neither: an accepted call answers the
  generated correlation id, and a proposal made over MCP has none, so its
  approved command gets a new one. Use GraphQL or REST when the run must be
  recorded.
- Don't put these ids in the payload or tags: those are the domain's, and
  end up in decisions and projections.

To find what an agent did, a Role with an Admin grant uses `queryEvents`
or `countEvents` with `correlationId` (the events of a run), `inspectEvent`
(one event's correlation and causation ids), `fetchCommands` with
`correlationId` (the commands' ids and payloads, not their metadata) and
`commandProposals` (`proposedBy`, `decidedByRoleId`). REST `GET /v1/events`
shows each event's client, correlation and causation ids and filters by
`correlationId`; so does the debugging MCP server's `read_events`, without
the filter. Nothing filters by `client_id`, GraphQL doesn't show it on
events or commands, and a command's `causationId` is shown nowhere: it is
only in the database.

## A person approves what an agent proposes

Mark the command `requires_approval` (in Rust; a `.skilj.toml` has no key
for it) as well as `agent_callable`. The agent's call is then stored as a
proposal and answers `{outcome: "pending_approval", proposal_id}`; a person
with an Admin grant approves or rejects it over GraphQL
([authorization.md §6](authorization.md#6-commands-that-need-approval)).
Approval runs `decide()` against the state at approval time, so it can
still reject.

An agent with only a write grant can't list proposals or read events: both
need an Admin grant. What it can read is a projection, with any grant on
the bounded context, so give it one keyed by an id it chooses in the
payload (a refund id, say), and let it read that over GraphQL:

| What happened | What the agent sees | What an Admin sees |
| --- | --- | --- |
| Waiting | `pending_approval`, a `proposal_id` | `commandProposals`: `PENDING`, `proposedBy` the agent |
| Approved | The projection updated; a retry with its key answers `deduplicated: true` | `APPROVED`, `decidedByRoleId`, `commandId` |
| Rejected by the approver | The projection unchanged | `REJECTED`, `rejectionReason` |
| Rejected by `decide()` at approval | The projection unchanged | `REJECTED`, `rejectionKind` |
| Past its deadline | The projection unchanged | `EXPIRED`; approving answers `command_proposal_expired` |
| Approved, then retracted by a person | The projection takes it out, if it folds retractions | `inspectEvent`: `retractedBy` |

Retrying with the same idempotency key:

- while the proposal is pending or being approved, it answers the same
  `proposal_id`;
- once approved, it answers the approved command's events with
  `deduplicated: true`, for as long as the key is kept
  (`idempotency_key_retention`, 48 hours by default); after that it makes a
  new proposal;
- once rejected, it makes a new proposal;
- past its deadline, a proposal stays pending until an Admin lists
  proposals or tries to decide one, so until then the key answers the old
  `proposal_id`, which can't be approved. Use a new key to propose again.

So retry only after a transport failure, never to poll.

Withdrawing a pending proposal is `rejectCommand`, which needs an Admin
grant (and the type's `approval_role`, when set), proposer or not. An agent
with only a write grant can't withdraw its own proposal: its schema has no
`rejectCommand` (or `commandProposals`), so calling it fails validation
with an unknown-field error and no code (docs/architecture.md §265). An
agent that is an admin of some other bounded context is refused with
`grant_not_active`.

To take back the event of an approved command, a person submits a
correction command that emits a retraction
([Correcting what an agent did](#correcting-what-an-agent-did)).

The guide for an application author's coding agent is
[`skilj-agents`](../skilj/agent-guides/skilj-agents/SKILL.md), and
[`skilj-demo/tests/agent_refunds.rs`](../skilj-demo/tests/agent_refunds.rs)
tests every row above. The design is in
[architecture.md §264](architecture.md#agent-provenance).

## What isn't done

No SSE stream, sessions or server-initiated messages; no browser clients
(an `Origin` header is refused); no root `/.well-known/oauth-protected-resource`;
no separate authorization-server setting when the token issuer differs from
the discovery document's; no batch tool; no MCP resources or prompts. See
§263.

For agents' provenance and approvals (§264): no place for the model, and no
first-class one for a run or a tool call; no correlation or causation id
over MCP; no length check on a proposal's ids before its approval; no way
for a proposer to read its own proposals or withdraw one;
no filter on `client_id`, which GraphQL doesn't show on events or commands.
