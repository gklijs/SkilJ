---
name: skilj
description: >
  Add a new EventType, CommandType, or Projection to an existing skilj
  bounded context - which trait to implement, how its JSON Schema is
  derived, the tag_mappings/sensitive_fields shape, registration via
  #[auto_register], and what a rejected command's error actually means.
  Triggers on "add an event type", "add a command type", "add a
  projection", "register a new event/command", "why did my command get
  rejected with <error>", "evolve/rename/version a payload field",
  "SchemaIncompatible", or reading/extending skilj-demo's banking.rs/
  courses.rs as a pattern. Do NOT use for: creating a brand-new bounded
  context, IdP/access-control/RoleAccessMapping setup, the GraphQL/REST
  wire contract itself, skilj-tui usage, or the cross-instance/inspector
  internals - those are skilj's own implementation, not the plugin API
  this skill covers. A uniqueness rule (an email address registered once)
  is the `skilj-uniqueness` skill; a file, document or anything else too
  large for a payload is the `skilj-large-payloads` skill.
---

# skilj

A skilj bounded context is built from three kinds of Rust types you
implement traits for. Their shapes can be written by hand, or declared in a
`.skilj.toml` file from which `skilj-codegen` generates the Rust at build
time. This skill covers adding one of each to a bounded context that
already exists. See `references/registration.md` for what "already exists"
requires.

## First: is there a .skilj.toml?

If the bounded context has a `src/*.skilj.toml` (a project generated with
`--define domain=toml` has `src/wallet.skilj.toml`), its event and command
types are declared there, and `build.rs` generates them:

- A new event or command type, a new field, a tag, a sensitive field, a
  blob field or a uniqueness rule goes in the `.skilj.toml`. Then run
  `cargo check`: `build.rs` regenerates the types and fails with
  skilj-codegen's diagnostics. `skilj-codegen check src/wallet.skilj.toml`
  reports the same without building.
- What stays Rust, in the module that includes the generated file
  (`src/wallet/mod.rs`): each command's `decide_<command>` function, which
  the generated `decide()` calls (`DepositMoney` calls
  `decide_deposit_money`), every projection, and the tests. Write those as
  this skill shows, against the generated names: the `<Name>Payload`
  structs and the `<BoundedContext>Event` enum (`WalletEvent` for
  `bounded_context = "wallet"`), whose arms `try_from_event` already
  decodes.
- A `.skilj.toml` field is `string`, `i64`, `bool` or `blob`, nothing
  else. A type that needs an optional field, a list, a nested struct or an
  enum is hand-written Rust, and so is the rest of its bounded context:
  generate the Rust once (`skilj-codegen generate src/wallet.skilj.toml
  --output <file>`), put it where the module's `include!` line was, delete
  the `.skilj.toml`, its `generate` line in `build.rs` (`build.rs` itself
  when it was the only one) and the `skilj-codegen` build-dependency, and
  go on in Rust with the rest of this skill.

Without a `.skilj.toml`, everything below is Rust you write.

## Decision tree

- **Something happened, worth recording forever, immutable** → `EventType`.
  Past tense: `MoneyDeposited`, not `DepositMoney`. See
  [references/event-type.md](references/event-type.md).
- **Something a caller asks the system to do, which may be accepted or
  rejected** → `CommandType`. Imperative: `DepositMoney`. Owns the one
  piece of real logic in this whole system - `decide()`. See
  [references/command-type.md](references/command-type.md).
- **A read-optimised view folded from one or more event types** →
  `Projection`. Nouns: `AccountBalance`. See
  [references/projection.md](references/projection.md).

A command's own `decide()` never writes anything directly - it returns
which events to append (or a rejection); skilj appends them, and any
projection consuming that event type folds it in afterward.

**A value that must be unique** (an email address, a username) is a
command whose consistency query reads earlier claims of the value - and,
when the value is personal data, a blind tag (`BlindTag`,
`TagMapping::blind`) so it is only ever stored as a keyed hash. Use the
`skilj-uniqueness` skill for that; don't tag a sensitive field plainly or
hash it by hand.

**A document, image or other large value** doesn't go in a payload, which
is refused above 256 KiB by default. Use the `skilj-large-payloads` skill: a
blob field holds a reference to the bytes. A type's `blob_fields()` is
declared next to `sensitive_fields()`.

There is a fourth plugin type, `Snapshot` - an optional accelerator for
`decide()` against a large per-entity history, its own trait with its
own registration and inspection endpoint. It isn't part of this decision
tree: a command uses one through a snapshot item in its consistency
query (see `references/command-type.md`, "snapshot items"), and
`docs/architecture.md` §202 has the design.

**Who may see or do it** is declared on the type too: `owner_tag_key`
for tenants sharing a bounded context and `private_fields` for a field
only some readers see (`references/event-type.md`), a projection's
`REQUIRES_CAPABILITY` (`references/projection.md`), and a command that
waits for an approver (`references/command-type.md`, "Commands that need
approval").

## The three traits, at a glance

All three live in `skilj_core::plugin` (re-exported from `skilj` - use
`use skilj::{EventType, CommandType, Projection, auto_register};`).
Every one of them:

- has an associated `type Payload`/`type State` that must derive
  `Serialize + DeserializeOwned + JsonSchema` (`schemars`'s
  `#[derive(JsonSchema)]`, alongside serde's own derives) - the JSON
  Schema stored at registration is *always* derived from this struct,
  never hand-written (see `references/event-type.md` for the shape
  rules this implies).
- has `const NAME: &'static str` - the wire name, and what
  `EventSpec`/`decide()`/GraphQL/REST all address it by.
- has `const BOUNDED_CONTEXT: &'static str`, defaulted to `"default"` -
  see `references/registration.md`, do not override this by hand if the
  file already declares its own `pub const BOUNDED_CONTEXT`.

```rust
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};
use skilj::{auto_register, EventType, CommandType, Projection};

#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema)]
pub struct MoneyDepositedPayload {
    pub account_id: String,
    pub amount: i64,
}

pub struct MoneyDeposited;

#[auto_register(BOUNDED_CONTEXT)]
impl EventType for MoneyDeposited {
    type Payload = MoneyDepositedPayload;
    const NAME: &'static str = "MoneyDeposited";
}
```

Real, complete example (all three types, one bounded context):
`skilj-demo/src/banking.rs`. Every reference file below excerpts from it
rather than inventing a separate example. A project generated from
skilj-template has the same shape in its own `src/wallet.rs` (or, with
`--define domain=toml`, in `src/wallet.skilj.toml` and the `decide_*`
functions and projection of `src/wallet/mod.rs`), with tests in
`tests/wallet_fixture.rs`: read that one instead.

## Registration in one line

```rust
#[auto_register(BOUNDED_CONTEXT)]
impl EventType for MoneyDeposited { /* ... */ }
```

`BOUNDED_CONTEXT` here is the file's own `pub const BOUNDED_CONTEXT: &str = "banking";`
declared once at the top of the module - not a `skilj_core::plugin`
const you define per type. Full detail, including manual (non-macro)
registration and what happens with no bounded-context module at all:
[references/registration.md](references/registration.md).

## When an event was wrong

Events are immutable, so a wrong one stays in the journal and a later event says
it's no longer endorsed. Opt in with `.retractions()` on the bounded context
(`.retractions_owned_by(tag)` where event types declare an `owner_tag_key`), then
a decision emits `skilj::retraction::retract(position, ground, reason)`, or
`corrected(position, ground, reason, [replacement])` for both in one append. The
store copies the retracted event's tags onto the retraction, so every query that
found the original finds it too.

Use `type Event = Retractable<MyEvent>` to get positions and tags, and
`standing(events)` for what's still endorsed. Don't use `.latest()` on a query
folding this way: `claim_query` reads every match, as this needs. A position is
the caller's to choose, so check in `decide()` that it's one this command may
touch, as `skilj-demo/tests/expenses.rs` does.

What happens to what you've already built on the wrong event:

- **Snapshots:** nothing to do. The store keeps retracted events out of their
  state. `build()` refuses `CommandType::snapshot()` next to retractions.
- **Projections:** not recomputed. One that should reflect it lists
  `RETRACTED_EVENT_TYPE` in `consumed_event_types`, folds `Retractable` events,
  and keeps enough in its state to take a contribution out. A projection that
  doesn't consume it keeps the contribution, silently. The expense report total
  in `skilj-demo/tests/expenses.rs` is the pattern to copy.
- **Deadlines and routes:** not undone. A deadline still fires, so its target
  should read `standing` and refuse. A route's delivery stands, and a replay
  delivers a retracted event too. To cancel a deadline, emit a domain event next
  to the retraction: `CancelDeadline` can't get tags from a retraction.

Under investigation rather than wrong? `.doubts()` adds `doubt(position, reason)`
and `lift_doubt(position, reason)`; a retraction or correction ends a doubt without
a lift. It's only a marker: the event still counts, snapshots don't change, and a
decision that cares lists `DOUBT_EVENT_TYPES` in its query and reads `open_doubts`.
`build()` refuses `CommandType::snapshot()` next to it. Design: §236.

`EventRetracted`, `EventDoubted` and `DoubtLifted` are skilj's built-in event
types: a type of your own by one of those names is refused
(`reserved_event_type_name`). Rename yours, or remove its declaration and enable
retractions/doubts so skilj registers the built-in.

In a `.skilj.toml`: `retractions = true`, `doubts = true`, and `retractable = true`
on the command, which hands its `decide_*` `Retractable` events (see
`skilj-demo/tests/seats.rs`). `inspectEvent` answers `retractedBy` and `doubtedBy`
for tools; `queryEvents` and `GET /v1/events` take `upToSequence` to read as of a
sequence, and a projection type's `asOfSequence` says what an answer reflects (§237).

A dossier, legal basis or source goes in the correction command's payload, which
the retraction's `causation_id` leads to; `reason` is stored in the clear. An
occurrence time is a domain field, `occurred_at` by convention. A retraction
erases nothing: that's `forgetSubject`. Full design: docs/architecture.md §235.

## Testing your `decide()`/`project()`

Once a `CommandType`/`Projection` is written, test its own logic with
`skilj-test-fixture` - given/when/then against `decide()`/`project()`
directly, no database, no HTTP:

```rust
use skilj_test_fixture::command::GivenEvents;

GivenEvents::<WithdrawMoney>::new()
    .event(BankingEvent::MoneyDeposited(MoneyDepositedPayload { account_id: "a".into(), amount: 100 }))
    .when(WithdrawMoneyPayload { account_id: "a".into(), amount: 150 })
    .then_rejected("insufficient_funds");
```

`skilj_test_fixture::projection::GivenEvents` is the `Projection`
counterpart (`.then_state(expected)`). See `skilj-demo/tests/
banking_fixture.rs` for a complete worked example, and
docs/architecture.md §45 for what this deliberately does and doesn't
replace - it's a complement to a real Postgres-backed integration test
(`skilj-demo/tests/banking.rs`), not a substitute for one.

## Doctor

Run the application's `doctor` before starting the server, after every
change to a type: it says whether the types will work, with every problem
at once instead of the server stopping at the first, and writes nothing.
In a project generated from skilj-template:

```sh
cargo run --bin doctor                 # no database: the declarations only
cargo run --bin doctor -- --local      # the server stopped: local mode's data too
```

With `DATABASE_URL` set it checks that database instead of local mode's.
Exit status 1 means an error: fix it before starting the server. Each line
is `severity[code] bounded context: kind name (fields): message`, followed
by `hint:` and `guide:` where a guide section explains the code;
`--format json` gives the same as JSON. An `error` is something `build()`
refuses or a registration it skips, a `warning` starts but is likely a
mistake, `info` is a note (`not_checked` says what wasn't checked, and
why). Against a database it compares every type with the stored one, so a
`schema_incompatible` names the field and what changed.

Its own codes:

- **`duplicate_registration`** - two Rust types register the same name in
  one bounded context (two `#[auto_register]` impls with the same `NAME`,
  often a copied type). `build()` silently keeps the last one. Give each
  type its own `NAME`, or delete one.
- **`command_reads_nothing`** (warning) - a command type has no
  `tag_mappings()` and no `consistency_query()`, so `decide()` always gets
  no events. Give it the tag keys of the events it decides on; a command
  that needs no history says so with
  `consistency_query()` returning `vec![QueryItemMapping::nothing()]`.
- **`command_tag_unmatched`** (warning) - a command maps a tag key that no
  event type of its bounded context maps, so the key selects no event:
  usually a misspelled key, or one the event types never got. Map the same
  key on the event types `decide()` needs.
- **`invalid_consistency_query`** - `build()` refuses the command type's
  `consistency_query()`: it names an event type its bounded context
  doesn't register, a tag mapping that isn't one of the command's own
  `tag_mappings()`, a snapshot item that doesn't fit its snapshot, or
  `nothing()` next to other items. The message says which.

A project without the `doctor` binary (made before it existed) gets one
from three lines: `src/bin/doctor.rs` calling `skilj::doctor::run` with the
crate's `register`, a `configure` holding what `server.rs` adds to the
builder, and the list of bounded contexts `seed_admin` is given (see the
`skilj-bootstrap` skill). With a second binary, a bare `cargo run` no
longer knows which to run: add `default-run = "server"` to `[package]` in
`Cargo.toml`, as the template has. Until then, run the server and read what
it logs.

## If a registration or a submission gets rejected

Don't guess at the cause - [references/common-mistakes.md](references/common-mistakes.md)
lists every real error variant this can produce (`InvalidTagMapping`,
`InvalidSensitiveField`, `PayloadDoesNotMatchSchema`, and the rest),
each with what actually causes it and the fix, taken directly from
`skilj-core`'s own source rather than guessed.

A rejection's `hint` and `guide`, next to its `code` (GraphQL `extensions`,
the REST error body), say what to change and which guide section explains
it; `skilj/src/error_codes.md` lists every code. For a `.skilj.toml`,
`skilj-codegen check --diagnostic-format json` gives each problem a code,
and the same hint and guide.

When a command is rejected and the reason doesn't say why, and the
project has its `mcp` binary configured as an MCP server (the template's
`src/bin/mcp.rs`, `skilj::mcp::run`; its README says how), ask it rather
than guessing or writing SQL. It reads only and never decrypts:
`command_history` shows which events `decide()` read for a payload, with
the command type's own `consistency_query()`; `replay_command` replays the
decision on them and answers accepted or rejected with the reason and
kind, writing nothing (it refuses when a sensitive field is involved);
`reconciliation_state` shows the registrations startup would skip
(`skipped_no_access`) or refuse (`schema_incompatible`); `read_events`
reads a bounded context's recent events by type and tags. For a database
without the application's code, `skilj-inspector mcp` serves the reads
that need none, with the default query in place of `consistency_query()`.

## What this skill does not cover

Creating a bounded context itself (`AddBoundedContext`, superadmin/
access-control setup) is the `skilj-bootstrap` skill. The GraphQL/REST
wire contracts, `skilj-tui`, and anything under `skilj-core`/
`skilj-graphql`/`skilj-rest`'s own internals aren't the plugin API a
consuming application touches: `docs/authorization.md`,
`docs/rest-event-reading.md` and `docs/deployment.md` describe them.
