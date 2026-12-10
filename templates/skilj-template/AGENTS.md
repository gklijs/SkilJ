# AGENTS.md

For coding agents working on this application. It is built with
[skilj](https://github.com/gklijs/SkilJ): event sourcing on Postgres, where
each command decides against the events its tags select. Add your own
project's instructions anywhere in this file; nothing regenerates it.

## Where things are

{% if domain == "toml" -%}
- `src/wallet.skilj.toml`: one bounded context's event and command types,
  declared: their fields, tags, sensitive and blob fields, and which
  commands REST may trigger. `build.rs` generates the Rust from it on every
  build: the payload structs, the `EventType` and `CommandType` impls,
  `BOUNDED_CONTEXT`, and the `WalletEvent` enum they share.
- `src/wallet/mod.rs`: what that file can't say, in Rust. Each command's
  `decide_<command>` function (`decide_deposit` for `Deposit`), which the
  generated `decide()` calls, and the projection. A new bounded context is a
  new `.skilj.toml`, a `generate(...)` line in `build.rs` and a module like
  this one, or a hand-written module.
{% else -%}
- `src/wallet.rs`: one bounded context. Its event types, its command
  types with their `decide()`, its projection, and the `WalletEvent` enum
  they share. A new bounded context is a new module like it, with its own
  `pub const BOUNDED_CONTEXT`.
{% endif -%}
- `src/lib.rs`: `register()`, which finds every `#[auto_register]` type by
  itself (don't list types there); `BOUNDED_CONTEXTS`, where a new bounded
  context's name goes; and `configure()`, where keys and other builder
  settings go, shared by the server and the doctor.
- `src/bin/server.rs`: the server and its development bootstrap. A
  command to call over REST goes in `COMMAND_TYPES`.
- `src/bin/doctor.rs`: checks whether the types will work, before the
  server starts, and writes nothing.
- `src/bin/mcp.rs`: a read-only MCP server for debugging the running
  application (below).
- `tests/wallet_fixture.rs`: tests of `decide()` and `project()`.

## Rules

- `decide()` and `project()` are pure: no I/O, no clock, no randomness, no
  async. skilj may call `decide()` twice for one command. Time comes from
  `decision.now()` in `decide_with`.
- A command decides only on the events its `tag_mappings()` select. A fact
  `decide()` depends on has to carry one of the command's tags, or a
  concurrent command can change it unnoticed. Map the same tag key on the
  event types and on the command.
{% if domain == "toml" -%}
- A new event or command type goes in `src/wallet.skilj.toml`; then
  `cargo check` regenerates the types, and fails with skilj-codegen's
  diagnostics when the file is wrong (`skilj-codegen check
  src/wallet.skilj.toml` says the same without building, from the
  `skilj-codegen` version in `Cargo.lock`). A new command type also needs
  its `decide_<command>` function in `src/wallet/mod.rs`. Its event type's
  name in `EventSpec` and `consumed_event_types()` is a string the compiler
  doesn't check.
- A stored payload's schema only grows: a field added to a type that has
  stored events must be optional. Never rename, remove or retype one, and
  never make an optional field required. Old events are read with the new
  struct.
- A `.skilj.toml` field is always required, and a `string`, `i64`, `bool`
  or `blob`. A new field on a type with stored events, or a type that needs
  an optional field, a list, a nested struct or an enum, is hand-written
  Rust (`Option<T>` for the new field), and so is the rest of the bounded
  context then: the `skilj` guide's "First: is there a .skilj.toml?" says
  how to move it.
- Personal data goes in the type's `sensitive = [...]` in the
  `.skilj.toml`, on the event type and on the command type that carries it,
  before the first such event is written. A sensitive field can't be a tag;
  a value that must be unique uses a blind tag (`[[blind_tag]]`).
{% else -%}
- A new event type needs four things: its payload struct, its
  `impl EventType`, a variant in the bounded context's event enum, and an
  arm in `try_from_event`. Its name in `EventSpec` and
  `consumed_event_types()` is a string the compiler doesn't check.
- A stored payload's schema only grows: add a field as `Option<T>`. Never
  rename, remove or retype one, and never make an optional field
  required. Old events are read with the new struct.
- Personal data goes in `sensitive_fields()`, on the event type and on
  the command type that carries it, before the first such event is
  written. A sensitive field can't be a tag; a value that must be unique
  uses a blind tag.
{% endif -%}
- A rejection is `CommandDecision::Rejected` with a `kind` callers branch
  on (`snake_case`) and a `reason` for people. Don't panic and don't
  return an error.
- `configure()` runs in the doctor too, which writes nothing: when
  `setup.create_key_files` is false, open a key file with
  `KeyFileProvider::open_without_creating` and make a missing blind index
  key in memory only.

## Checks

```sh
cargo test --no-default-features    # decide() and project(), no database
cargo check --all-targets           # with the embedded Postgres of local mode
cargo run --bin doctor              # after a change: the declarations
cargo run --bin doctor -- --local   # server stopped: against local mode's data
cargo run --bin server              # prints the commands to try it
```

Run the doctor before starting the server. It exits 1 on an error; fix
every `error` it lists first. Each finding has a `code`, and a `hint` and
`guide` where a guide section explains it (the `skilj` guide's "Doctor"
section says how to read it).

## Debugging with the MCP server

When a command is rejected and the error doesn't say why, and the
project's `mcp` server is configured (README.md, "Debugging with an
agent"), ask it instead of guessing or writing SQL: `command_history`
shows the events `decide()` read for a payload, `replay_command` replays
the decision on them without writing (it refuses when a sensitive field is
involved), `reconciliation_state` shows registrations startup would skip
or refuse (`skipped_no_access`, `schema_incompatible`), and `read_events`
reads recent events by type and tags. It reads only, never decrypts, and
is for local and development databases, never production. With
`--local` it needs the server running (`cargo run`); run
`cargo build --bin mcp` first if the client times out starting it.

Write a test in `tests/` for every rule you add to a `decide()`, with
`skilj_test_fixture::command::GivenEvents`, and for every fold, with
`skilj_test_fixture::projection::GivenEvents`. They get the history you
hand them, so they don't test tag selection, projection keys, access or
concurrency: for those, run the server.

## Guides, for the skilj version this project uses

skilj ships task guides inside its crate. Print where they are:

```sh
bash scripts/skilj-guides.sh
```

Read `README.md` there first, then only the guide the task needs:

| The task | Guide |
|---|---|
| Add or change an event type, command type or projection; a schema change; a rejected registration or command | `skilj/SKILL.md` |
| Design the events and commands of a domain | `skilj-event-modeling/SKILL.md` |
| A new bounded context, roles and grants, encryption keys, types that don't register | `skilj-bootstrap/SKILL.md` |
| A value that must be unique | `skilj-uniqueness/SKILL.md` |
| A file, a document, a payload over the limit | `skilj-large-payloads/SKILL.md` |
| A long-running process, with Temporal | `skilj-temporal/SKILL.md` |
| An AI agent issues the commands: provenance, a person approving what it proposes | `skilj-agents/SKILL.md` |
| A command is rejected and the error doesn't say why | the `mcp` server (above), then `skilj/SKILL.md` |

An error's `hint` and `guide` next to its `code` (a GraphQL error's
`extensions`, a REST error body, a warning the server logs at startup)
say what to change and which section explains it: `skilj-bootstrap#...`
is a heading of `skilj-bootstrap/SKILL.md`.

`bash scripts/skilj-guides.sh --link` also makes them skills that Claude
Code and Codex load by themselves. Run it again after changing the skilj
version in `Cargo.toml`.

If the script finds no guides, this project's skilj is older than they
are: read them at
<https://github.com/gklijs/SkilJ/tree/main/skilj/agent-guides>, and trust
the crate's own documentation (`cargo doc --open -p skilj`) where the two
differ.
