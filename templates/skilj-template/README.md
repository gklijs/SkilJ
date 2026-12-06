# {{project-name}}

A working [skilj](https://github.com/gklijs/SkilJ) app, scaffolded from
[skilj-template](https://github.com/gklijs/SkilJ/blob/main/templates/skilj-template).
`skilj` is a Rust library for building event-sourced applications backed by Postgres, with
GraphQL and REST surfaces built in - see its own README for what that means and why.

{% if domain == "toml" -%}
This project has one worked bounded context, `wallet` (deposit/withdraw, one `Balance`
projection). Its event and command types are declared in `src/wallet.skilj.toml`, from
which `build.rs` generates the Rust (with `skilj-codegen`) on every build; its decisions
and its projection are Rust, in `src/wallet/mod.rs`.
{%- else -%}
This project has one worked bounded context, `wallet` (deposit/withdraw, one `Balance`
projection - see `src/wallet.rs`).
{%- endif %}

## Test the domain

```sh
cargo test --no-default-features --test wallet_fixture
```

These tests call `decide()` and `project()` through `skilj-test-fixture`.
They need no Docker, `DATABASE_URL`, or running Postgres. Start here when
changing wallet rules: deposits, nonpositive amounts, withdrawals,
overdrafts, and balance folds have examples in `tests/wallet_fixture.rs`.
The first run compiles dependencies; measure repeat runs on your machine
with `time cargo test --no-default-features --test wallet_fixture`.

The supplied histories assume the correct wallet's events were selected.
These tests do not verify tag selection, projection key routing, persistence,
authorization, or concurrency. Test those against a running application.

## Check it

```sh
cargo run --bin doctor
```

Checks whether the application's types will work - every problem at
once, each with a code - without starting a server or writing anything.
Without `DATABASE_URL` it checks the declarations only; with it, that
database too. Against local mode's data, with the server stopped:

```sh
cargo run --bin doctor -- --local
```

Run it after a change and before starting the server: it exits 1 when
something would keep the server from starting or a type from
registering. `--format json` prints the report as JSON.

## Run it

```sh
cargo run --bin server
```

With no `DATABASE_URL` set, this starts an embedded Postgres of its own
(skilj's single-user local mode), downloading it on the first run and
keeping its data in your user data directory between runs. To use your
own Postgres instead:

```sh
export DATABASE_URL=postgres://user:pass@localhost:5432/{{crate_name}}
cargo run --bin server
```

It prints a `CommandToken` for each of `Deposit`/`Withdraw`, and
ready-to-paste commands to try them from another terminal:

```sh
export DEPOSIT=<id>.<secret> WITHDRAW=<id>.<secret>
curl localhost:8080/v1/commands/trigger -H "authorization: Bearer $DEPOSIT" \
     -H 'content-type: application/json' -d '{"payload":{"wallet_id":"w1","amount":100}}'
curl localhost:8080/v1/commands/trigger -H "authorization: Bearer $WITHDRAW" \
     -H 'content-type: application/json' -d '{"payload":{"wallet_id":"w1","amount":500}}'
```

The second one is rejected: the wallet holds 100, and `Withdraw` decides
against every `Deposited`/`Withdrawn` event of that wallet.

If the server was killed and its embedded Postgres kept running, the next
start fails and says so, with the command that stops it
(`<postgres bin>/pg_ctl stop -D <data directory>`): local mode never
stops a server it didn't start. Run that command, then start again.

## Debugging with an agent

`src/bin/mcp.rs` is a read-only [MCP](https://modelcontextprotocol.io)
server an agent asks why a command was rejected, instead of guessing from
the error or writing SQL. It uses this application's own `register()` and
`configure()`, reads only, and never decrypts: sensitive fields come back
as `[redacted: sensitive]` and private ones as `[redacted: private]`. It
is for local and development databases, never production. Its tools:

- `list_bounded_contexts`, `describe_bounded_context`: what is stored,
  each type with its schema, tag mappings and sensitive fields.
- `read_events`: a bounded context's newest events, by type and tags.
- `command_history`: the events a command with a given payload is decided
  on, read with the command type's own `consistency_query()`.
- `replay_command`: `decide()` replayed on that history, accepted (with
  the events it would append) or rejected (reason and kind). Not replayed
  when a sensitive field is involved.
- `reconciliation_state`: what startup would do now - a registration
  skipped for lack of access, a schema it refuses - each with its code,
  hint and guide.

With `--local` it connects to the server `cargo run` started, and starts
and stops nothing, so start the server first. Add it to Claude Code:

```sh
claude mcp add skilj -- cargo run --quiet --bin mcp -- --local
```

or, to share it with everyone working on the project, a `.mcp.json` at its
root:

```json
{
  "mcpServers": {
    "skilj": {
      "command": "cargo",
      "args": ["run", "--quiet", "--bin", "mcp", "--", "--local"]
    }
  }
}
```

To Codex, in `~/.codex/config.toml`, or in a trusted project's
`.codex/config.toml`:

```toml
[mcp_servers.skilj]
command = "cargo"
args = ["run", "--quiet", "--bin", "mcp", "--", "--local"]
startup_timeout_sec = 60
```

`cargo run` compiles the server before it answers, so after a change the
first start can take longer than a client waits (Codex waits 10 seconds
unless `startup_timeout_sec` says otherwise; Claude Code as long as
`MCP_TIMEOUT` says, in milliseconds). Run `cargo build --bin mcp` once
first, and again after a change, if the client reports a start-up timeout.
The configuration keeps `cargo run` so the server never runs stale code.
Against your own Postgres, leave out `--local` and give the server
`DATABASE_URL` (`claude mcp add --env DATABASE_URL=... skilj -- cargo run
--quiet --bin mcp`, or an `env` table).

## Docker

```sh
docker build -t {{project-name}} .
docker run --env DATABASE_URL=postgres://user:pass@host:5432/{{crate_name}} -p 8080:8080 {{project-name}}
```

The image is built without the embedded-Postgres `local` feature, so it
always needs `DATABASE_URL`.

The image is `FROM scratch` - no shell, no package manager, nothing
besides the binary and a CA bundle. That means `docker exec ... sh` (or
any interactive debugging inside the container) won't work; use `docker
logs` instead.

## Working with a coding agent

`AGENTS.md` tells an agent (Claude Code, Codex, or another that reads it)
where the domain code is, the rules a `decide()` and a schema change have
to keep, and which checks to run. It is yours to extend.

skilj's task guides ship inside the `skilj` crate, so they match the
version in your `Cargo.lock`. `bash scripts/skilj-guides.sh` prints where
they are, and `bash scripts/skilj-guides.sh --link` links them as skills
into `.claude/skills` and `.agents/skills`; run it again after upgrading
skilj. The links are in `.gitignore`: they point into your Cargo registry.

## Where to go from here

- [Wallet tutorial](https://github.com/gklijs/SkilJ/blob/main/docs/wallet-tutorial.md)
  explains this example from tags to tests. The
  [documentation guide](https://github.com/gklijs/SkilJ/blob/main/docs/index.md)
  links multi-entity decisions, authorization and deployment guidance.
{% if domain == "toml" -%}
- `src/wallet.skilj.toml` - the event and command types, and
  `src/wallet/mod.rs` - their `decide_*` functions and the projection.
  A new type goes in the `.skilj.toml`, and `cargo check`
  regenerates the Rust; `skilj-codegen check src/wallet.skilj.toml`
  (`cargo install skilj-codegen`) reports a mistake without building.
  A `.skilj.toml` field is a `string`, `i64`, `bool` or `blob`: a type
  that needs an optional field, a list or a nested struct is
  hand-written Rust (see `src/lib.rs`'s own doc comment for adding a
  bounded context, and the generated project with `--define domain=rust`
  for the hand-written shape).
{% else -%}
- `src/wallet.rs` - the `EventType`/`CommandType`/`Projection` trio.
  Rename/replace it with your own domain, or add more bounded contexts
  as their own modules next to it (see `src/lib.rs`'s own doc comment).
{% endif -%}
- `src/bin/server.rs` - the bootstrap shown here is a shortcut (seeds a
  `Role` directly), not the intended production flow. See
  [`docs/architecture.md` §5/§6](https://github.com/gklijs/SkilJ/blob/main/docs/architecture.md)
  in the skilj repository for the real bootstrap secret / superadmin /
  GraphQL admin console flow, and for wiring a real `identity_provider`
  so GraphQL's Role-based auth works (this scaffold only sets up REST
  command tokens).
