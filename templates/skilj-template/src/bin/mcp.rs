//! `cargo run --bin mcp -- --local`: a read-only MCP server for an agent
//! debugging this application - which events a command was decided on, a
//! replay of its decision, what startup would skip or refuse. It speaks MCP
//! on standard input and output, uses `register()` and `configure()` as the
//! server does, and writes and decrypts nothing. README.md says how to add
//! it to Claude Code and Codex.
//!
//! With `--local` it finds the running local-mode server's embedded
//! Postgres (start it first with `cargo run`), and starts and stops
//! nothing; with `DATABASE_URL` set it serves that database instead. For
//! local and development databases, never production.

#[tokio::main]
async fn main() -> std::process::ExitCode {
    skilj::mcp::run(
        std::env::args().skip(1),
        {{crate_name}}::BOUNDED_CONTEXTS,
        {{crate_name}}::register,
        {{crate_name}}::configure,
    )
    .await
}
