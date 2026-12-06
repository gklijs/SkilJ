//! `cargo run -p skilj-demo --bin mcp`: the demo's read-only MCP server
//! (docs/architecture.md §262), what an agent asks why a command was
//! rejected. It speaks MCP on standard input and output, reads with the
//! demo's registered types and writes and decrypts nothing.
//!
//! With `DATABASE_URL` set it serves that database; with `--local` it finds
//! the running `server --local`'s embedded Postgres, without starting or
//! stopping anything. For local and development databases, never
//! production.

#[tokio::main]
async fn main() -> std::process::ExitCode {
    skilj::mcp::run(
        std::env::args().skip(1),
        &[
            skilj_demo::banking::BOUNDED_CONTEXT,
            skilj_demo::courses::BOUNDED_CONTEXT,
        ],
        skilj_demo::register,
        |_setup, builder| Ok(builder),
    )
    .await
}
