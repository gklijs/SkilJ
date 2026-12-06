//! v1 config: one required arg, the database to connect to - no IdP
//! config, no bearer token, since raw Postgres access has no
//! `Role`/`RoleAccessMapping` layer to check against at all. That's the
//! point of this tool, not an oversight (see this crate's own doc
//! comment).
//!
//! `skilj-inspector mcp` serves the same database over MCP on standard
//! input and output instead of opening the console (docs/architecture.md
//! §262).

use clap::{Parser, Subcommand};

#[derive(Parser, Debug)]
#[command(
    name = "skilj-inspector",
    about = "A read-only Postgres console for a skilj deployment - for when skilj-graphql itself isn't running"
)]
pub struct Args {
    /// The Postgres connection string skilj's own server is configured
    /// with, e.g. postgres://user:pass@host/db.
    #[arg(long, env = "DATABASE_URL", global = true)]
    pub database_url: Option<String>,

    /// What to run instead of the console.
    #[command(subcommand)]
    pub command: Option<Command>,
}

/// What `skilj-inspector` runs; without one, the console.
#[derive(Subcommand, Debug, Clone, PartialEq, Eq)]
pub enum Command {
    /// A read-only MCP server on standard input and output, for an agent
    /// debugging an application: bounded contexts and types, recent events
    /// and the default query's command history. For local and development
    /// databases, never production.
    Mcp,
}
