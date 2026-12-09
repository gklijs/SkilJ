//! MCP servers for skilj, of two kinds.
//!
//! **The read-only debugging servers** (docs/architecture.md §262): an
//! agent whose command was rejected asks them which events the command was
//! decided on, what the bounded context registers and what startup would
//! skip, instead of guessing from the error or writing SQL.
//! `skilj-inspector mcp` serves [`tools::database_only_server`]; skilj's
//! `mcp` feature (`skilj::mcp::run`) adds the tools that need the
//! application's own types - the registered `consistency_query()`, a replay
//! of `decide()`, and a preview of reconciliation.
//!
//! **The agent tools** (docs/architecture.md §263, [`agent`]): the command
//! types an application marks `agent_callable`, each a tool that submits
//! the command with the caller's own credential, through the same pipeline
//! and authorization as GraphQL's `submitCommand` and REST's
//! `POST /v1/commands/trigger`. skilj's `mcp` feature serves them over the
//! Streamable HTTP transport of the `http` feature ([`http`]) at
//! `/v1/mcp`, when the application merges `skilj::Skilj::agent_router`.
//!
//! What both share: the protocol ([`protocol`]), transport-agnostic, with
//! its newline-delimited stdio loop; the tools that need only the database
//! ([`tools`]); and what a tool shows of a payload ([`redact`]).
//!
//! **The debugging servers are read only.** Every tool calls read
//! functions only, and the servers connect with
//! `skilj_core::db::connect_read_only` (`default_transaction_read_only`),
//! so Postgres refuses a write even if one slipped in. **No event or
//! command payload is decrypted**: no tool that reads one is given a key
//! provider, sensitive fields are shown as [`redact::SENSITIVE_MARKER`]
//! and private ones as [`redact::PRIVATE_MARKER`]. (skilj's
//! `reconciliation_state` runs the doctor with the application's
//! configuration, whose data-key check unwraps a few stored data keys with
//! the application's key provider, if it sets one; see skilj's `mcp`
//! module.) **They are for local and development databases, never
//! production**: they show every event to whoever runs them. The agent
//! tools are for production: they write, and only what the caller's grant
//! or token allows.

#![warn(missing_docs)]

pub mod agent;
#[cfg(feature = "http")]
pub mod http;
pub mod markers;
pub mod protocol;
pub mod redact;
pub mod tools;

pub use protocol::{Server, Tool, ToolError, ToolFuture};
