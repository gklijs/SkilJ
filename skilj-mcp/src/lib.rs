//! Read-only MCP servers for debugging a running skilj application
//! (docs/architecture.md §262): an agent whose command was rejected asks
//! them which events the command was decided on, what the bounded context
//! registers and what startup would skip, instead of guessing from the
//! error or writing SQL.
//!
//! This crate holds what both servers share: the protocol loop over a
//! reader and a writer ([`protocol`]), the tools that need only the
//! database ([`tools`]), and what a tool shows of a payload ([`redact`]).
//! `skilj-inspector mcp` serves [`tools::database_only_server`]; skilj's
//! `mcp` feature (`skilj::mcp::run`) adds the tools that need the
//! application's own types - the registered `consistency_query()`, a replay
//! of `decide()`, and a preview of reconciliation.
//!
//! **Read only.** Every tool calls read functions only, and the servers
//! connect with `skilj_core::db::connect_read_only`
//! (`default_transaction_read_only`), so Postgres refuses a write even if
//! one slipped in. **No event or command payload is decrypted**: no tool
//! that reads one is given a key provider, sensitive fields are shown as
//! [`redact::SENSITIVE_MARKER`] and private ones as [`redact::PRIVATE_MARKER`].
//! (skilj's `reconciliation_state` runs the doctor with the application's
//! configuration, whose data-key check unwraps a few stored data keys with
//! the application's key provider, if it sets one; see skilj's `mcp`
//! module.)
//! **For local and development databases, never production**: the server
//! shows every event to whoever runs it.

#![warn(missing_docs)]

pub mod markers;
pub mod protocol;
pub mod redact;
pub mod tools;

pub use protocol::{Server, Tool, ToolError, ToolFuture};
