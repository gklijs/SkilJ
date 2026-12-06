//! `skilj-inspector` - a read-only Ratatui console connecting directly to
//! Postgres, for browsing a skilj deployment's registered types,
//! projections and events when `skilj-graphql` itself isn't running (the
//! exact moment an operator most wants to look). See docs/architecture.md
//! [§14](../../docs/architecture.md#skilj-inspector) for the full design and issue #6's own "5b".
//!
//! **Read-only by construction, not just by convention**: every function
//! in [`data`] calls only `skilj_core::db` read functions - never
//! `db::migrate` (this crate's own binary never provisions or alters
//! schema; a real `skilj` server owns that) and never a write path. This
//! is worth stating explicitly here since nothing in the type system
//! enforces it - `skilj_core::db` exposes both.
//!
//! **Sensitive fields are never decrypted, ever** (confirmed with the
//! project owner before building this - see the module's own design
//! note in [docs/architecture.md §14](../../docs/architecture.md#skilj-inspector)): this crate never accepts a
//! key provider or master key and has no decryption code path at all. A
//! sensitive field's ciphertext is already what
//! `skilj_core::encryption::encrypt_leaf` substitutes directly into the
//! stored payload at write time, so every event/command row `data`
//! fetches already carries ciphertext for those leaves - rendering it
//! as-is needs no redaction logic to get wrong. Anyone needing plaintext
//! goes through GraphQL, where the real entitlement check
//! (`can_read_sensitive`/subject-match) lives and stays the only path to
//! it.
//!
//! **`skilj-inspector mcp`** serves the same database to an agent instead
//! of a person: a read-only MCP server on standard input and output, with
//! `skilj-mcp`'s database-only tools - bounded contexts and their types,
//! recent events by type and tags, and the events a command type's default
//! query reads for a payload (docs/architecture.md
//! [§262](../../docs/architecture.md#mcp-server)).
//! It connects read-only (`default_transaction_read_only`) and shows
//! sensitive and private fields as redaction markers, never as stored. It
//! is for local and development databases, never production. The tools
//! that need the application's own types are its own `mcp` binary's
//! (`skilj::mcp::run`).

#![allow(
    clippy::exhaustive_enums,
    reason = "a tool, not a library: nothing outside this crate's own tests matches its enums"
)]

pub mod app;
pub mod cli;
pub mod data;
pub mod ui;
