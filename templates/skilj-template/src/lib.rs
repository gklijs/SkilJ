//! Scaffolded by skilj-template - one worked example bounded context,
//! `wallet`, showing the shape every skilj bounded context takes: an
//! `EventType`/`CommandType`/`Projection` trio, each
//! `#[skilj::auto_register(BOUNDED_CONTEXT)]`-tagged so `register()`
//! below needs no per-type wiring.
//!
//! Rename/replace `wallet` with your own domain, or add more bounded
//! contexts alongside it as their own modules - each just needs its own
//! `pub const BOUNDED_CONTEXT`, the same `#[auto_register(BOUNDED_CONTEXT)]`
//! pattern, and its name in `BOUNDED_CONTEXTS`; `register()` picks all of
//! them up automatically, the same way it already picks up `wallet`.
//!
//! `src/bin/server.rs`, `src/bin/doctor.rs` and `src/bin/mcp.rs` all build
//! the application from `register()` and `configure()`, so `cargo run --bin
//! doctor` checks exactly what the server starts with, and the MCP server
//! reads with the same types.

pub mod wallet;

/// Every bounded context this application uses: the server creates each
/// and grants its reconciliation role Admin on it (`skilj::dev::seed_admin`),
/// and `cargo run --bin doctor` reports a registration in any other as
/// skipped. A new bounded context's name goes here.
pub const BOUNDED_CONTEXTS: &[&str] = &[wallet::BOUNDED_CONTEXT];

/// Registers every `#[auto_register]`-tagged type in this crate onto
/// `builder`.
pub fn register(builder: skilj::SkiljBuilder) -> skilj::SkiljBuilder {
    builder.auto_register()
}

/// Everything the builder needs besides the registered types - a key
/// provider, a blind index key, an identity provider - added to a builder
/// `register()` has filled. The server, `cargo run --bin doctor` and the
/// MCP server (`src/bin/mcp.rs`) call it, with a `setup` saying where they
/// run.
///
/// Doctor and the MCP server write nothing, so a key read from a file must
/// not create the file there: with `setup.create_key_files` false, open it with
/// `KeyFileProvider::open_without_creating`, and make a missing blind
/// index key in memory only. Key files go next to local mode's data
/// (`setup.local_data_dir`), for example:
///
/// ```ignore
/// let path = match &setup.local_data_dir {
///     Some(dir) => dir.with_extension("keys.json"),
///     None => std::path::PathBuf::from("skilj.keys.json"),
/// };
/// let keys = if setup.create_key_files {
///     skilj::KeyFileProvider::open(&path)?
/// } else {
///     skilj::KeyFileProvider::open_without_creating(&path)?
/// };
/// let builder = builder.key_provider(keys);
/// ```
pub fn configure(
    setup: &skilj::dev::Setup,
    builder: skilj::SkiljBuilder,
) -> Result<skilj::SkiljBuilder, Box<dyn std::error::Error>> {
    let _ = setup;
    Ok(builder)
}
