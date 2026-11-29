//! `cargo run --bin doctor`: checks whether the application's types will
//! work before the server starts, and writes nothing. Run it after a
//! change, and `cargo run --bin doctor -- --local`, with the server
//! stopped, against local mode's data before starting the server again.
//!
//! With `DATABASE_URL` set it checks that database; with `--local` it
//! starts local mode's existing embedded Postgres, checks it and stops it
//! again; with neither it runs only the checks that need no database.
//! `--format json` prints the report as JSON. It exits 1 when a finding is
//! an error. Each finding has a code, and where a guide explains it a
//! `hint` and a `guide` (see `bash scripts/skilj-guides.sh`).

#[tokio::main]
async fn main() -> std::process::ExitCode {
    skilj::doctor::run(
        std::env::args().skip(1),
        {{crate_name}}::BOUNDED_CONTEXTS,
        {{crate_name}}::register,
        {{crate_name}}::configure,
    )
    .await
}
