//! Generates the wallet's event and command types from
//! `src/wallet.skilj.toml` into `$OUT_DIR/wallet_generated.rs`, which
//! `src/wallet/mod.rs` includes. It runs on every build in which the
//! `.skilj.toml` changed, so the types can't drift from the file; a file
//! skilj-codegen refuses fails the build with its diagnostics.
//!
//! A second bounded context declared in a `.skilj.toml` is one more
//! `generate(...)` line here.

use std::path::PathBuf;

fn main() {
    generate("src/wallet.skilj.toml", "wallet_generated.rs");
}

fn generate(toml_path: &str, output: &str) {
    println!("cargo:rerun-if-changed={toml_path}");

    let toml_source = std::fs::read_to_string(toml_path)
        .unwrap_or_else(|e| panic!("failed to read {toml_path}: {e}"));
    let generated = skilj_codegen::generate(&toml_source)
        .unwrap_or_else(|e| panic!("skilj-codegen refused {toml_path}:\n{e}"));

    let out_dir = PathBuf::from(std::env::var("OUT_DIR").expect("cargo always sets OUT_DIR"));
    std::fs::write(out_dir.join(output), generated)
        .unwrap_or_else(|e| panic!("failed to write {output} to OUT_DIR: {e}"));
}
