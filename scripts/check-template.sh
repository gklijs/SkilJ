#!/usr/bin/env bash
# Generates templates/skilj-template with cargo-generate
# (scripts/template-generate.sh), builds it, and runs the README's
# quickstart against it - against this workspace's own crates by default,
# so a change that breaks the template fails here, before a release rather
# than for the first user who generates it (docs/architecture.md §105).
# With --published it builds against the versions the template's
# Cargo.toml names on crates.io instead: the check to run after publishing.
#
# The run is the quickstart as a reader does it (scripts/template-quickstart.sh):
# the server started with no DATABASE_URL, so it starts an embedded Postgres
# of its own (downloaded on first use), then the curl commands it prints - a
# deposit accepted, a larger withdrawal rejected - and a clean shutdown on
# Ctrl-C. Its data directory is a temporary one, never the user's own.
# --no-run skips the run, for a machine that can't start the embedded Postgres.
# Both run the project's doctor (scripts/template-doctor.sh): without a
# database always, and after the quickstart against its data.
#
# --domain picks the template's variant (docs/architecture.md §260): rust
# (the default), the hand-written src/wallet.rs, or toml,
# src/wallet.skilj.toml and the build.rs that generates its types. Each
# variant has a project and a build directory of its own, under --cache-dir
# as under the temporary directory: app and build for rust, app-toml and
# build-toml for toml, so one variant's run never removes or reuses the
# other's.
#
# Usage: scripts/check-template.sh [--published] [--no-run] [--domain rust|toml]
#        [--cache-dir DIR [--prepare-only | --prepared]]
set -euo pipefail

published=false
run=true
prepare_only=false
prepared=false
cache_dir=
domain=rust
while [[ $# -gt 0 ]]; do
    case "$1" in
        --published) published=true ;;
        --no-run) run=false ;;
        --prepare-only) prepare_only=true ;;
        --prepared) prepared=true ;;
        --cache-dir)
            [[ $# -ge 2 && -n "$2" ]] || { echo 'check-template: --cache-dir needs a directory' >&2; exit 2; }
            cache_dir="$2"; shift ;;
        --domain)
            [[ $# -ge 2 && ( "$2" == rust || "$2" == toml ) ]] || { echo 'check-template: --domain needs rust or toml' >&2; exit 2; }
            domain="$2"; shift ;;
        *) echo "check-template: unknown argument $1" >&2; exit 2 ;;
    esac
    shift
done
if { $prepare_only || $prepared; } && [[ -z "$cache_dir" ]]; then
    echo 'check-template: --prepare-only/--prepared requires --cache-dir' >&2
    exit 2
fi

root="$(cd "$(dirname "$0")/.." && pwd)"
# scripts/ci.test.mjs stands a stub in for it.
template_doctor="${TEMPLATE_DOCTOR:-$root/scripts/template-doctor.sh}"
work="$(mktemp -d)"
cleanup() {
    rm -rf "$work"
}
trap cleanup EXIT

# One project and build directory per variant: app/build, app-toml/build-toml.
suffix=
[[ "$domain" == rust ]] || suffix="-$domain"
# CI uses a stable generated-project path and target directory so Cargo's
# fingerprints survive between runs. Logs and Postgres data stay temporary.
if [[ -n "$cache_dir" ]]; then
    mkdir -p "$cache_dir"
    cache_dir="$(cd "$cache_dir" && pwd)"
    app="$cache_dir/app$suffix"
    export CARGO_TARGET_DIR="$cache_dir/build$suffix"
else
    app="$work/app$suffix"
    export CARGO_TARGET_DIR="$work/target$suffix"
fi

if ! $prepared; then
    # Only the generated app is replaced; cached build artifacts are its sibling.
    "$root/scripts/template-generate.sh" "$domain" "$app"
    cd "$app"
    # The persistent generated app may live below the main workspace's target/.
    # Declare a standalone workspace so Cargo does not adopt its ancestor.
    printf '\n[workspace]\n' >> Cargo.toml
    if ! $published; then
        cat >> Cargo.toml <<EOF

[patch.crates-io]
skilj = { path = "$root/skilj" }
skilj-core = { path = "$root/skilj-core" }
skilj-test-fixture = { path = "$root/skilj-test-fixture" }
# What the agent guides' evaluation tasks add (scripts/agent-guides/eval/):
# patched too, so they build against this workspace. Unused, they only warn.
skilj-codegen = { path = "$root/skilj-codegen" }
skilj-temporal = { path = "$root/skilj-temporal" }
skilj-bridge = { path = "$root/skilj-bridge" }
skilj-retry = { path = "$root/skilj-retry" }
EOF
    fi
else
    [[ -f "$app/Cargo.toml" ]] || { echo 'check-template: prepare the cached app first' >&2; exit 2; }
    cd "$app"
fi

# The variant has its own files, and only its own.
if [[ "$domain" == toml ]]; then
    [[ -f build.rs && -f src/wallet.skilj.toml && -f src/wallet/mod.rs && ! -e src/wallet.rs ]] ||
        { echo 'check-template: the toml variant lacks build.rs, src/wallet.skilj.toml or src/wallet/mod.rs, or has src/wallet.rs' >&2; exit 1; }
    grep -q '^\[build-dependencies\]$' Cargo.toml ||
        { echo 'check-template: the toml variant has no [build-dependencies]' >&2; exit 1; }
else
    [[ -f src/wallet.rs && ! -e build.rs && ! -e src/wallet && ! -e src/wallet.skilj.toml ]] ||
        { echo 'check-template: the rust variant lacks src/wallet.rs, or has build.rs, src/wallet/ or src/wallet.skilj.toml' >&2; exit 1; }
    ! grep -q '^\[build-dependencies\]' Cargo.toml ||
        { echo 'check-template: the rust variant has [build-dependencies]' >&2; exit 1; }
fi

if $prepare_only; then
    echo "check-template: prepared $app"
    exit 0
fi

# Domain tests also run with --no-run: only the server smoke test is skipped.
# Disable local mode and remove DATABASE_URL to exercise the database-free loop.
env -u DATABASE_URL cargo test --no-default-features --test wallet_fixture

cargo check --all-targets
# What the Dockerfile builds: without the embedded-Postgres `local` feature.
cargo check --all-targets --no-default-features

# The doctor (docs/architecture.md §259) without a database: exit 0, and no
# local data directory made.
cargo build --bin doctor
"$template_doctor" --static "$CARGO_TARGET_DIR/debug/doctor" "$work/doctor-static"

if ! $run; then
    echo "check-template: OK ($domain, not run)"
    exit 0
fi

cargo build --bin server
"$root/scripts/template-quickstart.sh" "$work/quickstart" "$CARGO_TARGET_DIR/debug/server"
# Then `doctor --local` on the quickstart's data, a breaking change, and a
# live and a killed server's Postgres (scripts/template-doctor.sh).
"$template_doctor" --local "$app" "$CARGO_TARGET_DIR" "$work/quickstart"

echo "check-template: OK ($domain; quickstart ran: deposit accepted, overdraft rejected; doctor ran)"
