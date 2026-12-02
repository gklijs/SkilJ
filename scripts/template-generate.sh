#!/usr/bin/env bash
# Generates a project from templates/skilj-template with cargo-generate, the
# way a user does (README.md's `cargo generate` line), for the scripts that
# build and run the template: check-template.sh, check-template-docker.sh,
# check-upgrade-pair.sh and the agent guides' evaluation scripts. The
# template's `domain` placeholder picks the variant (docs/architecture.md
# §260): `rust`, the hand-written src/wallet.rs, or `toml`,
# src/wallet.skilj.toml with a build.rs. cargo-generate renders the
# template's Liquid and drops the other variant's files, which a copy can't.
#
# The project goes to DEST, which is replaced; NAME (default template-check)
# fills cargo-generate's `project-name` and `crate_name`.
#
# CI installs the version below; a newer one works too.
#
# Usage: scripts/template-generate.sh rust|toml DEST [NAME]
set -euo pipefail

CARGO_GENERATE_VERSION=0.23.14

domain="${1:-}"
dest="${2:-}"
name="${3:-template-check}"
case "$domain" in
    rust | toml) ;;
    *) echo 'template-generate: usage: template-generate.sh rust|toml DEST [NAME]' >&2; exit 2 ;;
esac
[[ -n "$dest" ]] || { echo 'template-generate: usage: template-generate.sh rust|toml DEST [NAME]' >&2; exit 2; }

if ! cargo generate --version >/dev/null 2>&1; then
    echo "template-generate: cargo-generate is not installed; install it with" >&2
    echo "  cargo install cargo-generate --locked --version $CARGO_GENERATE_VERSION" >&2
    exit 1
fi

root="$(cd "$(dirname "$0")/.." && pwd)"
mkdir -p "$(dirname "$dest")"
dest="$(cd "$(dirname "$dest")" && pwd)/$(basename "$dest")"
# Next to DEST, so the move below is a rename on one filesystem.
staging="$(mktemp -d "$dest.generate.XXXXXX")"
trap 'rm -rf "$staging"' EXIT

# cargo-generate creates the project in a directory named after --name,
# under --destination.
cargo generate --path "$root/templates/skilj-template" --name "$name" \
    --define "domain=$domain" --silent --vcs none --destination "$staging" >"$staging/generate.log" 2>&1 || {
    cat "$staging/generate.log" >&2
    echo "template-generate: cargo generate failed (above)" >&2
    exit 1
}
[[ -f "$staging/$name/Cargo.toml" ]] || { echo "template-generate: cargo generate made no $staging/$name" >&2; exit 1; }
if grep -rn -e '{{' -e '{%' "$staging/$name"; then
    echo "template-generate: unrendered template tags left (above)" >&2
    exit 1
fi
rm -rf "$dest"
mv "$staging/$name" "$dest"
