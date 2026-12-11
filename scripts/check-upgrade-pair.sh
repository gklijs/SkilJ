#!/usr/bin/env bash
# Runs an older release and this workspace against one database, as separate
# processes, the way an upgrade does it (docs/architecture.md §249,
# docs/upgrade-preflight-design.md "Supported upgrades"):
#
#   1. the older release's generated template starts on an empty database and
#      takes four deposits of 100 into wallet "w1";
#   2. it stops, and this workspace's template starts on the same database:
#      the upgrade. It installs the bounded-context constraints and replica
#      identity without replacing the events relation or its existing rows.
#      A withdrawal of 350 is accepted - it can only be, if the
#      older release's deposits came through - and one of 500 is rejected as
#      insufficient_funds;
#   3. it stops, and the older release starts again. When the older release's
#      SCHEMA_LEVEL is below this workspace's MIN_COMPATIBLE_SCHEMA_LEVEL
#      (skilj_core::preflight), it must refuse the upgraded database;
#      otherwise the pair is compatible, and it must start and take a deposit.
#      A tag without skilj-core/src/preflight.rs (0.3.0 and older) is level 0;
#   4. this workspace starts once more.
#
# Both templates use local mode's embedded Postgres, with one data directory,
# which this workspace opens on the major that created it: the older release
# (v0.4.0 pins 18.6.0) creates it on 18, and every start of this workspace
# must run it on 18 too - checked from PG_VERSION and from the running
# server's server_version_num - rather than on the 19 a new data directory
# gets (docs/architecture.md §266). The older release is built from its git
# tag's template against the crates it names on crates.io, so the tag has to
# be present locally (CI fetches it).
#
# Usage: scripts/check-upgrade-pair.sh [--from TAG]
#        [--cache-dir DIR [--prepare-only | --prepared]] [--new-cache DIR]
#   --from TAG           the older release (default: $DEFAULT_FROM below; raise
#                        it with each release, see RELEASING.md)
#   --cache-dir DIR      keep the generated apps and their builds in DIR
#   --new-cache DIR      reuse this workspace's template as scripts/check-template.sh
#                        --cache-dir DIR prepared and built it
#   --prepare-only       only generate the older release's app under --cache-dir,
#                        so CI can restore its build cache before building it
#   --prepared           use the app --prepare-only generated
set -euo pipefail

DEFAULT_FROM=v0.4.0

from="$DEFAULT_FROM"
cache_dir=
new_cache=
prepare_only=false
prepared=false
while [[ $# -gt 0 ]]; do
    case "$1" in
        --from)
            [[ $# -ge 2 && -n "$2" ]] || { echo 'check-upgrade-pair: --from needs a tag' >&2; exit 2; }
            from="$2"; shift ;;
        --prepare-only) prepare_only=true ;;
        --prepared) prepared=true ;;
        --cache-dir)
            [[ $# -ge 2 && -n "$2" ]] || { echo 'check-upgrade-pair: --cache-dir needs a directory' >&2; exit 2; }
            cache_dir="$2"; shift ;;
        --new-cache)
            [[ $# -ge 2 && -n "$2" ]] || { echo 'check-upgrade-pair: --new-cache needs a directory' >&2; exit 2; }
            new_cache="$2"; shift ;;
        *) echo "check-upgrade-pair: unknown argument $1" >&2; exit 2 ;;
    esac
    shift
done

if { $prepare_only || $prepared; } && [[ -z "$cache_dir" ]]; then
    echo 'check-upgrade-pair: --prepare-only/--prepared requires --cache-dir' >&2
    exit 2
fi

root="$(cd "$(dirname "$0")/.." && pwd)"

# Whether the older release may keep running against what this workspace
# upgrades, from the two releases' own levels rather than a flag to keep in
# step with them.
schema_constant() { sed -n "s/^pub const $1: i64 = \([0-9]*\);$/\1/p"; }
old_level="$(git -C "$root" show "$from:skilj-core/src/preflight.rs" 2>/dev/null |
    schema_constant SCHEMA_LEVEL || true)"
old_level="${old_level:-0}"
new_min="$(schema_constant MIN_COMPATIBLE_SCHEMA_LEVEL < "$root/skilj-core/src/preflight.rs")"
[[ -n "$new_min" ]] || { echo 'check-upgrade-pair: no MIN_COMPATIBLE_SCHEMA_LEVEL in skilj-core/src/preflight.rs' >&2; exit 2; }
git -C "$root" rev-parse -q --verify "refs/tags/$from" >/dev/null ||
    { echo "check-upgrade-pair: tag $from isn't present locally" >&2; exit 2; }
if (( old_level >= new_min )); then expect_compatible=true; else expect_compatible=false; fi
work="$(mktemp -d)"
server_pid=
cleanup() {
    if [[ -n "$server_pid" ]] && kill -0 "$server_pid" 2>/dev/null; then
        kill -INT "$server_pid" 2>/dev/null || true
        sleep 5
        kill -KILL "$server_pid" 2>/dev/null || true
    fi
    rm -rf "$work"
}
trap cleanup EXIT

if ! $prepared && ! git -C "$root" rev-parse -q --verify "refs/tags/$from" >/dev/null; then
    echo "check-upgrade-pair: tag $from is not present locally; fetch it first:" >&2
    echo "  git fetch --no-tags --depth=1 origin refs/tags/$from:refs/tags/$from" >&2
    exit 2
fi

if [[ -n "$cache_dir" ]]; then
    mkdir -p "$cache_dir"
    cache_dir="$(cd "$cache_dir" && pwd)"
else
    cache_dir="$work/cache"
    mkdir -p "$cache_dir"
fi

# Fills cargo-generate's two built-in placeholders and declares a standalone
# workspace, as scripts/check-template.sh does. Only for the older release's
# template, which has no other placeholder; this workspace's is generated
# with cargo-generate (scripts/template-generate.sh).
generate() {
    local app="$1"
    (
        cd "$app"
        grep -rl '{{' . | xargs sed -i 's/{{project-name}}/upgrade-pair/g; s/{{crate_name}}/upgrade_pair/g'
        printf '\n[workspace]\n' >> Cargo.toml
    )
}

# The older release: its tag's template, against crates.io.
old_app="$cache_dir/old"
old_target="$cache_dir/old-build"
if ! $prepared; then
    rm -rf "$old_app"
    mkdir -p "$old_app"
    git -C "$root" archive "$from" templates/skilj-template | tar -x -C "$work"
    cp -r "$work/templates/skilj-template/." "$old_app/"
    rm -rf "$work/templates"
    generate "$old_app"
    # Resolve now, so a build cache keyed on the lock file can be restored.
    (cd "$old_app" && cargo generate-lockfile)
elif [[ ! -f "$old_app/Cargo.toml" ]]; then
    echo 'check-upgrade-pair: prepare the older release first (--prepare-only)' >&2
    exit 2
fi
if $prepare_only; then
    echo "check-upgrade-pair: prepared $old_app ($from)"
    exit 0
fi
command -v psql >/dev/null ||
    { echo 'check-upgrade-pair: PostgreSQL client (psql) is required' >&2; exit 2; }
(cd "$old_app" && CARGO_TARGET_DIR="$old_target" cargo build --bin server)
old_server="$old_target/debug/server"

# This workspace's template.
if [[ -n "$new_cache" ]]; then
    new_server="$(cd "$new_cache" && pwd)/build/debug/server"
    [[ -x "$new_server" ]] || { echo "check-upgrade-pair: no built server under $new_cache" >&2; exit 2; }
else
    new_app="$cache_dir/new"
    new_target="$cache_dir/new-build"
    # The default variant (domain=rust), the one the older release had.
    "$root/scripts/template-generate.sh" rust "$new_app" upgrade-pair
    cat >> "$new_app/Cargo.toml" <<EOF

[workspace]

[patch.crates-io]
skilj = { path = "$root/skilj" }
skilj-core = { path = "$root/skilj-core" }
skilj-test-fixture = { path = "$root/skilj-test-fixture" }
EOF
    (cd "$new_app" && CARGO_TARGET_DIR="$new_target" cargo build --bin server)
    new_server="$new_target/debug/server"
fi

data="$work/postgres"
log=
fail() {
    echo "check-upgrade-pair: $*" >&2
    if [[ -n "$log" && -f "$log" ]]; then
        echo "--- server output ($log) ---" >&2
        cat "$log" >&2
    fi
    exit 1
}

# Starts a server; answers 0 once it printed its try-it commands, 1 when it
# exited first.
start() {
    local server="$1" name="$2"
    log="$work/$name.log"
    port="$(python3 -c 'import socket; s = socket.socket(); s.bind(("127.0.0.1", 0)); print(s.getsockname()[1])')"
    env -u DATABASE_URL PORT="$port" SKILJ_LOCAL_DATA_DIR="$data" \
        SKILJ_LOCAL_DATABASE=skilj "$server" >"$log" 2>&1 &
    server_pid=$!
    # Long enough for the first run's Postgres download and initdb.
    for _ in $(seq 1 300); do
        # shellcheck disable=SC2016 # Match the literal variable in printed commands.
        grep -q '^  curl .*\$WITHDRAW' "$log" && return 0
        if ! kill -0 "$server_pid" 2>/dev/null; then
            wait "$server_pid" || true
            server_pid=
            return 1
        fi
        sleep 1
    done
    fail "$name didn't print its try-it commands within 300s"
}

stop() {
    kill -INT "$server_pid"
    for _ in $(seq 1 30); do
        kill -0 "$server_pid" 2>/dev/null || break
        sleep 1
    done
    kill -0 "$server_pid" 2>/dev/null && fail "the server didn't stop within 30s of Ctrl-C"
    local status=0
    wait "$server_pid" || status=$?
    server_pid=
    [[ $status -eq 0 ]] || fail "the server exited with status $status on Ctrl-C"
}

# Query the embedded cluster the current server started. Local mode
# stores its temporary password in an owner-only file outside PGDATA.
wallet_sql() {
    local pg_port
    pg_port="$(sed -n '4p' "$data/postmaster.pid")"
    [[ "$pg_port" =~ ^[0-9]+$ ]] || fail "could not find the local PostgreSQL port"
    PGPASSWORD="$(<"$data.pgpass")" psql -X -w -h 127.0.0.1 -p "$pg_port" \
        -U postgres -d skilj -qAt -v ON_ERROR_STOP=1 -c "$1"
}

# The major of the server running now, as it answers itself.
server_major() {
    local number
    number="$(wallet_sql 'SHOW server_version_num')" || return 1
    [[ "$number" =~ ^[0-9]+$ ]] || return 1
    echo $((number / 10000))
}

# The data directory is still on the major the older release created it on,
# and the server running now - the one $1 started - serves it on that major.
same_major() {
    local who="$1" running
    [[ "$(<"$data/PG_VERSION")" == "$data_major" ]] ||
        fail "the data directory's PG_VERSION changed from $data_major after $who started"
    running="$(server_major)" || fail "could not read the server version after $who started"
    [[ "$running" == "$data_major" ]] ||
        fail "$who ran the $data_major data directory on PostgreSQL $running"
}

events_snapshot() {
    wallet_sql "SELECT pg_relation_filenode('bc_wallet.events');
                SELECT sequence, xmin::text FROM bc_wallet.events ORDER BY sequence;"
}

# Runs the printed command for $1 (DEPOSIT or WITHDRAW) with amount $2.
send() {
    local variable="$1" amount="$2" command
    eval "$(grep -o 'export DEPOSIT=.*' "$log")"
    command="$(grep "^  curl .*\\\$$variable" "$log")"
    command="${command//\"amount\":100/\"amount\":$amount}"
    command="${command//\"amount\":500/\"amount\":$amount}"
    eval "$command -sS"
}

echo "check-upgrade-pair: $from on an empty database"
start "$old_server" old || fail "$from didn't start on an empty database"
data_major="$(<"$data/PG_VERSION")"
# Local mode opens 18 and 19 data directories (skilj::local's pins).
[[ "$data_major" == 18 || "$data_major" == 19 ]] ||
    fail "$from created a PostgreSQL ${data_major:-?} data directory; this workspace opens 18 and 19 only"
same_major "$from"
echo "check-upgrade-pair: $from created a PostgreSQL $data_major data directory"
for _ in 1 2 3 4; do
    reply="$(send DEPOSIT 100)"
    [[ "$reply" == *'"accepted":true'* ]] || fail "$from rejected a deposit: $reply"
done
events_before="$(events_snapshot)" || fail "could not record the previous release's events"
[[ "$events_before" == *$'\n'* ]] || fail "the previous release recorded no events"
stop

echo "check-upgrade-pair: this workspace upgrades it"
start "$new_server" new || fail "this workspace didn't start on $from's database"
same_major "this workspace"
events_after="$(events_snapshot)" || fail "could not inspect events after the upgrade"
[[ "$events_after" == "$events_before" ]] || fail "the upgrade rewrote existing wallet events"
constraints="$(wallet_sql "
    SELECT count(*) FROM pg_constraint
    WHERE convalidated AND (conrelid, conname, contype) IN (
        ('bc_wallet.sequence'::regclass, 'sequence_pkey', 'p'),
        ('bc_wallet.sequence'::regclass, 'sequence_id_check', 'c'),
        ('bc_wallet.deadlines'::regclass, 'deadlines_status_check', 'c'),
        ('bc_wallet.blobs'::regclass, 'blobs_state_check', 'c'),
        ('bc_wallet.blob_pins'::regclass, 'blob_pins_holder_kind_check', 'c')
    );")" || fail "could not inspect the upgraded wallet constraints"
[[ "$constraints" == 5 ]] || fail "the upgrade did not install all five wallet constraints"
identity="$(wallet_sql "SELECT relreplident FROM pg_class WHERE oid = 'bc_wallet.event_tag_refs'::regclass")" ||
    fail "could not inspect event_tag_refs replica identity"
[[ "$identity" == f ]] || fail "event_tag_refs does not have REPLICA IDENTITY FULL"
reply="$(send WITHDRAW 350)"
[[ "$reply" == *'"accepted":true'* ]] ||
    fail "withdrawing 350 of the 400 deposited by $from wasn't accepted: $reply"
reply="$(send WITHDRAW 500)"
[[ "$reply" == *'"rejectionKind":"insufficient_funds"'* ]] ||
    fail "withdrawing more than the balance wasn't rejected: $reply"
stop

if $expect_compatible; then
    echo "check-upgrade-pair: $from starts again (level $old_level, compatible from $new_min)"
    start "$old_server" old-again || fail "$from didn't start on the upgraded database"
    reply="$(send DEPOSIT 100)"
    [[ "$reply" == *'"accepted":true'* ]] || fail "$from rejected a deposit after the upgrade: $reply"
    stop
else
    echo "check-upgrade-pair: $from refuses the upgraded database (level $old_level, compatible from $new_min)"
    if start "$old_server" old-again; then
        fail "$from started on a database this workspace upgraded; its level $old_level is below $new_min"
    fi
    # An older release recording no compatibility level fails on the global
    # migration it doesn't know (sqlx's VersionMissing); a later one with
    # schema_too_new.
    grep -Eq 'previously applied but is missing|schema level' "$log" ||
        fail "$from failed, but not by refusing the upgraded schema"
fi

echo "check-upgrade-pair: this workspace starts again"
start "$new_server" new-again || fail "this workspace didn't start again"
same_major "this workspace"
stop

if $expect_compatible; then
    echo "check-upgrade-pair: OK ($from and this workspace share a database)"
else
    echo "check-upgrade-pair: OK ($from upgraded; $from then refused the upgraded database)"
fi
