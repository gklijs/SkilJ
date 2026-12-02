#!/usr/bin/env bash
# The generated skilj-template project's doctor (docs/architecture.md §259),
# as scripts/check-template.sh runs it.
#
#   --static DOCTOR WORK
#       doctor with no database exits 0, and creates no local data
#       directory (WORK/postgres stays absent).
#   --local APP BUILD_DIR WORK
#       after the quickstart (scripts/template-quickstart.sh), whose data
#       directory is WORK/postgres: `doctor --local` exits 0; with an
#       incompatible schema change it exits 1 naming schema_incompatible,
#       Deposited and the field - in the rust variant DepositedPayload.amount
#       renamed in src/wallet.rs, in the toml variant (docs/architecture.md
#       §260) a required field `memo` added to Deposited in
#       src/wallet.skilj.toml, which only payloads read, so it builds. APP
#       and BUILD_DIR are the variant's own (check-template.sh). Then,
#       against a live server on that data: `doctor --local` exits 1 with
#       local_postgres_in_use, a second server start fails the same way and
#       the first still accepts a deposit; after `kill -9` of the server,
#       whose Postgres keeps running, the next start fails naming the stop
#       command, which is run, and a start works again. This covers local
#       mode's embedded backend, which CI's root test jobs don't use.
#
# The changed source file gets its original content back with a new
# modification time (never `mv` or `cp -p`): the project and its build
# directory are reused, and Cargo has to see it changed back.
set -euo pipefail

fail() {
    echo "template-doctor: $*" >&2
    exit 1
}

mode="${1:-}"
case "$mode" in
    --static)
        [[ $# -eq 3 ]] || fail 'usage: --static DOCTOR WORK'
        doctor="$2"
        work="$3"
        mkdir -p "$work"
        status=0
        out="$(env -u DATABASE_URL SKILJ_LOCAL_DATA_DIR="$work/postgres" "$doctor" 2>&1)" || status=$?
        [[ $status -eq 0 ]] || fail "doctor without a database exited $status: $out"
        [[ ! -e "$work/postgres" ]] || fail "doctor without a database created $work/postgres"
        echo "template-doctor: OK (no database: exit 0, nothing created)"
        exit 0
        ;;
    --local)
        [[ $# -eq 4 ]] || fail 'usage: --local APP BUILD_DIR WORK'
        app="$2"
        build="$3"
        work="$4"
        ;;
    *) fail 'usage: --static DOCTOR WORK | --local APP BUILD_DIR WORK' ;;
esac

data="$work/postgres"
[[ -f "$data/PG_VERSION" ]] || fail "no quickstart data at $data"
# The variant: the source the incompatible change below goes in.
if [[ -f "$app/src/wallet.skilj.toml" ]]; then
    wallet="$app/src/wallet.skilj.toml"
    changed_field=memo
else
    wallet="$app/src/wallet.rs"
    changed_field=amount
fi
original="$(mktemp)"
cp "$wallet" "$original"
server_pid=
stop_postgres=
cleanup() {
    if [[ -n "$server_pid" ]] && kill -0 "$server_pid" 2>/dev/null; then
        kill -INT "$server_pid" 2>/dev/null || true
        sleep 5
        kill -KILL "$server_pid" 2>/dev/null || true
    fi
    if [[ -n "$stop_postgres" ]]; then
        eval "$stop_postgres" >/dev/null 2>&1 || true
    fi
    # Whatever Postgres still runs on the data directory - the one a
    # killed server left before its stop command was known, or the one
    # under a server this trap had to kill: a fast shutdown, so nothing
    # outlives the work directory check-template.sh removes.
    local postmaster=
    if [[ -f "$data/postmaster.pid" ]]; then
        postmaster="$(head -n 1 "$data/postmaster.pid")"
    fi
    if [[ "$postmaster" =~ ^[0-9]+$ ]] && kill -0 "$postmaster" 2>/dev/null; then
        kill -INT "$postmaster" 2>/dev/null || true
        for _ in $(seq 1 30); do
            kill -0 "$postmaster" 2>/dev/null || break
            sleep 1
        done
    fi
    # Content back, with a new modification time.
    if ! cmp -s "$original" "$wallet"; then
        cat "$original" >"$wallet"
    fi
    rm -f "$original"
}
trap cleanup EXIT

run_doctor() {
    env -u DATABASE_URL SKILJ_LOCAL_DATA_DIR="$data" "$build/debug/doctor" "$@"
}

# The quickstart's data, as it is.
status=0
out="$(run_doctor --local 2>&1)" || status=$?
[[ $status -eq 0 ]] || fail "doctor --local on the quickstart's data exited $status: $out"
grep -q 'database checked' <<<"$out" || fail "doctor --local checked no database: $out"

# An incompatible change: the stored Deposited's amount renamed (rust), or
# a required field added to it (toml).
if [[ "$changed_field" == amount ]]; then
    grep -q 'pub struct DepositedPayload' "$wallet" || fail "no DepositedPayload in $wallet"
    python3 - "$wallet" <<'EOF'
import re, sys
path = sys.argv[1]
text = open(path).read()
start = text.index("pub struct DepositedPayload")
end = text.index("}", start)
body = text[start:end]
changed = re.sub(r"(\n(\s*)pub amount:)", r'\n\2#[serde(rename = "sum")]\1', body, count=1)
if changed == body:
    sys.exit("no amount field in DepositedPayload")
open(path, "w").write(text[:start] + changed + text[end:])
EOF
else
    python3 - "$wallet" <<'EOF'
import sys
path = sys.argv[1]
text = open(path).read()
start = text.find('name = "Deposited"')
if start < 0:
    sys.exit("no Deposited event type in " + path)
anchor = '    { name = "amount", type = "i64" },\n'
at = text.find(anchor, start)
if at < 0:
    sys.exit("no amount field in Deposited")
at += len(anchor)
open(path, "w").write(text[:at] + '    { name = "memo", type = "string" },\n' + text[at:])
EOF
fi
(cd "$app" && cargo build --bin doctor --quiet)
status=0
out="$(run_doctor --local --format json 2>&1)" || status=$?
[[ $status -eq 1 ]] || fail "doctor --local with Deposited's $changed_field changed exited $status, not 1: $out"
python3 -c '
import json, sys
report = json.loads(sys.argv[1])
field = sys.argv[2]
found = [f for f in report["findings"] if f["code"] == "schema_incompatible"
         and f["name"] == "Deposited" and field in f["fields"]]
sys.exit(0 if found else "no schema_incompatible naming Deposited and " + field)
' "$out" "$changed_field" || fail "the report: $out"
cat "$original" >"$wallet"
(cd "$app" && cargo build --bin doctor --bin server --quiet)

port() {
    python3 -c 'import socket; s = socket.socket(); s.bind(("127.0.0.1", 0)); print(s.getsockname()[1])'
}

# Starts the server on the quickstart's data in the background, logging to
# $1; waits until it prints its try-it commands, or exits.
start_server() {
    local log="$1"
    env -u DATABASE_URL PORT="$(port)" SKILJ_LOCAL_DATA_DIR="$data" \
        "$build/debug/server" >"$log" 2>&1 &
    server_pid=$!
    for _ in $(seq 1 120); do
        # shellcheck disable=SC2016 # Match the literal variable in printed commands.
        grep -q '^  curl .*\$WITHDRAW' "$log" 2>/dev/null && return 0
        kill -0 "$server_pid" 2>/dev/null || return 1
        sleep 1
    done
    return 1
}

log="$work/doctor-server.log"
start_server "$log" || fail "the server didn't start on the quickstart's data: $(cat "$log")"

status=0
out="$(run_doctor --local 2>&1)" || status=$?
[[ $status -eq 1 ]] || fail "doctor --local next to a running server exited $status, not 1: $out"
grep -q 'error\[local_postgres_in_use\]' <<<"$out" || fail "no local_postgres_in_use: $out"

second="$work/doctor-second.log"
status=0
env -u DATABASE_URL PORT="$(port)" SKILJ_LOCAL_DATA_DIR="$data" \
    timeout 120 "$build/debug/server" >"$second" 2>&1 || status=$?
[[ $status -ne 0 ]] || fail "a second server started on the same data"
grep -q 'already running' "$second" || fail "the second server's error: $(cat "$second")"

# The first still takes a deposit, with the token it printed.
eval "$(grep -o 'export DEPOSIT=.*' "$log")"
deposit="$(eval "$(grep '^  curl ' "$log" | head -n 1) -sS")"
[[ "$deposit" == *'"accepted":true'* ]] || fail "the first server refused a deposit: $deposit"

# Killed, the server leaves its Postgres running; the next start says so.
kill -KILL "$server_pid"
wait "$server_pid" 2>/dev/null || true
server_pid=
third="$work/doctor-third.log"
status=0
env -u DATABASE_URL PORT="$(port)" SKILJ_LOCAL_DATA_DIR="$data" \
    timeout 120 "$build/debug/server" >"$third" 2>&1 || status=$?
[[ $status -ne 0 ]] || fail "a server started next to the Postgres a killed one left"
stop_postgres="$(grep -o 'stop it with `[^`]*`' "$third" | sed -e 's/^stop it with `//' -e 's/`$//' | head -n 1)"
[[ -n "$stop_postgres" ]] || fail "the error names no stop command: $(cat "$third")"
eval "$stop_postgres" || fail "the stop command failed: $stop_postgres"
stop_postgres=

fourth="$work/doctor-fourth.log"
start_server "$fourth" || fail "no start after the stop command: $(cat "$fourth")"
kill -INT "$server_pid"
for _ in $(seq 1 30); do
    kill -0 "$server_pid" 2>/dev/null || break
    sleep 1
done
kill -0 "$server_pid" 2>/dev/null && fail "the server didn't stop within 30s of Ctrl-C"
wait "$server_pid" || true
server_pid=

echo "template-doctor: OK (doctor --local: clean, schema_incompatible, local_postgres_in_use; a killed server's Postgres stopped with the command given)"
