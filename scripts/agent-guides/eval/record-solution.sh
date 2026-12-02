#!/usr/bin/env bash
# Records the reference solution of an evaluation task (docs/agent-guidance.md):
# diffs a project in which the task is done against a freshly generated one
# and writes solutions/<task>.patch, or with --variant toml, against a
# project of the template's toml variant, solutions/<task>.toml.patch
# (docs/architecture.md §260; lib.sh eval_solution).
#
# Only what a solution owns is diffed: src/, tests/, build.rs and
# Cargo.toml, new files included, and files removed (a solution that moves
# the toml variant's types to Rust deletes build.rs). Never key files (*.keys.json), the
# guides' skill links (.claude/, .agents/), the task's fixtures, Cargo.lock
# or target/. check-solutions.sh then shows the patch applies to a fresh
# project and passes.
#
# The pristine project is generated into target/agent-eval-record (on disk),
# with the task's fixtures, the way check.sh --solution starts from it.
#
# Usage: scripts/agent-guides/eval/record-solution.sh <task> <project-dir> [--variant rust|toml]
set -euo pipefail

here="$(cd "$(dirname "$0")" && pwd)"
# shellcheck source=lib.sh
source "$here/lib.sh"
root="$eval_root"

usage='record-solution: usage: record-solution.sh <task> <project-dir> [--variant rust|toml]'
task="${1:-}"
project="${2:-}"
shift 2 || { echo "$usage" >&2; exit 2; }
variant=rust
while [[ $# -gt 0 ]]; do
    case "$1" in
        --variant)
            [[ $# -ge 2 && ( "$2" == rust || "$2" == toml ) ]] || { echo "$usage" >&2; exit 2; }
            variant="$2"; shift ;;
        *) echo "$usage" >&2; exit 2 ;;
    esac
    shift
done
[[ -n "$task" && -f "$here/tasks/$task.md" ]] || { echo "$usage" >&2; exit 2; }
eval_variants "$task" | grep -qx "$variant" ||
    { echo "record-solution: $task doesn't run on the $variant variant (lib.sh eval_variants)" >&2; exit 2; }
[[ -f "$project/Cargo.toml" ]] || { echo "record-solution: $project is not a project" >&2; exit 2; }
project="$(cd "$project" && pwd)"

cache="$root/target/agent-eval-record"
"$root/scripts/check-template.sh" --prepare-only --domain "$variant" --cache-dir "$cache" >/dev/null
# check-template.sh's project directory for the variant: app or app-toml.
name=app
[[ "$variant" == rust ]] || name="app-$variant"
pristine="$cache/$name"
if [[ -d "$here/fixtures/$task" ]]; then cp -a "$here/fixtures/$task/." "$pristine/"; fi

out="$here/solutions/$task.patch"
[[ "$variant" == rust ]] || out="$here/solutions/$task.$variant.patch"
tmp="$(mktemp)"
trap 'rm -f "$tmp"' EXIT
for path in Cargo.toml build.rs src tests; do
    [[ -e "$pristine/$path" || -e "$project/$path" ]] || continue
    # diff exits 1 when the two differ. In UTC, so a file one side lacks
    # has the date 1970-01-01, which marks a removed file below.
    (cd "$cache" && TZ=UTC0 diff -ruN -x '*.keys.json' -x '*.blind-index.key' "$name/$path" "$project/$path") >>"$tmp" ||
        [[ $? -eq 1 ]]
done
# Paths as patch -p1 takes them from the project's root, without dates; a
# removed file's new side is /dev/null, so patch removes it rather than
# leaving it empty.
sed -E \
    -e "s#^diff -ruN -x [^ ]+ -x [^ ]+ $name/([^ ]+) .*#diff -ruN a/\\1 b/\\1#" \
    -e "s#^--- $name/([^\t]+)\t.*#--- a/\\1#" \
    -e "s#^\\+\\+\\+ $project/([^\t]+)\t1970-01-01 .*#+++ /dev/null#" \
    -e "s#^\\+\\+\\+ $project/([^\t]+)\t.*#+++ b/\\1#" \
    "$tmp" > "$out"
if grep -qE "$project|$pristine" "$out"; then
    echo "record-solution: $out still names a local path" >&2
    exit 1
fi
echo "record-solution: wrote $out ($(grep -c '^+++ ' "$out") files)"
