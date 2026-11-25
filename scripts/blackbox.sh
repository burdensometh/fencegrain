#!/bin/sh
set -eu

if [ "$#" -ne 1 ]; then
    echo "usage: sh scripts/blackbox.sh /path/to/fencegrain" >&2
    exit 2
fi

bin=$1
project=$(CDPATH='' cd -- "$(dirname -- "$0")/.." && pwd)
scratch=$(mktemp -d "${TMPDIR:-/tmp}/fencegrain-blackbox.XXXXXXXX")
trap 'rm -rf -- "$scratch"' EXIT
trap 'exit 130' INT
trap 'exit 143' TERM
db=$scratch/store

"$bin" console "$db" --strict < "$project/fixtures/workflow.fgscript" > "$scratch/workflow"
diff -u "$project/fixtures/workflow.expected" "$scratch/workflow"

printf 'FLUSH\n' | "$bin" console "$db" --strict > "$scratch/flushed"
test -s "$db/manifest.fg"

set +e
printf 'BEGIN atlas\nSET flag - 78\nSET partial - 79\nCOMMIT\n' |
    "$bin" console "$db" --fault wal-partial --strict > "$scratch/fault-out" 2> "$scratch/fault-err"
code=$?
set -e
test "$code" -eq 81
grep -Fx 'FENCEGRAIN fault=wal-partial exit=81' "$scratch/fault-err"
size_before=$(wc -c < "$db/wal.fg")
"$bin" inspect "$db" --read atlas flag > "$scratch/before"
grep -Eq 'partial=[1-9][0-9]*' "$scratch/before"
grep -Fx 'OK ABSENT 3 20' "$scratch/before"
test "$(wc -c < "$db/wal.fg")" -eq "$size_before"
printf 'ADVANCE 5\nGET atlas flag\nGET atlas partial\nPUT atlas flag - 7a\n' |
    "$bin" console "$db" --strict > "$scratch/after"
test "$(sed -n '1p' "$scratch/after")" = 'OK CLOCK 3 20'
test "$(sed -n '2p' "$scratch/after")" = 'OK ABSENT 3 20'
test "$(sed -n '3p' "$scratch/after")" = 'OK ABSENT 3 20'
test "$(sed -n '4p' "$scratch/after")" = 'OK COMMIT 4'
printf 'GET atlas flag\n' | "$bin" console "$db" --strict > "$scratch/final"
grep -Fx 'OK READ 4 20 4 20 - 7a' "$scratch/final"
echo 'fencegrain blackbox: ok'
