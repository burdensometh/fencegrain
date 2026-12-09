#!/bin/sh
set -eu

if [ "$#" -ne 1 ]; then
    echo "usage: sh scripts/expiry_blackbox.sh /path/to/fencegrain" >&2
    exit 2
fi

bin=$1
scratch=$(mktemp -d "${TMPDIR:-/tmp}/fencegrain-expiry.XXXXXXXX")
trap 'rm -rf -- "$scratch"' EXIT
trap 'exit 130' INT
trap 'exit 143' TERM
db=$scratch/store

# One process: seed deadlines, renew/delete before crossings, observe an empty
# subscription page, jump the clock across every deadline, then read and ack.
cat > "$scratch/flow.fgscript" <<'EOF'
ADVANCE 10
PUT acme c 50 63
PUT acme a 100 6131
PUT acme r 100 6f6c64
PUT acme d 100 64
PUT acme b 200 62
ADVANCE 15
DEL acme d
ADVANCE 20
PUT acme r 300 6e6577
EXPIRESUB downstream acme
EXPIREPOLL downstream acme 64
ADVANCE 1000
EXPIREPOLL downstream acme 64
EXPIREACK downstream acme 4
EXPIRECURSOR downstream acme
EXPIREFEED acme 0 64
EXPIRYACK acme 4
EXPIRYCURSOR acme
EOF

"$bin" console "$db" --strict < "$scratch/flow.fgscript" > "$scratch/flow.out"
grep -Fx 'OK EXPIRESUB downstream acme 0' "$scratch/flow.out"
# The poll before the jump has no events yet.
grep -Fx 'OK EXPIREPOLL 0 tenant=acme after=0 next=0 time=20 generation=7 lsn=10 subscription=downstream' "$scratch/flow.out"
# After the jump the named subscription page carries all four events.
grep -Fx 'OK EXPIREPOLL 4 tenant=acme after=0 next=4 time=1000 generation=7 lsn=11 subscription=downstream' "$scratch/flow.out"
grep -Fx 'OK EXPIREACK downstream acme 4' "$scratch/flow.out"
grep -Fx 'OK EXPIRECURSOR downstream acme 4' "$scratch/flow.out"
grep -Fx 'OK EXPIREFEED 4 tenant=acme after=0 next=4 time=1000 generation=7 lsn=11' "$scratch/flow.out"
grep -Fx 'OK EXPIRYACK acme 4' "$scratch/flow.out"
grep -Fx 'OK EXPIRYCURSOR acme 4' "$scratch/flow.out"

# Expiry-time order with the exact version that was effective at each deadline.
grep -Fx 'EVENT 1 acme 50 1 10 1000 11 c 63' "$scratch/flow.out"
grep -Fx 'EVENT 2 acme 100 2 10 1000 11 a 6131' "$scratch/flow.out"
grep -Fx 'EVENT 3 acme 200 5 10 1000 11 b 62' "$scratch/flow.out"
grep -Fx 'EVENT 4 acme 300 7 20 1000 11 r 6e6577' "$scratch/flow.out"
# The stream contains the poll page plus the feed page: eight EVENT records.
test "$(grep -c '^EVENT ' "$scratch/flow.out")" -eq 8
# The deleted key and the superseded old `r` version must never be reported.
if grep -Eq '^EVENT .* acme d 64$' "$scratch/flow.out"; then
    echo "expiry blackbox: deleted key emitted an expiry event" >&2
    exit 1
fi
if grep -Eq '^EVENT [0-9]+ acme 100 3 ' "$scratch/flow.out"; then
    echo "expiry blackbox: renewed old version emitted an expiry event" >&2
    exit 1
fi
if grep -Eq '^EVENT .* r 6f6c64$' "$scratch/flow.out"; then
    echo "expiry blackbox: old renewal payload was reported" >&2
    exit 1
fi
test -s "$db/expiry.fg"
test -s "$db/cursors.fg"

# A fresh process resumes both cursors from disk and reads nothing new.
printf 'EXPIRYCURSOR acme\nEXPIRECURSOR downstream acme\nEXPIREFEED acme 4 64\nEXPIREPOLL downstream acme 64\n' |
    "$bin" console "$db" --strict > "$scratch/reopen.out"
grep -Fx 'OK EXPIRYCURSOR acme 4' "$scratch/reopen.out"
grep -Fx 'OK EXPIRECURSOR downstream acme 4' "$scratch/reopen.out"
grep -Fx 'OK EXPIREFEED 0 tenant=acme after=4 next=4 time=1000 generation=7 lsn=11' "$scratch/reopen.out"
grep -Fx 'OK EXPIREPOLL 0 tenant=acme after=4 next=4 time=1000 generation=7 lsn=11 subscription=downstream' "$scratch/reopen.out"

# The offline CLI prints the same durable stream.
"$bin" expiry "$db" --tenant acme --limit 8 > "$scratch/cli.out"
grep -Fx 'OK EXPIRY 4 tenant=acme after=0 next=4 time=1000 generation=7 lsn=11' "$scratch/cli.out"
test "$(grep -c '^EVENT ' "$scratch/cli.out")" -eq 4

# Crash window: a durable clock frame with event production skipped
# (wal-synced exits 82) is reconciled by the next open without duplicates.
crash=$scratch/crash
mkdir -p "$crash"
printf 'ADVANCE 10\nPUT t m 50 6d\nPUT t k 100 61\n' |
    "$bin" console "$crash" --strict > /dev/null
set +e
printf 'ADVANCE 100\n' | "$bin" console "$crash" --strict --fault wal-synced > "$scratch/crash-out" 2> "$scratch/crash-err"
code=$?
set -e
test "$code" -eq 82
grep -Fx 'FENCEGRAIN fault=wal-synced exit=82' "$scratch/crash-err"
"$bin" expiry "$crash" > "$scratch/crash-cli.out"
grep -Fx 'EVENT 1 t 50 1 10 100 4 m 6d' "$scratch/crash-cli.out"
grep -Fx 'EVENT 2 t 100 2 10 100 4 k 61' "$scratch/crash-cli.out"
test "$("$bin" expiry "$crash" | grep -c '^EVENT ')" -eq 2

echo 'fencegrain expiry blackbox: ok'
