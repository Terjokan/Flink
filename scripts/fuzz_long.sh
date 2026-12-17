#!/usr/bin/env bash
# M13: runs every fuzz target for FUZZ_SECONDS (default 1800), JOBS targets at a time.
# Logs go to target/fuzz-long/<target>.log; a crash makes the script exit non-zero.
set -u
cd "$(dirname "$0")/.."
FUZZ_SECONDS="${FUZZ_SECONDS:-1800}"
JOBS="${JOBS:-3}"
OUT=target/fuzz-long
mkdir -p "$OUT"
targets=$(cd fuzz && cargo +nightly fuzz list)
run_one() {
    local t="$1"
    (cd fuzz && RUSTFLAGS='--cfg curve25519_dalek_backend="serial"' \
        cargo +nightly fuzz run "$t" -- -max_total_time="$FUZZ_SECONDS" -rss_limit_mb=2048) \
        > "$OUT/$t.log" 2>&1
    local rc=$?
    local runs
    runs=$(grep -oE "^Done [0-9]+ runs in [0-9]+ second" "$OUT/$t.log" | tail -1)
    echo "$t rc=$rc ${runs:-no summary}" >> "$OUT/summary.txt"
    return $rc
}
: > "$OUT/summary.txt"
# Build once before running in parallel.
(cd fuzz && RUSTFLAGS='--cfg curve25519_dalek_backend="serial"' cargo +nightly fuzz build) > "$OUT/build.log" 2>&1 || { echo "fuzz build failed"; exit 1; }
fail=0
running=0
for t in $targets; do
    run_one "$t" &
    running=$((running + 1))
    if [ "$running" -ge "$JOBS" ]; then
        wait -n || fail=1
        running=$((running - 1))
    fi
done
while [ "$running" -gt 0 ]; do
    wait -n || fail=1
    running=$((running - 1))
done
cat "$OUT/summary.txt"
exit $fail
