#!/usr/bin/env bash
# Flink verification gate. Runs every check from spec section 8 and prints an honest summary.
# A missing tool is a FAIL, not a silent skip. Set FLINK_FUZZ_SECONDS to change the fuzz smoke time.
set -u
cd "$(dirname "$0")/.."

FUZZ_SECONDS="${FLINK_FUZZ_SECONDS:-60}"
RESULTS=()
FAILED=0

run_step() {
    local name="$1"; shift
    echo "==> $name"
    if "$@"; then
        RESULTS+=("PASS  $name")
    else
        RESULTS+=("FAIL  $name")
        FAILED=1
    fi
}

need_tool() {
    if ! command -v "$1" >/dev/null 2>&1 && ! cargo "$2" --version >/dev/null 2>&1; then
        echo "missing tool: $1"
        return 1
    fi
}

step_fmt() { cargo fmt --all --check; }
# The desktop shell embeds the compiled UI (target/ui-dist) at build time.
step_clippy() { bash scripts/build_ui.sh && cargo clippy --workspace --all-targets --locked -- -D warnings; }
step_test() { bash scripts/build_ui.sh && cargo test --workspace --locked; }
# The desktop app has its own lock file and compiler (apps/native/rust-toolchain.toml).
step_native() {
    # flink-screen needs newer PipeWire headers than many systems have; the portable build makes it.
    local crates=(-p flink-native -p flink-calls -p flink-picture -p flink-vpx)
    bash scripts/native_patch.sh && bash scripts/vpx.sh linux && (cd apps/native \
        && cargo fmt "${crates[@]}" -p flink-screen --check \
        && cargo clippy --locked "${crates[@]}" --all-targets --no-deps -- -D warnings \
        && cargo test --locked "${crates[@]}")
}
step_deny() {
    need_tool cargo-deny deny && cargo deny --locked check || return 1
    bash scripts/native_patch.sh && (cd apps/native && cargo +1.98.1 deny --config deny.toml check)
}
step_audit() { need_tool cargo-audit audit && cargo audit; }
step_vet() { need_tool cargo-vet vet && cargo vet --locked; }

step_geiger() {
    # Report only: unsafe code in dependencies is reviewed by a human, our own crates forbid it.
    need_tool cargo-geiger geiger || return 1
    mkdir -p target/reports
    : > target/reports/geiger.txt
    # Report per shipped binary crate (geiger cannot run on the virtual workspace manifest).
    for m in apps/server/Cargo.toml tools/ceremony/Cargo.toml; do
        cargo geiger --manifest-path "$PWD/$m" --output-format Ascii >> target/reports/geiger.txt 2>&1 || true
    done
    grep -q 'Symbols:' target/reports/geiger.txt || { echo "geiger produced no report"; cat target/reports/geiger.txt | tail -20; return 1; }
    echo "geiger report written to target/reports/geiger.txt"
    # Own crates must show zero unsafe; the compiler enforces it with forbid(unsafe_code).
    # Left out on purpose: apps/native/capture and apps/android/ring (D-082), and apps/native/vpx,
    # which calls the video codec, a C library (D-084).
    # Matches unsafe blocks, functions, impls and traits; comments and doc text are skipped.
    # Only existing directories: a grep error (exit 2) must not count as "no match".
    local dirs=()
    for d in crates tools sim apps/web/src apps/desktop/src apps/server/src apps/native/src apps/native/calls apps/native/picture apps/native/screen apps/android/src; do [ -d "$d" ] && dirs+=("$d"); done
    local hits
    hits=$(grep -R --include='*.rs' -nE '^[^/]*\bunsafe[[:space:]]*(\{|fn\b|impl\b|trait\b|extern\b)' "${dirs[@]}")
    local rc=$?
    if [ "$rc" -eq 0 ]; then echo "unsafe code in own crates:"; echo "$hits"; return 1; fi
    [ "$rc" -eq 1 ] || { echo "unsafe-code search failed"; return 1; }
}

step_fuzz() {
    if [ ! -d fuzz ]; then echo "no fuzz targets yet"; return 0; fi
    rustup toolchain list | grep -q nightly || { echo "missing nightly toolchain for cargo-fuzz"; return 1; }
    need_tool cargo-fuzz fuzz || return 1
    local targets
    targets=$(cd fuzz && cargo +nightly fuzz list)
    for t in $targets; do
        echo "fuzz smoke: $t (${FUZZ_SECONDS}s)"
        (cd fuzz && RUSTFLAGS='--cfg curve25519_dalek_backend="serial"' cargo +nightly fuzz run "$t" -- -max_total_time="$FUZZ_SECONDS" -rss_limit_mb=2048) || return 1
    done
}

step_ts() {
    if [ ! -f ui/tsconfig.json ]; then echo "no ui yet"; return 0; fi
    local tsc_bin=ui/node_modules/.bin/tsc
    [ -x "$tsc_bin" ] || tsc_bin=$(command -v tsc)
    [ -n "$tsc_bin" ] || { echo "missing tsc"; return 1; }
    "$tsc_bin" -p ui --noEmit
}

# Static policy check, then the browser test of the built web app (Chromium via Playwright).
step_csp() {
    node scripts/check_csp.mjs || return 1
    need_tool wasm-bindgen wasm-bindgen || return 1
    bash scripts/build_web.sh || return 1
    node scripts/ui_browser_test.mjs || return 1
    node scripts/ui_desktop_test.mjs || return 1
    # A call between the browser and the engine of the desktop app.
    (cd apps/native && cargo build --locked -p flink-calls --example bridge --features fake) || return 1
    FLINK_CALL_BRIDGE="${CARGO_TARGET_DIR:-$PWD/apps/native/target}/debug/examples/bridge" node scripts/call_interop_test.mjs
}
step_test_keys() { bash scripts/check_release_keys.sh; }

run_step "cargo fmt --check" step_fmt
run_step "cargo clippy -D warnings" step_clippy
run_step "cargo test" step_test
run_step "native desktop app" step_native
run_step "cargo deny" step_deny
run_step "cargo audit" step_audit
run_step "cargo vet" step_vet
run_step "cargo geiger report" step_geiger
run_step "fuzz smoke (${FUZZ_SECONDS}s per target)" step_fuzz
run_step "typescript type check" step_ts
run_step "UI CSP check" step_csp
run_step "release key set is not the test set" step_test_keys

echo
echo "==== verify.sh summary ===="
for r in "${RESULTS[@]}"; do echo "$r"; done
exit $FAILED
