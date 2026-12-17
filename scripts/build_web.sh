#!/usr/bin/env bash
# Builds the browser app into target/web-dist: the WebAssembly core with its JS glue, the
# Worker, and the UI. Needs wasm-bindgen-cli 0.2.108 (same version as the wasm-bindgen crate).
set -euo pipefail
cd "$(dirname "$0")/.."
PROFILE=${FLINK_WEB_PROFILE:-release}
OUT=target/web-dist
want=0.2.108
have=$(wasm-bindgen --version 2>/dev/null | awk '{print $2}')
[ "$have" = "$want" ] || { echo "need wasm-bindgen-cli $want (found: ${have:-none})"; exit 1; }
RUSTFLAGS="${RUSTFLAGS:-} --cfg getrandom_backend=\"wasm_js\"" \
  cargo build --locked -p flink-web --target wasm32-unknown-unknown --profile "$PROFILE"
dir=$PROFILE; [ "$PROFILE" = dev ] && dir=debug
wasm-bindgen --target web --out-dir apps/web/src/pkg "${CARGO_TARGET_DIR:-target}/wasm32-unknown-unknown/$dir/flink_web.wasm"
bash scripts/build_ui.sh
ui/node_modules/.bin/tsc -p apps/web
rm -rf "$OUT"
mkdir -p "$OUT/pkg"
cp -r target/ui-dist/. "$OUT/"
cp apps/web/static/* "$OUT/"
cp apps/web/js/worker.js apps/web/js/call_worker.js "$OUT/"
cp apps/web/src/pkg/flink_web.js apps/web/src/pkg/flink_web_bg.wasm "$OUT/pkg/"
# The desktop window uses the same call worker and WebAssembly frame code (calls only).
mkdir -p target/ui-dist/pkg
cp apps/web/js/call_worker.js target/ui-dist/
cp apps/web/src/pkg/flink_web.js apps/web/src/pkg/flink_web_bg.wasm target/ui-dist/pkg/
echo "web app in $OUT"
