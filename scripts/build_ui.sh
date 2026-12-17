#!/usr/bin/env bash
# Compiles the UI (tsc, no bundler) and assembles target/ui-dist for both shells.
set -euo pipefail
cd "$(dirname "$0")/.."
OUT=target/ui-dist
ui/node_modules/.bin/tsc -p ui
rm -rf "$OUT"
mkdir -p "$OUT"
cp ui/index.html "$OUT/"
cp -r ui/css ui/i18n ui/js "$OUT/"
