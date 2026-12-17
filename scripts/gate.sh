#!/usr/bin/env bash
# Runs scripts/verify.sh on a clean worktree of a commit (default HEAD), so that ongoing edits
# cannot change what is being verified. Usage: scripts/gate.sh [commit] > log
set -u
cd "$(dirname "$0")/.."
COMMIT="${1:-HEAD}"
DIR="${FLINK_GATE_DIR:-$PWD/../flink-gate}"
git worktree remove --force "$DIR" >/dev/null 2>&1 || true
git worktree add --detach "$DIR" "$COMMIT" >/dev/null
# ui/node_modules is not in git; reuse the locked install.
[ -d ui/node_modules ] && cp -r ui/node_modules "$DIR/ui/"
# Build outputs persist between gates (the worktree itself is recreated each time).
export CARGO_TARGET_DIR="${FLINK_GATE_TARGET:-$PWD/../flink-gate-target}"
export CARGO_INCREMENTAL=0
echo "gate for $(git rev-parse "$COMMIT")"
cd "$DIR" && bash scripts/verify.sh
