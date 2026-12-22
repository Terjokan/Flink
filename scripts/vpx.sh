#!/usr/bin/env bash
# Builds libvpx for a build of the desktop app on this computer: scripts/vpx.sh linux|windows
# The result is kept in target/vpx. Needs a C compiler, make and perl (windows: clang, llvm and
# cargo-xwin too).
set -euo pipefail
cd "$(dirname "$0")/.."
out=${2:-$PWD/target/vpx/$1} work=${3:-$PWD/target/vpx/work}
[ -f "$out/done" ] && exit
fetch() { # url file sha256
    [ -f "$2" ] || curl -fsSL --retry 3 -o "$2" "$1"
    echo "$3  $2" | sha256sum -c --quiet
}
mkdir -p "$work"
fetch https://github.com/webmproject/libvpx/archive/refs/tags/v1.17.0.tar.gz "$work/vpx.tgz" \
    1020f184046187baa2985dbde38e0691f49c44088bca7a1842b0236c6081dc0a
fetch https://www.nasm.us/pub/nasm/releasebuilds/2.16.03/nasm-2.16.03.tar.xz "$work/nasm.txz" \
    1412a1c760bbd05db026b6c0d1657affd6631cd0a63cddb6f73cc6d4aa616148
if [ "$1" = windows ]; then
    export SDK=${XWIN_CACHE_DIR:-$HOME/.cache/cargo-xwin}/xwin
    [ -d "$SDK/crt" ] || cargo xwin cache xwin
fi
bash scripts/portable/vpx.sh "$1" "$out" "$work" 2>/dev/null
