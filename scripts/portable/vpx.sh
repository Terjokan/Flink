#!/usr/bin/env bash
# Builds libvpx (VP8 only, static) for video in calls: vpx.sh linux|windows OUT WORK
# WORK holds vpx.tgz and nasm.txz, already checked by hash. For windows, SDK names the folder
# with Microsoft's headers (cargo xwin). OUT gets libvpx.a, or vpx.lib for windows.
set -euo pipefail
system=$1 out=$2 work=$3
[ -f "$out/done" ] && exit
rm -rf "$work/$system" "$out"
mkdir -p "$work/$system/nasm" "$work/$system/vpx" "$out"
cd "$work/$system"
tar -xJf ../nasm.txz -C nasm --strip-components=1
tar -xzf ../vpx.tgz -C vpx --strip-components=1
(cd nasm && ./configure >configure.log && make -j"$(nproc)" nasm >make.log 2>&1)
export PATH=$PWD/nasm:$PATH
common=(--disable-examples --disable-tools --disable-docs --disable-unit-tests --disable-install-bins
    --disable-vp9 --enable-realtime-only --enable-pic
    --disable-debug --enable-static --disable-shared --as=nasm --disable-webm-io --disable-libyuv)
cd vpx
if [ "$system" = windows ]; then
    # clang's own headers first: Microsoft's have no inline versions of the vector functions.
    inc="-isystem $(clang -print-resource-dir)/include -isystem $SDK/crt/include -isystem $SDK/sdk/include/ucrt -isystem $SDK/sdk/include/um -isystem $SDK/sdk/include/shared"
    CC="clang --target=x86_64-pc-windows-msvc" CXX="clang++ --target=x86_64-pc-windows-msvc" LD=true AR=llvm-ar \
        CFLAGS="-O2 -fno-addrsig -D_CRT_SECURE_NO_WARNINGS -D_MT $inc" \
        ./configure --target=x86_64-win64-gcc "${common[@]}" >configure.log 2>&1 || { tail -30 config.log configure.log; exit 1; }
else
    ./configure --target=x86_64-linux-gcc "${common[@]}" >configure.log 2>&1 || { tail -30 config.log configure.log; exit 1; }
fi
make -j"$(nproc)" libvpx.a >make.log 2>&1 || { grep -m20 -iE "error" make.log; tail -5 make.log; exit 1; }
if [ "$system" = windows ]; then
    # clang behaves like Visual Studio here and wants this file; the makefiles add it only for
    # Visual Studio itself.
    nasm -f win64 -I. -I./ -o float_control_word.o vpx_ports/float_control_word.asm
    llvm-ar rcs libvpx.a float_control_word.o
fi
if [ "$system" = windows ]; then cp libvpx.a "$out/vpx.lib"; else cp libvpx.a "$out/"; fi
mkdir -p "$out/include/vpx" && cp vpx/*.h "$out/include/vpx/"
touch "$out/done"
rm -rf "$work/$system"
