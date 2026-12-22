#!/usr/bin/env bash
# Builds the files to give to other people, on a Linux computer:
#
#   scripts/build_portable.sh linux     dist/Flink-<version>-linux-x86_64.AppImage
#   scripts/build_portable.sh windows   dist/Flink-<version>-windows-x86_64.exe
#   scripts/build_portable.sh linux-web, windows-web   the same with a web view (Flink-web-…)
#   scripts/build_portable.sh android   dist/Flink-<version>-android-aarch64.apk
#   scripts/build_portable.sh server    dist/Flink-server-<version>-linux-x86_64 (no window)
#
# Linux needs podman or docker: the build runs in Ubuntu 22.04, so that the result starts on
# older systems too. The few libraries it uses are packed into the AppImage (for linux-web
# also WebKitGTK); the driver of the graphics card (Vulkan or OpenGL) comes from the system.
# Windows needs clang, lld, llvm, protoc, wine and cargo-xwin, which downloads the Microsoft C
# runtime and SDK (their licence applies). Everything is linked into the one .exe; for
# windows-web the web view (WebView2) is part of Windows 11 and of updated Windows 10.
# Android needs the SDK with an NDK (ANDROID_HOME), a JDK 17 or newer and protoc. The APK is
# signed with the key in FLINK_ANDROID_KEY (default ~/.config/flink/android-release.jks, made on
# the first build). Keep a backup of that key: phones accept updates only with the same one.
set -euo pipefail
cd "$(dirname "$0")/.."
ROOT=$PWD
VERSION=$(sed -n 's/^  "version": "\(.*\)",$/\1/p' apps/desktop/tauri.conf.json)
CARGO_HOME=${CARGO_HOME:-$HOME/.cargo}
RUSTUP_HOME=${RUSTUP_HOME:-$HOME/.rustup}
CACHE=${FLINK_BUILD_CACHE:-$ROOT/target/portable}
mkdir -p dist "$CACHE"

fetch() { # url file sha256
    [ -f "$2" ] || curl -fsSL --retry 3 -o "$2" "$1"
    echo "$3  $2" | sha256sum -c --quiet
}

tauri_cli() {
    fetch https://github.com/tauri-apps/tauri/releases/download/tauri-cli-v2.13.1/cargo-tauri-x86_64-unknown-linux-gnu.tgz "$CACHE/tauri.tgz" "$TAURI_SHA"
    mkdir -p "$CACHE/tools/bin"
    tar -xzf "$CACHE/tauri.tgz" -C "$CACHE/tools/bin"
}

# Runs a command in the Ubuntu 22.04 container, with this folder and the cargo cache in it.
# RUSTC_WRAPPER is empty because a wrapper from your cargo settings (sccache) is not in there.
in_container() { # folder command...
    local engine folder=$1
    shift
    engine=$(command -v podman || command -v docker)
    fetch https://github.com/protocolbuffers/protobuf/releases/download/v29.3/protoc-29.3-linux-x86_64.zip "$CACHE/protoc.zip" "$PROTOC_SHA"
    tauri_cli
    mkdir -p "$CACHE/home"
    unzip -qo "$CACHE/protoc.zip" -d "$CACHE/tools"
    "$engine" build -q -t flink-build:22.04 scripts/portable
    "$engine" run --rm --security-opt label=disable \
        -v "$ROOT:$ROOT" -v "$CARGO_HOME:$CARGO_HOME" -v "$RUSTUP_HOME:$RUSTUP_HOME:ro" -v "$CACHE:$CACHE" \
        -e HOME="$CACHE/home" -e CARGO_HOME="$CARGO_HOME" -e RUSTUP_HOME="$RUSTUP_HOME" \
        -e RUSTC_WRAPPER= -e CARGO_TARGET_DIR="$CACHE/${TARGET:-linux}" -e APPIMAGE_EXTRACT_AND_RUN=1 \
        -e PATH="$CACHE/tools/bin:$CARGO_HOME/bin:/usr/bin:/bin:/usr/sbin:/sbin" \
        -w "$folder" flink-build:22.04 "$@"
}

# The window is drawn by gpui, without a browser. rust-toolchain.toml picks its compiler.
linux() {
    bash scripts/native_patch.sh
    rustup toolchain install 1.100.0 --profile minimal >/dev/null 2>&1
    # The video codec, and the program next to Flink that shares the screen.
    in_container "$ROOT" bash scripts/vpx.sh linux "$CACHE/vpx/linux" "$CACHE/vpx/work"
    TARGET=native in_container "$ROOT/apps/native" env FLINK_VPX_DIR="$CACHE/vpx/linux" \
        cargo build --release --locked -p flink-native -p flink-screen
    # Fetched and checked by hash like the other tools, then used to pack the libraries.
    fetch "$LINUXDEPLOY_URL" "$CACHE/linuxdeploy.AppImage" "$LINUXDEPLOY_SHA"
    fetch "$APPIMAGE_URL" "$CACHE/tools/linuxdeploy-plugin-appimage.AppImage" "$APPIMAGE_SHA"
    fetch "$RUNTIME_URL" "$CACHE/appimage-runtime" "$RUNTIME_SHA"
    chmod +x "$CACHE/linuxdeploy.AppImage" "$CACHE/tools/linuxdeploy-plugin-appimage.AppImage"
    rm -rf "$CACHE/appdir"
    mkdir -p "$CACHE/appdir"
    cp apps/native/icon.png "$CACHE/flink.png"
    TARGET=native in_container "$CACHE" env PATH="$CACHE/tools:/usr/bin:/bin" LDAI_OUTPUT=flink.AppImage LDAI_RUNTIME_FILE="$CACHE/appimage-runtime" \
        ./linuxdeploy.AppImage --appdir appdir --executable native/release/flink --executable native/release/flink-screen \
        --desktop-file "$ROOT/apps/native/org.flink.desktop.desktop" --icon-file flink.png --output appimage
    install -m 755 "$CACHE/flink.AppImage" "dist/Flink-$VERSION-linux-x86_64.AppImage"
}

linux-web() {
    in_container "$ROOT/apps/desktop" cargo-tauri build --ci --bundles appimage \
        --config '{"bundle":{"active":true,"category":"SocialNetworking"}}' -- --locked
    cp "$CACHE"/linux/release/bundle/appimage/Flink_*.AppImage "dist/Flink-web-$VERSION-linux-x86_64.AppImage"
    chmod +x "dist/Flink-web-$VERSION-linux-x86_64.AppImage"
}

# One static file: it needs no libraries at all, so it runs on any 64-bit PC Linux.
server() {
    in_container "$ROOT" env RUSTFLAGS="-C target-feature=+crt-static" \
        cargo build --release --locked --target x86_64-unknown-linux-gnu -p flink-server
    # Works while the old file is running, too.
    cp --remove-destination "$CACHE/linux/x86_64-unknown-linux-gnu/release/flink-server" "dist/Flink-server-$VERSION-linux-x86_64"
    cp scripts/install_server.sh dist/
}

# SQLCipher needs OpenSSL's libcrypto. The source is the one cargo already checked (openssl-src).
windows_openssl() {
    local out=$CACHE/openssl src sdk inc
    [ -f "$out/lib/libcrypto.lib" ] && return
    src=$(cargo metadata --format-version 1 --locked | python3 -c 'import json,sys,os
print(next(os.path.dirname(p["manifest_path"]) for p in json.load(sys.stdin)["packages"] if p["name"] == "openssl-src"))')
    sdk=${XWIN_CACHE_DIR:-$HOME/.cache/cargo-xwin}/xwin
    [ -d "$sdk/crt" ] || cargo xwin cache xwin
    rm -rf "$out" "$CACHE/openssl-build"
    mkdir -p "$out/lib" "$CACHE/openssl-build"
    cp -r "$src/openssl/." "$CACHE/openssl-build"
    inc="-isystem $sdk/crt/include -isystem $sdk/sdk/include/ucrt -isystem $sdk/sdk/include/um -isystem $sdk/sdk/include/shared"
    (
        cd "$CACHE/openssl-build"
        env -u CC -u CFLAGS perl Configure --config="$ROOT/scripts/portable/openssl-windows.conf" flink-windows \
            no-shared no-tests no-apps no-docs no-module no-dso no-engine no-legacy no-ssl3 no-comp no-zlib \
            no-uplink no-capieng no-winstore "$inc" >configure.log
        make -j"$(nproc)" build_generated libcrypto.a >make.log 2>&1 || { grep -m20 -E "error|Error" make.log; exit 1; }
    )
    cp -r "$CACHE/openssl-build/include" "$out/include"
    cp "$CACHE/openssl-build/libcrypto.a" "$out/lib/libcrypto.lib"
    cp "$CACHE/openssl-build/libcrypto.a" "$out/lib/libssl.lib" # named by openssl-sys, nothing in it is used
}

# Everything that both Windows programs need.
windows_setup() {
    windows_openssl
    export OPENSSL_NO_VENDOR=1 OPENSSL_STATIC=1 OPENSSL_DIR="$CACHE/openssl" AWS_LC_SYS_PREBUILT_NASM=1
    export CARGO_TARGET_X86_64_PC_WINDOWS_MSVC_RUSTFLAGS="-C target-feature=+crt-static"
}

# gpui wants its shaders compiled by Microsoft's compiler, which runs only on Windows or Wine.
# The compiler comes from Mozilla's fxc2 repository; only what it makes goes into the program.
windows_shaders() {
    local out=$CACHE/shaders src sdk
    [ -f "$out/polychrome_sprite_ps.cso" ] && return
    src=$(cd apps/native && cargo metadata --format-version 1 --locked | python3 -c 'import json,sys,os
print(next(os.path.dirname(p["manifest_path"]) for p in json.load(sys.stdin)["packages"] if p["name"] == "gpui_renderer_d3d11"))')
    sdk=${XWIN_CACHE_DIR:-$HOME/.cache/cargo-xwin}/xwin
    mkdir -p "$out"
    fetch "$D3DCOMPILER_URL" "$out/d3dcompiler_47.dll" "$D3DCOMPILER_SHA"
    clang-cl --target=x86_64-pc-windows-msvc /nologo /MT /W3 "/Fo$out/" "/Fe$out/shaders.exe" -fuse-ld=lld \
        -imsvc "$sdk/crt/include" -imsvc "$sdk/sdk/include/ucrt" -imsvc "$sdk/sdk/include/um" -imsvc "$sdk/sdk/include/shared" \
        scripts/portable/shaders.c /link "/libpath:$sdk/crt/lib/x86_64" "/libpath:$sdk/sdk/lib/um/x86_64" "/libpath:$sdk/sdk/lib/ucrt/x86_64"
    cp "$src/src/shaders.hlsl" "$out/"
    (cd "$out" && env -u DISPLAY -u WAYLAND_DISPLAY WINEPREFIX="$CACHE/wine" WINEDEBUG=-all \
        WINEDLLOVERRIDES="d3dcompiler_47=n;mscoree,mshtml=" wine shaders.exe shaders.hlsl 2>/dev/null)
    rm -rf "$CACHE/wine"
}

windows() {
    windows_shaders
    export GPUI_SHADERS_DIR="$CACHE/shaders"
    windows_setup
    bash scripts/native_patch.sh
    bash scripts/vpx.sh windows
    rustup toolchain install 1.100.0 --profile minimal --target x86_64-pc-windows-msvc >/dev/null 2>&1
    (cd apps/native && CARGO_TARGET_DIR="$CACHE/native-windows" \
        cargo xwin build --release --locked --target x86_64-pc-windows-msvc)
    cp "$CACHE/native-windows/x86_64-pc-windows-msvc/release/flink.exe" "dist/Flink-$VERSION-windows-x86_64.exe"
}

windows-web() {
    windows_setup
    export STATIC_VCRUNTIME=false # Tauri would mix in the shared C runtime; crt-static links all of it
    CARGO_TARGET_DIR="$CACHE/windows" cargo xwin build --release --locked --target x86_64-pc-windows-msvc \
        -p flink-desktop --features tauri/custom-protocol
    cp "$CACHE/windows/x86_64-pc-windows-msvc/release/flink.exe" "dist/Flink-web-$VERSION-windows-x86_64.exe"
}

android() {
    local key=${FLINK_ANDROID_KEY:-$HOME/.config/flink/android-release.jks} ndk
    export ANDROID_HOME=${ANDROID_HOME:-$HOME/Android/sdk}
    ndk=$(ls -d "$ANDROID_HOME"/ndk/* | sort -V | tail -1)
    export NDK_HOME=$ndk ANDROID_NDK_HOME=$ndk ANDROID_NDK_ROOT=$ndk
    if [ ! -f "$key" ]; then
        mkdir -p "$(dirname "$key")"
        (umask 077; head -c 24 /dev/urandom | base64 | tr -d '/+=\n' >"$key.password"
            keytool -genkeypair -keystore "$key" -alias flink -keyalg RSA -keysize 4096 -validity 20000 \
                -dname "CN=Flink" -storepass:file "$key.password" -keypass:file "$key.password")
        echo "NEW signing key: $key. Back it up together with $key.password."
    fi
    export FLINK_ANDROID_KEY=$key
    FLINK_ANDROID_KEY_PASSWORD=$(cat "$key.password")
    export FLINK_ANDROID_KEY_PASSWORD
    tauri_cli
    rustup target add aarch64-linux-android 2>/dev/null
    # OpenSSL's build looks for the compiler by name.
    (cd apps/android && PATH="$ndk/toolchains/llvm/prebuilt/linux-x86_64/bin:$PATH" RUSTC_WRAPPER="" \
        CARGO_TARGET_DIR="$CACHE/android" "$CACHE/tools/bin/cargo-tauri" android build --apk --target aarch64 --ci)
    cp apps/android/gen/android/app/build/outputs/apk/universal/release/app-universal-release.apk \
        "dist/Flink-$VERSION-android-aarch64.apk"
}

D3DCOMPILER_URL=https://raw.githubusercontent.com/mozilla/fxc2/807d26f4e4e9e9d0d0d6c1e05493b28eafb20e91/dll/d3dcompiler_47.dll
D3DCOMPILER_SHA=4432bbd1a390874f3f0a503d45cc48d346abc3a8c0213c289f4b615bf0ee84f3
LINUXDEPLOY_URL=https://github.com/linuxdeploy/linuxdeploy/releases/download/1-alpha-20251107-1/linuxdeploy-x86_64.AppImage
LINUXDEPLOY_SHA=c20cd71e3a4e3b80c3483cef793cda3f4e990aca14014d23c544ca3ce1270b4d
APPIMAGE_URL=https://github.com/linuxdeploy/linuxdeploy-plugin-appimage/releases/download/1-alpha-20250213-1/linuxdeploy-plugin-appimage-x86_64.AppImage
APPIMAGE_SHA=992d502a248e14ab185448ddf6f6e7d25558cb84d4623c354c3af350c25fccb3
RUNTIME_URL=https://github.com/AppImage/type2-runtime/releases/download/20251108/runtime-x86_64
RUNTIME_SHA=2fca8b443c92510f1483a883f60061ad09b46b978b2631c807cd873a47ec260d
PROTOC_SHA=3e866620c5be27664f3d2fa2d656b5f3e09b5152b42f1bedbf427b333e90021a
TAURI_SHA=a7ce5f42f83c7c6d943b64497969a36d496ca7a10f5be1c4e231e4c29684a245

case "${1:-}" in
    linux-web | windows-web | android) [ -x ui/node_modules/.bin/tsc ] || (cd ui && npm ci --silent --no-fund --no-audit)
        bash scripts/build_ui.sh ;;
    linux | windows | server) ;;
    *) sed -n '2,9p' "$0" | sed 's/^# \{0,1\}//'; exit 1 ;;
esac
"$1"
ls -lh dist
