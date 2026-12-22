#!/usr/bin/env bash
# One command to get Flink running from the source code.
#
#   ./start.sh            check the tools, build and open the app
#   ./start.sh install    build the fast version and add Flink to the application menu
#   ./start.sh uninstall  remove it from the menu again (accounts and messages stay)
#   ./start.sh server     run a server for friends on this computer (no window)
#   ./start.sh check      only check that everything needed is there
#   ./start.sh demo       show the interface with made-up data in a browser
#
# Anything else is passed on to cargo, for example: ./start.sh --release
set -euo pipefail
cd "$(dirname "$0")"

say() { printf '\033[1;35m»\033[0m %s\n' "$*"; }
stop() { printf '\033[1;31m✗\033[0m %s\n' "$*" >&2; exit 1; }

# System packages: name them for this distribution, and install them only after a yes.
missing_system() {
    command -v cc >/dev/null || echo cc
    command -v protoc >/dev/null || echo protoc
    command -v pkg-config >/dev/null || { echo pkg-config; return; }
    [ "$1" = app ] || return 0
    command -v npm >/dev/null || echo npm
    local lib
    for lib in webkit2gtk-4.1 gtk+-3.0 libsoup-3.0; do
        pkg-config --exists "$lib" || echo "$lib"
    done
}

install_command() {
    if command -v dnf >/dev/null; then
        echo "sudo dnf install gcc gcc-c++ make perl pkgconf-pkg-config protobuf-compiler nodejs-npm webkit2gtk4.1-devel gtk3-devel libsoup3-devel librsvg2-devel dbus-devel"
    elif command -v apt-get >/dev/null; then
        echo "sudo apt-get install build-essential pkg-config protobuf-compiler nodejs npm libwebkit2gtk-4.1-dev libgtk-3-dev libsoup-3.0-dev librsvg2-dev libdbus-1-dev"
    elif command -v pacman >/dev/null; then
        echo "sudo pacman -S --needed base-devel pkgconf protobuf nodejs npm webkit2gtk-4.1 gtk3 libsoup3 librsvg dbus"
    elif command -v zypper >/dev/null; then
        echo "sudo zypper install gcc gcc-c++ make perl pkg-config protobuf-devel nodejs npm webkit2gtk3-devel gtk3-devel libsoup-devel librsvg-devel dbus-1-devel"
    fi
}

check_tools() {
    local missing command answer
    if [ "$(uname -s)" = Linux ]; then
        missing=$(missing_system "$1" | paste -sd' ')
        if [ -n "$missing" ]; then
            say "Missing on this computer: $missing"
            command=$(install_command)
            [ -n "$command" ] || stop "Install these with your package manager and start again."
            say "This installs them:  $command"
            [ -t 0 ] || stop "Run that command and start again."
            read -r -p "  Run it now? [y/N] " answer
            case "$answer" in [yYjJ]*) $command ;; *) stop "Nothing was changed." ;; esac
        fi
    fi
    command -v cargo >/dev/null || stop "Rust is missing. Get it from https://rustup.rs, open a new terminal and start again."
    # rustup fetches the pinned version from rust-toolchain.toml by itself.
    cargo --version >/dev/null || stop "The Rust version from rust-toolchain.toml could not be installed."
}

build_interface() {
    [ -x ui/node_modules/.bin/tsc ] || { say "Fetching the TypeScript compiler"; (cd ui && npm ci --silent --no-fund --no-audit); }
    bash scripts/build_ui.sh
}

DATA="${XDG_DATA_HOME:-$HOME/.local/share}"
BIN="$HOME/.local/bin/flink"
ENTRY="$DATA/applications/org.flink.desktop.desktop"
ICON="$DATA/icons/hicolor/192x192/apps/org.flink.desktop.png"

install_app() {
    [ "$(uname -s)" = Linux ] || stop "Adding Flink to the menu works on Linux only. Use ./start.sh instead."
    say "Building the fast version. The first time takes several minutes."
    cargo build --release --locked -p flink-desktop
    install -Dm755 "${CARGO_TARGET_DIR:-target}/release/flink" "$BIN"
    install -Dm644 apps/web/static/icon-192.png "$ICON"
    mkdir -p "$(dirname "$ENTRY")"
    cat > "$ENTRY" <<DESKTOP
[Desktop Entry]
Type=Application
Name=Flink
Comment=Private chat without a company in between
Comment[de]=Privat chatten, ohne Firma dazwischen
Exec="$BIN"
Icon=org.flink.desktop
Terminal=false
Categories=Network;InstantMessaging;Chat;
DESKTOP
    command -v update-desktop-database >/dev/null && update-desktop-database -q "$(dirname "$ENTRY")" || true
    say "Done. Flink is in your application menu."
}

case "${1:-}" in
    check)
        check_tools app
        say "Everything needed is there."
        ;;
    install)
        check_tools app
        build_interface
        install_app
        ;;
    uninstall)
        rm -f "$BIN" "$ENTRY" "$ICON"
        say "Flink is gone from the menu. Your account is still in $DATA/org.flink.desktop."
        ;;
    server)
        shift
        check_tools server
        say "Starting the server. Ctrl+C stops it."
        exec cargo run --release --locked -p flink-server -- --data-dir "$DATA/flink-node" "$@"
        ;;
    demo)
        check_tools app
        build_interface
        exec node scripts/ui_desktop_test.mjs --serve
        ;;
    -h | --help | help)
        sed -n '2,11p' "$0" | sed 's/^# \{0,1\}//'
        ;;
    *)
        check_tools app
        build_interface
        say "Starting Flink. The first build takes a few minutes."
        exec cargo run --locked -p flink-desktop "$@"
        ;;
esac
