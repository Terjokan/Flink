#!/usr/bin/env bash
# Sets up a Flink server on a Linux computer with systemd (64-bit PC). Asks three questions.
#
#   sudo ./install_server.sh                       asks for what it needs
#   sudo ./install_server.sh --yes --host NAME     asks nothing
#   sudo ./install_server.sh --uninstall           removes the server, the data stays
#
#   --host NAME        name or IP address under which others reach this computer
#   --port N           port, TCP for messages and UDP for calls (default 4001); UDP on N + 1000 helps devices
#                      to connect directly
#   --no-auto-update   do not load new versions by itself
#   --file PATH        server program (default: Flink-server-* next to this script)
#   --url URL          download the program from there instead; needs --sha256
#   --sha256 HASH      SHA-256 the program must have
#   --yes              no questions
#
# Running it again changes the settings or the version. The data is kept.
set -euo pipefail

HOST="" PORT=4001 UPDATE=yes FILE="" URL="" SHA="" YES=no REMOVE=no
say() { printf '%s\n' "$*"; }
stop() { printf '%s\n' "$*" >&2; exit 1; }
need() { [ $# -ge 2 ] || stop "$1 needs a value"; }
while [ $# -gt 0 ]; do
    case $1 in
        --host) need "$@"; HOST=$2; shift ;;
        --port) need "$@"; PORT=$2; shift ;;
        --file) need "$@"; FILE=$2; shift ;;
        --url) need "$@"; URL=$2; shift ;;
        --sha256) need "$@"; SHA=$2; shift ;;
        --no-auto-update) UPDATE=no ;;
        --yes) YES=yes ;;
        --uninstall) REMOVE=yes ;;
        -h | --help) sed -n '2,17p' "$0" | sed 's/^# \{0,1\}//'; exit 0 ;;
        *) stop "unknown option: $1 (see --help)" ;;
    esac
    shift
done

[ "$(id -u)" = 0 ] || stop "Please run this as root: sudo $0"
[ "$(uname -sm)" = "Linux x86_64" ] || stop "The server runs on 64-bit PC Linux only."
[ -d /run/systemd/system ] || stop "This computer does not use systemd. Start the program by hand instead (see its --help)."

if [ "$REMOVE" = yes ]; then
    [ -x /usr/local/bin/flink-server ] || stop "No Flink server is installed here."
    exec /usr/local/bin/flink-server --uninstall
fi

work=$(mktemp -d)
trap 'rm -rf "$work"' EXIT
if [ -n "$URL" ]; then
    [ -n "$SHA" ] || stop "--url needs --sha256, so that nobody can slip in another program."
    curl -fL --proto '=https' --retry 3 -o "$work/download" "$URL"
    FILE=$work/download
elif [ -z "$FILE" ]; then
    here=$(cd "$(dirname "$0")" && pwd)
    for f in "$here"/Flink-server-*-linux-x86_64 "$here"/../dist/Flink-server-*-linux-x86_64; do
        [ -f "$f" ] && FILE=$f
    done
fi
[ -f "$FILE" ] || stop "Put the file Flink-server-...-linux-x86_64 next to this script, or use --file."
install -m 755 "$FILE" "$work/flink-server"
if [ -n "$SHA" ]; then
    echo "$SHA  $work/flink-server" | sha256sum -c --quiet || stop "The program is not the expected one."
fi
"$work/flink-server" --version >/dev/null || stop "The program does not run here."

ask() { # question default
    local answer
    if [ "$YES" = yes ] || [ ! -t 0 ]; then
        printf '%s' "$2"
        return
    fi
    read -r -p "$1 [$2]: " answer
    printf '%s' "${answer:-$2}"
}
yes() { case $1 in [yYjJ]*) return 0 ;; *) return 1 ;; esac; }

if [ -z "$HOST" ]; then
    # Only a suggestion, read from this computer: no outside service is asked.
    guess=$(ip -4 route get 192.0.2.1 2>/dev/null | sed -n 's/.* src \([0-9.]*\).*/\1/p' | head -1)
    HOST=$(ask "Address of this computer for others (name or IP)" "${guess:-localhost}")
fi
if [ "$UPDATE" = yes ]; then
    yes "$(ask "Install updates by itself? They need 5 of 9 signatures (y/n)" y)" || UPDATE=no
fi
case $PORT in '' | *[!0-9]*) stop "not a port: $PORT" ;; esac

options=(--public-host "$HOST")
[ "$UPDATE" = yes ] || options+=(--no-auto-update)
"$work/flink-server" --install "${options[@]}" "/ip4/0.0.0.0/tcp/$PORT" >/dev/null

if command -v firewall-cmd >/dev/null && firewall-cmd --state >/dev/null 2>&1; then
    if yes "$(ask "Open port $PORT (TCP, and UDP for calls) and $((PORT + 1000)) (UDP) in the firewall? (y/n)" y)"; then
        for door in "$PORT/tcp" "$PORT/udp" "$((PORT + 1000))/udp"; do
            firewall-cmd -q --add-port="$door" && firewall-cmd -q --permanent --add-port="$door"
        done
    fi
elif command -v ufw >/dev/null && ufw status | grep -q '^Status: active'; then
    if yes "$(ask "Open port $PORT (TCP, and UDP for calls) and $((PORT + 1000)) (UDP) in the firewall? (y/n)" y)"; then
        for door in "$PORT/tcp" "$PORT/udp" "$((PORT + 1000))/udp"; do ufw allow "$door" >/dev/null; done
    fi
fi

address=""
for _ in $(seq 20); do
    started=$(systemctl show -p InvocationID --value flink)
    address=$(journalctl "_SYSTEMD_INVOCATION_ID=$started" -o cat --no-pager 2>/dev/null | grep -m1 -o '/[a-z0-9]*/.*/p2p/.*' || true)
    [ -n "$address" ] && break
    sleep 0.5
done
systemctl is-active -q flink || stop "The server did not start. See: journalctl -u flink"
say ""
say "The Flink server is running and starts with this computer."
say "Its address (in Flink: Settings > Connection > Join a server):"
say ""
say "  ${address:-see: journalctl -u flink}"
say ""
case $HOST in
    10.* | 192.168.* | 172.1[6-9].* | 172.2[0-9].* | 172.3[01].* | localhost)
        say "This address works only inside your network. For friends outside, forward port"
        say "$PORT (TCP, and UDP for calls) and $((PORT + 1000)) (UDP) in your router and run this again with --host and your public address."
        ;;
esac
[ "$UPDATE" = yes ] && say "Updates: by itself." || say "Updates: off. Run this script with a newer file to update."
