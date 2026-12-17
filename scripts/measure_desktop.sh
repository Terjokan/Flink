#!/usr/bin/env bash
# M13 measurements of the release desktop app under Xvfb (Linux only):
#  - cold start: process start until the first screen is painted (text visible in the window),
#    five runs, fresh profile each time (polled about every 50 to 100 ms, so +-100 ms);
#  - resident memory: the app and its WebKit child processes after an account was created and
#    the app is online (sum of RSS).
# Needs Xvfb, xdotool, ImageMagick `import`, and `cargo build --release -p flink-desktop`.
set -eu
cd "$(dirname "$0")/.."
BIN="${CARGO_TARGET_DIR:-target}/release/flink"
[ -x "$BIN" ] || { echo "build the release desktop app first"; exit 1; }
export DISPLAY=:77
Xvfb :77 -screen 0 1280x800x24 >/dev/null 2>&1 &
XVFB=$!
trap 'kill $XVFB 2>/dev/null || true' EXIT
sleep 1

# Painted = the window area shows text: more than 8 distinct colours (an empty or plain window
# has one or two).
colours() { import -window root -crop 900x600+30+30 -format %k info: 2>/dev/null || echo 0; }

now_ms() { date +%s%3N; }

cold_start() {
    local home
    home=$(mktemp -d)
    local start
    start=$(now_ms)
    HOME="$home" XDG_DATA_HOME="$home/data" "$BIN" >/dev/null 2>&1 &
    local pid=$!
    local painted=""
    for _ in $(seq 1 300); do
        if xdotool search --onlyvisible --name "Flink" >/dev/null 2>&1 && [ "$(colours)" -gt 8 ]; then
            painted=$(( $(now_ms) - start ))
            break
        fi
        sleep 0.02
    done
    kill "$pid" 2>/dev/null || true
    wait "$pid" 2>/dev/null || true
    rm -rf "$home"
    echo "${painted:-timeout}"
}

echo "cold start (ms, process start to first paint), 5 runs:"
for i in 1 2 3 4 5; do echo "  run $i: $(cold_start)"; sleep 1; done

# Memory: create an account through the onboarding screens, wait until online.
home=$(mktemp -d)
HOME="$home" XDG_DATA_HOME="$home/data" "$BIN" >/dev/null 2>&1 &
pid=$!
sleep 5
xdotool search --onlyvisible --name "Flink" windowactivate --sync >/dev/null 2>&1 || true
# Without a window manager the window sits at 0,0 (960x720): the name field is at 480,240.
xdotool mousemove 480 240 click 1
sleep 0.5
xdotool type --delay 30 "Measure"
xdotool key Tab
sleep 0.3
xdotool key Return
sleep 0.5
xdotool key Tab
xdotool type --delay 20 "measurement passphrase 1"
xdotool key Tab
xdotool type --delay 20 "measurement passphrase 1"
xdotool key Return
sleep 40
total=0
for p in $pid $(pgrep -P "$pid" || true); do
    kb=$(awk '/VmRSS/ {print $2}' "/proc/$p/status" 2>/dev/null || echo 0)
    name=$(cat "/proc/$p/comm" 2>/dev/null || echo "?")
    echo "  rss $name: $((kb / 1024)) MiB"
    total=$((total + kb))
done
echo "resident memory after account creation, online (app + WebKit children): $((total / 1024)) MiB"
import -window root "${MEASURE_SHOT:-target/measure-desktop.png}" 2>/dev/null || true
kill "$pid" 2>/dev/null || true
rm -rf "$home"
