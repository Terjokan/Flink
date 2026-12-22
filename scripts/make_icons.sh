#!/usr/bin/env bash
# Makes every icon file from the drawings in assets/icon (needs inkscape and ImageMagick).
# The one-colour version for buttons is "icon-flink" in ui/index.html.
set -euo pipefail
cd "$(dirname "$0")/.."
tmp=$(mktemp -d)
trap 'rm -rf "$tmp"' EXIT
src=assets/icon
draw() { inkscape "$src/$1.svg" -w "$2" -o "$3" 2>/dev/null; }

draw flink 512 "$tmp/512.png"
sizes=()
for s in 16 24 32 48 64 128 256; do
    draw flink "$s" "$tmp/$s.png"
    sizes+=("$tmp/$s.png")
done
magick "${sizes[@]}" "$tmp/icon.ico"
for app in apps/desktop/icons apps/native apps/android/icons; do cp "$tmp/512.png" "$app/icon.png"; done
cp "$tmp/icon.ico" apps/desktop/icons/icon.ico
cp "$tmp/icon.ico" apps/native/icon.ico
draw flink 192 apps/web/static/icon-192.png

res=apps/android/gen/android/app/src/main/res
for d in mdpi:48 hdpi:72 xhdpi:96 xxhdpi:144 xxxhdpi:192; do
    dir=$res/mipmap-${d%:*} px=${d#*:}
    draw flink "$px" "$dir/ic_launcher.png"
    cp "$dir/ic_launcher.png" "$dir/ic_launcher_round.png"
    draw android-foreground $((px * 9 / 4)) "$dir/ic_launcher_foreground.png"
done
