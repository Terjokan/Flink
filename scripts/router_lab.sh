#!/usr/bin/env bash
# Two devices behind imitated home routers, and a server in an imitated internet. Checks that
# they get a direct connection (D-087), and that a strict router on both sides is noticed.
# Needs no root: everything happens in namespaces of its own.
set -euo pipefail
cd "$(dirname "$0")/.."
if [ "${1:-}" != inside ]; then
  cargo build -q -p flink-net --example punch
  exec unshare --user --map-root-user --net --mount --pid --fork --mount-proc bash "$0" inside
fi
PUNCH=${CARGO_TARGET_DIR:-target}/debug/examples/punch
OUT=$(mktemp -d); trap 'rm -rf "$OUT"' EXIT
# /etc/resolv.conf often points into /run, and the node wants to read it.
NAMES=$(readlink -f /etc/resolv.conf); cat "$NAMES" > "$OUT/names"
mount -t tmpfs none /run; mkdir -p /run/netns "$(dirname "$NAMES")"
[ -e "$NAMES" ] || cp "$OUT/names" "$NAMES"
ip link add net type bridge; ip link set net up; ip link set lo up
space() { ip netns add "$1"; ip -n "$1" link set lo up; }
plug() { # namespace, address: a cable into the internet
  ip link add "u$1" type veth peer name wan netns "$1"; ip link set "u$1" master net up
  ip -n "$1" addr add "$2/24" dev wan; ip -n "$1" link set wan up
}
router() { # name, public address, home network, kind
  space "$1"; plug "$1" "$2"; space "home$1"
  ip -n "$1" link add lan type veth peer name eth netns "home$1"
  ip -n "$1" addr add "$3.1/24" dev lan; ip -n "$1" link set lan up
  ip -n "home$1" addr add "$3.2/24" dev eth; ip -n "home$1" link set eth up
  ip -n "home$1" route add default via "$3.1"
  ip netns exec "$1" sysctl -qw net.ipv4.ip_forward=1
}
kind() { # name, "normal" or "strict" (another port outside for every destination)
  local how=masquerade; [ "$2" = strict ] && how="masquerade random,fully-random"
  ip netns exec "$1" nft -f - <<RULES
flush ruleset
table ip home {
  chain out { type nat hook postrouting priority 100; oifname "wan" $how; }
  chain self { type filter hook input priority 0; policy accept; iifname "wan" ct state new drop; }
  chain in { type filter hook forward priority 0; policy drop; iifname "lan" accept; ct state established,related accept; }
}
RULES
}
line() { for _ in $(seq 100); do [ -s "$1" ] && { head -1 "$1"; return; }; sleep 0.1; done; echo "nothing in $1" >&2; exit 1; }
space srv; plug srv 11.0.0.1
router a 11.0.0.2 10.1.0; router b 11.0.0.3 10.2.0
kind a normal; kind b normal
ip netns exec srv "$PUNCH" server > "$OUT/srv" & SERVER=$(line "$OUT/srv")
bad=0
check() { # kind of a, kind of b, what must happen
  kind a "$1"; kind b "$2"
  ip netns exec homea "$PUNCH" behind "$SERVER" > "$OUT/dev" & local p=$!
  local device result; device=$(line "$OUT/dev")
  result=$(timeout 40 ip netns exec homeb "$PUNCH" client "$SERVER" "$device" || echo "failed")
  echo "$1 / $2: $result"
  [[ "$result" == $3* ]] || bad=1
  kill $p; : > "$OUT/dev"
}
# Without help the routers let nothing in.
ip netns exec homeb timeout 2 bash -c 'echo > /dev/tcp/11.0.0.2/4001' 2>/dev/null && { echo "the routers are open"; bad=1; }
check normal normal "direct"
# A strict router lets in only answers, and always from another port: nobody can aim at it.
# Messages then go through members, calls through a call relay.
check normal strict "no direct"
check strict strict "no direct"
exit $bad
