#!/usr/bin/env bash
# Fails if the production master key set equals the test master set (spec section 6, "Test keys").
# The same rule is enforced at compile time in flink-update for release builds.
set -eu
cd "$(dirname "$0")/.."
prod=master/keys.json
test_set=testdata/master_test_keys.json
[ -f "$prod" ] || { echo "missing $prod"; exit 1; }
if [ ! -f "$test_set" ]; then echo "no test set yet"; exit 0; fi
# Compare the key material only, ignoring formatting.
extract() { grep -oE '"(ed25519|ml_dsa_65)"[[:space:]]*:[[:space:]]*"[0-9a-f]+"' "$1" | sed 's/[[:space:]]//g' | sort; }
prod_keys=$(extract "$prod")
test_keys=$(extract "$test_set")
if [ -n "$test_keys" ] && [ "$prod_keys" = "$test_keys" ]; then
    echo "master/keys.json equals the test master set: refusing"
    exit 1
fi
# Any single test key appearing in the production set is also refused.
for k in $test_keys; do
    if printf '%s\n' "$prod_keys" | grep -qxF "$k"; then
        echo "master/keys.json contains a test key: refusing"
        exit 1
    fi
done
echo "production master set does not contain test keys"


# The compile-time rule (crates/flink-update/build.rs): a release build with the test set
# pinned must fail, and the normal release build must not.
relcheck=$(mktemp)
if FLINK_MASTER_KEYS_FILE="$PWD/$test_set" cargo check --release --locked -q -p flink-update > "$relcheck" 2>&1; then
    rm -f "$relcheck"
    echo "a release build with the test master set compiled: refusing"
    exit 1
fi
if ! grep -q "release build refused" "$relcheck"; then
    cat "$relcheck"; rm -f "$relcheck"
    echo "the release build failed for another reason"
    exit 1
fi
rm -f "$relcheck"
cargo check --release --locked -q -p flink-update || { echo "the release build with the production set failed"; exit 1; }
echo "release build refuses the test master set"

# The ceremony tool is offline: no networking crate may be in its dependency tree.
if cargo tree --locked -p flink-ceremony -e normal --prefix none 2>/dev/null | grep -Eiq '^(libp2p|tokio|mio|hyper|reqwest|ureq|socket2|async-std|quinn|rustls) '; then
    echo "tools/ceremony depends on networking code: refusing"
    exit 1
fi
echo "ceremony tool has no networking code in its dependency tree"
