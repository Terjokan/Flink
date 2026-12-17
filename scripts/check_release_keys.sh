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
