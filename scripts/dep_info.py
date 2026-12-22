#!/usr/bin/env python3
"""Prints vetting facts for crates from crates.io: version, licence, repository, owners, release date.
Usage: scripts/dep_info.py name=version [...]. Output is a markdown table row per crate."""
import json, sys, urllib.request

def get(url):
    req = urllib.request.Request(url, headers={"User-Agent": "dependency-vetting-script"})
    with urllib.request.urlopen(req, timeout=30) as r:
        return json.load(r)

for arg in sys.argv[1:]:
    name, _, ver = arg.partition("=")
    crate = get(f"https://crates.io/api/v1/crates/{name}")
    v = get(f"https://crates.io/api/v1/crates/{name}/{ver}")["version"]
    owners = get(f"https://crates.io/api/v1/crates/{name}/owners")["users"]
    who = ", ".join(o["login"] for o in owners)
    print(f"| {name} | ={ver} | {v['license']} | {crate['crate'].get('repository')} | {who} | {v['created_at'][:10]} |")
