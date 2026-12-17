# Key holder guide

Flink releases are signed by nine master keys held by nine different people. A release
manifest or a master-set rotation is valid only with signatures of at least **five distinct**
of the nine keys (context `flink/v1/manifest`, or `flink/v1/master-rotation` for rotations). A
master key signs nothing else. Each key is a hybrid key: Ed25519 and ML-DSA-65; both parts
must verify.

You are one of the nine. This guide says how to create your key, keep it, and sign.

## 1. The signing device

- Use a computer that is **offline for its whole life**: no network cable, Wi-Fi and
  Bluetooth turned off (removed if you can). It never goes online again after setup.
- Install a fresh operating system from a medium you checked. Disk encryption on.
- Bring files in and out only on a USB stick used for nothing else.
- The `ceremony` tool has no network code. `scripts/check_release_keys.sh` checks that no
  network crate (libp2p, tokio, hyper, reqwest, rustls and others) is in its dependency tree.

## 2. Build the tool from source and compare hashes

Never use a `ceremony` binary someone sends you.

1. On a networked machine, check out the release tag and verify its signature.
2. Fetch the dependencies there: `cargo vendor` and copy the source tree with `vendor/` to
   the USB stick.
3. On the offline device, build with the pinned toolchain (`rust-toolchain.toml`):
   `cargo build --release --offline -p flink-ceremony` (see docs/REPRODUCIBLE_BUILD.md).
4. Compute `sha256sum target/release/ceremony` and compare it with at least two other key
   holders over a channel you trust (a phone call, in person). Do not sign if they differ.

## 3. Create your key (once)

```
ceremony keygen <out dir>
```

- Choose a passphrase of at least 12 characters (longer is better; a sentence of random
  words). It encrypts the secret with Argon2id (64 MiB, 3 passes) and an AEAD.
- The tool writes `master.pub.json` (public, give it to the release manager) and
  `master.key` (secret, encrypted). It never overwrites a file.
- Make **two backups** of `master.key` on two separate media (for example two USB sticks),
  kept in two different places. Write the passphrase on paper and keep it apart from both.
- Never copy `master.key` to a networked machine.

The release manager collects the nine `master.pub.json` files and runs
`ceremony make-set <set id> keys.json <nine files>`. The set must have exactly nine distinct
keys. `keys.json` goes into `master/keys.json` in the repository; every holder checks that
their own public key is in it, character by character.

## 4. Sign a manifest

You receive on the USB stick: `keys.json`, `manifest.pb` (made with
`ceremony make-manifest <manifest.json> manifest.pb`), the `manifest.json` it came from,
and the release artifacts.

1. Rebuild the release artifacts from source yourself (section 2 and
   docs/REPRODUCIBLE_BUILD.md) and compare their SHA-256 with the manifest. **Do not sign
   artifacts you did not rebuild and compare.**
2. Run `ceremony make-manifest` yourself from `manifest.json` with your rebuilt artifacts and
   check that the output equals `manifest.pb` byte for byte (`cmp`).
3. Check the counter is higher than the last manifest you signed, the expiry date is
   reasonable, and the bootstrap nodes and mirrors are the ones announced.
4. `ceremony sign-manifest master.key keys.json manifest.pb <your>.sig` shows the fields and
   asks for confirmation. Type `SIGN` only if everything matches.
5. Give back only the `.sig` file.

The release manager runs `ceremony combine manifest manifest.pb manifest.signed <sigs...>`
and `ceremony verify-manifest keys.json manifest.signed`; anybody can repeat the check.
Five distinct holders are needed; a holder who signs twice is counted once.

## 5. Rotate the master set

When a key is lost, a holder leaves, or keys are old: the release manager makes the new
`keys.json` (nine distinct keys, a higher set id) and
`ceremony make-rotation keys.json new_keys.json <created_at> rotation.pb`. Five holders of
the **current** set sign with `ceremony rotate`. A manifest may also carry the next set in
`next_master_set`; then the manifest signatures authorize it.

## 6. If something goes wrong

- Lost backup: tell the other holders; a rotation replaces your key. Four keys alone can never
  sign.
- Suspected theft of `master.key` and passphrase: tell the others at once and start a
  rotation. One stolen key cannot sign; five are needed.
- Never sign under pressure, in a hurry, or a file you cannot check.

## 7. Test keys

`testdata/master_test_seeds.json` and `testdata/master_test_keys.json` are public test keys.
A release build refuses to compile if `master/keys.json` contains any of them, and
`scripts/verify.sh` checks this. Never use them for anything else.
