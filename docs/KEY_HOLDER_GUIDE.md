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

## 4a. The same in the app (easier, less safe)

Settings > Updates > "For key holders" does all of this with buttons (D-069):

1. Each of the nine creates a key there and sends the **public** key to the person who builds
   Flink. The backup file in Downloads has the format of `master.key`: move it to a USB stick.
2. One of you chooses the finished program files and the version ("Prepare update").
3. Send the draft to another key holder in a chat. They press "Review update", get the exact file
   with "Get file", test or rebuild it, sign, and send the draft on. The signatures add up.
4. With five signatures anyone of you presses "Publish". The apps find it, load the file
   from each other, check it, and offer the restart.

**The difference:** the key is then on a computer that is online. Malware there could steal it
once you type its passphrase. One stolen key cannot sign an update, five can. For a project
with many users keep at least five keys on offline devices and use sections 1 to 4.

## 5. Replace the keys now and then

In the app (Settings > Updates > For key holders):

1. Every holder presses the button to renew their key and picks a passphrase. The old key signs
   the new one, so the others can see that it really comes from the same person.
2. The holders send each other the file with the renewals, like an update draft.
3. Five holders sign the change with their **old** keys, and one of them publishes it.

Keys that nobody renewed stay valid. All apps and servers then switch to the new set. Replaced keys can sign nothing any more; only the
newest update from before the change stays valid. Delete old key files and paper copies.

A holder who lost the old key can still take part: the new key is shown as **not confirmed**. Call
that person and compare the key before you sign.

With the offline tool instead: make the new `keys.json` (nine distinct keys, a higher set id) and
`ceremony make-rotation keys.json new_keys.json <created_at> rotation.pb`; five holders of the
current set sign with `ceremony rotate`.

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
