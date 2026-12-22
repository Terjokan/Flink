# Threat model

What Flink protects, against whom, and where it does not. Reviewed in M13 against the code;
every gap below has an entry in docs/OPEN_QUESTIONS.md (OQ-n) or a decision in
docs/DECISIONS.md (D-n).

## Assets

| Asset | Where it lives |
| --- | --- |
| Message, file and call content | Only on the two (or group members') devices, encrypted in transit and at rest |
| Account seed and keys | Device store (SQLCipher on desktop, sealed snapshot in IndexedDB in the browser); seed shown once as a recovery code |
| Contact list, groups, history | Device store only |
| Who talks to whom (metadata) | Partly visible to the network, see "Metadata" |
| Release integrity | Nine master keys, 5-of-9 signatures on manifests |

## Adversaries

1. **Network attacker** (passive or active, on any link): sees and changes packets.
2. **Malicious relay, DHT node or mailbox holder**: stores, drops, replays or delays data;
   lies about availability; probes.
3. **Malicious registry operator**: shows different views to different users, hides names.
4. **Malicious contact or stranger**: sends crafted messages, files, names, links, offers.
5. **Future quantum attacker** recording traffic today ("harvest now, decrypt later").
6. **Supply chain attacker**: compromised dependency, build machine or release key.
7. **Device thief** with the locked device.

8. **Takeover**: somebody who runs a large part of the members.
9. **Flooding**: somebody who wants to make members or the network unusable.

Out of scope: an attacker who controls the unlocked device or its OS (malware, keylogger),
a recipient who copies or screenshots content, and physical attacks on running devices.

## Protections and their limits

### Content confidentiality and integrity
- 1:1 and group messages use libsignal (PQXDH with Kyber-1024, Double Ratchet with the
  SPQR post-quantum ratchet, sealed sender, sender keys). Flink writes no cryptography of its
  own (rule 2); it only calls the approved libraries.
- Long-lived signatures are hybrid (Ed25519 and ML-DSA-65; both must verify).
- Every signature, hash for signing and HKDF carries a distinct `flink/v1/...` context.
- Transport encryption (libp2p Noise, WebRTC DTLS) is classical and treated as defence in
  depth only.
- Files: per-file random key, 1 MiB chunks with STREAM (ChaCha20-Poly1305), BLAKE3 per chunk;
  a wrong chunk is detected and fetched from another source.
- Calls: the decoders of video and voice (libvpx, libopus, both C) get data only from an accepted
  contact, after the frame encryption was checked (OQ-066).
- Calls: WebRTC media plus AES-256-GCM frame encryption from the Rust core. Deviation: the
  call secret is random and sent inside the pairwise session instead of being derived from
  libsignal session state (D-054, OQ-034).

### Against malicious network nodes (2)
- Holders need a send token (only its BLAKE3 hash is uploaded) to accept an envelope; fetch
  and delete need a mailbox-key signature; quotas, TTL (14 days), size caps and per-peer rate
  limits bound what one peer can cost.
- Five to nine holders per message (D-088). Each has to prove right after storing that it has the
  envelope; one that cannot does not count. Its claimed online level only decides how many more
  copies are made, never fewer than five while enough members exist. The simulator (docs/SIMULATION_RESULTS.md) measures delivery with 5 %
  and 20 % malicious holders.
- DHT node ids need a proof of work; routing entries per IP range are limited.
- Limit: a holder can delete an envelope after the proof. Claim rate limits key on peer id, not IP range
  (OQ-018).

### Against the registry (3)
- akd proofs are checked by the client; epoch roots are exchanged between peers so a split
  view is detected (M7 test). Chat works without the registry; the first contact through a name
  always shows the safety code.
- Limits: absence of a name is not provable (a registry can hide a name, denial of service
  only); the registry keeps its log in memory (OQ-015); device lists are not in the registry
  yet (OQ-019).

### Against contacts and strangers (4)
- All input is untrusted: protobuf with size, depth and count limits; no unwrap, indexing or
  panic on input paths (lints); every parser has a fuzz target (12 targets).
- Strangers reach only the proof-of-work-gated contact request mailbox, need a token from one of
  our invite links, and the user must accept. Requests can be switched off, old links made
  useless, and people blocked and unblocked (D-071).
- UI: peer strings go into text nodes only; CSP without inline script and with Trusted Types;
  links open only after a confirmation that shows the decoded and raw address, http(s) only.
- Files are saved with sanitised names, never overwritten, never opened automatically;
  risky types get a warning; previews only for PNG, JPEG, WebP and GIF up to 20 MP, checked in
  Rust before the webview sees them.
- Limit: the OS download marker is not set yet (OQ-022).

### Quantum attacker (5)
- Key agreement and ratchet are post-quantum hybrid (PQXDH, SPQR); identity and release
  signatures are hybrid with ML-DSA-65.
- Limit: transport layers and WebRTC DTLS are classical (no confidentiality claim relies on
  them). Call frame secrets travel inside the post-quantum pairwise session.

### Supply chain (6)
- Dependencies are pinned (Cargo.lock), checked with cargo deny, cargo audit and cargo vet,
  and recorded in docs/DEPENDENCIES.md.
- Releases need 5 of 9 distinct master-key signatures; master keys sign only manifests and
  rotations (tested). Rollback and expired manifests are refused; a tampered artifact fails the
  SHA-256 and BLAKE3 check, after the download and again right before it is installed (D-070).
  Whoever passes an update on (server, contact, stranger) can delay it but not change it. Release builds refuse the test master set.
- Keys can be replaced (D-074). Afterwards five stolen old keys can sign nothing new for devices that
  know the change; a device that was off since then can still be fooled until it sees the change.
- An Android update also needs the APK signing key, which one person holds.
- Limits: no production master set exists yet, so no build accepts a manifest (D-055,
  OQ-038). HTTPS mirrors and the PWA service worker are not implemented (OQ-036). Most of the about 700 crates in the desktop tree (Tauri) are exempted
  in cargo vet, not audited (OQ-030). Reproducible builds were compared on the host, not in the
  pinned container (docs/REPRODUCIBLE_BUILD.md).
- The browser version trusts the site that serves it on first load.

### Device thief (7)
- Desktop: the database key is in the OS keychain, optionally also behind an Argon2id
  passphrase (64 MiB, 3 passes); without a keychain, a passphrase alone (D-050).
  Browser: the snapshot is sealed with a passphrase-derived key.
- Limit: without a password, anyone who can log in as the user can open the app.
- App lock (D-066): locking closes the database and removes the keys. The app can lock itself.
- Emergency code (D-066): typed instead of the password, it destroys the key and the data and opens
  an empty account with the same name. Neither the screen, the settings, the key file nor the time
  taken shows whether a code exists or which one was typed.
  Limits: it cannot undo copies of the disk made earlier (with such a copy and the code one can find
  out what the code is), file dates and a fresh account id show that the account is young (OQ-057),
  files saved in Downloads stay, SSDs may keep old blocks (useless without the key), and friends
  still have their side of the chat.

- Notifications (D-081) never contain text, and no name if there is a password. For them a file
  lies next to the locked database: server addresses, mailbox ids, tokens that can only watch,
  and the key that tells whether an envelope rings. A thief can learn from it which servers are used and when
  messages arrive, not from whom or what. Turning notifications off deletes it.
- Screenshots and recordings are blocked on Android and Windows (D-082), not on Linux.

### Reading the memory of the running app
- Messages are sealed a second time in the store; only the open chat is decrypted (D-067). Freed
  memory is overwritten. On Linux other programs of the same user cannot dump the process.
- This raises the effort, it is not a wall: while the app is unlocked its keys are in memory, the web
  view holds the open chat as text, and an administrator, or on Windows any program of the
  same user, can read it (OQ-055). Locking is the protection that holds.

### Takeover (8)
Measured with `flink-sim takeover`, attacks in `crates/flink-node/tests/attacks.rs`.

| Attacker runs | sees both ends of a packet (anonymous mode) | people it ever succeeds with | random messages lost |
| --- | --- | --- | --- |
| 5 % | 0.3 % | 10 % | 0 % |
| 10 % | 1 % | 19 % | 0 % |
| 20 % | 4 % | 36 % | 0 % |
| 33 % | 11 % | 55 % | 0 % |
| 50 % | 25 % | 75 % | 0 % |
| 80 % | 64 % | 96 % | 1.2 % |

- Content stays secret in every case, also at 100 %. Updates need five of nine keys, which has nothing
  to do with the number of members.
- "Both ends" means that a last station sees which mailbox is asked for and a first one sees an
  address, and that both compare times. Neither the name nor the content is in it.
- A single mailbox can be surrounded from five /16 networks (OQ-074).
- Whoever sees all lines at once can compare amounts and times (OQ-073).

### Flooding (9)
- Connections per address and per time are limited before any computing; requests per peer have a
  budget; a busy member sends people on (D-091). One request through onion packets reaches at most 24
  members. A member never connects to an address a stranger names for it (D-089, `is_own`), so the
  network cannot be aimed at third parties.
- Limit: a very large flood fills the line itself; then only the other members help, which hold the
  same envelopes.

## Metadata

Visible to the network and not hidden by Flink v1:
- Relays and holders see when a mailbox is written to and fetched, and the size bucket
  (256 B, 1 KiB, 4 KiB, 16 KiB, 64 KiB). Timestamps they see are rounded to the hour.
- While Flink watches for messages in the background, holders see that an address is connected
  for as long as it is. The network key is new at each start and does not name the account, but the
  mailbox id is the same.
- Contacts on direct connections see each other's IP address, and presence records in the DHT say
  at which addresses a network key is online (not whose it is). With "hide my IP" (D-090) there are
  no direct connections and no published addresses: messages go through members, calls through
  a relay (D-083); without a reachable relay the call does not start. The relay sees both IP
  addresses, the duration and the amount of data (OQ-067), never the content.
- Invite links can name servers (D-060). Accepting such an invite tells those servers the IP
  address; the invite screen lists them first. Whoever gets an invite learns the addresses in it,
  which can include the inviter's own address when they host.
- Members that take or hand out an envelope see the IP address on the other end, not who it is and
  not what it says. In anonymous mode (D-093) they see only another member. Then nobody who takes
  part in the packet knows both address and mailbox. Calls are an exception: the relay sees both
  addresses.
- Helping (D-088) opens TCP and UDP ports on the computer and at the router (D-089) and is on by
  default on computers. The address is then known as one of a member.
- Relays that introduce two devices (D-087) see both addresses and the time.
- The DHT reveals that a node looks up a mailbox id or a manifest.
- Sealed sender v1 in libsignal is classical: a future quantum attacker who recorded traffic
  could learn who sent to whom, not the content (OQ-006).
- Message and file sizes beyond the bucket, and the first-contact envelope (about 16 KiB,
  OQ-014), are recognisable.

## Not tested

- No external audit. No test on real Windows or macOS. Calls were tested only with made-up
  cameras and voices (OQ-065). Browser networking does not exist (OQ-027).
- Performance and resilience were measured on one machine and in the simulator only.
