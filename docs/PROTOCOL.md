# PROTOCOL

Wire format and message flows of Flink protocol version 1, as implemented in this repository.
Where the code and the specification differ, or where something is missing, this document says
so and names the entry in `docs/OPEN_QUESTIONS.md` (OQ-) or `docs/DECISIONS.md` (D-).

## 1. Encoding rules

- All wire and storage messages are protobuf (proto3, package `flink.v1`), defined in
  `crates/flink-types/proto/*.proto` and generated with prost. No `map` fields, no recursion.
- Every decode of untrusted bytes goes through one of two functions (`flink-types/src/codec.rs`):
  - `decode_limited`: checks the byte length against the type's `MAX_ENCODED` before decoding,
    decodes, then runs the type's `Validate` impl (exact key and hash lengths, string and list
    limits).
  - `decode_canonical`: `decode_limited`, then re-encodes and refuses the input if it is not
    byte-identical (unknown fields, defaults written out, wrong order, long varints). Used for
    every body that is signed.
- Limits live in `flink-types/src/limits.rs`. The most important ones:

| Constant | Value | Applies to |
|---|---|---|
| `MAX_FRAME` | 65 536 | padded envelope frame, direct delivery, mailbox put |
| `MAX_SIGNED_BODY` / `MAX_SIGNED_OBJECT` | 60 KiB / 64 KiB | `SignedObject` body / whole object |
| `MAX_CHAT_CONTENT` | 60 KiB | decrypted `ChatContent` |
| `MAX_TEXT` | 16 KiB | `Text.body`, `GroupText.body` |
| `MAX_INVITE` | 2 900 | encoded `Invite` |
| `MAX_DISPLAY_NAME` | 64 | invite display name |
| `MAX_FETCH_ENVELOPES` | 64 | envelopes per mailbox fetch |
| `MAX_DELETE_IDS`, `MAX_TOKEN_UPDATES` | 256 | mailbox delete / token lists |
| `MAX_ACCOUNT_DEVICES` | 5 | devices per account (`DeviceList`) |
| `MAX_GROUP_MEMBERS` / `MAX_GROUP_DEVICES` | 256 / 400 | `GroupState` |
| `MAX_CALL_PARTICIPANTS` | 6 | `CallSignal.participants` |
| `MAX_CHUNKS` / `MAX_CHUNK_CIPHERTEXT` | 2 048 / 1 MiB + 16 | file blobs |
| `MAX_FILE_SIZE` | 2 GiB | `BlobCreate.size` |
| `MAX_PROOF` | 512 KiB | akd lookup and append-only proofs |
| `MAX_MANIFEST` | 256 KiB | release `Manifest` |
| `NAME_MIN` / `NAME_MAX` | 3 / 32 | registry names |

- Fixed lengths checked by `Validate`: Ed25519 key 32, Ed25519 signature 64, ML-DSA-65 key
  1 952, ML-DSA-65 signature 3 309, hashes and ids 32, device id 16, message id and call id 16,
  libsignal identity key 33, Kyber-1024 public key and ciphertext 1 569, X25519 public key 33.

## 2. Versions

- `PROTOCOL_VERSION = 1` (`flink-types/src/protocol_version.rs`). It is carried in every
  `Envelope`, every `SignedObject`, every `Invite` and in the libp2p protocol id.
- `VersionPolicy::accepts`: version 0 and versions above N are refused; N and N-1 are always
  accepted; anything older only while a signed manifest's `min_protocol_version` allows it and
  before its `grace_deadline`. The manifest fields are carried but the clients do not feed them
  into the policy yet (OQ-036 item 5), so in practice only N and N-1 are accepted.
- `negotiate` picks the highest version both sides accept. The result is bound into the signed
  handshake transcript (section 4).

## 3. Signed objects and type tags

`SignedObject { type_tag=1, protocol_version=2, not_after=3, epoch=4, body=5, signature=6 }`.
The signature covers the canonical encoding of
`SignedPayload { context, type_tag, protocol_version, not_after, epoch, body }`, where `context`
is fixed by the type tag (`flink-crypto/src/signed_object.rs`). A hybrid signature is Ed25519
over `len(context) || context || message` plus ML-DSA-65 with the context as its FIPS 204
context parameter (D-018). Both halves are always checked (D-019).

`verify_object` checks, in this order: type tag, version policy, both signatures, then
`not_after` (0 = no expiry). Only then may the body be parsed, with `decode_canonical`.

| Tag | Type | Signed by |
|---|---|---|
| 1 | `DeviceCertificate` | account key |
| 2 | `DeviceRevocation` | account key (message defined; no code creates one, revocation uses `DeviceList`) |
| 3 | `MailboxAuth` | mailbox owner key |
| 4 | `NameClaim` | account key |
| 5 | `GroupState` | admin account key |
| 6 | `EpochRoot` | registry key |
| 7 | `PrekeyBundle` | device key |
| 8 | `Handshake` | tag defined; the handshake itself is signed with the libp2p key (section 4) |
| 9 | `WitnessEpochRoot` | witness key |
| 10 | `DeviceList` | account key |

Release manifests are not `SignedObject`s; see section 17.

## 4. Transport (libp2p)

Defined in `crates/flink-net`.

- Transports: TCP and QUIC, DNS, WebSocket, relay client; Noise and Yamux. Behaviours:
  connection limits (512 established, 4 per peer, 64 pending each way), identify, ping, Kademlia,
  relay client, relay server (relay nodes only), DCUtR, AutoNAT, and one request-response
  protocol.
- Protocol strings found in the code:

| String | Use |
|---|---|
| `/flink/1/rpc` | all Flink requests (`protocol_id(ProtocolKind::Rpc, v)`; N and N-1 are offered) |
| `/flink/kad/1` | Kademlia |
| `/flink/id/1` | identify protocol version string |

  `ProtocolKind` also names `direct`, `mailbox`, `registry`, `handshake` and `manifest`, and the
  comments in `net.proto` still mention `/flink/<v>/handshake` and `/flink/<v>/direct`. Those ids
  are not registered with libp2p: D-024 replaced them with the single `rpc` protocol.
- RPC frame (`frame_codec.rs`): 1 byte kind, 4 byte big-endian length, payload. The length is
  checked against a per-kind limit before the payload is read.

| Kind | Byte | Max request | Max response | Served by |
|---|---|---|---|---|
| Handshake | 1 | 512 | 512 | every node |
| Direct | 2 | 64 KiB + 1 KiB | 64 | clients |
| Mailbox | 3 | 64 KiB + 1 KiB | 64 x 64 KiB + 4 KiB | full nodes |
| Registry | 4 | 64 KiB + 1 KiB | 1 MiB | registry nodes |
| Manifest | 5 | 64 KiB + 1 KiB | 1 MiB | nobody (manifests use the DHT, section 17) |
| Onion | 7 | 72 KiB | 72 KiB | packets over several members (section 18); empty: ask for the key |
| Blob | 6 | 1 MiB + 16 + 1 KiB | 1 MiB + 16 + 128 KiB | blob relays; clients answer `get`/`index` only |

- Handshake (`handshake.rs`, D-024): the initiator sends `HandshakeHello { offered_versions,
  nonce (32), pow_nonce }`. `pow_nonce` proves the node-id proof of work: BLAKE3 (context
  `flink/v1/node-pow`) over `peer id || nonce` must start with 16 zero bits
  (`NetConfig::DEFAULT_POW_BITS`). The responder checks it, picks the highest common version and
  answers `HandshakeReply { offered_versions, chosen_version, nonce, pow_nonce, signature }`. The
  signature is the responder's libp2p (Ed25519) key over `"flink/v1/handshake" || 0x00 ||
  HandshakeTranscript` (both peer ids, both offers, chosen version, both nonces). The initiator
  checks the signature, the responder's proof of work and that `chosen_version` is what it would
  pick itself, so a removed version is detected.
- Any other request is answered only after a handshake, and only on the negotiated version. A
  per-peer rate limit applies (burst 50, 20 requests/s). Request timeout is 20 s.
- Kademlia: routing-table inserts are manual. A peer is added only after the handshake, only if
  its identify info lists `/flink/kad/1`, and only if the IP range limiter admits it (at most 4
  per /24 IPv4 or /48 IPv6). Clients run Kademlia in client mode (D-034).
- DHT records used by Flink (all values are untrusted and checked by the reader):

| Key | Value | Writer |
|---|---|---|
| BLAKE3(`flink/v1/prekey-record-key`, account id \|\| device id) | `PublishedPrekeys` | each device |
| `flink/v1/presence/` + peer id bytes | `PresenceRecord` (addrs, expires = now + 1 h) | each device |
| `flink/v1/manifest` | `MasterSigned` | `flink-server --publish-manifest` |
| `flink/v1/registry-root/` + epoch (u64 BE) | `SignedEpochRoot` | clients (helper in flink-core, only used in tests) |

## 5. Envelopes and padding

```
Envelope { protocol_version=1, mailbox_id=2 (32), expires_hour=3, send_token=4 (32),
           sealed=5, pow_nonce=6 (<=16, contact-request mailboxes only), hint=7 (24) }
```

- `expires_hour` is hours since the Unix epoch, rounded up; senders use now + 14 days.
- The encoded envelope is padded into a bucket (`envelope_frame.rs`): 4 byte big-endian length,
  data, zeros. Buckets: **256, 1 024, 4 096, 16 384, 65 536** bytes. `unpad_frame` refuses frames
  that are not exactly one bucket long or whose padding is not all zero.
- `sealed` is libsignal sealed sender v1 (D-015). The first byte must be exactly `0x11` (D-016).
  Inside is `SealedContent`: either the full sender `SignedObject(DeviceCertificate)` plus the
  sender's account key (fields 1 and 5), or only `sender_device_ref` = BLAKE3
  (`flink/v1/device-certificate-ref`) of the stored certificate (field 6, D-030); then the libsignal
  message type, the libsignal message and an optional 32-byte group id. The recipient checks that
  the certificate names the identity key libsignal authenticated in the outer layer.
- The full certificate is sent until the contact has given us a mailbox (`contact_heard_from`),
  then only the reference. A short text then fits a 1 KiB bucket; a first contact envelope needs
  the 16 KiB bucket (OQ-014, D-029).
- Envelope id (used for delete and dedup) = BLAKE3(`flink/v1/envelope-id`, padded frame).

## 6. Chat content

The decrypted libsignal plaintext is `ChatContent { message_id (16), sent_at, body, group_id }`
(`chat.proto`). Body variants and who may send them (`messenger_receive.rs`):

| Field | Variant | Accepted from |
|---|---|---|
| 3 | `Text` | accepted contact, 1:1 only |
| 4 | `FileManifest` | accepted contact |
| 5 | `GroupUpdate` | contact, own device, group peer (section 12) |
| 6 | sender key distribution (<= 4 096 bytes) | contact, own device, group peer; needs `group_id` |
| 7 | `CallSignal` | accepted contact, 1:1 only |
| 8 | `MailboxUpdate` | contact |
| 9 | `Receipt` | contact or group peer, for a message this device sent (D-080) |
| 10 | `ContactAccept` | stranger, only through the contact-request mailbox |
| 12 | `DeviceListUpdate` | accepted contact or own device |
| 13 | `SentTranscript` | own device |
| 14 | `GroupText` | only inside a sender-key message |

A blocked contact's envelopes are dropped. Anything else from an accepted contact is passed to
the app as `ChatEvent::Other`; anything else from others is refused.

## 7. Domain-separation contexts

`flink-crypto/src/context.rs` defines 59 strings, each for one purpose (D-058). A unit test checks that all are unique,
start with `flink/v1/` and are at most 64 bytes. BLAKE3 hashes use derive-key mode with the context.

| Context | Used for |
|---|---|
| `flink/v1/account-ed25519-seed`, `flink/v1/account-ml-dsa-65-seed` | account key halves from the account seed |
| `flink/v1/device-ed25519-seed`, `flink/v1/device-ml-dsa-65-seed` | device key halves |
| `flink/v1/mailbox-owner-ed25519-seed`, `flink/v1/mailbox-owner-ml-dsa-65-seed` | mailbox owner key from its auth seed |
| `flink/v1/registry-ed25519-seed`, `flink/v1/registry-ml-dsa-65-seed` | registry signing key |
| `flink/v1/registry-vrf-seed` | registry akd VRF key (D-035) |
| `flink/v1/witness-ed25519-seed`, `flink/v1/witness-ml-dsa-65-seed` | witness key |
| `flink/v1/master-ed25519-seed`, `flink/v1/master-ml-dsa-65-seed` | release master key |
| `flink/v1/account-id` | account id = BLAKE3 of the canonical `HybridPublicKey` |
| `flink/v1/safety-code` | 60-digit safety code (D-021) |
| `flink/v1/recovery-checksum` | 2-byte recovery code checksum (D-021) |
| `flink/v1/device-certificate` | signature tag 1 |
| `flink/v1/device-certificate-ref` | certificate reference hash in sealed sender |
| `flink/v1/device-revocation` | signature tag 2 |
| `flink/v1/mailbox-auth` | signature tag 3 |
| `flink/v1/name-claim` | signature tag 4 |
| `flink/v1/group-state` | signature tag 5 |
| `flink/v1/group-state-ref` | previous-state hash |
| `flink/v1/epoch-root` | signature tag 6 |
| `flink/v1/prekey-bundle` | signature tag 7 |
| `flink/v1/prekey-record-key` | DHT key of a device's prekeys |
| `flink/v1/handshake` | handshake transcript prefix (tag 8) |
| `flink/v1/witness-epoch-root` | signature tag 9 |
| `flink/v1/device-list` | signature tag 10 |
| `flink/v1/manifest`, `flink/v1/master-rotation` | master signatures over manifests and rotations |
| `flink/v1/mailbox-id` | mailbox id = BLAKE3(mailbox secret) |
| `flink/v1/send-token-hash` | token hashes stored at holders |
| `flink/v1/envelope-id` | envelope id |
| `flink/v1/mailbox-watch` | token that may only watch a mailbox (D-081) |
| `flink/v1/hint-key`, `flink/v1/hint` | whether an envelope rings, for the recipient only (D-080) |
| `flink/v1/storage-proof` | storage probe answer |
| `flink/v1/contact-send-token` | HKDF: per-contact send token (D-040) |
| `flink/v1/group-send-token` | HKDF: per-device group token (D-042) |
| `flink/v1/group-distribution-id` | sender-key distribution id per group epoch |
| `flink/v1/device-link-match-code`, `flink/v1/device-link-key` | device linking (D-039) |
| `flink/v1/file-chunk` | file STREAM associated data (D-043) |
| `flink/v1/chunk-hash`, `flink/v1/blob-id` | chunk hash, blob id |
| `flink/v1/call-frame-key` | HKDF: call frame keys (D-054) |
| `flink/v1/relay-ticket` | password of a ticket for the call relay (D-083) |
| `flink/v1/node-pow`, `flink/v1/mailbox-pow`, `flink/v1/name-pow`, `flink/v1/blob-pow` | proofs of work (mailbox creation, node id, name claim, blob) |
| `flink/v1/contact-request-pow`, `flink/v1/contact-request-digest` | contact-request proof of work, and the digest of `sealed` it covers |
| `flink/v1/history-key` | local only: second seal of stored messages (D-067) |
| `flink/v1/update-file-key` | key of an update file, from its SHA-256 (D-070) |
| `flink/v1/storage-key`, `flink/v1/storage-record` | reserved, not used |

Other fixed strings outside this table: the akd domain label `flink/v1/registry-akd`, the DHT
keys in section 4, the invite prefix `flink:invite/`, and the snapshot and key-file magics
`FLKB1`, `FLKK1`, `FLKK2`, `FLKM1`.

Proof of work (`proof_of_work.rs`): BLAKE3(context) over `subject || nonce` must start with
`bits` zero bits; the solver uses an 8-byte counter.

## 8. Flow: adding a contact by invite link

1. The inviter calls `create_invite`: a fresh random 32-byte invite token (its hash is stored
   locally under `invite:`), and an `Invite { protocol_version, account_key, contact_mailbox_id,
   prekey_bundle_ref, display_name, send_token }`. Field 3 is reserved (certificates do not fit).
2. Link = `flink:invite/` + base32 (RFC 4648, no padding) of the canonical `Invite`, optionally
   followed by `.` and the base32 of up to 4 server multiaddrs, one per line (unsigned hints, D-060). The QR code
   carries the link in upper case, error correction L (D-053). Links are about 3.4 KB (OQ-012);
   scanning with a camera is not implemented (OQ-029).
3. The scanner parses the link (prefix in any case, body at most 5 000 characters,
   `decode_limited`), fetches `PublishedPrekeys` from the DHT at `prekey_bundle_ref`, and runs
   `start_contact`: refuses its own account, verifies the device certificate with the invite's
   account key, then the prekey bundle with the device key (libsignal also checks its own prekey
   signatures). The bundle has no one-time prekey (D-041). PQXDH runs in libsignal
   (Kyber-1024, D-014, OQ-005).
4. The scanner derives its send token for the inviter (HKDF(token seed,
   `flink/v1/contact-send-token`, inviter account id)), stores the contact as `REQUESTED`, and
   sends one `ContactAccept { invite (its own new invite), mailbox: MailboxUpdate }` (D-031). The
   envelope goes to the inviter's contact-request mailbox with the invite token, a 14-day expiry
   and a 20-bit proof of work. It always goes through the mailbox, never direct. Then the
   scanner uploads its token hashes to its own holders.

## 9. Flow: contact requests

1. The inviter fetches its contact-request mailbox (section 11). Holders of that mailbox accept
   puts without a token, but only with the proof of work over `mailbox_id ||
   BLAKE3(contact-request-digest, sealed)` with `contact-request-pow` (20 bits), at most 20 per mailbox per hour and at most 16 KiB
   per frame (`CONTACT_MAX_ENVELOPE`, D-029).
2. Unsealing gives a full certificate from an unknown account: origin "stranger". Only a
   `ContactAccept` is accepted from a stranger, only via the contact-request mailbox, and only
   if the invite inside names the same account key. The contact is stored as `PENDING`, with the
   sender device's mailbox secret and token. The app gets `ContactRequest` with the display name,
   the safety code and whether the token matches one of our invites.
3. The person accepts (`accept_contact`, only from `PENDING`): a token is derived for them, the
   contact becomes `ACCEPTED`, and a `MailboxUpdate` goes to their devices over the pairwise
   session. The person can also block (`BLOCKED`).
4. The requester receives the `MailboxUpdate` from a `REQUESTED` contact, stores the mailbox
   secret and token, moves to `ACCEPTED` and reports `ContactReady`.

`MailboxUpdate.valid_until` is set to now + 30 days. I found no code that rotates mailbox secrets
or tokens after that time.

## 10. Flow: direct delivery

1. `deliver` tries direct delivery first if the envelope is not a contact request and the target
   device certificate has a `peer_id`.
2. `try_connect`: handshake on an existing connection, or read the `PresenceRecord` at
   `flink/v1/presence/<peer id>`, refuse it if expired, dial its direct addresses (at most 16 entries) at once, then its relay
   addresses followed by hole punching (D-087), and handshake.
   The record is unsigned; the Noise handshake proves the peer id (D-033). Devices publish
   confirmed outside addresses, those in the own network and their places at relays, again whenever
   these change; none at all with "hide my IP" (D-090).
3. Request kind Direct with `DirectDelivery { frame }`. The receiver answers `DirectAck { status
   }`: 0 when the frame was queued for processing (queue of 256), 1 when refused (D-034).
4. Anything but status 0 makes the sender fall back to the mailbox holders.

## 11. Flow: mailbox delivery

Every device has a mailbox and a contact-request mailbox (`MailboxOwner`): a random 32-byte
secret, `mailbox_id` = BLAKE3(`flink/v1/mailbox-id`, secret), and a separate hybrid owner key
derived from an auth seed that never leaves the device.

The 20 members closest to the mailbox id (`neighbours`) are asked; up to 9 of them hold it. A
sender puts the envelope to five at a time, checks each with a `StorageProbe`, and stops at 5 or
more proven copies that are online with 99.9 % by their levels (`copies_suffice`), or at 9 (D-088). A sender that reaches no holder keeps the envelope and tries again until
`expires_hour` (D-068). Owners repeat create and token upload every 30 minutes. Holders do not replicate to each other: the `replicate`
request is handled like `put`, but no code sends it.

- **Create**: `MailboxCreate { mailbox_id, owner_key, quota_bytes (0 = 4 MiB default),
  pow_nonce, contact_request }`, proof of work 18 bits over the mailbox id. First come, first
  served; status 3 (exists) is treated as success by the owner.
- **Send tokens**: a sender puts the 32-byte bearer token it got from the recipient into the
  envelope. The owner uploads only BLAKE3(`flink/v1/send-token-hash`, token) with a signed
  `MailboxTokens { add, remove }`. A token hash is valid for 30 days + 14 days after upload.
- **Put**: holder checks bucket padding, `Envelope` limits, version policy, that the mailbox
  exists, `now_hour <= expires_hour <= now_hour + 336`, then the token hash (or, for
  contact-request mailboxes, the proof of work and hourly limit), then mailbox and node quotas.
  A duplicate frame is accepted without storing it twice.
- **Fetch / delete / tokens** use `MailboxAuthRequest { mailbox_id, auth: SignedObject(MailboxAuth)
  }`. The holder verifies the signature with the stored owner key before parsing, then requires
  the same mailbox id, its own peer id in `holder_peer_id`, `issued_at` within 300 s of its
  clock, and a nonce of at least 16 bytes not seen before. Clients sign with `not_after` = now
  + 300 and fetch 64 envelopes per request.
- The client fetches from every holder, removes duplicates by envelope id, processes frames in
  two passes (a group message whose sender key has not arrived yet returns `NotYet` and stays at
  the holder), then deletes the processed ids, including frames that failed for good, at every
  holder.
- Full nodes expire envelopes and token hashes once an hour.

Mailbox status codes (`MailboxError::status`): 0 ok, 1 malformed, 2 unknown mailbox, 3 exists,
4 bad token, 5 bad TTL, 6 mailbox quota, 7 node quota, 8 too large, 9 unauthorised, 10 replay,
11 proof of work, 12 rate limited, 13 version, 14 bad hash, 15 storage error.

`StorageProbe` / `StorageProbeReply` (BLAKE3 derive-key with `flink/v1/storage-proof` over
`challenge || frame`, plus availability level 0..3; the `mailbox.proto` comment says "keyed with
the challenge", which is not what the code does) are answered by holders. The level comes from the
online hours over the week, kept in the file `online-times`.

**Watch** (D-081): `MailboxWatch { mailbox_id, token, seen }` waits for new envelopes. The holder
compares the hash of the token with the one the owner registered, answers at once with the hints
(at most `MAX_HINTS`) of waiting envelopes that are not in `seen`, otherwise when one arrives or
with an empty list after 240 s. The token permits no fetching and no deleting. A hint is 8 random
bytes and a 16-byte MAC over them under the hint key if the message should ring, else 24 random
bytes; the key comes from the mailbox secret, which contacts and the owner have but holders do not.

## 12. Flow: groups

- `GroupState { group_id, epoch, title, members, previous_state_hash, group_secret }`, signed by
  an admin's account key as `SignedObject` tag 5 with `epoch` = state epoch. Members list account
  ids, an admin flag and per-device `{ device_id, certificate_ref, mailbox_secret }` (D-042).
- **Create**: epoch 0, the creator is admin, members are accepted contacts. The state goes to
  own devices and to contacts over the pairwise sessions.
- **Member change** (`add_group_member`, `remove_group_member`, admin only): epoch + 1,
  `previous_state_hash` = BLAKE3(`flink/v1/group-state-ref`, previous state body), new random group
  secret. Non-contact members are reached through the previous epoch's group mailbox access.
- **Receiving a state**: signature and `obj.epoch == state.epoch` first. An existing group needs
  exactly epoch + 1, the right previous hash and a signer who was admin in the previous state;
  older epochs are ignored. A new group is accepted only from an accepted contact (or own
  device) who is admin in it.
- **Mailbox access**: each member device registers the token HKDF(group secret,
  `flink/v1/group-send-token`, device id) for the current epoch and drops the old one.
- **Messages**: sender keys use the distribution id BLAKE3(`flink/v1/group-distribution-id`,
  group id || epoch). The sender first sends its sender-key distribution message pairwise to
  each member device that does not have it, then one sender-key ciphertext of
  `GroupText { body, epoch }` sealed per device. Receivers accept only the current epoch's
  distribution id and only devices listed in the current state.
- Linked devices cannot administer groups (OQ-020). The UI can create groups and send group
  text; adding and removing members exists in the core but has no UI command.

## 13. Flow: device linking and revocation

Linking (`flink-crypto/src/device_link.rs`, `flink-chat/src/messenger_devices.rs`, D-039, D-040):

1. The new device shows `DeviceLinkOffer { x25519_public, kyber_public }`.
2. The existing device (it must hold the account seed) answers `DeviceLinkAnswer {
   x25519_public, kyber_ciphertext }`. Both run HKDF over the X25519 and Kyber-1024 shared
   secrets with the offer and answer as transcript: a 6-digit match code and a link key
   (XChaCha20-Poly1305 box).
3. After the person confirms the code on both devices, the new device sends `DeviceLinkRequest {
   certificate (unsigned, no account key), mailbox_secret, token_seed }` sealed with the link key.
4. The existing device signs the certificate, adds it to a new `DeviceList` (version + 1, at
   most 5 devices, signed with tag 10, `epoch` = version) and returns a sealed
   `DeviceLinkBundle` (account public key, certificate, display name, contacts, own devices).
   The seed is never sent. Each accepted contact and each sibling device gets a
   `DeviceListUpdate { list, delivery }` with the new device's mailbox and its derived token.

The code does not define how these four messages travel between the two devices, and the UI
command list (`core_api.ts`) has no linking or revocation command; both exist in flink-chat and
its tests only.

Revocation (`revoke_device`): a new `DeviceList` without the device and with its id in
`revoked_device_ids`, sent to accepted contacts and remaining own devices. Receivers verify the
list and every certificate with the account key, ignore versions not above the stored one, and
mark unlisted devices revoked, so their envelopes are refused. A device that finds itself
unlisted reports `ThisDeviceRevoked`. Publishing the device list in the registry is
UNIMPLEMENTED (OQ-019); token rotation after revocation is open (OQ-021).

## 14. Flow: registry name claim and lookup

Crate `flink-registry`, on akd (D-035, D-036, D-037).

- **Name rules**: 3 to 32 characters of `a-z`, `0-9`, `_`, starting with a letter.
- **Claim**: the account signs `NameClaim { name, account_key, claimed_at, pow_nonce }` (tag 4).
  Proof of work 22 bits over name, account id and claim time (`flink/v1/name-pow`). It is sent
  as `RegistryRequest.claim = ClaimRequest { account_key, claim }`.
- **Server checks** (`submit_claim`): 3 claims per source per hour (the source is the peer id,
  not yet the IP range, OQ-018), at most 10 000 pending, signature before parsing, name rules,
  key binding, proof of work, claim time within 10 minutes, one name per account, rename at most
  every 30 days, name not owned by another account. A renamed-away name becomes a tombstone
  entry (no claim) reserved for 30 days.
- **Epochs**: pending claims are published as one akd epoch with each entry's `activates_at` =
  publication + 24 h. No pending claims, no epoch. `EPOCH_SECS` is 15 minutes; the registry node
  takes the interval as a parameter. The root is `SignedObject(EpochRoot { epoch, root_hash,
  published_at })` tag 6; witnesses co-sign the same body with tag 9 after checking an
  append-only audit. Witness co-signing runs out of band.
- **Lookup check** (`RegistryClient::verify_lookup`): registry signature and at least
  `witness_threshold` distinct pinned witnesses on the root; the root must match the trusted one
  for that epoch or be linked by an append-only audit (otherwise `NeedAudit`); a different root
  for a known epoch is a split view. Then akd `lookup_verify` with the pinned VRF key, then the
  `RegistryEntry`: an empty claim means released; otherwise the claim signature with the entry's
  account key, the name, and `activates_at` no earlier than claim time + 24 h and epoch
  publication + 24 h. Before `activates_at` the name is `Pending`, never used.
- **Gossip**: clients can share the root they accepted under `flink/v1/registry-root/<epoch>`
  and compare.
- **Not wired in**: the desktop, the browser and the UI have no claim or lookup command, and the
  `flink-node` binary has no registry flag (`start_registry_node` is a library function used by
  tests). The akd directory is in memory only; a restart loses it (OQ-015). The manifest has no
  ceremony fields yet for the registry and witness keys (OQ-036 item 4). Absence of a name is
  not provable (OQ-018).

## 15. Flow: file sharing and fetching

Files never travel in envelopes; only a `FileManifest` does (D-043 .. D-046).

1. **Encrypt**: random 32-byte file key, 1 MiB chunks, ChaCha20-Poly1305 STREAM (`StreamBE32`)
   with a zero 7-byte nonce prefix, AAD binding `flink/v1/file-chunk` and the chunk count.
   Chunk hash = BLAKE3(`flink/v1/chunk-hash`, ciphertext); blob id = BLAKE3(`flink/v1/blob-id`,
   concatenated chunk hashes).
2. **Store**: the sender keeps the blob in its local blob store (expiry 14 days) and uploads it
   to relays chosen among the peers closest to the blob id: `BlobCreate { blob_id, chunk_hashes,
   size, expires_hour, pow_nonce }` (18-bit proof of work over the blob id), then one `BlobPut {
   blob_id, index, data }` per chunk. A relay checks quota, expiry (at most 14 days) and each
   chunk's hash. The core default is 3 relays; the desktop uses 2.
3. **Offer**: `FileManifest { name, size, mime, key, chunk_size, holders, blob_id }` with an
   empty `chunk_hashes` list (D-045). `holders` are the sender's peer id and the relays that took
   every chunk.
4. **Fetch**: the recipient asks a source for `index` and accepts the list only if it hashes to
   the blob id and matches the size. Each chunk comes from `BlobGet { blob_id, index }`, is
   checked against its hash before decryption, and a source that sends a bad chunk is not asked
   again. Progress is kept in `<blob id>.part` and `.state` for resume. The file is moved to a
   new name with a hard link, never replacing an existing file.
5. Clients answer only `get` and `index` from their own store (D-044). The opt-in recipient
   swarm (`share_downloads`) is off by default (D-046).

Known gaps: blob holders do not reload their index after a restart, and downloads fetch one
chunk at a time (OQ-023); the UI passes files over IPC as base64, up to 100 MiB (OQ-026); the OS
download marker is a placeholder (OQ-022); saved paths are forgotten on restart (OQ-031).

## 16. Flow: call signalling and frame keys

- Signalling is `ChatContent.call = CallSignal { call_id (16), kind (offer_sdp, answer_sdp,
  ice_candidate, hangup, rekey, media), key_generation, relay_only, frame_secret, sender_index,
  participants }`, sent over the pairwise session to an accepted contact, direct when possible.
  Limits: SDP 16 KiB, ICE candidate 1 KiB, at most 6 participants.
- **Frame keys (deviation, D-054 / OQ-034)**: the spec asks for a key derived from the pairwise
  session; libsignal does not expose it. Instead each sender makes a random 32-byte frame secret
  per generation and sends it in its offer, answer or rekey message (empty in ICE and hangup).
  Frame key = HKDF(secret, `flink/v1/call-frame-key`, call id || sender index (u32 BE) ||
  generation (u32 BE)).
- `FrameCipher`: AES-256-GCM. Frame layout: generation (u32 BE), counter (u64 BE), ciphertext and
  tag. Nonce = sender index || counter. Replay window 4 096. The clear prefix (Opus TOC byte,
  VP8 header of 10 bytes for key frames and 3 for delta frames) is authenticated as AAD.
  Receivers keep 2 generations per sender. Frames without a key are dropped.
- Rotation: the UI calls `call_rekey` every 10 minutes; `set_participants` starts a new
  generation on membership change. Encryption runs in WASM inside an `RTCRtpScriptTransform`
  worker (`apps/web/src/call_worker.ts`); no call starts without it.
- Offers have three lines in this order: microphone (Opus), camera and screen (VP8). All are there
  from the start; `media` (1 microphone, 2 camera, 4 screen, added) tells what is in use.
- Relays (D-083): TURN (RFC 8656) over UDP at the server's TCP port number. A client asks a server
  for a ticket: user name `<expiry>:<random>`, password from the server's secret, valid for 12 hours.
  The offer carries up to four relays with tickets; both sides use them. Relayed addresses exist
  only inside the relay. With `relay_only` neither side sends its own addresses.
- If both call each other at once, the call of the smaller account id counts.
- Gaps: group calls (mesh up to 6) exist in `CallSession` but the UI handles 1:1 only (OQ-032).

## 17. Release manifests

- `MasterSigned { kind (MANIFEST or ROTATION), body, signatures: [MasterSignature { key_index,
  signature }] }`. Each master key signs the exact canonical body with context
  `flink/v1/manifest` or `flink/v1/master-rotation` (not a `SignedObject`).
- `verify_master_signed`: at least **5** distinct keys of the current set of **9** must have a
  valid signature (`SIGNATURES_REQUIRED = 5`); repeated or unknown indexes do not count. Only
  then is the body parsed, and its `master_set_id` (or `from_set_id`) must match the set.
- `UpdateState::accept_manifest`: `manifest_counter` must be higher than any seen (an identical
  copy of the newest is accepted again), `expires_at` in the future, and a `next_master_set`
  must have nine distinct keys and a higher set id; it then replaces the set. A newer build's
  pinned set with a higher id replaces a stored older set, keeping the counter.
- Distribution (D-056): one DHT record at key `flink/v1/manifest`. `flink-server --publish-manifest
  FILE` verifies the file against the pinned set and puts it every hour. The desktop fetches it
  after going online and every 6 hours, stores the state in the encrypted store, and adds the
  manifest's bootstrap nodes. Anyone can overwrite the record; clients refuse older or invalid
  ones and publish the newest one they verified again (D-070).
- Update files (D-070): an artifact URL `flink-blob:<hex blob id>` names a normal blob (section 15)
  whose file key is BLAKE3(`flink/v1/update-file-key`, SHA-256 of the file). Clients fetch it from blob
  holders and contacts, then check size, SHA-256 and BLAKE3 against the manifest.
- Drafts (D-069): a `.flink-update` file is a `MasterSigned` with fewer than five signatures. Copies of
  the same body are merged by adding their valid signatures.
- Not implemented (OQ-036): HTTPS mirrors, the PWA service worker,
  ceremony fields for registry, witness and TURN keys, and enforcing `min_protocol_version`,
  `grace_deadline` (`security_critical` is only shown). No production master set exists yet, so no build
  accepts a manifest (D-055, OQ-038).
- Key renewal (D-074): `MasterKeyRenewal` holds a holder's new key, signed by the old key and by the
  new key itself. `KeyChangeDraft { renewals, signatures, newest_manifest }` travels between the
  holders. The rotation to sign is computed from the renewals and the newest manifest, so all
  holders sign the same bytes. The finished rotation names that manifest by hash
  (`current_manifest`); it is the only object of the old set that still counts afterwards.
- Every rotation has its own DHT record, named after the set it replaces. Clients follow the chain
  before they look for a manifest, keep the last 16 rotations and publish them again.

## 18. Onion packets (D-093)

- An empty Onion request returns `OnionKey { x25519_public, kyber_public, expires }`. A member makes
  a new pair every 6 hours (or after 100,000 packets) and accepts the one before it as well.
- A packet has 24 KiB or 72 KiB. Per station: X25519 key (33), Kyber-1024 ciphertext (1569), tag (16),
  then the body encrypted with ChaCha20-Poly1305: 64 bytes route (1 forward or 2 here, length, peer
  id) and the next packet or, at the last station, a 4 byte length, the content and zeros.
- Keys: HKDF-SHA-256 over both shared secrets, context `flink/v1/onion`, info = key exchange bytes and
  the public keys of the station; 96 bytes: forward, filler, reply. Each is used once, nonce zero.
- A station removes 1682 bytes in front and adds as many from the filler key stream at the end. The
  maker calculates these bytes in advance so that every tag covers the whole packet.
- The answer has the length of the packet. The last station seals it with its reply key, the others
  XOR their reply key stream over it. A failure on the way becomes random bytes of that length.
- `OnionRequest`: `ask` (mailbox requests Create, Put, Auth, Probe to at most 24 members), `closest`,
  `get_record`, `put_record`, `nothing`. Every other mailbox request is refused there.
- Marks (hash of the key exchange) of opened packets are kept as long as the key; a second one is
  dropped. At most 256 packets at the same time.
