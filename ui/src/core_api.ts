// Typed contract between the UI and the Rust core. The desktop shell answers through Tauri
// IPC, the browser through a dedicated Worker running the WebAssembly core. The UI holds no
// secrets and does no cryptography: it only sends these requests and shows the answers.

export type Hex = string;

export interface Status {
  account: boolean;
  locked: boolean;
  network: boolean;
  platform: "desktop" | "android" | "web";
  // Flink asks for a password at the start.
  password: boolean;
}

export interface Profile {
  name: string;
  accountId: Hex;
  inviteLink: string;
}

export interface Qr {
  width: number;
  modules: number[];
}

export interface InvitePreview {
  name: string;
  accountId: Hex;
  // Servers the desktop app will connect to when the invite is accepted.
  servers?: string[];
}

// incoming: they asked and wait for our answer; outgoing: we asked and wait for theirs.
export type ContactState = "incoming" | "outgoing" | "accepted" | "blocked";

export interface Contact {
  id: Hex;
  name: string;
  state: ContactState;
  verified: boolean;
}

export interface Group {
  id: Hex;
  title: string;
  member: boolean;
  members: { id: Hex; admin: boolean }[];
}

// One line of the chat list.
export interface ChatSummary {
  id: Hex;
  last: StoredMessage | null;
  unread: number;
}

export interface Server {
  id: string;
  address: string;
  online: boolean;
  removable: boolean;
}

// How the desktop app reaches other people.
export interface NetworkStatus {
  online: boolean;
  servers: Server[];
  hosting: boolean;
  hostPort: number | null;
  hostAddresses: string[];
  publicHost: string;
  // "home": ready, but nobody outside can reach this computer.
  helping: "off" | "home" | "member";
  members: number;
}

export interface FileInfo {
  name: string;
  size: number;
  mime: string;
}

export interface StoredMessage {
  id: Hex;
  outgoing: boolean;
  text: string;
  sentAt: number;
  delivered: boolean;
  // How many people confirmed it (of interest in groups).
  arrived: number;
  // No server took it yet; the core sends it again by itself.
  waiting: boolean;
  // Given up after two weeks.
  failed: boolean;
  // Not decrypted for this answer (chat list without previews).
  hidden: boolean;
  sender: Hex;
  file: FileInfo | null;
}

export interface SavedFile {
  name: string;
  risky: boolean;
  image: boolean;
}

export type UiEvent =
  | { kind: "contact_request"; id: Hex; name: string }
  | { kind: "contact_ready"; id: Hex }
  | { kind: "message"; chat: Hex }
  | { kind: "delivered"; chat: Hex }
  | { kind: "group"; id: Hex }
  | { kind: "file"; chat: Hex; name: string }
  | CallEvent
  | { kind: "network"; online: boolean }
  | { kind: "update" }
  | { kind: "revoked" };

// Call signalling from a contact. `secret` (base64) is that sender's frame secret, handed to
// the frame-encryption worker only.
export interface CallEvent {
  kind: "call";
  chat: Hex;
  callId: Hex;
  signal: "offer" | "answer" | "ice" | "rekey" | "media" | "hangup";
  sdp: string;
  candidate: string;
  senderIndex: number;
  generation: number;
  secret: string;
  relayOnly: boolean;
  // What the other side sends: 1 microphone, 2 camera, 4 screen, added together.
  media: number;
}

// Our own frame key for a call: given to the frame-encryption worker only.
export interface CallKey {
  callId: Hex;
  senderIndex: number;
  generation: number;
  secret: string;
}

// A relay both sides of a call use. The caller chooses them.
export interface CallRelay {
  urls: string[];
  username: string;
  credential: string;
}

export type Settings = Record<string, string>;

export interface UpdateStatus {
  // False when this build knows no master keys.
  enabled: boolean;
  version: string;
  latest?: string | null;
  critical?: boolean;
  sha256?: string | null;
  // Numbers (1 to 9) of the key holders who signed the newest manifest.
  signers?: number[];
  stale?: boolean;
  phase?: "current" | "available" | "loading" | "ready" | "failed";
  progress?: number;
}

export interface ReleaseDraft {
  version: string;
  counter: number;
  createdAt: number;
  critical: boolean;
  changesKeys: boolean;
  files: { platform: string; size: number; sha256: string }[];
  signers: number[];
  needed: number;
  signedByMe: boolean;
}

// Key holders replace their keys: one new key each, then five old keys sign the new set.
export interface KeyChange {
  set: number;
  // When the current keys came into use (null: with the app itself).
  since: number | null;
  // Older than a year.
  old: boolean;
  renewals: { number: number; fingerprint: string; confirmed: boolean; mine: boolean }[];
  signers: number[];
  needed: number;
  signedByMe: boolean;
}

// The page for key holders.
export interface ReleaseStatus {
  enabled: boolean;
  version: string;
  latest: string | null;
  platforms: string[];
  // Public half of the key on this device (JSON for the ceremony tool).
  publicKey: string | null;
  // Its place among the nine, or null when this build does not contain it.
  keyNumber: number | null;
  draft: ReleaseDraft | null;
  keys: KeyChange | null;
}

// One entry per command: request fields and the answer type.
export interface Commands {
  status: [{}, Status];
  create_account: [{ name: string; passphrase: string; recovery?: string }, Profile];
  unlock: [{ passphrase: string }, Profile];
  lock: [{}, {}];
  set_password: [{ current: string; password: string }, {}];
  remove_password: [{ current: string }, {}];
  set_duress: [{ current: string; code: string }, {}];
  reset_invite: [{}, {}];
  profile: [{}, Profile];
  invite_qr: [{}, Qr];
  recovery_code: [{}, { code: string }];
  preview_invite: [{ link: string }, InvitePreview];
  add_contact: [{ link: string }, { id: Hex }];
  contacts: [{}, Contact[]];
  accept_contact: [{ id: Hex }, {}];
  block_contact: [{ id: Hex }, {}];
  unblock_contact: [{ id: Hex }, {}];
  safety_code: [{ id: Hex }, { code: string }];
  mark_verified: [{ id: Hex }, {}];
  groups: [{}, Group[]];
  create_group: [{ title: string; members: Hex[] }, { id: Hex }];
  history: [{ id: Hex; limit?: number }, StoredMessage[]];
  chat_list: [{}, ChatSummary[]];
  mark_read: [{ id: Hex }, {}];
  send_text: [{ id: Hex; text: string }, { id: Hex }];
  send_group_text: [{ id: Hex; text: string }, { id: Hex }];
  send_file: [{ id: Hex; name: string; mime: string; data: string }, { id: Hex }];
  download_file: [{ chat: Hex; message: Hex }, SavedFile];
  file_preview: [{ chat: Hex; message: Hex }, { mime: string; data: string }];
  open_file: [{ chat: Hex; message: Hex }, {}];
  open_link: [{ url: string }, {}];
  events: [{}, UiEvent[]];
  // Whether the person looks at the app.
  visible: [{ on: boolean }, Record<string, never>];
  call_start: [{ id: Hex; relayOnly: boolean }, CallKey & { relays: CallRelay[] }];
  call_offer: [{ callId: Hex; peer: Hex; sdp: string }, {}];
  call_answer: [{ callId: Hex; peer: Hex; sdp: string }, CallKey];
  call_ice: [{ callId: Hex; peer: Hex; candidate: string }, {}];
  call_rekey: [{ callId: Hex }, CallKey];
  call_hangup: [{ callId: Hex }, {}];
  call_relays: [{ callId: Hex }, CallRelay[]];
  call_media: [{ callId: Hex; media: number }, {}];
  network_status: [{}, NetworkStatus];
  add_server: [{ address: string }, NetworkStatus];
  remove_server: [{ id: string }, NetworkStatus];
  host_start: [{}, NetworkStatus];
  host_stop: [{}, NetworkStatus];
  set_public_host: [{ host: string }, NetworkStatus];
  get_settings: [{}, Settings];
  set_setting: [{ key: string; value: string }, {}];
  update_status: [{}, UpdateStatus];
  update_check: [{}, UpdateStatus];
  update_download: [{}, UpdateStatus];
  update_install: [{}, { restart?: boolean; installing?: boolean; saved?: string }];
  release_status: [{}, ReleaseStatus];
  release_key_create: [{ passphrase: string }, { saved: string }];
  release_key_import: [{ data: string; passphrase: string }, ReleaseStatus];
  release_key_forget: [{}, ReleaseStatus];
  release_file: [{ platform: string; offset: number; data: string }, { received: number }];
  release_draft: [{ version: string; critical: boolean; platforms: string[] }, ReleaseStatus];
  release_import: [{ chat: Hex; message: Hex } | { data: string }, ReleaseStatus];
  release_sign: [{ passphrase: string }, ReleaseStatus];
  release_send: [{ id: Hex }, ReleaseStatus];
  release_fetch: [{ platform: string }, { saved: string }];
  release_publish: [{}, ReleaseStatus];
  release_discard: [{}, ReleaseStatus];
  // Makes the new key of this holder. `current`: passphrase of the key it replaces; `number`: the
  // place it takes when there is no key on this device.
  release_keys_renew: [{ current?: string; number?: number; passphrase: string }, { saved: string }];
  release_keys_import: [{ chat: Hex; message: Hex } | { data: string }, ReleaseStatus];
  release_keys_sign: [{ passphrase: string }, ReleaseStatus];
  release_keys_send: [{ id: Hex }, ReleaseStatus];
  release_keys_publish: [{}, ReleaseStatus];
  release_keys_discard: [{}, ReleaseStatus];
}

export type CommandName = keyof Commands;
export type RequestOf<C extends CommandName> = Commands[C][0];
export type AnswerOf<C extends CommandName> = Commands[C][1];

// Error codes the core may return; each has a human sentence in i18n ("error.<code>").
export const ERROR_CODES = [
  "network_unavailable",
  "bad_invite",
  "wrong_passphrase",
  "not_allowed",
  "too_large",
  "not_found",
  "bad_recovery_code",
  "passphrase_needed",
  "bad_server",
  "server_unreachable",
  "contact_unreachable",
  "short_password",
  "code_in_use",
  "bad_update",
  "key_not_in_set",
  "failed",
] as const;
export type ErrorCode = (typeof ERROR_CODES)[number];

export class CoreError extends Error {
  readonly code: ErrorCode;
  constructor(code: string) {
    const known = (ERROR_CODES as readonly string[]).includes(code) ? (code as ErrorCode) : "failed";
    super(known);
    this.code = known;
  }
}

export interface CoreTransport {
  call<C extends CommandName>(cmd: C, req: RequestOf<C>): Promise<AnswerOf<C>>;
}

// Tauri injects this IPC entry point even with withGlobalTauri off (the global API object
// stays disabled; the CSP check requires that).
interface TauriInternals {
  invoke(cmd: string, args: Record<string, unknown>): Promise<unknown>;
}

// Desktop: Tauri IPC. One generic command keeps the IPC surface to a single validated entry.
class TauriTransport implements CoreTransport {
  constructor(private readonly tauri: TauriInternals) {}
  async call<C extends CommandName>(cmd: C, req: RequestOf<C>): Promise<AnswerOf<C>> {
    try {
      return (await this.tauri.invoke("core_call", { cmd, req })) as AnswerOf<C>;
    } catch (e) {
      throw new CoreError(typeof e === "string" ? e : "failed");
    }
  }
}

interface WorkerReply {
  id: number;
  ok: boolean;
  value?: unknown;
  error?: string;
}

// Browser: typed postMessage to the dedicated Worker that runs the WebAssembly core.
class WorkerTransport implements CoreTransport {
  private next = 1;
  private readonly waiting = new Map<number, (r: WorkerReply) => void>();
  constructor(private readonly worker: Worker) {
    worker.addEventListener("message", (ev: MessageEvent<WorkerReply>) => {
      const done = this.waiting.get(ev.data.id);
      if (!done) return;
      this.waiting.delete(ev.data.id);
      done(ev.data);
    });
  }
  call<C extends CommandName>(cmd: C, req: RequestOf<C>): Promise<AnswerOf<C>> {
    const id = this.next++;
    return new Promise((resolve, reject) => {
      this.waiting.set(id, (r) => (r.ok ? resolve(r.value as AnswerOf<C>) : reject(new CoreError(r.error ?? "failed"))));
      this.worker.postMessage({ id, cmd, req });
    });
  }
}

export function createTransport(workerUrl: () => Worker): CoreTransport {
  const tauri = (globalThis as { __TAURI_INTERNALS__?: TauriInternals }).__TAURI_INTERNALS__;
  if (tauri) return new TauriTransport(tauri);
  return new WorkerTransport(workerUrl());
}
