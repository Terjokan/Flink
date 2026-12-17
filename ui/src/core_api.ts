// Typed contract between the UI and the Rust core. The desktop shell answers through Tauri
// IPC, the browser through a dedicated Worker running the WebAssembly core. The UI holds no
// secrets and does no cryptography: it only sends these requests and shows the answers.

export type Hex = string;

export interface Status {
  account: boolean;
  locked: boolean;
  network: boolean;
  platform: "desktop" | "web";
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
  | { kind: "revoked" };

// Call signalling from a contact. `secret` (base64) is that sender's frame secret, handed to
// the frame-encryption worker only.
export interface CallEvent {
  kind: "call";
  chat: Hex;
  callId: Hex;
  signal: "offer" | "answer" | "ice" | "rekey" | "hangup";
  sdp: string;
  candidate: string;
  senderIndex: number;
  generation: number;
  secret: string;
  relayOnly: boolean;
}

// Our own frame key for a call: given to the frame-encryption worker only.
export interface CallKey {
  callId: Hex;
  senderIndex: number;
  generation: number;
  secret: string;
}

export interface TurnServer {
  urls: string[];
  username: string;
  credential: string;
}

export type Settings = Record<string, string>;

export interface UpdateStatus {
  enabled: boolean;
  counter?: number;
  stale?: boolean;
  latest_version?: string | null;
  security_critical?: boolean;
}

// One entry per command: request fields and the answer type.
export interface Commands {
  status: [{}, Status];
  create_account: [{ name: string; passphrase: string; recovery?: string }, Profile];
  unlock: [{ passphrase: string }, Profile];
  profile: [{}, Profile];
  invite_qr: [{}, Qr];
  recovery_code: [{}, { code: string }];
  preview_invite: [{ link: string }, InvitePreview];
  add_contact: [{ link: string }, { id: Hex }];
  contacts: [{}, Contact[]];
  accept_contact: [{ id: Hex }, {}];
  block_contact: [{ id: Hex }, {}];
  safety_code: [{ id: Hex }, { code: string }];
  mark_verified: [{ id: Hex }, {}];
  groups: [{}, Group[]];
  create_group: [{ title: string; members: Hex[] }, { id: Hex }];
  history: [{ id: Hex }, StoredMessage[]];
  send_text: [{ id: Hex; text: string }, { id: Hex }];
  send_group_text: [{ id: Hex; text: string }, { id: Hex }];
  send_file: [{ id: Hex; name: string; mime: string; data: string }, { id: Hex }];
  download_file: [{ chat: Hex; message: Hex }, SavedFile];
  file_preview: [{ chat: Hex; message: Hex }, { mime: string; data: string }];
  open_file: [{ chat: Hex; message: Hex }, {}];
  open_link: [{ url: string }, {}];
  events: [{}, UiEvent[]];
  call_start: [{ id: Hex; relayOnly: boolean }, CallKey];
  call_offer: [{ callId: Hex; peer: Hex; sdp: string }, {}];
  call_answer: [{ callId: Hex; peer: Hex; sdp: string }, CallKey];
  call_ice: [{ callId: Hex; peer: Hex; candidate: string }, {}];
  call_rekey: [{ callId: Hex }, CallKey];
  call_hangup: [{ callId: Hex }, {}];
  turn_servers: [{}, TurnServer[]];
  get_settings: [{}, Settings];
  set_setting: [{ key: string; value: string }, {}];
  update_status: [{}, UpdateStatus];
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
