// Dedicated Worker that runs the WebAssembly core. The page sends typed requests
// ({ id, cmd, req }) and gets { id, ok, value | error }. Keys never leave this Worker;
// IndexedDB stores only the snapshot the core sealed (spec section 7).
import init, { WebCore, status_without_core } from "./pkg/flink_web.js";

const DB_NAME = "flink";
const DB_STORE = "snapshot";
const DB_KEY = "account";

interface Request {
  id: number;
  cmd: string;
  req: Record<string, unknown>;
}

function openDb(): Promise<IDBDatabase> {
  return new Promise((resolve, reject) => {
    const r = indexedDB.open(DB_NAME, 1);
    r.onupgradeneeded = () => r.result.createObjectStore(DB_STORE);
    r.onsuccess = () => resolve(r.result);
    r.onerror = () => reject(new Error("indexeddb unavailable"));
  });
}

async function loadSnapshot(): Promise<Uint8Array | undefined> {
  const db = await openDb();
  return new Promise((resolve, reject) => {
    const r = db.transaction(DB_STORE, "readonly").objectStore(DB_STORE).get(DB_KEY);
    r.onsuccess = () => resolve(r.result instanceof Uint8Array ? r.result : undefined);
    r.onerror = () => reject(new Error("read failed"));
  });
}

async function saveSnapshot(bytes: Uint8Array): Promise<void> {
  const db = await openDb();
  return new Promise((resolve, reject) => {
    const tx = db.transaction(DB_STORE, "readwrite");
    tx.objectStore(DB_STORE).put(bytes, DB_KEY);
    tx.oncomplete = () => resolve();
    tx.onerror = () => reject(new Error("write failed"));
  });
}

const ready = init();
let core: WebCore | null = null;

function str(req: Record<string, unknown>, key: string): string {
  const v = req[key];
  if (typeof v !== "string") throw "not_allowed";
  return v;
}

async function answer(cmd: string, req: Record<string, unknown>): Promise<unknown> {
  await ready;
  switch (cmd) {
    case "status":
      if (core) return JSON.parse(await core.call("status", "{}"));
      return JSON.parse(status_without_core((await loadSnapshot()) !== undefined));
    case "create_account":
      if (core || (await loadSnapshot())) throw "not_allowed";
      core = await WebCore.create(str(req, "passphrase"), str(req, "name"), typeof req["recovery"] === "string" ? req["recovery"] : "");
      return JSON.parse(await core.call("profile", "{}"));
    case "unlock": {
      const snapshot = await loadSnapshot();
      if (!snapshot) throw "not_found";
      core = await WebCore.open(snapshot, str(req, "passphrase"));
      return JSON.parse(await core.call("profile", "{}"));
    }
    default:
      if (!core) throw "not_allowed";
      return JSON.parse(await core.call(cmd, JSON.stringify(req)));
  }
}

// One request at a time: the core is not re-entrant.
let queue: Promise<void> = Promise.resolve();

self.addEventListener("message", (ev: MessageEvent<Request>) => {
  const { id, cmd, req } = ev.data;
  queue = queue.then(async () => {
    try {
      const value = await answer(cmd, req ?? {});
      if (core?.is_dirty()) await saveSnapshot(core.snapshot());
      self.postMessage({ id, ok: true, value });
    } catch (e) {
      self.postMessage({ id, ok: false, error: typeof e === "string" ? e : "failed" });
    }
  });
});
