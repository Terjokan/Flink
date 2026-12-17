// Trusted Types (required by the content security policy). The UI never assigns HTML or
// script text; the only sink it uses is the Worker script URL, allowed for exactly one file.

interface TrustedTypePolicyFactory {
  createPolicy(name: string, rules: { createScriptURL?: (s: string) => string }): { createScriptURL(s: string): unknown };
}

// The core Worker and the call frame-encryption worker; nothing else may be loaded as script.
const WORKER_FILES = ["worker.js", "call_worker.js"] as const;
type WorkerFile = (typeof WORKER_FILES)[number];

let policy: { createScriptURL(s: string): unknown } | null = null;

function workerUrl(file: WorkerFile): string {
  const url = new URL(file, document.baseURI);
  if (url.origin !== location.origin) throw new Error("worker must be same-origin");
  const allowed = WORKER_FILES.map((f) => new URL(f, document.baseURI).href);
  const tt = (globalThis as { trustedTypes?: TrustedTypePolicyFactory }).trustedTypes;
  if (!tt) return url.href;
  policy ??= tt.createPolicy("flink-worker", {
    createScriptURL: (s: string) => {
      if (!allowed.includes(s)) throw new Error("script URL not allowed");
      return s;
    },
  });
  return policy.createScriptURL(url.href) as string;
}

export function createCoreWorker(): Worker {
  return new Worker(workerUrl("worker.js"), { type: "module" });
}

export function createCallWorker(): Worker {
  return new Worker(workerUrl("call_worker.js"), { type: "module" });
}
