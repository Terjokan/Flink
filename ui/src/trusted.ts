// Trusted Types (required by the content security policy). The UI never assigns HTML or
// script text; the only sink it uses is the Worker script URL, allowed for exactly one file.

interface TrustedTypePolicyFactory {
  createPolicy(name: string, rules: { createScriptURL?: (s: string) => string }): { createScriptURL(s: string): unknown };
}

const WORKER_FILE = "worker.js";

export function createCoreWorker(): Worker {
  const tt = (globalThis as { trustedTypes?: TrustedTypePolicyFactory }).trustedTypes;
  const url = new URL(WORKER_FILE, document.baseURI);
  if (url.origin !== location.origin) throw new Error("worker must be same-origin");
  if (!tt) return new Worker(url, { type: "module" });
  const policy = tt.createPolicy("flink-worker", {
    createScriptURL: (s: string) => {
      if (s !== url.href) throw new Error("script URL not allowed");
      return s;
    },
  });
  return new Worker(policy.createScriptURL(url.href) as string, { type: "module" });
}
