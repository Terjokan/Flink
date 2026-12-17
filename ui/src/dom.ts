// DOM building without HTML parsing: every string becomes a text node (textContent), so no
// peer-supplied text can become markup. Attributes are limited to a safe list.

type Child = Node | string | null | undefined | false;

const SAFE_ATTRS = new Set([
  "id", "class", "type", "role", "for", "name", "value", "placeholder", "autocomplete",
  "aria-label", "aria-live", "aria-describedby", "aria-labelledby", "aria-pressed", "aria-current",
  "aria-modal", "aria-hidden", "tabindex", "lang", "dir", "maxlength", "rows", "accept", "alt",
  "inputmode", "spellcheck", "readonly", "disabled", "checked", "required", "width", "height",
]);

export interface Props {
  attrs?: Record<string, string | boolean>;
  on?: Partial<{ [K in keyof HTMLElementEventMap]: (ev: HTMLElementEventMap[K]) => void }>;
}

export function h<K extends keyof HTMLElementTagNameMap>(tag: K, props: Props | null, ...children: Child[]): HTMLElementTagNameMap[K] {
  const el = document.createElement(tag);
  for (const [k, v] of Object.entries(props?.attrs ?? {})) {
    if (!SAFE_ATTRS.has(k)) throw new Error(`attribute not allowed: ${k}`);
    if (v === false) continue;
    el.setAttribute(k, v === true ? "" : v);
  }
  for (const [k, fn] of Object.entries(props?.on ?? {})) {
    el.addEventListener(k, fn as EventListener);
  }
  for (const c of children) {
    if (c === null || c === undefined || c === false) continue;
    el.append(typeof c === "string" ? document.createTextNode(c) : c);
  }
  return el;
}

export function text(s: string): Text {
  return document.createTextNode(s);
}

// Removes bidirectional and other invisible control characters from peer text before display
// (the core already does this for names; message text gets the same treatment here).
const UNSAFE = /[\u0000-\u0008\u000B\u000C\u000E-\u001F\u007F-\u009F\u061C\u200E\u200F\u202A-\u202E\u2066-\u2069]/g;
export function cleanText(s: string): string {
  return s.replace(UNSAFE, "");
}

export function bytesToBase64(bytes: Uint8Array): string {
  let s = "";
  for (let i = 0; i < bytes.length; i += 0x8000) {
    s += String.fromCharCode(...bytes.subarray(i, i + 0x8000));
  }
  return btoa(s);
}

export function base64ToBytes(b64: string): Uint8Array<ArrayBuffer> {
  const s = atob(b64);
  const out = new Uint8Array(new ArrayBuffer(s.length));
  for (let i = 0; i < s.length; i++) out[i] = s.charCodeAt(i);
  return out;
}
