// Links in messages are shown as text. A click opens a confirmation with the full address,
// raw and with punycode host labels decoded, before the system browser opens it.

const URL_RE = /\bhttps?:\/\/[^\s<>"'`]+/gi;

export type Piece = { kind: "text"; value: string } | { kind: "link"; value: string };

export function splitLinks(s: string): Piece[] {
  const out: Piece[] = [];
  let last = 0;
  for (const m of s.matchAll(URL_RE)) {
    const at = m.index ?? 0;
    if (at > last) out.push({ kind: "text", value: s.slice(last, at) });
    out.push({ kind: "link", value: m[0] });
    last = at + m[0].length;
  }
  if (last < s.length) out.push({ kind: "text", value: s.slice(last) });
  return out;
}

// RFC 3492 decoding of one label body (after "xn--"). Returns null on malformed input.
export function decodePunycodeLabel(input: string): string | null {
  const base = 36, tMin = 1, tMax = 26, skew = 38, damp = 700;
  const adapt = (delta: number, points: number, first: boolean): number => {
    delta = first ? Math.floor(delta / damp) : delta >> 1;
    delta += Math.floor(delta / points);
    let k = 0;
    while (delta > ((base - tMin) * tMax) >> 1) {
      delta = Math.floor(delta / (base - tMin));
      k += base;
    }
    return k + Math.floor(((base - tMin + 1) * delta) / (delta + skew));
  };
  const digit = (c: number): number =>
    c >= 48 && c <= 57 ? c - 22 : c >= 65 && c <= 90 ? c - 65 : c >= 97 && c <= 122 ? c - 97 : base;
  const output: number[] = [];
  const delim = input.lastIndexOf("-");
  for (let j = 0; j < Math.max(delim, 0); j++) {
    const c = input.charCodeAt(j);
    if (c >= 0x80) return null;
    output.push(c);
  }
  let n = 128, i = 0, bias = 72;
  for (let idx = delim > 0 ? delim + 1 : 0; idx < input.length; ) {
    const oldi = i;
    for (let w = 1, k = base; ; k += base) {
      if (idx >= input.length) return null;
      const d = digit(input.charCodeAt(idx++));
      if (d >= base) return null;
      i += d * w;
      if (i > 0x10ffff * 64) return null;
      const th = k <= bias ? tMin : k >= bias + tMax ? tMax : k - bias;
      if (d < th) break;
      w *= base - th;
    }
    bias = adapt(i - oldi, output.length + 1, oldi === 0);
    n += Math.floor(i / (output.length + 1));
    i %= output.length + 1;
    if (n > 0x10ffff) return null;
    output.splice(i++, 0, n);
  }
  return String.fromCodePoint(...output);
}

export interface CheckedLink {
  raw: string;
  decoded: string;
  href: string;
}

// Only http and https; anything else (javascript:, data:, file:) is refused.
export function checkLink(raw: string): CheckedLink | null {
  let u: URL;
  try {
    u = new URL(raw);
  } catch {
    return null;
  }
  if (u.protocol !== "http:" && u.protocol !== "https:") return null;
  const host = u.hostname
    .split(".")
    .map((l) => (l.toLowerCase().startsWith("xn--") ? decodePunycodeLabel(l.slice(4)) ?? l : l))
    .join(".");
  const decoded = `${u.protocol}//${host}${u.port ? `:${u.port}` : ""}${u.pathname}${u.search}${u.hash}`;
  return { raw, decoded, href: u.href };
}
