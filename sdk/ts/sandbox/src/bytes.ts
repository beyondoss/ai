const encoder = new TextEncoder();
const decoder = new TextDecoder("utf-8", { fatal: false });

/** UTF-8 encode. */
export function utf8(s: string): Uint8Array {
  return encoder.encode(s);
}

/** UTF-8 decode, bad bytes as U+FFFD (the endpoint's own rule for the text it sends). */
export function text(b: Uint8Array): string {
  return decoder.decode(b);
}

/** Standard base64 (RFC 4648 section 4) with padding. */
export function toBase64(bytes: Uint8Array): string {
  if (typeof Buffer !== "undefined") {
    return Buffer.from(bytes.buffer, bytes.byteOffset, bytes.byteLength)
      .toString("base64");
  }
  let s = "";
  for (let i = 0; i < bytes.length; i += 0x8000) {
    s += String.fromCharCode(...bytes.subarray(i, i + 0x8000));
  }
  return btoa(s);
}

/** Whitespace as JavaScript's `\s` matches it (WhiteSpace and LineTerminator). */
function isSpace(c: number): boolean {
  if (c < 128) return c === 32 || (c >= 9 && c <= 13);
  return (
    c === 0xa0
    || c === 0x1680
    || (c >= 0x2000 && c <= 0x200a)
    || c === 0x2028
    || c === 0x2029
    || c === 0x202f
    || c === 0x205f
    || c === 0x3000
    || c === 0xfeff
  );
}

/** Removes every whitespace char in one linear pass. Returns `s` itself when there is none. */
function stripSpace(s: string): string {
  let out = "";
  let start = 0;
  for (let i = 0; i < s.length; i++) {
    if (isSpace(s.charCodeAt(i))) {
      out += s.slice(start, i);
      start = i + 1;
    }
  }
  return start === 0 ? s : out + s.slice(start);
}

/**
 * Strict standard base64 with padding; whitespace is ignored. Returns null if it is not base64.
 * Decodes with the platform, then re-encodes and compares: that rejects anything the decoder
 * silently skips (bad characters, wrong padding, bad length) and non-canonical trailing bits,
 * as the Rust client does. Both calls are native and linear.
 *
 * Measured (Node 22): a JS alphabet/trailing-bits pre-check + single decode was *slower* than
 * this native decode+re-encode pair on multi-MiB inputs — keep the re-encode on Node.
 */
export function fromBase64(s: string): Uint8Array | null {
  const clean = stripSpace(s);
  if (typeof Buffer !== "undefined") {
    const b = Buffer.from(clean, "base64");
    if (b.toString("base64") !== clean) return null;
    return new Uint8Array(b.buffer, b.byteOffset, b.byteLength);
  }
  let bin: string;
  try {
    bin = atob(clean);
  } catch {
    return null;
  }
  if (btoa(bin) !== clean) return null;
  const out = new Uint8Array(bin.length);
  for (let i = 0; i < bin.length; i++) out[i] = bin.charCodeAt(i);
  return out;
}

/** Concatenate chunks into one array. */
export function concat(chunks: Uint8Array[]): Uint8Array {
  let n = 0;
  for (const c of chunks) n += c.length;
  const out = new Uint8Array(n);
  let o = 0;
  for (const c of chunks) {
    out.set(c, o);
    o += c.length;
  }
  return out;
}

/**
 * One UTF-8 stream between the pieces it is decoded in: the bytes of a character that is not whole yet, the offset
 * of the first of them, and whether any text was made (a byte order mark is dropped only before that). A value:
 * stepping it changes nothing, so a handle can keep it and another iteration go on from it.
 */
export interface Utf8Held {
  bytes: Uint8Array;
  at: number;
  begun: boolean;
}

export const UTF8_START: Utf8Held = {
  bytes: new Uint8Array(0),
  at: 0,
  begun: false,
};

const stripsBom = new TextDecoder();
const keepsBom = new TextDecoder("utf-8", { ignoreBOM: true });

/** How many bytes at the end of `b` start a character that more bytes could still complete (0 to 3). */
function incompleteTail(b: Uint8Array): number {
  for (let back = 1; back <= 3 && back <= b.length; back++) {
    const lead = b[b.length - back]!;
    if ((lead & 0xc0) === 0x80) continue;
    const need = lead >= 0xc2 && lead <= 0xdf
      ? 2
      : lead >= 0xe0 && lead <= 0xef
      ? 3
      : lead >= 0xf0 && lead <= 0xf4
      ? 4
      : 0;
    if (need <= back) return 0;
    if (back === 1) return 1;
    const second = b[b.length - back + 1]!;
    const low = lead === 0xe0 ? 0xa0 : lead === 0xf0 ? 0x90 : 0x80;
    const high = lead === 0xed ? 0x9f : lead === 0xf4 ? 0x8f : 0xbf;
    return second >= low && second <= high ? back : 0;
  }
  return 0;
}

/** The text of `held` and the piece `data` at offset `at`, and what is held after it. */
export function utf8Step(
  held: Utf8Held,
  data: Uint8Array,
  at: number,
): { text: string; held: Utf8Held } {
  const all = held.bytes.length === 0 ? data : concat([held.bytes, data]);
  const tail = incompleteTail(all);
  const cut = all.length - tail;
  const decoder = held.begun ? keepsBom : stripsBom;
  return {
    text: cut === 0 ? "" : decoder.decode(all.subarray(0, cut)),
    held: {
      bytes: all.slice(cut),
      // A tail longer than this piece started in what was already held.
      at: tail <= data.length ? at + data.length - tail : held.at,
      begun: held.begun || cut > 0,
    },
  };
}

/** The text of a stream that ended: the replacement character for a character it ended inside. */
export function utf8End(held: Utf8Held): string {
  return held.bytes.length === 0 ? "" : stripsBom.decode(held.bytes);
}

/** A job's output as it is gathered: each byte is held once, and no more than `max` of them. */
export class Collector {
  #chunks: Uint8Array[] = [];
  /** Where the stderr bytes are in the output, as `[from, length]`. */
  #errors: [number, number][] = [];
  #length = 0;
  #errorLength = 0;
  readonly max: number;

  constructor(max: number) {
    this.max = max;
  }

  /** `false`: the piece would pass `max`, and was not taken. */
  add(data: Uint8Array, stderr: boolean): boolean {
    if (data.length > this.max - this.#length) return false;
    if (stderr) {
      this.#errors.push([this.#length, data.length]);
      this.#errorLength += data.length;
    }
    this.#chunks.push(data);
    this.#length += data.length;
    return true;
  }

  /**
   * Both streams in order, and each by itself. A stream's own bytes are copied out only when the other wrote too and
   * it is read. Call once: the pieces are released.
   */
  take(): { output: Uint8Array; stdout: Uint8Array; stderr: Uint8Array } {
    const output = concat(this.#chunks);
    this.#chunks = [];
    const errors = this.#errors;
    const errorLength = this.#errorLength;
    const pick = (stderr: boolean): Uint8Array => {
      const length = stderr ? errorLength : output.length - errorLength;
      if (length === output.length) return output;
      const out = new Uint8Array(length);
      let to = 0;
      let done = 0;
      for (const [from, n] of errors) {
        const piece = stderr
          ? output.subarray(from, from + n)
          : output.subarray(done, from);
        out.set(piece, to);
        to += piece.length;
        done = from + n;
      }
      if (!stderr) out.set(output.subarray(done), to);
      return out;
    };
    let stdout: Uint8Array | undefined;
    let stderr: Uint8Array | undefined;
    return {
      output,
      get stdout() {
        return stdout ??= pick(false);
      },
      get stderr() {
        return stderr ??= pick(true);
      },
    };
  }
}
