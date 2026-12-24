/**
 * How long a `RegExp` match may be and still be found wherever the output is cut into chunks, in UTF-16 units. A
 * string is found whatever its length.
 */
export const REGEXP_WINDOW = 16 * 1024;

const isLowSurrogate = (c: number): boolean => c >= 0xdc00 && c <= 0xdfff;

/**
 * Looks for a string or `RegExp` in text that arrives in pieces, holding only what a match could still begin in.
 * For a `RegExp` that is one character more than {@link REGEXP_WINDOW}: the extra one is context, so `^` and `\b`
 * see what really came before the held text, and the search starts after it.
 */
export class Matcher {
  readonly #text: string;
  readonly #re: RegExp | undefined;
  readonly #keep: number;
  #held = "";
  /** The held text no longer begins at the start of the output: its first character is only context. */
  #cut = false;

  constructor(pattern: string | RegExp) {
    if (typeof pattern === "string") {
      this.#text = pattern;
      this.#re = undefined;
      this.#keep = pattern.length - 1;
    } else {
      this.#text = "";
      // A copy, so the caller's `lastIndex` is left alone. `g` makes `lastIndex` count; `y` would pin the match to it.
      this.#re = new RegExp(
        pattern.source,
        `${pattern.flags.replace(/[gy]/g, "")}g`,
      );
      this.#keep = REGEXP_WINDOW + 1;
    }
  }

  /** How much text is held, in UTF-16 units. */
  get held(): number {
    return this.#held.length;
  }

  /** Whether the pattern is in what has arrived, `text` included. */
  push(text: string): boolean {
    const all = this.#held + text;
    const re = this.#re;
    if (re === undefined) {
      if (all.includes(this.#text)) return true;
    } else {
      re.lastIndex = this.#cut ? 1 : 0;
      if (re.test(all)) return true;
    }
    let from = Math.max(0, all.length - this.#keep);
    // The search must not start inside a surrogate pair: a `u` expression would step back into the context.
    while (from > 0 && isLowSurrogate(all.charCodeAt(from + 1))) from--;
    this.#cut ||= from > 0;
    this.#held = all.slice(from);
    return false;
  }

  /** Output was lost here: nothing before it may join what comes after, and what comes after starts no line. */
  gap(): void {
    this.#held = this.#re === undefined ? "" : "\0";
    this.#cut = this.#re !== undefined;
  }
}
