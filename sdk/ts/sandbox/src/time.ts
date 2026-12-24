import { InvalidRequestError } from "./errors.js";

/** The longest delay a timer can hold. A longer one fires at once. */
export const LONGEST_TIMER_MS = 2 ** 31 - 1;

/** A time limit the caller gave: zero or more milliseconds, `Infinity` for none. */
export function duration(name: string, ms: number): number {
  if (typeof ms !== "number" || !(ms >= 0)) {
    throw new InvalidRequestError(
      `\`${name}\` must be a number of milliseconds, 0 or more, or Infinity, not ${ms}`,
    );
  }
  return ms;
}

/**
 * Calls `run` after `ms`, however long that is, and never for `Infinity`. The timer does not keep the process up.
 * Returns the cancel.
 */
export function after(ms: number, run: () => void): () => void {
  if (ms === Infinity) return () => {};
  let timer: ReturnType<typeof setTimeout>;
  const arm = (left: number): void => {
    timer = setTimeout(
      () => left > LONGEST_TIMER_MS ? arm(left - LONGEST_TIMER_MS) : run(),
      Math.min(left, LONGEST_TIMER_MS),
    );
    // Node and Bun; a number elsewhere.
    const handle: unknown = timer;
    if (typeof handle === "object" && handle !== null && "unref" in handle) {
      const { unref } = handle;
      if (typeof unref === "function") unref.call(handle);
    }
  };
  arm(ms);
  return () => clearTimeout(timer);
}
