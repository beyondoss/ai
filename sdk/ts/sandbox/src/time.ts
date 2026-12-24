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
 * Calls `run` after `ms`, however long that is, and never for `Infinity`. The timer keeps the process up, since
 * someone is waiting for what it bounds: cancel it as soon as they are not. Returns the cancel.
 */
export function after(ms: number, run: () => void): () => void {
  if (ms === Infinity) return () => {};
  let timer: ReturnType<typeof setTimeout>;
  const arm = (left: number): void => {
    timer = setTimeout(
      () => left > LONGEST_TIMER_MS ? arm(left - LONGEST_TIMER_MS) : run(),
      Math.min(left, LONGEST_TIMER_MS),
    );
  };
  arm(ms);
  return () => clearTimeout(timer);
}

/**
 * Wait `ms`, or until `signal` aborts. The process stays up for as long as someone waits, and no longer: an abort
 * clears the timer.
 */
export function pause(ms: number, signal?: AbortSignal): Promise<void> {
  return new Promise((resolve) => {
    const done = () => {
      clearTimeout(timer);
      signal?.removeEventListener("abort", done);
      resolve();
    };
    const timer = setTimeout(done, ms);
    signal?.addEventListener("abort", done, { once: true });
    if (signal?.aborted) done();
  });
}
