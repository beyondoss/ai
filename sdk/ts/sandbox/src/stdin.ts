import {
  AuthError,
  EndpointError,
  InvalidRequestError,
  JobGoneError,
  ProtocolError,
  StdinAbortedError,
  StdinClosedError,
  StdinGapError,
  TransportError,
  withAnswer,
  withStatus,
} from "./errors.js";
import type { SandboxError } from "./errors.js";
import { Kernel } from "./kernel/kernel.js";
import type { WEvent, WFault } from "./kernel/kernel.js";
import { pause } from "./time.js";
import type { StdinWritten } from "./transport.js";
import { said } from "./v1.js";

/**
 * A stdin write, followed by the client kernel (`crates/job-client`, `write.rs`, proven in Verus, run as WASM).
 *
 * This file is the shell: `send` makes the request the kernel names and reports what it saw as an event, and
 * the kernel says what the position is, when to send again, and how a refusal ends the write. It holds no
 * status table, no position arithmetic, no retry counter and no time constant; the only decision a line here
 * makes is which fact an exception is (a cut is `broke`).
 */

/** What one send of the write saw: the kernel's event, and what the refusal said, for the error it ends in. */
export interface Sent {
  ev: WEvent;
  detail: string;
}

/** The kernel's `WRITE_MAX` (`write.rs`), for the message only: the kernel is what refuses. */
const WRITE_MAX = 128 * 1024;

const randomDraw = (): number => Math.floor(Math.random() * 0x1_0000_0000);

function faultError(
  fault: WFault,
  status: number,
  held: number | undefined,
  detail: string,
  id: string,
): SandboxError {
  const error = withStatus(
    faultClass(fault, status, held, detail, id),
    status,
  );
  return status === 0 ? error : withAnswer(error, status, detail);
}

/** The error class of each of the kernel's write faults. One to one. */
function faultClass(
  fault: WFault,
  status: number,
  held: number | undefined,
  detail: string,
  id: string,
): SandboxError {
  const words = detail === "" ? `status ${status}` : said(detail);
  const stdin = `job stdin: ${words}`;
  switch (fault) {
    case "job_gone":
      return new JobGoneError(`job ${id}: ${words}`, id);
    case "no_stdin":
      return new StdinClosedError(stdin, "never_opened");
    case "closed":
      return new StdinClosedError(stdin, "closed", held);
    case "hung_up":
      return new StdinClosedError(stdin, "hung_up", held);
    case "gap":
      return new StdinGapError(stdin, held);
    case "too_large":
    case "invalid":
      return new InvalidRequestError(words);
    case "auth":
      return new AuthError(words);
    case "protocol":
      return status === 0
        ? new ProtocolError(words)
        : new EndpointError(words, status);
    case "sandbox_gone":
    case "session_ended":
      return new EndpointError(words, status);
    case "cancelled":
      return new TransportError(`job ${id}: the write was stopped`);
  }
}

/** `sent`, or nothing as soon as `signal` aborts: the request it was given to closes its own connection. */
function unlessAborted(
  sent: Promise<Sent>,
  signal: AbortSignal | undefined,
): Promise<Sent | undefined> {
  if (signal === undefined) return sent;
  return new Promise((resolve, reject) => {
    const stop = (): void => resolve(undefined);
    signal.addEventListener("abort", stop, { once: true });
    sent.then(resolve, reject).finally(() =>
      signal.removeEventListener("abort", stop)
    );
  });
}

/**
 * Write `length` bytes at stream position `at`. `send(from)` sends the write's bytes from stream position
 * `from` (`at <= from <= at + length`) to its end, with the caller's `eof`.
 */
export async function writeStdin(
  id: string,
  at: number,
  length: number,
  send: (from: number) => Promise<Sent>,
  signal?: AbortSignal,
): Promise<StdinWritten> {
  const k = await Kernel.load();
  let st = k.writeState(at, at + length);
  let ev: WEvent = { t: "go" };
  let detail = "";
  // For an abort: whether any request left, and the first byte the endpoint has not said it holds.
  let sent = false;
  let held = at;
  for (;;) {
    const r = k.writeStep(st, ev, Date.now(), randomDraw());
    st = r.state;
    for (const a of r.actions) {
      switch (a.t) {
        case "send": {
          held = a.at;
          let s: Sent | undefined;
          if (!signal?.aborted) {
            sent = true;
            s = await unlessAborted(send(a.at), signal);
          }
          if (s === undefined) ev = { t: "close" };
          else {
            ev = s.ev;
            detail = s.detail;
          }
          break;
        }
        case "sleep":
          await pause(a.untilMs - Date.now(), signal);
          ev = signal?.aborted ? { t: "close" } : { t: "tick" };
          break;
        case "done":
          return { written: a.written, closed: a.closed };
        case "fail":
          // Only an abort closes a write.
          if (a.fault === "cancelled") {
            throw new StdinAbortedError(id, held - at, !sent, length, {
              cause: signal?.reason,
            });
          }
          if (a.fault === "too_large" && a.status === 0) {
            detail =
              `one write is at most ${WRITE_MAX} bytes (128 KiB) and this one is ${length}, so nothing was sent: `
              + "write it in pieces of at most that, each starting where the one before ended";
          }
          throw faultError(a.fault, a.status, a.held, detail, id);
      }
    }
  }
}
