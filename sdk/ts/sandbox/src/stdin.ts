import {
  AuthError,
  EndpointError,
  InvalidRequestError,
  JobGoneError,
  NotOfferedError,
  ProtocolError,
  StdinAbortedError,
  StdinClosedError,
  StdinGapError,
  StdinTakenError,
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
 * status table, no retry counter and no time constant; the only decision a line here makes is which fact an
 * exception is (a cut is `broke`). Whether the stream is taken first, and where the write then goes, is the kernel's.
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
  landed: number,
): SandboxError {
  const error = withStatus(
    faultClass(fault, status, held, detail, id, landed),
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
  landed: number,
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
    case "stale":
      return new StdinTakenError(stdin, landed, held);
    case "not_offered":
      return new NotOfferedError(
        "the sandbox's execd cannot take a stdin stream over, so a write whose position is not known is not sent",
      );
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

/** The write: `at` and `fence` are absent when the handle has none. */
export interface Write {
  at: number | undefined;
  length: number;
  take: boolean;
  fence: number | undefined;
}

/** What the kernel asks for: the stream, or the write's bytes from the `skip`th, at stream position `at`. */
export type Request =
  | "take"
  | { at: number; fence: number | undefined; skip: number };

/** Make the requests the kernel names until the write is over. */
export async function writeStdin(
  id: string,
  { at, length, take, fence }: Write,
  send: (request: Request) => Promise<Sent>,
  signal?: AbortSignal,
): Promise<StdinWritten> {
  const k = await Kernel.load();
  let st = k.writeState(at, length, take, fence);
  let ev: WEvent = { t: "go" };
  let detail = "";
  // For an abort: whether any byte left, where the write starts, and the first byte not known to have landed.
  let sent = false;
  let start = at;
  let held = at;
  const landed = (): number => (held ?? 0) - (start ?? 0);
  // The fence the sends name: the handle's, or the one a take gave.
  let under = fence;
  for (;;) {
    const r = k.writeStep(st, ev, Date.now(), randomDraw());
    st = r.state;
    for (const a of r.actions) {
      switch (a.t) {
        case "take":
        case "send": {
          let request: Request = "take";
          if (a.t === "send") {
            start ??= a.at;
            held = a.at;
            under = a.fence;
            request = { at: a.at, fence: a.fence, skip: a.at - start };
          }
          let s: Sent | undefined;
          if (!signal?.aborted) {
            sent ||= a.t === "send";
            s = await unlessAborted(send(request), signal);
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
          return {
            written: a.written,
            closed: a.closed,
            ...(under === undefined ? {} : { fence: under }),
          };
        case "fail":
          // Only an abort closes a write.
          if (a.fault === "cancelled") {
            throw new StdinAbortedError(id, landed(), !sent, length, {
              cause: signal?.reason,
            });
          }
          if (a.fault === "too_large" && a.status === 0) {
            detail =
              `one write is at most ${WRITE_MAX} bytes (128 KiB) and this one is ${length}, so nothing was sent: `
              + "write it in pieces of at most that, each starting where the one before ended";
          }
          throw faultError(a.fault, a.status, a.held, detail, id, landed());
      }
    }
  }
}
