import {
  AuthError,
  EndpointError,
  InvalidRequestError,
  JobGoneError,
  ProtocolError,
  StdinClosedError,
  StdinGapError,
  TransportError,
  withAnswer,
  withStatus,
} from "./errors.js";
import type { SandboxError } from "./errors.js";
import { Kernel } from "./kernel/kernel.js";
import type { WEvent, WFault } from "./kernel/kernel.js";
import { unref } from "./time.js";
import type { StdinWritten } from "./transport.js";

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

const sleep = (ms: number): Promise<void> =>
  new Promise((resolve) => {
    const t = setTimeout(resolve, ms);
    unref(t);
  });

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
  const said = detail === "" ? `status ${status}` : detail;
  const stdin = `job stdin: ${said}`;
  switch (fault) {
    case "job_gone":
      return new JobGoneError(`job ${id}: ${said}`, id);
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
      return new InvalidRequestError(said);
    case "auth":
      return new AuthError(said);
    case "protocol":
      return status === 0
        ? new ProtocolError(said)
        : new EndpointError(said, status);
    case "sandbox_gone":
    case "session_ended":
      return new EndpointError(said, status);
    case "cancelled":
      return new TransportError(`job ${id}: the write was stopped`);
  }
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
): Promise<StdinWritten> {
  const k = await Kernel.load();
  let st = k.writeState(at, at + length);
  let ev: WEvent = { t: "go" };
  let detail = "";
  for (;;) {
    const r = k.writeStep(st, ev, Date.now(), randomDraw());
    st = r.state;
    for (const a of r.actions) {
      switch (a.t) {
        case "send": {
          const s = await send(a.at);
          ev = s.ev;
          detail = s.detail;
          break;
        }
        case "sleep":
          await sleep(a.untilMs - Date.now());
          ev = { t: "tick" };
          break;
        case "done":
          return { written: a.written, closed: a.closed };
        case "fail":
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
