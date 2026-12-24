import {
  AuthError,
  ConflictError,
  ConnectError,
  DiskFullError,
  EndpointError,
  InvalidRequestError,
  JobExistsError,
  JobGoneError,
  KeyConflictError,
  NotOfferedError,
  ProtocolError,
  SandboxGoneError,
  SessionEndedError,
  TimeoutError,
  TransportError,
  withAnswer,
  withStatus,
} from "./errors.js";
import type { SandboxError } from "./errors.js";
import { decodeJobLine } from "./http.js";
import type { JobLine } from "./http.js";
import { Kernel } from "./kernel/kernel.js";
import type { Fault, KEvent, KState } from "./kernel/kernel.js";
import { unref } from "./time.js";
import type {
  AttachOptions,
  JobFrame,
  JobOpened,
  JobOps,
  JobSpec,
} from "./transport.js";
import { DEFAULT_KILL_GRACE_MS } from "./transport.js";

/**
 * A held job, followed by the client kernel (`crates/job-client`, proven in Verus, run as WASM).
 *
 * This file is the shell: it makes the request the kernel names, reads the answer, turns it into an
 * event, and does what the kernel's actions say. It holds no status table, no offset sum, no retry
 * counter and no time constant; every one of those is the kernel's. The only decision a line here
 * makes is which fact an exception or a frame is (a cut stream is `broke`; a frame past the line
 * cap is `bad`).
 */
export type HeldInit =
  | { flow: "start"; scope: string; id: string; spec: JobSpec; hold: boolean }
  | {
    flow: "attach";
    scope: string;
    id: string;
    offset: number;
    mark?: string;
    /** The job is on a terminal: the size its handle holds (0 and 0 when it holds none), read afresh at every wait. */
    term?: TermCell;
  }
  /** The incarnation and offset a cursor names (`resume`). */
  | { flow: "cursor"; scope: string; id: string; cursor: string };

/** The latest size a terminal handle set, shared by the handle and every stream it follows with. */
export interface TermCell {
  cols: number;
  rows: number;
}

const randomDraw = (): number => Math.floor(Math.random() * 0x1_0000_0000);

const randomKey = (): bigint => {
  const b = new BigUint64Array(1);
  globalThis.crypto.getRandomValues(b);
  return b[0] ?? 0n;
};

function faultError(
  fault: Fault,
  status: number,
  detail: string,
  id: string,
  retryAfterS: number,
): SandboxError {
  const error = withStatus(faultClass(fault, status, detail, id), status);
  return status === 0
    ? error
    : withAnswer(error, status, detail, retryAfterS);
}

/** The error class of each of the kernel's faults. One to one. */
function faultClass(
  fault: Fault,
  status: number,
  detail: string,
  id: string,
): SandboxError {
  const said = detail === "" ? `status ${status}` : detail;
  switch (fault) {
    case "job_gone":
      return new JobGoneError(`job ${id}: ${said}`, id);
    case "job_exists":
      // A `409` on a start: the sentence says which conflict it is.
      if (said.includes("key_conflict")) {
        return new KeyConflictError(`job ${id}: ${said}`, id);
      }
      return said.includes("a running job has the name")
          || said.includes("retain_bytes:")
        ? new ConflictError(`job ${id}: ${said}`)
        : new JobExistsError(`job ${id} exists: ${said}`, id);
    case "disk_full":
      return new DiskFullError(said);
    case "no_pty":
      return new EndpointError(said, status);
    case "deadline":
      return new TimeoutError(`job ${id}: the deadline passed`);
    case "not_offered":
      return new NotOfferedError(
        "the endpoint did not name the job's mark: it predates marks, so a cursor cannot be trusted to name one job",
      );
    case "protocol":
      return status === 0
        ? new ProtocolError(said)
        : new EndpointError(said, status);
    case "auth":
      return new AuthError(said);
    case "transport":
      return new ConnectError(`job ${id}: ${said}`);
    case "sandbox_gone":
      return new SandboxGoneError(
        `job ${id}: the sandbox no longer exists${
          detail === "" ? "" : ` (${detail})`
        }`,
      );
    case "session_ended":
      return new SessionEndedError(
        `job ${id}: the session has ended${
          detail === "" ? "" : ` (${detail})`
        }`,
      );
  }
}

/** Wait `ms`, or until `abort` settles. */
/** A final frame's end time, when the endpoint said one: absent stays absent. */
const endedOf = (l: { ended?: number } | undefined): { ended?: number } =>
  l?.ended === undefined ? {} : { ended: l.ended };

const sleep = (ms: number, abort: Promise<void>): Promise<void> =>
  Promise.race([
    new Promise<void>((resolve) => {
      const t = setTimeout(resolve, ms);
      unref(t);
    }),
    abort,
  ]);

/** Frames in order, `started` first for a start and the last `exit` or `signal`. Closing detaches. */
export async function* held(
  ops: JobOps,
  init: HeldInit,
  req: AttachOptions = {},
): AsyncGenerator<JobFrame, void, void> {
  const k = await Kernel.load();
  const policy = {
    beatS: req.heartbeatSeconds ?? 0,
    watch: req.output === false,
    removeOnExit: req.removeOnExit === true,
    stdinOpen: init.flow === "start" && init.spec.stdinOpen === true,
    ptyOpen: init.flow === "start" && init.spec.pty !== undefined,
    term: init.flow === "attach" && init.term !== undefined,
    cols: init.flow === "start"
      ? init.spec.pty?.cols ?? 0
      : init.flow === "attach"
      ? init.term?.cols ?? 0
      : 0,
    rows: init.flow === "start"
      ? init.spec.pty?.rows ?? 0
      : init.flow === "attach"
      ? init.term?.rows ?? 0
      : 0,
    keySent: init.flow === "start" && init.spec.idempotencyKey !== undefined,
    kept: init.flow === "start" && !init.hold,
  };
  let st: KState;
  try {
    st = init.flow === "start"
      ? k.stateForStart(randomKey(), policy)
      : init.flow === "cursor"
      ? k.stateForCursor(init.cursor, policy)
      : k.stateForAttach(req.mark ?? "", init.offset, policy);
  } catch (e) {
    // The kernel refuses a mark that is not 1 to 32 hex digits: nothing was sent.
    throw new InvalidRequestError("a job mark is 1 to 32 hex digits", {
      cause: e,
    });
  }
  let conn: JobOpened | undefined;
  // The caller's abort is a `Close` event: the kernel detaches, the stream is released, the iteration ends.
  let aborted = req.signal?.aborted === true;
  let wake: () => void = () => {};
  const abortP = new Promise<void>((resolve) => {
    wake = resolve;
  });
  const onAbort = (): void => {
    aborted = true;
    conn?.close();
    wake();
  };
  if (aborted) wake();
  req.signal?.addEventListener("abort", onAbort, { once: true });
  let lines: AsyncIterator<Uint8Array> | undefined;
  let line: JobLine | undefined;
  let refused = "";
  let ev: KEvent | undefined = { t: "go" };
  // The event that follows `ev` when an action asks for two (a wait: the terminal's size, then the tick).
  let then: KEvent | undefined;
  const term = init.flow === "attach" ? init.term : undefined;

  /** Send `open` and report its answer as an event. */
  const send = async (open: Parameters<JobOps["open"]>[0]): Promise<KEvent> => {
    try {
      conn = await ops.open(open);
    } catch (e) {
      if (e instanceof ConnectError) {
        refused = e.detail;
        return { t: "unreached" };
      }
      if (e instanceof TransportError || e instanceof TimeoutError) {
        return { t: "broke" };
      }
      throw e;
    }
    lines = conn.lines[Symbol.asyncIterator]();
    refused = conn.detail;
    return {
      t: "answered",
      status: conn.status,
      retryAfterS: conn.retryAfterS,
      // The kernel decides whose word a refusal is; this only hands it the parsed body.
      ...(conn.refusal === undefined
        ? {}
        : { authority: k.authority(conn.refusal) }),
    };
  };

  /** Remove the job's incarnation `mark` and report the answer as an event. */
  const sendRemove = async (mark: string): Promise<KEvent> => {
    try {
      await ops.remove(init.scope, [init.id], { marks: { [init.id]: mark } });
    } catch (e) {
      if (e instanceof ConnectError) {
        refused = e.detail;
        return { t: "unreached" };
      }
      if (e instanceof TransportError || e instanceof TimeoutError) {
        return { t: "broke" };
      }
      if (e instanceof EndpointError) {
        refused = e.detail;
        return { t: "answered", status: e.status, retryAfterS: 0 };
      }
      throw e;
    }
    return { t: "answered", status: 200, retryAfterS: 0 };
  };

  /** The next frame of the open stream, as an event. */
  const read = async (): Promise<KEvent> => {
    try {
      const n = await lines?.next();
      if (n === undefined || n.done) return { t: "broke" };
      line = decodeJobLine(
        n.value,
        init.flow === "start" ? init.spec.idempotencyKey : undefined,
      );
    } catch (e) {
      if (e instanceof ProtocolError) {
        line = { frame: { t: "bad" }, note: e.detail };
      } else if (e instanceof TransportError || e instanceof TimeoutError) {
        return { t: "broke" };
      } else {
        throw e;
      }
    }
    return { t: "frame", frame: line.frame };
  };

  try {
    for (;;) {
      const wasFrame = ev === undefined && !aborted;
      const input: KEvent = aborted ? { t: "close" } : ev ?? await read();
      const r = k.step(st, input, Date.now(), randomDraw());
      st = r.state;
      ev = undefined;
      for (const a of r.actions) {
        switch (a.t) {
          case "start":
            if (init.flow === "start") {
              ev = await send({
                op: "start",
                scope: init.scope,
                id: init.id,
                spec: init.spec,
                hold: init.hold,
                silenceMs: a.silenceMs,
                ...(req.heartbeatSeconds === undefined
                  ? {}
                  : { heartbeatSeconds: req.heartbeatSeconds }),
              });
            }
            break;
          case "openAttach":
            ev = await send({
              op: "attach",
              scope: init.scope,
              id: init.id,
              offset: a.offset,
              mark: a.mark,
              silenceMs: a.silenceMs,
              ...(req.output === undefined ? {} : { output: req.output }),
              ...(req.heartbeatSeconds === undefined
                ? {}
                : { heartbeatSeconds: req.heartbeatSeconds }),
            });
            break;
          case "reconnecting":
            req.onReconnecting?.({
              attempts: a.attempts,
              sinceMs: Date.now() - a.sinceMs,
            });
            break;
          case "started": {
            const asked = init.flow === "start" ? init.spec.name : undefined;
            if (asked !== undefined && line?.name === undefined) {
              // An endpoint that does not echo the name ignored it: the job would be unfindable by it.
              await ops.kill(init.scope, [init.id], {
                remove: true,
                graceMs: DEFAULT_KILL_GRACE_MS,
              }).catch(() => {});
              throw new NotOfferedError(
                "the endpoint ignores job names: the job was stopped",
              );
            }
            if (asked !== undefined && line?.name !== asked) {
              // A replayed start: the job the key names has another name, and is left alone.
              throw new KeyConflictError(
                `job ${init.id}: the idempotency key started it as ${
                  JSON.stringify(line?.name)
                }, not ${JSON.stringify(asked)}`,
                init.id,
              );
            }
            yield {
              type: "started",
              pgid: line?.pgid ?? 0,
              mark: a.mark,
              ...(a.stdin ? { stdin: true } : {}),
              ...(line?.pty === undefined ? {} : { pty: line.pty }),
              ...(line?.name === undefined ? {} : { name: line.name }),
              ...(line?.run === undefined ? {} : { run: line.run }),
            };
            break;
          }
          case "attached":
            yield { type: "attached", mark: a.mark, from: a.from };
            break;
          case "shellExit":
            yield { type: "shell_exit", code: a.code };
            break;
          case "kill":
            // A kept start whose echo was refused: nothing else can name the job.
            await ops.kill(init.scope, [init.id], {
              remove: true,
              graceMs: DEFAULT_KILL_GRACE_MS,
            }).catch(() => {});
            break;
          case "closeStream":
            conn?.close();
            conn = undefined;
            lines = undefined;
            break;
          case "deliver":
            if (a.dropped > 0) yield { type: "gap", bytes: a.dropped };
            if (line?.data !== undefined && line.stream !== undefined) {
              yield {
                type: "output",
                data: line.data,
                stream: line.stream,
                at: a.at,
              };
            }
            break;
          case "deliverExit":
            if (a.dropped > 0) yield { type: "gap", bytes: a.dropped };
            yield a.killed
              ? { type: "signal", signal: a.signal, ...endedOf(line) }
              : { type: "exit", code: a.code, ...endedOf(line) };
            ev = { t: "exitTaken" };
            break;
          case "sleep":
            await sleep(a.untilMs - Date.now(), abortP);
            // The wait ends with the handle's latest size, so a size set while the stream was down is the
            // one the reattach sends, and then with the tick.
            if (term === undefined) ev = { t: "tick" };
            else {
              ev = { t: "resize", cols: term.cols, rows: term.rows };
              then = { t: "tick" };
            }
            break;
          case "resize":
            // The terminal's size, set where the kernel says (after an attach, or at once). A refusal is not
            // the handle's to act on: a job that ended or a terminal that hung up shows on the stream.
            await ops.resize(init.scope, init.id, a.cols, a.rows).catch(
              () => {},
            );
            break;
          case "fail":
            throw faultError(
              a.fault,
              a.status,
              a.fault === "protocol" && wasFrame ? (line?.note ?? "") : refused,
              init.id,
              conn?.retryAfterS ?? 0,
            );
          case "finish":
          case "detached":
            return;
          case "remove": {
            // Remove-on-exit-read (the kernel's policy): the job's own incarnation, after its end was taken.
            if (!policy.removeOnExit) {
              throw new ProtocolError(
                "the kernel asked for a remove that was not requested",
              );
            }
            ev = await sendRemove(a.mark);
            break;
          }
        }
      }
      if (ev === undefined && then !== undefined) {
        ev = then;
        then = undefined;
      }
    }
  } finally {
    req.signal?.removeEventListener("abort", onAbort);
    conn?.close();
  }
}
