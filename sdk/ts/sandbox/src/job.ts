import { Collector, utf8, UTF8_START, utf8End, utf8Step } from "./bytes.js";
import type { Utf8Held } from "./bytes.js";
import {
  ConflictError,
  EndedBeforeOutputError,
  InvalidRequestError,
  JobGoneError,
  JobRunningError,
  OutputLostError,
  ProtocolError,
  StdinAbortedError,
  StdinTakenError,
  TimeoutError,
} from "./errors.js";
import { held } from "./held.js";
import type { HeldInit, TermCell } from "./held.js";
import { checkPtySize, collectLimit, outputTooLarge } from "./job-calls.js";
import type { JobCalls } from "./job-calls.js";
import type { Kernel } from "./kernel/kernel.js";
import { Matcher } from "./match-output.js";
import { after, duration } from "./time.js";
import { JOB_SIGNALS } from "./transport.js";
import type {
  AttachOptions,
  JobFrame,
  JobInfoWire,
  JobState,
  Notify,
  StdinOptions,
  Survivor,
} from "./transport.js";

/** What you can send a job: the wire's set. */
export type SignalName =
  | "SIGHUP"
  | "SIGINT"
  | "SIGQUIT"
  | "SIGUSR1"
  | "SIGUSR2"
  | "SIGTERM"
  | "SIGKILL";

/**
 * How a job ended. `type` narrows it: a job either `exited` with a code, was `killed` by a signal, or was `lost`
 * (the sandbox no longer knows how it ended, after it restarted or lost the job's keeper).
 */
export type JobEnd =
  & {
    /** When the job ended: the time `info` reports, from the end's own frame; `null` from an endpoint that does not say. */
    endedAt: Date | null;
    /** As {@link RunResult.oomKilled}. */
    oomKilled?: boolean;
  }
  & (
    | {
      type: "exited";
      exitCode: number;
      signal: null;
      /** The shell's status as the wire reports it: the exit code, or 128 plus the signal number. */
      status: number;
    }
    | {
      type: "killed";
      exitCode: null;
      /** The Linux signal name that killed the shell (`"SIGKILL"`, `"SIGSEGV"`). */
      signal: string;
      status: number;
    }
    | { type: "lost"; exitCode: null; signal: null; status: null }
  );

/** A piece of a job's output. `T` is `Uint8Array`, or `string` with `encoding: "utf8"`. */
export interface Chunk<T = Uint8Array> {
  /** `"pty"` for a terminal job, whose output is one stream. */
  stream: "stdout" | "stderr" | "pty";
  data: T;
  /** The absolute offset of `data`'s first byte (a byte offset, also with text). */
  offset: number;
  /** The offset of the next byte. */
  end: number;
  /** Bytes lost immediately before this chunk (almost always 0), the attach's own `from` gap included. */
  dropped: number;
}

export interface OutputOptions {
  /**
   * Where to start, within this handle's incarnation (the handle holds the mark, so an offset can never land in a
   * reused id's new job). Default: the handle's position. `"seen"`: the offset recorded by {@link Job.markSeen}.
   * To continue after your own restart use {@link Jobs.resume} with {@link Job.cursor}, not a number.
   */
  from?: number | "seen";
  /**
   * Decode to text, each stream by itself. Default: bytes. A character split by a `break` is kept by the handle:
   * the next `output()` gives it whole, and {@link Job.cursor} stays before it (so a resume from that cursor can
   * give the other stream's later bytes a second time, and never loses any).
   */
  encoding?: "utf8";
  /** What a gap does: `"report"` (default: `chunk.dropped`) or `"error"` ({@link OutputLostError}). */
  gaps?: "report" | "error";
  /** Heartbeat of the stream, whole seconds 1 to 240. */
  heartbeatSeconds?: number;
  /** Called while the endpoint is out of reach and the handle keeps trying. A status, not an end. */
  onReconnecting?: AttachOptions["onReconnecting"];
  /** Aborting ends the iteration (detaches). It never kills the job. */
  signal?: AbortSignal;
}

export interface WaitOptions {
  /** Stop waiting after this long: {@link TimeoutError}. The job is never killed. */
  timeoutMs?: number;
  /** Delete this incarnation once its end was handed to you (default off). */
  remove?: boolean;
  heartbeatSeconds?: number;
  onReconnecting?: AttachOptions["onReconnecting"];
  signal?: AbortSignal;
}

/** Options of {@link Job.waitForOutput}: those of {@link Job.wait}, with nothing to remove. */
export type WaitForOutputOptions = Omit<WaitOptions, "remove">;

export interface CollectOptions {
  from?: number;
  remove?: boolean;
  /**
   * The most output to hold (default 16 MiB, as `exec`). More is {@link OutputTooLargeError}, which carries what
   * was read; the job is not removed.
   */
  maxBytes?: number;
  heartbeatSeconds?: number;
  onReconnecting?: AttachOptions["onReconnecting"];
  signal?: AbortSignal;
}

/** Everything a job wrote, and how it ended. */
export interface Collected {
  end: JobEnd;
  /** Both streams, in order. */
  output: Uint8Array;
  stdout: Uint8Array;
  stderr: Uint8Array;
  /** Bytes lost before they could be read. */
  dropped: number;
}

export interface KillOptions {
  /** Milliseconds between SIGTERM and SIGKILL (default 300). */
  graceMs?: number;
  /** Also delete the job once its group is gone. */
  remove?: boolean;
}

export interface KeepOptions {
  /** The job's number in a listing (the agent's); absent: only kept. */
  num?: number;
  kind?: string;
  /** The offset of the output a person has been shown. */
  seen?: number;
  /** Where the sandbox reports this job's state changes (see {@link Notify}). */
  notify?: Notify;
}

/** The connection that holds a job started with `hold: true`: closing it (before `keep`) kills the job's group. */
export interface Hold {
  release(): void;
}

/** A job as `list` and `info` report it. */
export interface JobInfo {
  id: string;
  /** `"gone"` is never a value: it is {@link JobGoneError}. */
  state: Exclude<JobState, "gone">;
  /** With `state: "unknown"`: the word a newer sandbox used. */
  rawState?: string;
  /** The incarnation; opaque. */
  mark: string;
  command: string;
  args: string[];
  label: string;
  /** The name its output goes by in the logs, and which run of it; null for a job started without one. */
  name: string | null;
  run: number | null;
  pty: { cols: number; rows: number } | null;
  /** Set once the shell has exited. */
  end: JobEnd | null;
  startedAt: Date;
  endedAt: Date | null;
  kept: boolean;
  num: number | null;
  kind: string | null;
  seen: number;
  /** The offset after the newest byte, and of the oldest byte still kept. */
  outputEnd: number;
  outputStart: number;
}

/**
 * The job's stdin. Its decisions (a retry, a busy answer, a gap, the 128 KiB limit) are the client kernel's (`write.rs`).
 *
 * `write` and `end` go out one at a time, in the order you called them. When one fails, those already queued behind it
 * fail with `ConflictError` and send nothing: no byte ever follows a hole. A write after a failure appends where the
 * stream then stands: `position()` says how much of the failed one is in it. The order is this handle's.
 * `writeAt` is at your own position and is not queued.
 *
 * A handle that does not know where the stream is (one from `get` or `resume`, or one whose last write failed or was
 * stopped) takes the stream before it writes: nothing an earlier write still has on its way can land after that. If
 * another writer takes it from this handle, the call is {@link StdinTakenError}.
 */
export interface JobStdin {
  /**
   * Appends at the handle's position. It waits as long as the job takes to read. `signal` stops the wait:
   * {@link StdinAbortedError}.
   */
  write(
    data: Uint8Array | string,
    options?: { signal?: AbortSignal },
  ): Promise<void>;
  /** Closes stdin (wire `eof`). */
  end(options?: { signal?: AbortSignal }): Promise<void>;
  /**
   * The bytes applied so far. A handle that does not know asks the sandbox, which only reads: a write still on its
   * way may raise the answer, and the next `write` goes from where the stream then stands.
   */
  position(): Promise<number>;
  /**
   * An explicit position, for a writer that tracks its own (wire `at`). One write is at most 128 KiB: more is
   * `InvalidRequestError` and nothing is sent.
   */
  writeAt(
    at: number,
    data: Uint8Array | string,
    options?: { eof?: boolean; signal?: AbortSignal },
  ): Promise<{ written: number; closed: boolean }>;
}

const SIGNAL_NAMES: Record<number, string> = {
  1: "SIGHUP",
  2: "SIGINT",
  3: "SIGQUIT",
  4: "SIGILL",
  5: "SIGTRAP",
  6: "SIGABRT",
  7: "SIGBUS",
  8: "SIGFPE",
  9: "SIGKILL",
  10: "SIGUSR1",
  11: "SIGSEGV",
  12: "SIGUSR2",
  13: "SIGPIPE",
  14: "SIGALRM",
  15: "SIGTERM",
  16: "SIGSTKFLT",
  17: "SIGCHLD",
  18: "SIGCONT",
  19: "SIGSTOP",
  20: "SIGTSTP",
  21: "SIGTTIN",
  22: "SIGTTOU",
  23: "SIGURG",
  24: "SIGXCPU",
  25: "SIGXFSZ",
  26: "SIGVTALRM",
  27: "SIGPROF",
  28: "SIGWINCH",
  29: "SIGIO",
  30: "SIGPWR",
  31: "SIGSYS",
};

/** The Linux name of signal `n`. The sandbox is Linux whatever the client is. */
export function signalName(n: number): string {
  return SIGNAL_NAMES[n] ?? `SIG${n}`;
}

/** A handle's text state: what each stream holds, and the output offset that is true of. */
interface TextState {
  upto: number;
  stdout: Utf8Held;
  stderr: Utf8Held;
}

/** How much of the end of the output {@link EndedBeforeOutputError} carries, in UTF-16 units. */
const OUTPUT_TAIL = 4096;

const endedAtOf = (s: number | undefined): Date | null =>
  s === undefined || s <= 0 ? null : new Date(s * 1000);

/** execd's status for a job whose end nobody saw: no exit status is negative. */
const LOST_CODE = -1;

function endOf(
  status: number,
  signal: number | undefined,
  ended: number | undefined,
  oomKilled: boolean | undefined,
): JobEnd {
  const endedAt = endedAtOf(ended);
  if (signal !== undefined) {
    return {
      type: "killed",
      exitCode: null,
      signal: signalName(signal),
      status,
      endedAt,
      ...(oomKilled === undefined ? {} : { oomKilled }),
    };
  }
  return status === LOST_CODE ? lost(endedAt, oomKilled) : {
    type: "exited",
    exitCode: status,
    signal: null,
    status,
    endedAt,
    ...(oomKilled === undefined ? {} : { oomKilled }),
  };
}

const lost = (
  endedAt: Date | null,
  oomKilled: boolean | undefined,
): JobEnd => ({
  type: "lost",
  exitCode: null,
  signal: null,
  status: null,
  endedAt,
  ...(oomKilled === undefined ? {} : { oomKilled }),
});

function endOfFrame(f: JobFrame): JobEnd | undefined {
  if (f.type === "exit") {
    return endOf(f.code, undefined, f.ended, f.oomKilled);
  }
  if (f.type === "signal") {
    return endOf(128 + f.signal, f.signal, f.ended, f.oomKilled);
  }
  return undefined;
}

/** A job as the wire lists it, in this surface's shape. */
export function infoOf(w: JobInfoWire): JobInfo {
  const end = w.state === "lost"
    ? lost(endedAtOf(w.ended), w.oomKilled)
    : w.code === null
    ? null
    : endOf(w.code, w.signal, w.ended, w.oomKilled);
  return {
    id: w.id,
    state: w.state === "gone" ? "lost" : w.state,
    ...(w.rawState === undefined ? {} : { rawState: w.rawState }),
    mark: w.mark,
    command: w.command,
    args: w.args,
    label: w.label,
    name: w.name ?? null,
    run: w.run ?? null,
    pty: w.pty === undefined ? null : { cols: w.pty.cols, rows: w.pty.rows },
    end,
    startedAt: new Date(w.started * 1000),
    endedAt: w.ended > 0 ? new Date(w.ended * 1000) : null,
    kept: w.kept,
    num: w.num,
    kind: w.kind,
    seen: w.seen,
    outputEnd: w.outputEnd,
    outputStart: w.outputStart,
  };
}

function offsetOf(name: string, v: number): number {
  if (!Number.isSafeInteger(v) || v < 0) {
    throw new InvalidRequestError(`\`${name}\` must be a non-negative integer`);
  }
  return v;
}

/** An abort signal that fires after `ms` or when `outer` does, and what to release. */
function deadline(
  ms: number | undefined,
  outer: AbortSignal | undefined,
  missed = "the job did not end",
): { signal: AbortSignal | undefined; done(): void } {
  if (ms === undefined) return { signal: outer, done: () => {} };
  const c = new AbortController();
  const cancel = after(
    duration("timeoutMs", ms),
    () => c.abort(new TimeoutError(`${missed} within ${ms} ms`)),
  );
  const onOuter = (): void => c.abort(outer?.reason);
  if (outer?.aborted) onOuter();
  outer?.addEventListener("abort", onOuter, { once: true });
  return {
    signal: c.signal,
    done: () => {
      cancel();
      outer?.removeEventListener("abort", onOuter);
    },
  };
}

/** After a stream detached: an abort is the caller's answer, so it is thrown as what it carries. */
function throwIfAborted(signal: AbortSignal | undefined): void {
  if (signal?.aborted) {
    throw signal.reason ?? new DOMException("aborted", "AbortError");
  }
}

/**
 * One job of the sandbox: a value (scope, id, mark, position) that holds no connection. Iterate
 * {@link Job.output} and it opens a stream the client kernel keeps alive; stop and it detaches. A job is owned by
 * the sandbox, so dropping a handle or breaking out of `output()` never kills it. Rebuild a handle from
 * {@link Job.cursor} with {@link Jobs.resume}.
 */
export class Job {
  readonly id: string;
  readonly scope: string;
  /** The job's leading process group. 0 for a handle from `get` or `resume`. */
  readonly pid: number;
  /** The incarnation of the id this handle names. */
  readonly mark: string;
  readonly stdin: JobStdin;
  /** @internal */
  protected readonly calls: JobCalls;
  /** @internal */
  protected readonly kernel: Kernel;
  /** The terminal's latest size, for a job on one: shared with every stream this handle follows. */
  readonly #term: TermCell | undefined;
  #position: number;
  #end: JobEnd | undefined;
  #written: number | undefined;
  /** The text of the output decoded up to `upto`: the bytes of a character that is not whole yet, per stream. */
  #text: TextState | undefined;
  /** The stdin calls not yet over, in the order they were made: each can be failed before its turn. */
  #queue = new Set<{ drop(error: unknown): void }>();
  /** The end of the last stdin call's turn. */
  #turn: Promise<void> = Promise.resolve();
  /** The fence this handle's last take was given. */
  #fence: number | undefined;
  /** How many stdin calls ended with their outcome unknown: a call that began before one does not clear it. */
  #lost = 0;
  /** The connection a `hold: true` start keeps open until {@link Job.keep}. */
  #hold: Hold | undefined;

  /** @internal The terminal's size cell: a terminal handle's alone. */
  protected get size(): TermCell {
    return this.#term ?? { cols: 0, rows: 0 };
  }

  /** @internal Use {@link Jobs.start}, {@link Jobs.get} or {@link Jobs.resume}. */
  constructor(
    calls: JobCalls,
    kernel: Kernel,
    at: {
      scope: string;
      id: string;
      mark: string;
      pid: number;
      position: number;
      stdin: boolean | undefined;
      /** The terminal's size this handle holds (0 and 0: a terminal whose size it was not told). */
      pty: TermCell | undefined;
      /** The connection a `hold: true` start holds: released by {@link Job.keep}. */
      hold?: Hold;
    },
  ) {
    this.calls = calls;
    this.#hold = at.hold;
    this.kernel = kernel;
    this.scope = at.scope;
    this.id = at.id;
    this.mark = at.mark;
    this.pid = at.pid;
    this.#position = at.position;
    this.#term = at.pty === undefined ? undefined : { ...at.pty };
    this.#written = at.stdin === true ? 0 : undefined;
    this.stdin = {
      write: (d, o) => {
        // Copied now: the caller's buffer is theirs again while this waits its turn.
        const bytes = typeof d === "string" ? utf8(d) : new Uint8Array(d);
        return this.#inOrder(
          () => this.#write(bytes, false, o?.signal),
          bytes.length,
          o?.signal,
        );
      },
      end: (o) =>
        this.#inOrder(
          () => this.#write(new Uint8Array(), true, o?.signal),
          0,
          o?.signal,
        ),
      position: () => this.#stdinPosition(),
      writeAt: (at2, d, o) => this.#writeAt(at2, d, o?.eof === true, o?.signal),
    };
  }

  /**
   * Where this handle has delivered output up to, as a string to keep (`j1.scope.id.mark.offset.check`). Computed
   * on read, so a loop that never reads it allocates nothing.
   */
  get cursor(): string {
    const k = this.kernel;
    return k.cursorOf(
      k.stateForAttach(this.mark, this.#resume),
      this.scope,
      this.id,
    );
  }

  /** @internal The furthest offset this handle delivered. */
  get position(): number {
    return this.#position;
  }

  /** Where to read on from so that nothing is lost: before any byte held for a character that is not whole. */
  get #resume(): number {
    const t = this.#text;
    if (t?.upto !== this.#position) return this.#position;
    let from = this.#position;
    for (const h of [t.stdout, t.stderr]) {
      if (h.bytes.length > 0) from = Math.min(from, h.at);
    }
    return from;
  }

  #init(offset: number): HeldInit {
    return {
      flow: "attach",
      scope: this.scope,
      id: this.id,
      offset,
      ...(this.#term === undefined ? {} : { term: this.#term }),
    };
  }

  /**
   * The job's output from `from` (default: this handle's position) to its end. A cut stream is reopened where it
   * stopped, with no code from you. Breaking out detaches; the job runs on. Several iterations at once are
   * independent streams.
   */
  output(
    options: OutputOptions & { encoding: "utf8" },
  ): AsyncGenerator<Chunk<string>, void, void>;
  output(options?: OutputOptions): AsyncGenerator<Chunk, void, void>;
  // The implementation signature: both of the above.
  async *output(
    options: OutputOptions = {},
  ): AsyncGenerator<Chunk<Uint8Array | string>, void, void> {
    const asked = options.from === "seen"
      ? (await this.info()).seen
      : options.from === undefined
      ? undefined
      : offsetOf("from", options.from);
    const decoding = options.encoding === "utf8";
    // Text goes on from the handle's position with the bytes it holds; anything else starts before them.
    let text: TextState | undefined = decoding
        && this.#text?.upto === this.#position
        && (asked === undefined || asked === this.#position)
      ? this.#text
      : undefined;
    const from = asked ?? (text ? this.#position : this.#resume);
    if (decoding) {
      text ??= { upto: from, stdout: UTF8_START, stderr: UTF8_START };
    }
    let dropped = 0;
    const frames = held(this.calls.transport.jobs, this.#init(from), {
      mark: this.mark,
      ...this.#req(options),
    });
    try {
      for await (const f of frames) {
        if (f.type === "gap") {
          if (options.gaps === "error") {
            throw new OutputLostError(
              `${f.bytes} bytes of job ${this.id}'s output were lost`,
              f.bytes,
              this.#position,
            );
          }
          dropped += f.bytes;
          // A character held across a gap has lost its end.
          if (text) {
            text = {
              upto: text.upto,
              stdout: { ...UTF8_START, begun: text.stdout.begun },
              stderr: { ...UTF8_START, begun: text.stderr.begun },
            };
          }
        } else if (f.type === "output") {
          const at = f.at ?? this.#position;
          const end = at + f.data.length;
          this.#advance(end);
          const stream = this.#term !== undefined ? "pty" : f.stream;
          let data: Uint8Array | string = f.data;
          if (text) {
            const step = utf8Step(text[f.stream], f.data, at);
            data = step.text;
            text = { ...text, upto: end, [f.stream]: step.held };
          }
          // Kept before the yield, so a `break` there leaves the handle knowing what it holds.
          if (end === this.#position) this.#text = text;
          yield { stream, data, offset: at, end, dropped };
          dropped = 0;
        } else {
          const e = endOfFrame(f);
          if (e) this.#end = e;
        }
      }
    } finally {
      await frames.return();
    }
    throwIfAborted(options.signal);
    if (text) {
      for (const s of ["stdout", "stderr"] as const) {
        const rest = utf8End(text[s]);
        if (rest !== "") {
          text = { ...text, [s]: UTF8_START };
          if (text.upto === this.#position) this.#text = text;
          yield {
            stream: this.#term !== undefined ? "pty" : s,
            data: rest,
            offset: this.#position,
            end: this.#position,
            dropped: 0,
          };
        }
      }
    }
    if (dropped > 0) {
      // A gap closed the output with no byte after it: a chunk with no data says so.
      yield {
        stream: this.#term !== undefined ? "pty" : "stdout",
        data: decoding ? "" : new Uint8Array(),
        offset: this.#position,
        end: this.#position,
        dropped,
      };
    }
  }

  get #marks(): Record<string, string> {
    return { [this.id]: this.mark };
  }

  #advance(end: number): void {
    if (end <= this.#position) return;
    this.#position = end;
    // What is held for a character belongs to the position it was decoded up to.
    this.#text = undefined;
  }

  #req(o: {
    heartbeatSeconds?: number;
    onReconnecting?: AttachOptions["onReconnecting"];
    signal?: AbortSignal;
  }): AttachOptions {
    return {
      ...(o.heartbeatSeconds === undefined
        ? {}
        : { heartbeatSeconds: o.heartbeatSeconds }),
      ...(o.onReconnecting === undefined
        ? {}
        : { onReconnecting: o.onReconnecting }),
      ...(o.signal === undefined ? {} : { signal: o.signal }),
    };
  }

  /** `output()` to the end plus {@link Job.wait}, in one result. */
  async collect(options: CollectOptions = {}): Promise<Collected> {
    const out = new Collector(collectLimit(options.maxBytes));
    let dropped = 0;
    let end: JobEnd | undefined;
    const from = offsetOf("from", options.from ?? this.#resume);
    const frames = held(this.calls.transport.jobs, this.#init(from), {
      mark: this.mark,
      removeOnExit: options.remove === true,
      ...this.#req(options),
    });
    try {
      for await (const f of frames) {
        if (f.type === "gap") dropped += f.bytes;
        else if (f.type === "output") {
          if (!out.add(f.data, f.stream === "stderr")) {
            throw outputTooLarge(this.id, out, dropped);
          }
          this.#advance((f.at ?? this.#position) + f.data.length);
        } else end = endOfFrame(f) ?? end;
      }
    } finally {
      await frames.return();
    }
    throwIfAborted(options.signal);
    if (end === undefined) {
      throw new ProtocolError("the job stream ended before the job's end");
    }
    this.#end = end;
    const read = out.take();
    return {
      end,
      output: read.output,
      get stdout() {
        return read.stdout;
      },
      get stderr() {
        return read.stderr;
      },
      dropped,
    };
  }

  /**
   * The job's end. Memoized and side-effect free: it never consumes output and never kills. `remove: true` deletes
   * this incarnation once the end was handed to you.
   */
  async wait(options: WaitOptions = {}): Promise<JobEnd> {
    if (this.#end !== undefined && options.remove !== true) return this.#end;
    const d = deadline(options.timeoutMs, options.signal);
    let end: JobEnd | undefined;
    const frames = held(this.calls.transport.jobs, this.#init(0), {
      mark: this.mark,
      output: false,
      removeOnExit: options.remove === true,
      ...this.#req({ ...options, ...(d.signal ? { signal: d.signal } : {}) }),
    });
    try {
      for await (const f of frames) end = endOfFrame(f) ?? end;
    } finally {
      await frames.return();
      d.done();
    }
    throwIfAborted(d.signal);
    if (end === undefined) {
      throw new ProtocolError("the job stream ended before the job's end");
    }
    this.#end = end;
    return end;
  }

  /**
   * Resolve once the job has printed `pattern` on stdout or stderr (each is searched by itself, as UTF-8). It reads
   * from the oldest output still kept, so what was printed before the call counts, and it leaves the handle's
   * position alone. It never kills the job.
   *
   * A string is found however the output is cut into chunks. A `RegExp` is matched against output as it arrives,
   * so `$` means the end of what has arrived (end a pattern with `\n` to wait for a whole line), and a match
   * longer than {@link REGEXP_WINDOW} may be missed.
   *
   * If the job ends first: {@link EndedBeforeOutputError}, with how it ended and the end of its output; its
   * `dropped` says when output was lost, and so the pattern may have been printed. `timeoutMs` is
   * {@link TimeoutError}.
   */
  async waitForOutput(
    pattern: string | RegExp,
    options: WaitForOutputOptions = {},
  ): Promise<void> {
    if (pattern === "") {
      throw new InvalidRequestError("nothing to wait for: the text is empty");
    }
    const what = typeof pattern === "string"
      ? JSON.stringify(pattern.slice(0, 200))
      : String(pattern).slice(0, 200);
    const d = deadline(
      options.timeoutMs,
      options.signal,
      `job ${this.id} did not print ${what}`,
    );
    const streams = {
      stdout: { match: new Matcher(pattern), decoder: new TextDecoder() },
      stderr: { match: new Matcher(pattern), decoder: new TextDecoder() },
    };
    let tail = "";
    let dropped = 0;
    let end: JobEnd | undefined;
    const frames = held(this.calls.transport.jobs, this.#init(0), {
      mark: this.mark,
      ...this.#req({ ...options, ...(d.signal ? { signal: d.signal } : {}) }),
    });
    try {
      for await (const f of frames) {
        if (f.type === "gap") {
          dropped += f.bytes;
          for (const s of Object.values(streams)) {
            s.match.gap();
            s.decoder = new TextDecoder();
          }
        } else if (f.type === "output") {
          const s = streams[f.stream];
          const text = s.decoder.decode(f.data, { stream: true });
          if (s.match.push(text)) return;
          tail = (tail + text).slice(-OUTPUT_TAIL);
        } else end = endOfFrame(f) ?? end;
      }
    } finally {
      await frames.return();
      d.done();
    }
    throwIfAborted(d.signal);
    if (end === undefined) {
      throw new ProtocolError("the job stream ended before the job's end");
    }
    this.#end = end;
    // A character the output ended in the middle of.
    for (const s of Object.values(streams)) {
      const rest = s.decoder.decode();
      if (rest !== "" && s.match.push(rest)) return;
    }
    throw new EndedBeforeOutputError(this.id, what, end, tail, dropped);
  }

  /** The job as the sandbox lists it now. {@link JobGoneError} when it is gone or the id names another incarnation. */
  async info(): Promise<JobInfo> {
    const all = await this.calls.list(this.scope);
    const w = all.find((j) => j.id === this.id);
    if (w === undefined || w.mark !== this.mark) {
      throw new JobGoneError(
        `job ${this.id} is gone: it does not exist, was removed, or the id names another job now`,
        this.id,
      );
    }
    return infoOf(w);
  }

  /**
   * Stop the job and every process it spawned: SIGTERM to the group, a grace, SIGKILL. Returns what survived.
   * Killing an ended job is a no-op.
   */
  async kill(options: KillOptions = {}): Promise<Survivor[]> {
    return this.calls.kill(this.scope, [this.id], {
      marks: this.#marks,
      ...(options.graceMs === undefined ? {} : { graceMs: options.graceMs }),
      ...(options.remove === undefined ? {} : { remove: options.remove }),
    });
  }

  /** Send one signal to the group, with no grace. `true` if the job was running and was signalled. */
  async signal(name: SignalName): Promise<boolean> {
    if (!JOB_SIGNALS.includes(name)) {
      throw new InvalidRequestError(
        `unknown signal ${JSON.stringify(name)}: one of ${
          JOB_SIGNALS.join(", ")
        }`,
      );
    }
    const sent = await this.calls.signal(this.scope, [this.id], name, {
      marks: this.#marks,
    });
    return sent.includes(this.id);
  }

  /**
   * Delete this incarnation of the job and its output. A running job is {@link JobRunningError}; an id that
   * names another job now is {@link JobGoneError}; an id with no job is a no-op.
   */
  async remove(): Promise<void> {
    const r = await this.calls.remove(this.scope, [this.id], {
      marks: this.#marks,
    });
    if (r.running.includes(this.id)) {
      throw new JobRunningError(
        `job ${this.id} is running: kill it first`,
        this.id,
      );
    }
    if (r.mismatch.includes(this.id)) {
      throw new JobGoneError(
        `job ${this.id}: the id names another job now`,
        this.id,
      );
    }
  }

  /**
   * Hand the job to the sandbox for good (wire `keep`), recording `num`, `kind` and `seen`, and `notify` where
   * the sandbox reports its state changes. A job started with `hold: true` lives until this resolves: it then
   * outlives this handle's connection, which is released. Kept again, the latest `keep` governs (one without
   * `notify` removes it).
   */
  async keep(options: KeepOptions = {}): Promise<void> {
    await this.calls.keep(this.scope, this.id, options, { mark: this.mark });
    // Only after the sandbox has recorded it: a stream closed first would kill the job.
    this.#hold?.release();
    this.#hold = undefined;
  }

  /** Record the offset of the output a person has been shown (wire `seen`), for `output({ from: "seen" })`. */
  async markSeen(offset: number): Promise<void> {
    await this.calls.seen(this.scope, this.id, offsetOf("offset", offset), {
      mark: this.mark,
    });
  }

  async #stdinPosition(): Promise<number> {
    if (this.#written !== undefined) return this.#written;
    try {
      const w = await this.calls.writeStdin(
        this.scope,
        this.id,
        0,
        new Uint8Array(),
        false,
        this.#stdinOptions(false, undefined),
      );
      return w.written;
    } catch (e) {
      // Another writer has the stream: what it holds is in the refusal.
      if (e instanceof StdinTakenError && e.position !== undefined) {
        return e.position;
      }
      throw e;
    }
  }

  #stdinOptions(
    take: boolean,
    signal: AbortSignal | undefined,
  ): StdinOptions {
    return {
      mark: this.mark,
      ...(take ? { take } : {}),
      ...(this.#fence === undefined ? {} : { fence: this.#fence }),
      ...(signal === undefined ? {} : { signal }),
    };
  }

  /**
   * Run `send` after the stdin calls made before it. When a call fails, the ones made before the failure was known
   * fail with it, unsent. A call whose `signal` aborts before its turn fails there and then.
   */
  #inOrder(
    send: () => Promise<void>,
    length: number,
    signal: AbortSignal | undefined,
  ): Promise<void> {
    return new Promise((resolve, reject) => {
      let waiting = true;
      let over = false;
      const me = {
        drop: (error: unknown): void => {
          over = true;
          signal?.removeEventListener("abort", stop);
          this.#queue.delete(me);
          reject(error);
        },
      };
      const fail = (error: unknown): void => {
        this.#failBehind(me, error);
        me.drop(error);
      };
      const stop = (): void => {
        if (!waiting || over) return;
        fail(
          new StdinAbortedError(this.id, 0, true, length, {
            cause: signal?.reason,
          }),
        );
      };
      this.#queue.add(me);
      signal?.addEventListener("abort", stop, { once: true });
      // Later, so that the calls made right after this one are queued behind it and fail with it.
      if (signal?.aborted) queueMicrotask(stop);
      this.#turn = this.#turn.then(async () => {
        if (over) return;
        waiting = false;
        try {
          await send();
          this.#queue.delete(me);
          resolve();
        } catch (error) {
          fail(error);
        }
      });
    });
  }

  /** Fail every stdin call queued behind `failed`: its bytes would follow a hole. */
  #failBehind(failed: { drop(error: unknown): void }, error: unknown): void {
    let behind = false;
    for (const call of this.#queue) {
      if (behind) {
        call.drop(
          new ConflictError(
            `job ${this.id}: stdin: not sent, because a write before it failed and these bytes would follow a hole (${
              error instanceof Error ? error.message : String(error)
            })`,
            { cause: error },
          ),
        );
      }
      behind ||= call === failed;
    }
  }

  async #write(
    data: Uint8Array,
    eof: boolean,
    signal: AbortSignal | undefined,
  ): Promise<void> {
    await this.#writeAt(this.#written, data, eof, signal);
  }

  /** With no `at`: from where the stream stands. */
  async #writeAt(
    at: number | undefined,
    data: Uint8Array | string,
    eof: boolean,
    signal: AbortSignal | undefined,
  ): Promise<{ written: number; closed: boolean }> {
    const bytes = typeof data === "string" ? utf8(data) : data;
    const lost = this.#lost;
    try {
      const w = await this.calls.writeStdin(
        this.scope,
        this.id,
        at,
        bytes,
        eof,
        this.#stdinOptions(this.#written === undefined, signal),
      );
      this.#fence = w.fence;
      if (lost === this.#lost) this.#written = w.written;
      return { written: w.written, closed: w.closed };
    } catch (e) {
      // Unless nothing was sent, how much landed, and what is still on its way, is unknown: the next write takes
      // the stream.
      if (
        !(e instanceof StdinAbortedError && e.exact)
        && !(e instanceof InvalidRequestError)
      ) {
        this.#lost++;
        this.#written = undefined;
      }
      throw e;
    }
  }
}

/**
 * A job on a terminal: its output is one stream (`"pty"`) and stdin is the terminal's input. It keeps the
 * latest size it set and sends it again after every reattach, before any output (the client kernel's
 * `ResizeOnOpen`): a terminal whose window changed while its stream was down is the size its viewer left.
 */
export class PtyJob extends Job {
  /**
   * Set the terminal's size. Absolute, so a retry changes nothing; it is also the size every later attach of this
   * handle sends first. `cols` and `rows` are integers from 1 to 1024, else {@link InvalidRequestError} and
   * nothing is sent. Whether the size goes out now is the kernel's: a stream that is reopening sends it at its
   * reattach instead.
   */
  async resize(cols: number, rows: number): Promise<void> {
    checkPtySize({ cols, rows });
    this.size.cols = cols;
    this.size.rows = rows;
    // One handle, no stream: asked of the kernel as the one that holds the job and is not reopening.
    const at = this.kernel.stateForAttach("", 0, { term: true, cols, rows });
    const r = this.kernel.step(at, { t: "resize", cols, rows }, Date.now(), 0);
    for (const a of r.actions) {
      if (a.t === "resize") {
        await this.calls.resize(this.scope, this.id, a.cols, a.rows, {
          mark: this.mark,
        });
      }
    }
  }
}
