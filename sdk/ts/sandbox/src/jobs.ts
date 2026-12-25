import { InvalidRequestError, JobGoneError, ProtocolError } from "./errors.js";
import { JobCalls } from "./job-calls.js";
import { infoOf, Job, PtyJob } from "./job.js";
import type { Hold, JobInfo } from "./job.js";
import { Kernel } from "./kernel/kernel.js";
import type {
  HeldOptions,
  JobSpec,
  JobStarted,
  PtySize,
  Survivor,
  Transport,
} from "./transport.js";

export interface JobStartOptions {
  /** 1 to 64 characters of `[0-9a-z_-]`: the job's name in its scope. Omitted: one is generated. */
  id?: string;
  /**
   * The start's idempotency key. Omitted: one is generated per `start()` call, before the first send, so a start
   * whose answer was lost is retried safely within the call. Pass your own to make a re-run of your whole program
   * return the same job: the same key and command answer the same job; the same id with another command is
   * {@link KeyConflictError}.
   */
  idempotencyKey?: string;
  cwd?: string;
  env?: Record<string, string>;
  label?: string;
  /** The name the job's output goes by in the logs (see {@link JobSpec.name}). */
  name?: string;
  /** The bytes of output the job keeps (see {@link JobSpec.retainBytes}). Default 8 MiB. */
  retainBytes?: number;
  /** Keep stdin open for `job.stdin`. Default false: EOF at once. Implied by `pty`. */
  stdin?: boolean;
  /**
   * Tie the job to this handle's connection until {@link Job.keep}: if the connection drops first (the process ends,
   * the network is cut), the sandbox kills the job's group (wire `hold: true`). Default false: the sandbox keeps it
   * from the start. The connection is held open in the background until `keep()` or the job's end, so a script that
   * never keeps a held job does not exit before it ends; `signal` aborts only the start, never a job that began.
   */
  hold?: boolean;
  /** Heartbeat of the start's stream, whole seconds 1 to 240. */
  heartbeatSeconds?: number;
  /** Aborts the start request. A job that already started is not killed: a retry with the same key returns it. */
  signal?: AbortSignal;
}

export interface PtyStartOptions extends JobStartOptions {
  /** Run under a pseudo-terminal of this size. Output arrives as stream `"pty"`. */
  pty: PtySize;
  /** A terminal job's stdin is always open. */
  stdin?: true;
}

const randomId = (): string => {
  const b = new Uint8Array(8);
  globalThis.crypto.getRandomValues(b);
  return Array.from(b, (x) => x.toString(16).padStart(2, "0")).join("");
};

/**
 * The jobs of one scope: commands the sandbox keeps. `start` returns a {@link Job}; `get` and `resume` rebuild one.
 * `sb.jobs` is the default scope; `sb.jobs.scope("ci")` is another view over the same sandbox. Every wire op,
 * under its wire name, is one level down at `sb.transport.jobs`.
 */
export class Jobs {
  readonly transport: Transport;
  /** This view's scope. */
  readonly name: string;
  readonly #calls: JobCalls;

  constructor(transport: Transport, name = "default") {
    this.transport = transport;
    this.name = name;
    this.#calls = new JobCalls(transport);
  }

  /** The same API over another scope. */
  scope(name: string): Jobs {
    return new Jobs(this.transport, name);
  }

  /**
   * Start a job the sandbox keeps from the start. It outlives your process and your connection.
   * `JobExistsError` for an id that exists; `DiskFullError` for a full disk.
   */
  start(
    command: string,
    args: string[],
    options: PtyStartOptions,
  ): Promise<PtyJob>;
  start(
    command: string,
    args?: string[],
    options?: JobStartOptions,
  ): Promise<Job>;
  async start(
    command: string,
    args: string[] = [],
    options: JobStartOptions & { pty?: PtySize } = {},
  ): Promise<Job> {
    if (options.pty !== undefined && options.stdin === false) {
      throw new InvalidRequestError(
        "a terminal job's stdin is always open: leave `stdin` out",
      );
    }
    const id = options.id ?? randomId();
    const spec: JobSpec = {
      command,
      args,
      ...(options.cwd === undefined ? {} : { cwd: options.cwd }),
      ...(options.env === undefined ? {} : { env: options.env }),
      ...(options.label === undefined ? {} : { label: options.label }),
      ...(options.name === undefined ? {} : { name: options.name }),
      ...(options.retainBytes === undefined
        ? {}
        : { retainBytes: options.retainBytes }),
      ...(options.stdin === true ? { stdinOpen: true } : {}),
      ...(options.pty === undefined ? {} : { pty: options.pty }),
      ...(options.idempotencyKey === undefined
        ? {}
        : { idempotencyKey: options.idempotencyKey }),
    };
    const req: HeldOptions = {
      ...(options.heartbeatSeconds === undefined
        ? {}
        : { heartbeatSeconds: options.heartbeatSeconds }),
      ...(options.signal === undefined ? {} : { signal: options.signal }),
    };
    const k = await Kernel.load();
    const { s, hold } = options.hold === true
      ? await this.#startHeld(id, spec, req)
      : {
        s: await this.#calls.start(this.name, id, spec, req),
        hold: undefined,
      };
    const at = {
      ...(hold === undefined ? {} : { hold }),
      scope: this.name,
      id,
      mark: s.mark,
      pid: s.pgid,
      position: 0,
      stdin: options.stdin === true || options.pty !== undefined,
      pty: options.pty === undefined
        ? undefined
        : { cols: options.pty.cols, rows: options.pty.rows },
    };
    return options.pty === undefined
      ? new Job(this.#calls, k, at)
      : new PtyJob(this.#calls, k, at);
  }

  /**
   * A held start: the stream's first frame names the job, and the stream then stays open, drained in the
   * background, until it is released (`keep`) or the job ends. A stream the sandbox cut ends the drain; the job
   * died with it and the handle's next call says so.
   */
  async #startHeld(
    id: string,
    spec: JobSpec,
    req: HeldOptions,
  ): Promise<{ s: JobStarted; hold: Hold }> {
    // Aborts the held stream. The caller's `signal` reaches it only until the job has started.
    const stop = new AbortController();
    const forward = (): void => stop.abort(req.signal?.reason);
    if (req.signal?.aborted) forward();
    else req.signal?.addEventListener("abort", forward, { once: true });
    const frames = this.#calls.startHeld(this.name, id, spec, {
      ...req,
      signal: stop.signal,
    });
    try {
      for (;;) {
        const n = await frames.next();
        if (n.done) {
          throw new ProtocolError(
            "the endpoint did not report the job's start",
          );
        }
        if (n.value.type !== "started") continue;
        req.signal?.removeEventListener("abort", forward);
        void (async () => {
          try {
            for (;;) if ((await frames.next()).done) return;
          } catch {
            // The stream ended or broke: the sandbox decides what became of the job, and the handle reports it.
          }
        })();
        return {
          s: { pgid: n.value.pgid, mark: n.value.mark },
          hold: { release: () => stop.abort() },
        };
      }
    } catch (e) {
      req.signal?.removeEventListener("abort", forward);
      stop.abort();
      throw e;
    }
  }

  /** The current incarnation of `id`, from offset 0. {@link JobGoneError} when there is none. */
  async get(id: string): Promise<Job> {
    const k = await Kernel.load();
    const w = (await this.#calls.list(this.name)).find((j) => j.id === id);
    if (w === undefined) {
      throw new JobGoneError(`job ${id} does not exist in ${this.name}`, id);
    }
    const at = {
      scope: this.name,
      id,
      mark: w.mark,
      pid: 0,
      position: 0,
      stdin: undefined,
      // A handle that was not the one to set the size sets none, so it never sends an older one over another viewer's.
      pty: w.pty === undefined ? undefined : { cols: 0, rows: 0 },
    };
    return w.pty === undefined
      ? new Job(this.#calls, k, at)
      : new PtyJob(this.#calls, k, at);
  }

  /**
   * Exactly the incarnation and the offset a {@link Job.cursor} named (it carries its own scope), after your own restart. An id that was reused
   * since is {@link JobGoneError}; a cursor that was cut or changed is {@link InvalidRequestError}.
   */
  async resume(cursor: string): Promise<Job> {
    const k = await Kernel.load();
    let c: { scope: string; id: string; mark: string; offset: number };
    try {
      c = k.decodeCursor(cursor);
    } catch (e) {
      throw new InvalidRequestError("not a job cursor", { cause: e });
    }
    const { scope, id, mark } = c;
    const w = (await this.#calls.list(scope)).find((j) => j.id === id);
    if (w === undefined || w.mark !== mark) {
      throw new JobGoneError(
        `job ${id} is gone: it was removed, or the id names another job now`,
        id,
      );
    }
    const at = {
      scope,
      id,
      mark,
      pid: 0,
      position: c.offset,
      stdin: undefined,
      // A handle that was not the one to set the size sets none, so it never sends an older one over another viewer's.
      pty: w.pty === undefined ? undefined : { cols: 0, rows: 0 },
    };
    return w.pty === undefined
      ? new Job(this.#calls, k, at)
      : new PtyJob(this.#calls, k, at);
  }

  /** Every job of the scope. */
  async list(): Promise<JobInfo[]> {
    return (await this.#calls.list(this.name)).map(infoOf);
  }

  /**
   * Delete every ended job of the scope. The ids removed. An id that names another job by the time of the remove is
   * left alone, its output with it, and is not among them.
   */
  async removeEnded(): Promise<string[]> {
    const ended = (await this.#calls.list(this.name))
      .filter((j) => j.state === "ended" || j.state === "lost");
    if (ended.length === 0) return [];
    const ids = ended.map((j) => j.id);
    const r = await this.#calls.remove(this.name, ids, {
      marks: Object.fromEntries(ended.map((j) => [j.id, j.mark])),
    });
    const skipped = new Set([...r.running, ...r.mismatch]);
    return ids.filter((id) => !skipped.has(id));
  }

  /** Kill every job of the scope and delete it. What survived. */
  async wipe(options: { graceMs?: number } = {}): Promise<Survivor[]> {
    return this.#calls.wipe(this.name, options);
  }
}
