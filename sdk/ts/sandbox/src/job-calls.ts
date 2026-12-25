import { Collector } from "./bytes.js";
import {
  InvalidRequestError,
  JobGoneError,
  OutputTooLargeError,
  ProtocolError,
} from "./errors.js";
import { held } from "./held.js";
import { DEFAULT_KILL_GRACE_MS, isJobId } from "./transport.js";
import type {
  AttachOptions,
  HeldOptions,
  JobChunk,
  JobFrame,
  JobInfoWire,
  JobSpec,
  JobStarted,
  KeepFields,
  MarkOptions,
  MarksOptions,
  PtySize,
  RemoveOptions,
  RemoveResult,
  ReqOptions,
  StdinOptions,
  StdinWritten,
  Survivor,
  Transport,
} from "./transport.js";

/** The most output one `read` returns by default. */
export const READ_MAX = 128 * 1024;

export interface JobReadOptions extends ReqOptions {
  offset?: number;
  max?: number;
}

export interface KillOptions extends MarksOptions {
  /** Also delete each job whose group is empty afterwards. */
  remove?: boolean;
  /** Milliseconds between SIGTERM and SIGKILL (wire `grace_ms`); default 300. */
  graceMs?: number;
}

export interface WipeOptions extends ReqOptions {
  /** Milliseconds between SIGTERM and SIGKILL (wire `grace_ms`); default 300. */
  graceMs?: number;
}

/** The most output `collect` holds, unless `maxBytes` says otherwise: the exec response cap. */
export const DEFAULT_MAX_COLLECT_BYTES = 16 * 1024 * 1024;

/** The limit `collect` was given, checked. */
export function collectLimit(maxBytes: number | undefined): number {
  const max = maxBytes ?? DEFAULT_MAX_COLLECT_BYTES;
  if (!Number.isSafeInteger(max) || max < 0) {
    throw new InvalidRequestError("`maxBytes` must be a non-negative integer");
  }
  return max;
}

export function outputTooLarge(
  id: string,
  out: Collector,
  dropped: number,
): OutputTooLargeError {
  const read = out.take();
  return new OutputTooLargeError(
    `job ${id}: its output passed the ${out.max}-byte limit of collect(); the job is untouched. `
      + "Raise `maxBytes`, or read it with output()",
    Object.assign(read, { dropped }),
  );
}

/** What following a job to its end collected. */
export interface JobOutput {
  /** The job's status: its exit code, or 128+N for signal N. */
  exitCode: number;
  /** The signal that killed the shell; absent for a shell that exited, whatever its code. */
  signal?: number;
  output: Uint8Array;
  /** The bytes of `output` that came on stderr frames. */
  stderr: Uint8Array;
  /** Bytes of output dropped before they could be read. */
  gap: number;
  /** The job's mark and where the stream started (the `attached` frame). */
  attached?: { mark: string; from: number };
}

function validScope(scope: string): void {
  if (typeof scope !== "string" || !/^[0-9a-z-]{1,64}$/.test(scope)) {
    throw new InvalidRequestError(
      "a job scope is 1 to 64 characters of [0-9a-z-]",
    );
  }
}

function validId(id: string): void {
  if (typeof id !== "string" || !isJobId(id)) {
    throw new InvalidRequestError(
      `bad job id ${JSON.stringify(id)}: 1 to 64 characters of [0-9a-z_-]`,
    );
  }
}

/** A terminal's cols and rows are integers from 1 to 1024. */
export function checkPtySize(p: PtySize): void {
  for (const n of [p.cols, p.rows]) {
    if (!Number.isInteger(n) || n < 1 || n > 1024) {
      throw new InvalidRequestError(
        "pty: cols and rows are integers from 1 to 1024",
      );
    }
  }
}

function validKey(key: string): void {
  if (typeof key !== "string" || !/^[0-9A-Za-z._:-]{1,128}$/.test(key)) {
    throw new InvalidRequestError(
      `bad idempotency key ${
        JSON.stringify(key)
      }: 1 to 128 characters of [0-9A-Za-z._:-]`,
    );
  }
}

/** The spec with its idempotency key: the caller's, checked, else a fresh one (one per call, before the first send). */
async function keyed(spec: JobSpec): Promise<JobSpec> {
  if (spec.idempotencyKey !== undefined) {
    validKey(spec.idempotencyKey);
    return spec;
  }
  // Absent on some runtimes, whatever the types say.
  const c: Crypto | undefined = globalThis.crypto;
  const key = c?.randomUUID
    ? c.randomUUID()
    : (await import("node:crypto")).randomUUID();
  return { ...spec, idempotencyKey: key };
}

/** What a start's spec must be before anything is sent. */
function checkSpec(spec: JobSpec): void {
  if (spec.pty !== undefined) checkPtySize(spec.pty);
  if (spec.name !== undefined && !isJobId(spec.name)) {
    throw new InvalidRequestError(
      `bad job name ${
        JSON.stringify(spec.name)
      }: 1 to 64 characters of [0-9a-z_-]`,
    );
  }
  const keep = spec.retainBytes;
  if (keep !== undefined && !(Number.isSafeInteger(keep) && keep > 0)) {
    throw new InvalidRequestError("`retainBytes` must be a positive integer");
  }
}

function count(name: string, v: number | undefined, dflt: number): number {
  if (v === undefined) return dflt;
  if (!Number.isInteger(v) || v < 0) {
    throw new InvalidRequestError(`\`${name}\` must be a non-negative integer`);
  }
  return v;
}

/**
 * Layer 2: jobs over ANY {@link Transport}. A job is a command the sandbox keeps: it runs until it
 * exits, is killed or its scope is wiped, and any client can list it, read its output from an
 * offset and kill it. The sandbox keeps them; this validates and forwards.
 */
export class JobCalls {
  readonly transport: Transport;

  constructor(transport: Transport) {
    this.transport = transport;
  }

  /**
   * Start a job the sandbox keeps from the start; returns its process group and mark. An id that exists is
   * {@link JobExistsError}; a full disk is {@link DiskFullError}. The start carries an idempotency key
   * (`spec.idempotencyKey`, or one generated for this call): sent again, it answers the same job and runs
   * nothing, and the key of another command is {@link KeyConflictError} (`409`); an endpoint that ignores
   * keys is {@link NotOfferedError}.
   */
  async start(
    scope: string,
    id: string,
    spec: JobSpec,
    req: ReqOptions = {},
  ): Promise<JobStarted> {
    validScope(scope);
    validId(id);
    checkSpec(spec);
    const frames = held(
      this.transport.jobs,
      { flow: "start", scope, id, spec: await keyed(spec), hold: false },
      req,
    );
    for await (const f of frames) {
      if (f.type === "started") {
        return {
          pgid: f.pgid,
          mark: f.mark,
          ...(f.name === undefined ? {} : { name: f.name }),
          ...(f.run === undefined ? {} : { run: f.run }),
        };
      }
    }
    throw new ProtocolError("the endpoint did not report the job's start");
  }

  /**
   * Start a job held by the returned stream (wire `hold: true`): frames in order, the first
   * `started`, the last `exit` or `signal`. If the stream stops before the last frame and the job
   * was not {@link JobCalls.keep}t, the sandbox kills its group.
   */
  async *startHeld(
    scope: string,
    id: string,
    spec: JobSpec,
    req: HeldOptions = {},
  ): AsyncGenerator<JobFrame> {
    validScope(scope);
    validId(id);
    checkSpec(spec);
    yield* held(
      this.transport.jobs,
      { flow: "start", scope, id, spec: await keyed(spec), hold: true },
      req,
    );
  }

  /** Every job in the scope. */
  async list(scope: string, req: ReqOptions = {}): Promise<JobInfoWire[]> {
    validScope(scope);
    return this.transport.jobs.list(scope, req);
  }

  /**
   * Up to `max` bytes of output from `offset`, and the job's state. A job that does not exist or
   * was removed (wire state `gone`) is {@link JobGoneError}; level 3 (`transport.jobs.read`) keeps
   * the wire's `gone` state.
   */
  async read(
    scope: string,
    id: string,
    options: JobReadOptions = {},
  ): Promise<JobChunk> {
    validScope(scope);
    validId(id);
    const offset = count("offset", options.offset, 0);
    const max = count("max", options.max, READ_MAX);
    const chunk = await this.transport.jobs.read(scope, id, offset, max, {
      ...(options.heartbeatSeconds !== undefined
        ? { heartbeatSeconds: options.heartbeatSeconds }
        : {}),
    });
    if (chunk.state === "gone") {
      throw new JobGoneError(
        `job ${id} is gone: it does not exist or was removed`,
        id,
      );
    }
    return chunk;
  }

  /**
   * Follow a job's output from `offset` to its end: frames in order, the last one `exit` or
   * `signal`. Stopping early detaches and never kills the job. (The transport wire call is
   * {@link Transport.jobs}.attach; this surface names the stream `follow` so it is not confused
   * with {@link JobCalls.collect}.) A job that does not exist is {@link JobGoneError}. A cut or silent
   * stream is reopened at the offset reached, by the client kernel (`crates/job-client`); a handle that
   * cannot reopen says so through `onReconnecting` and keeps trying.
   */
  async *follow(
    scope: string,
    id: string,
    offset = 0,
    req: AttachOptions = {},
  ): AsyncGenerator<JobFrame> {
    validScope(scope);
    validId(id);
    count("offset", offset, 0);
    yield* held(
      this.transport.jobs,
      { flow: "attach", scope, id, offset },
      req,
    );
  }

  /** {@link JobCalls.follow} to the end, collected into one {@link JobOutput}. */
  async collect(
    scope: string,
    id: string,
    offset = 0,
    req: AttachOptions & { maxBytes?: number } = {},
  ): Promise<JobOutput> {
    const { maxBytes, ...attach } = req;
    const out = new Collector(collectLimit(maxBytes));
    let gap = 0;
    let attached: { mark: string; from: number } | undefined;
    const done = (exitCode: number, signal?: number): JobOutput => {
      const read = out.take();
      return {
        exitCode,
        ...(signal === undefined ? {} : { signal }),
        output: read.output,
        get stderr() {
          return read.stderr;
        },
        gap,
        ...(attached ? { attached } : {}),
      };
    };
    for await (const f of this.follow(scope, id, offset, attach)) {
      if (f.type === "attached") attached = { mark: f.mark, from: f.from };
      else if (f.type === "output") {
        if (!out.add(f.data, f.stream === "stderr")) {
          throw outputTooLarge(id, out, gap);
        }
      } else if (f.type === "gap") gap += f.bytes;
      else if (f.type === "exit") return done(f.code);
      else if (f.type === "signal") return done(128 + f.signal, f.signal);
    }
    throw new ProtocolError(
      "the job stream ended before the job's final frame",
    );
  }

  /**
   * Hand a job to the sandbox for good (wire `keep`): after it, a closed {@link JobCalls.startHeld}
   * stream kills nothing. Records `num`, `kind` and `seen` for `list`. An unknown job is
   * {@link JobGoneError}.
   */
  async keep(
    scope: string,
    id: string,
    fields: KeepFields = {},
    req: MarkOptions = {},
  ): Promise<void> {
    validScope(scope);
    validId(id);
    count("num", fields.num, 0);
    count("seen", fields.seen, 0);
    return this.transport.jobs.keep(scope, id, fields, req);
  }

  /** Record the offset of the output a person has been shown (wire `seen`). Unknown job: {@link JobGoneError}. */
  async seen(
    scope: string,
    id: string,
    offset: number,
    req: MarkOptions = {},
  ): Promise<void> {
    validScope(scope);
    validId(id);
    count("offset", offset, 0);
    return this.transport.jobs.seen(scope, id, offset, req);
  }

  /**
   * Stop jobs: SIGTERM to each group, a grace, SIGKILL. A no-op for an ended or unknown job.
   * Returns the processes that survived, per job.
   */
  async kill(
    scope: string,
    ids: string[],
    options: KillOptions = {},
  ): Promise<Survivor[]> {
    validScope(scope);
    ids.forEach(validId);
    if (ids.length === 0) return [];
    const { remove, graceMs, ...req } = options;
    return this.transport.jobs.kill(scope, ids, {
      remove: remove ?? false,
      graceMs: count("graceMs", graceMs, DEFAULT_KILL_GRACE_MS),
    }, req);
  }

  /**
   * Delete jobs whose process group is empty. A running job is left and reported in `running`; a job
   * whose mark is not the one `marks` names for its id is left and reported in `mismatch`.
   */
  async remove(
    scope: string,
    ids: string[],
    req: RemoveOptions = {},
  ): Promise<RemoveResult> {
    validScope(scope);
    ids.forEach(validId);
    if (ids.length === 0) return { running: [], mismatch: [] };
    return this.transport.jobs.remove(scope, ids, req);
  }

  /**
   * Write `data` at position `at` of the job's stdin (the job must have started with `stdinOpen`);
   * `eof` closes it after. Positional: a repeat of the same `at` applies nothing twice and a write
   * ahead of the stream waits for the bytes before it. The write follows the client kernel
   * (`crates/job-client`, `write.rs`): a busy endpoint (429, 502 to 504), a cut and a short write are
   * waited out and sent again from the first byte the endpoint does not hold, so none of them reaches
   * the caller. What ends it is `conflict`, told apart by class: {@link StdinClosedError} (closed, hung
   * up, or never opened: retrying cannot succeed) and {@link StdinGapError} (the bytes before it never
   * came). No such job is {@link JobGoneError} (`not_found`); over 128 KiB is `invalid_request`.
   */
  async writeStdin(
    scope: string,
    id: string,
    at: number | undefined,
    data: Uint8Array,
    eof = false,
    req: StdinOptions = {},
  ): Promise<StdinWritten> {
    validScope(scope);
    validId(id);
    if (at !== undefined) count("at", at, 0);
    return this.transport.jobs.writeStdin(scope, id, at, data, eof, req);
  }

  /**
   * Set a terminal job's size (wire `resize`; `cols` and `rows` are integers from 1 to 1024, else
   * {@link InvalidRequestError} and nothing is sent). Absolute: a retry changes nothing. No such job
   * is {@link JobGoneError}; a job with no terminal, an ended one or one whose terminal hung up is
   * {@link ConflictError}.
   */
  async resize(
    scope: string,
    id: string,
    cols: number,
    rows: number,
    req: MarkOptions = {},
  ): Promise<PtySize> {
    validScope(scope);
    validId(id);
    checkPtySize({ cols, rows });
    return this.transport.jobs.resize(scope, id, cols, rows, req);
  }

  /**
   * Send a signal (`SIGHUP SIGINT SIGQUIT SIGUSR1 SIGUSR2 SIGTERM SIGKILL`) to each running job's
   * group, with no grace and no wait. The ids that were running.
   */
  async signal(
    scope: string,
    ids: string[],
    signal: string,
    req: MarksOptions = {},
  ): Promise<string[]> {
    validScope(scope);
    ids.forEach(validId);
    return this.transport.jobs.signal(scope, ids, signal, req);
  }

  /** Kill every job in the scope and delete it. Returns what survived. */
  async wipe(scope: string, options: WipeOptions = {}): Promise<Survivor[]> {
    validScope(scope);
    const { graceMs, ...req } = options;
    return this.transport.jobs.wipe(scope, {
      graceMs: count("graceMs", graceMs, DEFAULT_KILL_GRACE_MS),
    }, req);
  }
}
