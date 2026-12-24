import { concat, fromBase64, text, toBase64 } from "./bytes.js";
import {
  AuthError,
  ConflictError,
  ConnectError,
  EndpointError,
  InvalidRequestError,
  JobGoneError,
  NotOfferedError,
  ProtocolError,
  SandboxError,
  TimeoutError,
  TooLargeError,
  TransportError,
  withAnswer,
  withStatus,
} from "./errors.js";
import { Kernel } from "./kernel/kernel.js";
import type { KFrame } from "./kernel/kernel.js";
import { writeStdin as writeThroughKernel } from "./stdin.js";
import type { Sent } from "./stdin.js";
import {
  type FileRoutes,
  type Frame,
  HEARTBEAT_MAX_S,
  HEARTBEAT_MIN_S,
  isJobId,
  JOB_SIGNALS,
  type JobChunk,
  type JobInfoWire,
  type JobOpen,
  type JobOpened,
  type JobOps,
  type JobSpec,
  type JobState,
  type KeepFields,
  type PtyInfo,
  type PtySize,
  type Refusal,
  type RemoveOptions,
  type RemoveResult,
  type ReqOptions,
  type RunOptions,
  type RunResult,
  silenceMs,
  type StdinWritten,
  type Survivor,
  type Transport,
} from "./transport.js";
import { fileError, type Operations, target } from "./v1.js";

/** The response cap: a larger one-shot answer fails with `too_large` (the command ran). */
export const DEFAULT_MAX_RESPONSE_BYTES = 16 * 1024 * 1024;

/** The most one page of logs (a `GET`, not a command) may take; a follow has no deadline. */
const LOGS_DEADLINE_MS = 120_000;
/** The most a page of logs may be: past the exec cap, since JSON escaping can grow a 4 MiB tail several times. */
const LOGS_MAX_BYTES = 32 * 1024 * 1024;
/** The client's deadline is the command's `timeout_ms` plus this, so the endpoint's verdict wins. */
const DEADLINE_GRACE_MS = 30_000;
/** The most a frame line may hold before a newline. */
const MAX_LINE = 1024 * 1024;
/** The most a timer can hold. */
const MAX_TIMER_MS = 2_147_483_647;
const JOB_OP_TIMEOUT_MS = 30_000;
/** The most a file route may stay silent: before its answer, and between chunks of it. */
const FILE_TIMEOUT_MS = 120_000;
/** Room for the JSON around two base64 strings. */
const ENVELOPE_SLACK = 4096;

export interface HttpTransportOptions {
  /** The exec endpoint's URL. */
  url: string;
  /**
   * The bearer token, or a function that returns one. A function is called when the transport
   * needs a token (cached after) and once more, to refresh, when the endpoint answers 401: that
   * request is retried once. That is the only retry this transport ever makes.
   */
  token?: string | (() => Promise<string>) | undefined;
  /** Extra headers sent with every request. */
  headers?: Record<string, string> | undefined;
  /** Response cap for one-shot answers; default 16 MiB. */
  maxResponseBytes?: number | undefined;
  /** A `fetch` to use instead of the global one. */
  fetch?: typeof fetch | undefined;
  /**
   * How long past a command's own `timeoutMs` the request may take before this client gives up
   * with `timeout`; default 30 s, so the endpoint's own verdict normally wins.
   */
  deadlineGraceMs?: number | undefined;
}

interface Exchange {
  res: Response;
  /** The answer began: stop the deadline and leave the body to whoever reads it. */
  answered(): void;
  /** Release the exchange: stop the deadline and, unless the body is done, abandon it. */
  close(): void;
  /** What this exchange's deadline was, for the error that reports it. */
  overdue: string;
  /** No deadline: only silence on a body that was beating says the connection is dead. */
  unbounded: boolean;
  timedOut(): boolean;
  /** The caller's {@link AbortSignal} fired (not the client's own deadline). */
  aborted(): boolean;
}

interface Body {
  command: string;
  args: string[];
  cwd?: string | undefined;
  /** Absent: no limit, none is sent and this client sets no deadline of its own. */
  timeoutMs?: number | undefined;
  stdin?: Uint8Array | undefined;
  stream?: boolean | undefined;
  job?: Record<string, unknown> | undefined;
  env?: Record<string, string> | undefined;
  /** Sent as `Keepalive-Ping-Interval` (whole seconds, 1 to 240). */
  heartbeatSeconds?: number | undefined;
}

/** One HTTP request of this client. */
export interface Request {
  method: "GET" | "POST" | "PUT" | "PATCH" | "DELETE";
  body?: string | undefined;
  headers?: Record<string, string> | undefined;
  /** The whole exchange's limit; absent: none. */
  deadlineMs?: number | undefined;
  /** What the deadline was, for the error that reports it. */
  overdue?: string | undefined;
  signal?: AbortSignal | undefined;
  /** Sent as `Keepalive-Ping-Interval`. */
  heartbeatSeconds?: number | undefined;
}

/** The default transport: the exec protocol over HTTP `POST`. */
export class HttpTransport implements Transport {
  readonly url: string;
  readonly jobs: JobOps;
  readonly files: FileRoutes;
  private readonly tokenSource: string | (() => Promise<string>) | undefined;
  private tokenValue: string | undefined;
  private readonly headers: Record<string, string>;
  private readonly cap: number;
  private readonly grace: number;
  private readonly fetchFn: typeof fetch;
  /** An `env` was proved applied by this endpoint. */
  private envProved = false;

  constructor(options: HttpTransportOptions) {
    this.url = options.url;
    this.tokenSource = options.token;
    this.tokenValue = typeof options.token === "string"
      ? options.token
      : undefined;
    this.headers = { ...options.headers };
    this.cap = options.maxResponseBytes ?? DEFAULT_MAX_RESPONSE_BYTES;
    this.grace = options.deadlineGraceMs ?? DEADLINE_GRACE_MS;
    this.fetchFn = options.fetch ?? ((...a) => globalThis.fetch(...a));
    this.jobs = new HttpJobs(this);
    this.files = new HttpFiles(this);
  }

  // ---- layer 1: one-shot ---------------------------------------------------------------------

  async run(
    command: string,
    args: string[],
    options: RunOptions = {},
  ): Promise<RunResult> {
    const { signal, timeoutMs: t, ...rest } = options;
    await this.proveEnv(rest.env);
    const ex = await this.post(
      { command, args, ...rest, timeoutMs: t },
      signal,
    );
    try {
      return decodeOutput(
        this.parseObject(await this.readBounded(ex, bodyCap(this.cap))),
        this.url,
        this.cap,
      );
    } finally {
      ex.close();
    }
  }

  // ---- layer 1: stream -----------------------------------------------------------------------

  async *stream(
    command: string,
    args: string[],
    options: RunOptions = {},
  ): AsyncGenerator<Frame> {
    const { signal, timeoutMs, ...rest } = options;
    await this.proveEnv(rest.env);
    const ex = await this.post({
      command,
      args,
      ...rest,
      timeoutMs,
      stream: true,
    }, signal);
    try {
      if (!isNdjson(ex.res)) {
        throw new ProtocolError(
          `exec endpoint ${this.url} answered a stream request with something that is not a stream`,
        );
      }
      for await (const line of this.lines(ex, silenceMs())) {
        for (const f of decodeFrameLine(line, this.url)) {
          if (f === "heartbeat") continue;
          if (f.type === "error") {
            throw new TransportError(
              `exec endpoint ${this.url}: the endpoint failed mid-command: ${f.message} (the command may have been killed)`,
            );
          }
          yield f;
          if (
            f.type === "exit" || f.type === "signal" || f.type === "timed_out"
          ) return;
        }
      }
      throw new TransportError(
        `exec endpoint ${this.url}: the stream ended before the command's final frame (the command may have been killed)`,
      );
    } finally {
      ex.close();
    }
  }

  // ---- the wire ------------------------------------------------------------------------------

  /** Authorization plus configured headers. */
  private async requestHeaders(
    refresh: boolean,
  ): Promise<Record<string, string>> {
    const h: Record<string, string> = {
      "content-type": "application/json",
      ...this.headers,
    };
    if (
      typeof this.tokenSource === "function"
      && (refresh || this.tokenValue === undefined)
    ) {
      this.tokenValue = await this.mint(this.tokenSource);
    }
    if (this.tokenValue) h.authorization = `Bearer ${this.tokenValue}`;
    return h;
  }

  /** A token from the source. One that throws, or gives no token, cannot authorise the call: `auth`. */
  private async mint(source: () => Promise<string>): Promise<string> {
    let token: unknown;
    try {
      token = await source();
    } catch (e) {
      if (e instanceof SandboxError) throw e;
      throw new AuthError(`token source failed: ${errorText(e)}`, { cause: e });
    }
    if (typeof token !== "string" || token.trim() === "") {
      throw new AuthError("token source failed: it gave no token");
    }
    return token;
  }

  /**
   * An endpoint that predates `env` ignores it and says nothing, so before the first `env` sent to
   * one, prove it applies one (a command that prints a variable only `env` could have set) and fail
   * closed otherwise: running the command without its environment is a silent wrong answer.
   */
  async proveEnv(env: Record<string, string> | undefined): Promise<void> {
    if (!env || Object.keys(env).length === 0 || this.envProved) return;
    const ex = await this.post({
      command: "sh",
      args: ["-c", "printf %s \"$BEYOND_ENV_PROBE\""],
      timeoutMs: 10_000,
      env: { BEYOND_ENV_PROBE: "1" },
    });
    let r: RunResult;
    try {
      r = decodeOutput(
        this.parseObject(await this.readBounded(ex, bodyCap(this.cap))),
        this.url,
        this.cap,
      );
    } finally {
      ex.close();
    }
    if (r.exitCode !== 0 || text(r.stdout) !== "1") {
      throw new NotOfferedError(
        `exec endpoint ${this.url} predates per-command env: it ran the command without the environment it was given`,
      );
    }
    this.envProved = true;
  }

  /**
   * POST one request. Resolves with the answer whatever its status: the one 401 refresh is made here,
   * and nothing else is retried. The caller reads `ex.res.ok` and closes `ex`.
   */
  async postRaw(body: Body, signal?: AbortSignal): Promise<Exchange> {
    checkHeartbeat(body.heartbeatSeconds);
    const payload: Record<string, unknown> = {
      command: body.command,
      args: body.args,
    };
    if (body.timeoutMs !== undefined) payload.timeout_ms = body.timeoutMs;
    if (body.cwd !== undefined) payload.cwd = body.cwd;
    if (body.stdin !== undefined) payload.stdin = toBase64(body.stdin);
    if (body.stream) payload.stream = true;
    if (body.job !== undefined) payload.job = body.job;
    if (body.env !== undefined && Object.keys(body.env).length > 0) {
      payload.env = body.env;
    }
    const json = JSON.stringify(payload);
    const deadline = body.timeoutMs === undefined
      ? undefined
      : Math.min(body.timeoutMs + this.grace, MAX_TIMER_MS);
    const overdue = deadline === undefined
      ? undefined
      : `no answer within timeoutMs ${body.timeoutMs} ms plus ${this.grace} ms grace`;

    return this.request(this.url, {
      method: "POST",
      body: json,
      deadlineMs: deadline,
      signal,
      heartbeatSeconds: body.heartbeatSeconds,
      overdue,
    });
  }

  /** POST one request. Resolves once the status is known to be a success. */
  async post(body: Body, signal?: AbortSignal): Promise<Exchange> {
    const ex = await this.postRaw(body, signal);
    if (ex.res.ok) return ex;
    const status = ex.res.status;
    let detail: string;
    let over = false;
    try {
      const r = await this.readCapped(ex);
      detail = excerpt(r.body);
      over = r.over;
    } finally {
      ex.close();
    }
    const msg = `exec endpoint ${this.url} returned ${status}: ${detail}`;
    const after = retryAfterOf(ex.res);
    const typed = <E extends SandboxError>(e: E): E =>
      withAnswer(e, status, detail, after);
    if (status === 401 || status === 403) {
      throw typed(withStatus(new AuthError(msg), status));
    }
    // 422 + over-cap: the body may be empty (Content-Length over the cap) or truncated, so the
    // excerpt can lack the word "cap" — `over` is then the client's own verdict that the answer
    // was too large (the command ran).
    if (status === 422 && (over || detail.includes("cap"))) {
      throw typed(withStatus(new TooLargeError(msg), status));
    }
    throw typed(new EndpointError(msg, status));
  }

  /** `GET v1/logs`, beside the exec URL (see {@link Transport.openLogs}). */
  async openLogs(
    query: URLSearchParams,
    options: { follow: boolean; signal?: AbortSignal },
  ): Promise<JobOpened> {
    return this.beside("v1/logs", query, options);
  }

  /** `v1/logs/fields` and `v1/logs/aggregations` (see {@link Transport.queryLogs}). */
  async queryLogs(
    route: "fields" | "aggregations",
    query: URLSearchParams,
    options: { body?: string; signal?: AbortSignal },
  ): Promise<JobOpened> {
    return this.beside(`v1/logs/${route}`, query, {
      ...options,
      follow: false,
    });
  }

  /** One request to a path beside the exec URL, answered whatever its status and never retried but for a `401`. */
  private async beside(
    path: string,
    query: URLSearchParams,
    options: { follow: boolean; body?: string; signal?: AbortSignal },
  ): Promise<JobOpened> {
    const url = new URL(path, this.url);
    const own = new URL(this.url).searchParams;
    for (const [k, v] of [...own, ...query]) url.searchParams.append(k, v);
    const ex = await this.request(url.href, {
      method: options.body === undefined ? "GET" : "POST",
      body: options.body,
      deadlineMs: options.follow ? undefined : LOGS_DEADLINE_MS,
      signal: options.signal,
    });
    const { status, ok } = ex.res;
    const opened = { status, retryAfterS: retryAfterOf(ex.res), detail: "" };
    if (ok && options.follow) {
      if (!isNdjson(ex.res)) {
        ex.close();
        throw new ProtocolError(
          `exec endpoint ${this.url} answered a follow with something that is not a stream`,
        );
      }
      return {
        ...opened,
        lines: this.lines(ex, silenceMs()),
        close: () => ex.close(),
      };
    }
    try {
      const answer = await this.readBounded(ex, LOGS_MAX_BYTES);
      return {
        ...opened,
        lines: (async function*() {
          yield answer;
        })(),
        close: () => {},
      };
    } finally {
      ex.close();
    }
  }

  /** One request, with the one `401` token refresh: the only retry this client makes. */
  private async request(url: string, r: Request): Promise<Exchange> {
    let ex = await this.send(url, r, false);
    if (ex.res.status === 401 && typeof this.tokenSource === "function") {
      ex.close();
      ex = await this.send(url, r, true);
    }
    return ex;
  }

  /** One request to a `/v1` route beside the exec URL, answered whatever its status. */
  async call(path: string, r: Request): Promise<Exchange> {
    const url = new URL(path, this.url);
    for (const [k, v] of new URL(this.url).searchParams) {
      url.searchParams.append(k, v);
    }
    return this.request(url.href, r);
  }

  private async send(
    url: string,
    r: Request,
    refresh: boolean,
  ): Promise<Exchange> {
    const {
      deadlineMs,
      signal,
      heartbeatSeconds,
      overdue = `no answer within ${deadlineMs} ms`,
    } = r;
    if (signal?.aborted) {
      throw new TransportError(`exec endpoint ${this.url}: aborted`);
    }
    const headers = await this.requestHeaders(refresh);
    if (heartbeatSeconds !== undefined) {
      headers["keepalive-ping-interval"] = String(heartbeatSeconds);
    }
    Object.assign(headers, r.headers);
    // Abort during token mint / header build never reaches the listener below: re-check.
    if (signal?.aborted) {
      throw new TransportError(`exec endpoint ${this.url}: aborted`);
    }
    const ctl = new AbortController();
    let timedOut = false;
    let callerAborted = false;
    let res: Response | undefined;
    const onCallerAbort = () => {
      callerAborted = true;
      ctl.abort();
      // After headers arrive, aborting fetch's signal does not stop the body: cancel it.
      res?.body?.cancel().catch(() => {});
    };
    signal?.addEventListener("abort", onCallerAbort, { once: true });
    const timer = deadlineMs === undefined ? undefined : setTimeout(() => {
      timedOut = true;
      ctl.abort();
    }, deadlineMs);
    unref(timer);
    const detach = () => {
      clearTimeout(timer);
      signal?.removeEventListener("abort", onCallerAbort);
    };
    try {
      res = await this.fetchFn(url, {
        method: r.method,
        headers,
        ...(r.body === undefined ? {} : { body: r.body }),
        // The endpoint is fixed: following a redirect would replay the command and hand the
        // configured headers to another origin. The 3xx is the answer, and it is not a success.
        redirect: "manual",
        signal: ctl.signal,
      });
    } catch (e) {
      detach();
      if (timedOut) {
        throw new TimeoutError(
          `exec endpoint ${this.url} timed out: ${overdue}`,
          { cause: e },
        );
      }
      if (callerAborted) {
        throw new TransportError(`exec endpoint ${this.url}: aborted`, {
          cause: e,
        });
      }
      const detail = `exec endpoint ${this.url} unreachable: ${errorText(e)}`;
      throw neverConnected(e)
        ? new ConnectError(detail, { cause: e })
        : new TransportError(detail, { cause: e });
    }
    const response = res;
    return {
      res: response,
      overdue,
      unbounded: deadlineMs === undefined,
      timedOut: () => timedOut,
      aborted: () => callerAborted,
      answered: () => clearTimeout(timer),
      close: () => {
        detach();
        if (!ctl.signal.aborted) ctl.abort();
        response.body?.cancel().catch(() => {});
      },
    };
  }

  /** Read the body incrementally and stop at the cap. `over` means the bytes are only a prefix. */
  async readCapped(
    ex: Exchange,
    cap: number = this.cap,
  ): Promise<{ body: Uint8Array; over: boolean }> {
    const declared = Number(ex.res.headers.get("content-length") ?? 0);
    if (declared > cap) return { body: new Uint8Array(0), over: true };
    const reader = ex.res.body?.getReader();
    if (!reader) return { body: new Uint8Array(0), over: false };
    const chunks: Uint8Array[] = [];
    let n = 0;
    // A long one-shot answer begins with a space each heartbeat: JSON's own whitespace, not counted against the
    // cap. Once one came, silence means the connection is dead, where no deadline would otherwise say so.
    let begun = false;
    let beating = false;
    try {
      for (;;) {
        const next = beating && ex.unbounded
          ? await this.readBeat(reader, silenceMs())
          : await reader.read();
        const { done } = next;
        let value = next.value;
        if (done || value === undefined) break;
        if (!begun) {
          const at = value.findIndex((b) => !isJsonSpace(b));
          if (at !== 0) beating = true;
          if (at < 0) continue;
          begun = true;
          value = value.subarray(at);
        }
        if (value.length > cap - n) {
          await reader.cancel().catch(() => {});
          return { body: concat(chunks), over: true };
        }
        chunks.push(value);
        n += value.length;
      }
    } catch (e) {
      throw this.bodyError(ex, e);
    }
    return { body: concat(chunks), over: false };
  }

  /** One read, or {@link TransportError} after `silenceLimit` ms with nothing. */
  async readBeat(
    reader: ReadableStreamDefaultReader<Uint8Array>,
    silenceLimit: number,
  ): Promise<ReadableStreamReadResult<Uint8Array>> {
    let silence: ReturnType<typeof setTimeout> | undefined;
    try {
      return await Promise.race([
        reader.read(),
        new Promise<never>((_, reject) => {
          silence = setTimeout(
            () =>
              reject(
                new TransportError(
                  `exec endpoint ${this.url}: no frame for ${
                    silenceLimit / 1000
                  } s; the endpoint stopped sending heartbeats, so the connection is presumed dead`,
                ),
              ),
            silenceLimit,
          );
          unref(silence);
        }),
      ]);
    } finally {
      clearTimeout(silence);
    }
  }

  bodyError(ex: Exchange, e: unknown): SandboxError {
    if (e instanceof SandboxError) return e;
    if (ex.timedOut()) {
      return new TimeoutError(
        `exec endpoint ${this.url} timed out: ${ex.overdue}`,
        { cause: e },
      );
    }
    if (ex.aborted()) {
      return new TransportError(`exec endpoint ${this.url}: aborted`, {
        cause: e,
      });
    }
    return new TransportError(`exec endpoint ${this.url}: ${errorText(e)}`, {
      cause: e,
    });
  }

  /** The whole body, at most `bound` bytes of it; more is the cap's error (the command ran). */
  private async readBounded(ex: Exchange, bound: number): Promise<Uint8Array> {
    const { body, over } = await this.readCapped(ex, bound);
    if (over) throw tooLarge(this.url, this.cap);
    return body;
  }

  parseObject(body: Uint8Array): Record<string, unknown> {
    let v: unknown;
    try {
      v = JSON.parse(text(body));
    } catch (e) {
      throw new ProtocolError(
        `exec endpoint ${this.url} returned unparseable JSON (${
          errorText(e)
        }): ${excerpt(body)}`,
      );
    }
    if (!isRecord(v)) {
      throw new ProtocolError(
        `exec endpoint ${this.url} returned unparseable JSON (not an object): ${
          excerpt(body)
        }`,
      );
    }
    return v;
  }

  /**
   * The lines of a streamed body, each without its newline. Presumes a dead connection after
   * `silenceLimit` ms of silence.
   */
  async *lines(
    ex: Exchange,
    silenceLimit: number,
  ): AsyncGenerator<Uint8Array> {
    const reader = ex.res.body?.getReader();
    if (!reader) return;
    // `start` is the first unread byte: we copy each line once and only compact
    // the consumed prefix when appending the next network chunk (not on every NL).
    let buf: Uint8Array = new Uint8Array(0);
    let start = 0;
    let scanned = 0;
    try {
      for (;;) {
        const nl = buf.indexOf(0x0a, scanned);
        if (nl >= 0) {
          const line = buf.slice(start, nl);
          start = nl + 1;
          scanned = start;
          yield line;
          continue;
        }
        scanned = buf.length;
        if (buf.length - start > MAX_LINE) {
          throw new ProtocolError(
            `exec endpoint ${this.url}: a frame exceeded ${MAX_LINE} bytes without a newline`,
          );
        }
        let next: ReadableStreamReadResult<Uint8Array>;
        try {
          next = await this.readBeat(reader, silenceLimit);
        } catch (e) {
          throw this.bodyError(ex, e);
        }
        if (next.done) {
          if (start < buf.length) {
            throw new TransportError(
              `exec endpoint ${this.url}: the stream ended in the middle of a frame`,
            );
          }
          return;
        }
        if (start > 0) {
          const rem = buf.subarray(start);
          const merged = new Uint8Array(rem.length + next.value.length);
          merged.set(rem, 0);
          merged.set(next.value, rem.length);
          buf = merged;
          scanned = rem.length;
          start = 0;
        } else {
          buf = buf.length === 0
            ? new Uint8Array(next.value)
            : concat([buf, next.value]);
        }
      }
    } finally {
      reader.cancel().catch(() => {});
    }
  }

  /** One job operation that is not a stream: its JSON answer. */
  async jobCall(
    job: Record<string, unknown>,
    req: ReqOptions = {},
  ): Promise<Record<string, unknown>> {
    const ex = await this.post({
      command: "true",
      args: [],
      timeoutMs: JOB_OP_TIMEOUT_MS,
      job,
      heartbeatSeconds: req.heartbeatSeconds,
    });
    try {
      const { body, over } = await this.readCapped(ex);
      if (over) {
        throw new TooLargeError("a job answer exceeded the response cap");
      }
      return this.parseObject(body);
    } finally {
      ex.close();
    }
  }
}

/** `GET` and `DELETE /v1/files`. */
class HttpFiles implements FileRoutes {
  private readonly t: HttpTransport;

  constructor(t: HttpTransport) {
    this.t = t;
  }

  async *read(
    path: string,
    { offset, max }: { offset: number; max: number },
  ): AsyncGenerator<Uint8Array> {
    const query: Operations["readFile"]["parameters"]["query"] = { path };
    const headers: NonNullable<
      Operations["readFile"]["parameters"]["header"]
    > = {};
    // Asking for no bytes still asks: a path that cannot be read says so.
    const last = offset + Math.max(max, 1) - 1;
    const ranged = offset > 0 || max !== Infinity;
    if (ranged) {
      headers.Range = `bytes=${offset}-${max === Infinity ? "" : last}`;
    }
    const ex = await this.t.call(target("/v1/files", query), {
      method: "GET",
      headers: asHeaders(headers),
      deadlineMs: FILE_TIMEOUT_MS,
    });
    try {
      const { status } = ex.res;
      if (status === 416) return;
      if (!ex.res.ok) throw await this.refusal(`read ${path}`, ex);
      if (ranged && status !== 206) {
        throw new ProtocolError(
          `exec endpoint ${this.t.url} answered a range with ${status}`,
        );
      }
      ex.answered();
      const reader = ex.res.body?.getReader();
      if (!reader || max === 0) return;
      for (;;) {
        // The limit runs only while a read is pending: a slow consumer is not a silent endpoint.
        const next = await this.t.readBeat(reader, FILE_TIMEOUT_MS).catch(
          (e: unknown) => {
            throw this.t.bodyError(ex, e);
          },
        );
        if (next.done) return;
        yield next.value;
      }
    } finally {
      ex.close();
    }
  }

  async delete(path: string, recursive: boolean): Promise<void> {
    const query: Operations["deleteFile"]["parameters"]["query"] = { path };
    if (recursive) query.recursive = true;
    const ex = await this.t.call(target("/v1/files", query), {
      method: "DELETE",
      deadlineMs: FILE_TIMEOUT_MS,
    });
    try {
      if (ex.res.status !== 204) {
        throw await this.refusal(`delete ${path}`, ex);
      }
    } finally {
      ex.close();
    }
  }

  private async refusal(prefix: string, ex: Exchange): Promise<SandboxError> {
    const { body } = await this.t.readCapped(ex);
    return fileError(
      prefix,
      ex.res.status,
      text(body),
      retryAfterOf(ex.res),
    );
  }
}

/** A generated header object as `fetch` takes it. */
function asHeaders(h: object): Record<string, string> {
  const entries: [string, unknown][] = Object.entries(h);
  return Object.fromEntries(entries.map(([k, v]) => [k, String(v)]));
}

/** Let the process exit while a deadline timer is pending (Node and Bun; a no-op elsewhere). */
function unref(timer: unknown): void {
  (timer as { unref?: () => void } | undefined)?.unref?.();
}

function retryAfterOf(res: Response): number {
  return Number.parseInt(res.headers.get("retry-after") ?? "", 10) || 0;
}

/** Space, tab, newline, carriage return: JSON's whitespace. */
const isJsonSpace = (b: number): boolean =>
  b === 0x20 || b === 0x09 || b === 0x0a || b === 0x0d;

function isNdjson(res: Response): boolean {
  const ct = res.headers.get("content-type") ?? "";
  return (ct.split(";")[0] ?? "").trim().toLowerCase()
    === "application/x-ndjson";
}

function isRecord(v: unknown): v is Record<string, unknown> {
  return typeof v === "object" && v !== null && !Array.isArray(v);
}

function errorText(e: unknown): string {
  if (e instanceof Error) {
    const cause = e.cause instanceof Error ? ` (${e.cause.message})` : "";
    return `${e.message}${cause}`;
  }
  return String(e);
}

/**
 * Up to 400 code points of a body for error detail. Only a UTF-8 prefix is
 * decoded (enough for 400 4-byte characters), so a multi-MiB error body cannot
 * force a full-body decode + `Array.from`.
 */
/**
 * The sandbox id an E2B endpoint URL names: its host is exactly `<port>-<id>.e2b.app`, the port digits and the id
 * lowercase letters and digits. Any other host names none (`""`).
 */
export function e2bSandboxId(url: string): string {
  let host: string;
  try {
    host = new URL(url).hostname;
  } catch {
    return "";
  }
  const m = /^(\d+)-([a-z0-9]+)\.e2b\.app$/.exec(host);
  return m?.[2] ?? "";
}

/**
 * A refusal's body as the fields the client kernel reads (`Kernel.authority`). This only parses: a body that is
 * not a JSON object, or a field of another type, is a field that is not there.
 */
export function refusalOf(
  status: number,
  body: Uint8Array,
  url: string,
): Refusal {
  let said: Record<string, unknown> = {};
  try {
    const v: unknown = JSON.parse(text(body));
    if (isRecord(v)) said = v;
  } catch {
    // not JSON: no fields
  }
  const { message, code, sandboxId } = said;
  return {
    status,
    message: typeof message === "string" ? message : "",
    ...(typeof code === "number" && Number.isSafeInteger(code) && code >= 0
      ? { code }
      : {}),
    codeText: typeof code === "string" ? code : "",
    sandboxId: typeof sandboxId === "string" ? sandboxId : "",
    ours: e2bSandboxId(url),
  };
}

export function excerpt(body: Uint8Array): string {
  const prefix = body.subarray(0, Math.min(body.length, 1600));
  let out = "";
  let n = 0;
  for (const ch of text(prefix).trim()) {
    if (n >= 400) break;
    out += ch;
    n++;
  }
  return out;
}

/** The error for an answer past the response cap: the command ran. */
function tooLarge(url: string, cap: number): TooLargeError {
  return new TooLargeError(
    `exec endpoint ${url}: the response exceeded the ${cap}-byte cap and was discarded; the command ran, but its output is too large to return. Narrow it (for example pipe through \`head\`) rather than re-running it unchanged`,
  );
}

/**
 * The most body a client reads for a one-shot answer under response cap `cap`: the base64 of `cap`
 * decoded bytes plus the envelope. The cap itself is on the decoded bytes.
 */
export function bodyCap(cap: number): number {
  return Math.ceil(cap / 3) * 4 + ENVELOPE_SLACK;
}

/**
 * A one-shot answer: `exit_code`, and `stdout` and `stderr` as standard base64 (the empty string
 * for no output). A field that is missing or not base64 is a protocol error, never read as empty.
 * The cap is on the decoded bytes of both streams together.
 */
export function decodeOutput(
  v: Record<string, unknown>,
  url: string,
  cap: number,
): RunResult {
  const code = v.exit_code;
  // A long command's `200` is sent before its end, so a refusal of the answer arrives as its body.
  if (code === undefined && v.error !== undefined) {
    const said = JSON.stringify(v);
    if (said.includes("cap")) throw withAnswer(tooLarge(url, cap), 422, said);
    throw new EndpointError(`exec endpoint ${url}: ${said}`, 200);
  }
  if (typeof code !== "number" || !Number.isInteger(code)) {
    throw new ProtocolError(
      `exec endpoint ${url} returned unparseable JSON (no integer exit_code)`,
    );
  }
  const stdout = b64Output("stdout", v.stdout, url);
  const stderr = b64Output("stderr", v.stderr, url);
  if (stdout.length + stderr.length > cap) throw tooLarge(url, cap);
  return { exitCode: code, stdout, stderr };
}

function b64Output(field: string, s: unknown, url: string): Uint8Array {
  const b = typeof s === "string" ? fromBase64(s) : null;
  if (!b) {
    throw new ProtocolError(
      `exec endpoint ${url}: \`${field}\` is not standard base64`,
    );
  }
  return b;
}

type Decoded = Frame | { type: "error"; message: string } | "heartbeat";

function b64Field(field: string, s: unknown, url: string): Uint8Array {
  const b = typeof s === "string" ? fromBase64(s) : null;
  if (!b) {
    throw new ProtocolError(
      `exec endpoint ${url}: \`${field}\` is not standard base64`,
    );
  }
  return b;
}

/**
 * One line of a stream. A frame names exactly one field; one that names more is split rather
 * than truncated (output first, then the final field), and one with no known field is a heartbeat.
 */
export function decodeFrameLine(line: Uint8Array, url = "endpoint"): Decoded[] {
  let s = text(line);
  if (s.endsWith("\r")) s = s.slice(0, -1);
  if (s.trim() === "") return ["heartbeat"];
  let v: unknown;
  try {
    v = JSON.parse(s);
  } catch (e) {
    throw new ProtocolError(
      `exec endpoint ${url}: unparseable frame (${errorText(e)}): ${
        s.slice(0, 200)
      }`,
    );
  }
  if (!isRecord(v)) {
    throw new ProtocolError(
      `exec endpoint ${url}: unparseable frame: ${s.slice(0, 200)}`,
    );
  }
  const out: Decoded[] = [];
  if (v.stdout !== undefined && v.stdout !== null) {
    out.push({ type: "stdout", data: b64Field("stdout", v.stdout, url) });
  }
  if (v.stderr !== undefined && v.stderr !== null) {
    out.push({ type: "stderr", data: b64Field("stderr", v.stderr, url) });
  }
  if (typeof v.shell_exit === "number" && Number.isInteger(v.shell_exit)) {
    out.push({ type: "shell_exit", code: v.shell_exit });
  }
  if (typeof v.error === "string") {
    out.push({ type: "error", message: v.error });
  } else if (typeof v.exit_code === "number" && Number.isInteger(v.exit_code)) {
    out.push({ type: "exit", code: v.exit_code });
  } else if (typeof v.signal === "number" && Number.isInteger(v.signal)) {
    out.push({ type: "signal", signal: v.signal });
  } else if (v.timed_out === true) out.push({ type: "timed_out" });
  if (out.length === 0) out.push("heartbeat");
  return out;
}

// ---- jobs ----------------------------------------------------------------------

function jobState(
  state: unknown,
  code: unknown,
): { state: JobState; code: number | null } | null {
  const c = typeof code === "number" ? code : null;
  switch (state) {
    case "running":
    case "lost":
    case "gone":
      return { state, code: null };
    case "exited":
    case "ended":
      return c === null ? null : { state, code: c };
    default:
      return null;
  }
}

/** A job answer's `signal`, kept only where the state has a code to go with it. */
function jobSignal(
  v: Record<string, unknown>,
  st: { state: JobState },
): { signal: number } | Record<string, never> {
  return (st.state === "exited" || st.state === "ended")
      && typeof v.signal === "number" && Number.isInteger(v.signal)
    ? { signal: v.signal }
    : {};
}

/** A terminal's size as the wire echoes it, or null when absent or not two integers from 1 to 1024. */
function ptySize(v: unknown): PtySize | null {
  if (!isRecord(v)) return null;
  const { cols, rows } = v;
  const ok = (n: unknown): n is number =>
    typeof n === "number" && Number.isInteger(n) && n >= 1 && n <= 1024;
  return ok(cols) && ok(rows) ? { cols, rows } : null;
}

/** The `pty` member of a `list` entry or `read` answer: present on terminals only. */
function ptyInfo(
  v: Record<string, unknown>,
): { pty: PtyInfo } | Record<string, never> {
  const size = ptySize(v.pty);
  return size && isRecord(v.pty)
    ? { pty: { ...size, open: v.pty.open === true } }
    : {};
}

function badJob(what: string, v: unknown): ProtocolError {
  return new ProtocolError(
    `unreadable job ${what}: ${JSON.stringify(v)?.slice(0, 200)}`,
  );
}

function count(v: unknown): number {
  return typeof v === "number" && Number.isInteger(v) && v >= 0 ? v : 0;
}

/** Describe the live pids `kill` or `wipe` could not stop. */
export function describeSurvivors(pids: string[]): string {
  if (pids.length === 0) return "a process in the sandbox";
  if (pids.length === 1) return `process ${pids[0]} in the sandbox`;
  return `processes ${pids.join(", ")} in the sandbox`;
}

function parseSurvivors(v: Record<string, unknown>): Survivor[] {
  const list = Array.isArray(v.survivors) ? v.survivors : [];
  return list.map((s): Survivor => {
    const rec = isRecord(s) ? s : {};
    const pids = Array.isArray(rec.pids)
      ? rec.pids.filter((p): p is number => typeof p === "number").map(String)
      : [];
    const out: Survivor = { detail: describeSurvivors(pids) };
    if (typeof rec.id === "string") out.id = rec.id;
    return out;
  });
}

/** A request's heartbeat is whole seconds, 1 to 240 (the endpoint would otherwise silently use its own). */
function checkHeartbeat(seconds: number | undefined): void {
  if (seconds === undefined) return;
  if (
    !Number.isInteger(seconds) || seconds < HEARTBEAT_MIN_S
    || seconds > HEARTBEAT_MAX_S
  ) {
    throw new InvalidRequestError(
      `heartbeatSeconds must be a whole number from ${HEARTBEAT_MIN_S} to ${HEARTBEAT_MAX_S}, got ${seconds}`,
    );
  }
}

/**
 * A job op's refusal, as the typed error of its status: what a status means for an op on one job is the client
 * kernel's table (`classify`). (A stdin write is not here: `stdin.ts` follows it through the kernel.) 404 is no
 * such job; a resize's 400 and 409 are told apart by the op.
 */
async function jobFailure(
  e: unknown,
  id: string,
  op: "resize" | "other",
): Promise<unknown> {
  if (!(e instanceof EndpointError)) return e;
  const { status, detail } = e;
  const cause = { cause: e };
  // What a status means for an op on one job is the client kernel's table (`classify`).
  const class_ = (await Kernel.load()).classify("other", status);
  if (class_.t === "terminal" && class_.fault === "job_gone") {
    return new JobGoneError(`job ${id}: ${detail}`, id, cause);
  }
  if (op === "resize") {
    if (status === 400) return new InvalidRequestError(detail, cause);
    if (status === 409) return new ConflictError(`job ${id}: ${detail}`, cause);
  }
  return e;
}

class HttpJobs implements JobOps {
  private readonly t: HttpTransport;

  constructor(t: HttpTransport) {
    this.t = t;
  }

  private job(op: string, scope: string, extra: Record<string, unknown> = {}) {
    return { op, scope, ...extra };
  }

  /** One non-stream job op: its JSON answer, a refusal typed. */
  private async call(
    id: string,
    kind: "resize" | "other",
    job: Record<string, unknown>,
    req?: ReqOptions,
  ): Promise<Record<string, unknown>> {
    try {
      return await this.t.jobCall(job, req);
    } catch (e) {
      throw await jobFailure(e, id, kind);
    }
  }

  private startBody(
    scope: string,
    id: string,
    spec: JobSpec,
    hold: boolean,
    req: ReqOptions,
  ): Body {
    return {
      command: spec.command,
      args: spec.args ?? [],
      cwd: spec.cwd,
      // A held start is a stream with no limit; a kept one is a quick answer.
      timeoutMs: hold ? undefined : JOB_OP_TIMEOUT_MS,
      ...(hold ? { stream: true } : {}),
      job: this.job("start", scope, {
        id,
        hold,
        label: spec.label ?? "",
        stdin_open: spec.stdinOpen === true,
        ...(spec.pty
          ? { pty: { cols: spec.pty.cols, rows: spec.pty.rows } }
          : {}),
        ...(spec.name === undefined ? {} : { name: spec.name }),
        ...(spec.retainBytes === undefined
          ? {}
          : { retain_bytes: spec.retainBytes }),
        ...(spec.idempotencyKey !== undefined
          ? { idempotency_key: spec.idempotencyKey }
          : {}),
      }),
      env: spec.env,
      heartbeatSeconds: req.heartbeatSeconds,
    };
  }

  async open(o: JobOpen): Promise<JobOpened> {
    const hb = o.heartbeatSeconds;
    let body: Body;
    if (o.op === "start") {
      await this.t.proveEnv(o.spec.env);
      body = this.startBody(
        o.scope,
        o.id,
        o.spec,
        o.hold,
        hb === undefined ? {} : { heartbeatSeconds: hb },
      );
    } else {
      body = {
        command: "true",
        args: [],
        stream: true,
        job: this.job("attach", o.scope, {
          id: o.id,
          offset: o.offset,
          ...(o.mark === "" ? {} : { mark: o.mark }),
          ...(o.output === undefined ? {} : { output: o.output }),
        }),
        heartbeatSeconds: hb,
      };
    }
    const ex = await this.t.postRaw(body);
    const status = ex.res.status;
    if (!ex.res.ok) {
      try {
        const r = await this.t.readCapped(ex);
        return {
          status,
          retryAfterS: retryAfterOf(ex.res),
          detail: excerpt(r.body),
          refusal: refusalOf(status, r.body, this.t.url),
          lines: (async function*() {})(),
          close: () => {},
        };
      } finally {
        ex.close();
      }
    }
    if (o.op === "start" && !o.hold) {
      // A kept job's start is one JSON answer, the same record a held start's first frame is.
      try {
        const r = await this.t.readCapped(ex);
        if (r.over) {
          throw new TooLargeError("a job answer exceeded the response cap");
        }
        return {
          status,
          retryAfterS: 0,
          detail: "",
          lines: (async function*() {
            yield r.body;
          })(),
          close: () => {},
        };
      } finally {
        ex.close();
      }
    }
    if (!isNdjson(ex.res)) {
      ex.close();
      throw new ProtocolError(
        `exec endpoint ${this.t.url} answered a job stream with something that is not a stream`,
      );
    }
    return {
      status,
      retryAfterS: 0,
      detail: "",
      lines: this.t.lines(ex, o.silenceMs),
      close: () => ex.close(),
    };
  }

  async list(scope: string, req?: ReqOptions): Promise<JobInfoWire[]> {
    const v = await this.t.jobCall(this.job("list", scope), req);
    if (!Array.isArray(v.jobs)) throw badJob("list", v);
    const out: JobInfoWire[] = [];
    for (const j of v.jobs) {
      if (!isRecord(j) || typeof j.id !== "string" || !isJobId(j.id)) continue;
      const st = jobState(j.state, j.code);
      if (!st) continue;
      // An endpoint that predates marks names none of these: its list is not trusted.
      if (
        typeof j.mark !== "string"
        || typeof j.command !== "string"
        || !Array.isArray(j.args)
      ) {
        throw new NotOfferedError(
          "the endpoint predates job marks: its list did not name the job's incarnation",
        );
      }
      out.push({
        id: j.id,
        state: st.state,
        code: st.code,
        ...jobSignal(j, st),
        kept: j.kept === true,
        num: typeof j.num === "number" ? j.num : null,
        kind: typeof j.kind === "string" ? j.kind : null,
        seen: count(j.seen),
        started: count(j.started),
        ended: count(j.ended),
        label: typeof j.label === "string" ? j.label : "",
        ...(typeof j.name === "string" ? { name: j.name } : {}),
        ...(typeof j.run === "number" ? { run: j.run } : {}),
        ...ptyInfo(j),
        mark: j.mark,
        command: j.command,
        args: j.args.filter((a): a is string => typeof a === "string"),
        outputStart: count(j.outputStart),
        outputEnd: count(j.outputEnd),
      });
    }
    return out;
  }

  async read(
    scope: string,
    id: string,
    offset: number,
    max: number,
    req?: ReqOptions,
  ): Promise<JobChunk> {
    const v = await this.t.jobCall(
      this.job("read", scope, { id, offset, max }),
      req,
    );
    const st = jobState(v.state, v.code);
    const data = typeof v.data === "string" ? fromBase64(v.data) : null;
    if (!st || data === null) throw badJob("read", v);
    let stderrRanges: [number, number][] | undefined;
    if (v.stderr_ranges !== undefined && v.stderr_ranges !== null) {
      const r = v.stderr_ranges;
      if (
        !Array.isArray(r)
        || !r.every((p) =>
          Array.isArray(p) && p.length === 2
          && p.every((n) =>
            typeof n === "number" && Number.isInteger(n) && n >= 0
          )
        )
      ) throw badJob("read", v);
      stderrRanges = r as [number, number][];
    }
    return {
      ...st,
      ...jobSignal(v, st),
      offset: count(v.offset),
      end: count(v.end),
      data,
      ...(stderrRanges ? { stderrRanges } : {}),
      ...ptyInfo(v),
    };
  }

  async keep(
    scope: string,
    id: string,
    fields: KeepFields,
    req?: ReqOptions,
  ): Promise<void> {
    try {
      await this.call(
        id,
        "other",
        this.job("keep", scope, {
          id,
          ...(fields.num !== undefined ? { num: fields.num } : {}),
          ...(fields.kind !== undefined ? { kind: fields.kind } : {}),
          ...(fields.seen !== undefined ? { seen: fields.seen } : {}),
          ...(fields.notify !== undefined
            ? { notify: { url: fields.notify.url, token: fields.notify.token } }
            : {}),
        }),
        req,
      );
    } catch (e) {
      // A `notify` that fails the grammar refuses the whole `keep`, and says which rule (never the token).
      if (e instanceof EndpointError && e.status === 400) {
        throw new InvalidRequestError(e.detail, { cause: e });
      }
      throw e;
    }
  }

  async seen(
    scope: string,
    id: string,
    offset: number,
    req?: ReqOptions,
  ): Promise<void> {
    await this.call(id, "other", this.job("seen", scope, { id, offset }), req);
  }

  async kill(
    scope: string,
    ids: string[],
    fields: { remove: boolean; graceMs: number },
    req?: ReqOptions,
  ): Promise<Survivor[]> {
    if (ids.length === 0) return [];
    const v = await this.t.jobCall(
      this.job("kill", scope, {
        ids,
        remove: fields.remove,
        grace_ms: fields.graceMs,
      }),
      req,
    );
    return parseSurvivors(v);
  }

  async remove(
    scope: string,
    ids: string[],
    req?: RemoveOptions,
  ): Promise<RemoveResult> {
    if (ids.length === 0) return { running: [], mismatch: [] };
    const v = await this.t.jobCall(
      this.job("remove", scope, {
        ids,
        ...(req?.marks !== undefined ? { marks: req.marks } : {}),
      }),
      req,
    );
    const strings = (a: unknown): string[] | null =>
      Array.isArray(a) && a.every((x) => typeof x === "string")
        ? (a as string[])
        : null;
    const running = strings(v.running);
    const mismatch = strings(v.mismatch);
    if (!running || !mismatch) {
      throw new NotOfferedError(
        "the endpoint predates job marks: remove did not report what it skipped",
      );
    }
    return { running, mismatch };
  }

  async writeStdin(
    scope: string,
    id: string,
    at: number,
    data: Uint8Array,
    eof: boolean,
    req?: ReqOptions,
  ): Promise<StdinWritten> {
    return writeThroughKernel(
      id,
      at,
      data.length,
      (from) =>
        this.writeOnce(scope, id, from, data.subarray(from - at), eof, req),
    );
  }

  /** One send of a stdin write: the kernel's event for what came back. */
  private async writeOnce(
    scope: string,
    id: string,
    at: number,
    data: Uint8Array,
    eof: boolean,
    req?: ReqOptions,
  ): Promise<Sent> {
    let ex: Exchange;
    try {
      ex = await this.t.postRaw({
        command: "true",
        args: [],
        timeoutMs: JOB_OP_TIMEOUT_MS,
        job: this.job("write", scope, { id, at, eof, data: toBase64(data) }),
        heartbeatSeconds: req?.heartbeatSeconds,
      });
    } catch (e) {
      if (e instanceof TransportError || e instanceof TimeoutError) {
        return { ev: { t: "broke" }, detail: errorText(e) };
      }
      throw e;
    }
    try {
      const r = await this.t.readCapped(ex);
      const detail = excerpt(r.body);
      let v: Record<string, unknown> = {};
      try {
        const j: unknown = JSON.parse(text(r.body));
        if (isRecord(j)) v = j;
      } catch {
        // Not JSON: the kernel sees no `written` and no `error`.
      }
      return {
        ev: {
          t: "answered",
          status: ex.res.status,
          retryAfterS: retryAfterOf(ex.res),
          closed: v.closed === true,
          ...(typeof v.written === "number" ? { written: v.written } : {}),
          error: typeof v.error === "string" ? v.error : "",
        },
        detail,
      };
    } finally {
      ex.close();
    }
  }

  async resize(
    scope: string,
    id: string,
    cols: number,
    rows: number,
    req?: ReqOptions,
  ): Promise<PtySize> {
    const v = await this.call(
      id,
      "resize",
      this.job("resize", scope, { id, cols, rows }),
      req,
    );
    const size = ptySize(v);
    if (!size) throw badJob("resize", v);
    return size;
  }

  async signal(
    scope: string,
    ids: string[],
    signal: string,
    req?: ReqOptions,
  ): Promise<string[]> {
    if (!JOB_SIGNALS.includes(signal)) {
      throw new InvalidRequestError(
        `unsupported signal ${JSON.stringify(signal)}; one of ${
          JOB_SIGNALS.join(", ")
        }`,
      );
    }
    if (ids.length === 0) return [];
    const v = await this.t.jobCall(
      this.job("signal", scope, { ids, signal }),
      req,
    );
    if (!Array.isArray(v.sent)) throw badJob("signal", v);
    return v.sent.filter((i): i is string => typeof i === "string");
  }

  async wipe(
    scope: string,
    fields: { graceMs: number },
    req?: ReqOptions,
  ): Promise<Survivor[]> {
    return parseSurvivors(
      await this.t.jobCall(
        this.job("wipe", scope, { grace_ms: fields.graceMs }),
        req,
      ),
    );
  }
}

/** What one line of a job stream said: the frame the kernel is told of, and what the shell keeps of it. */
export interface JobLine {
  frame: KFrame;
  /** An output frame's bytes: they stay here, and the kernel is told only their length. */
  data?: Uint8Array;
  stream?: "stdout" | "stderr";
  /** A `started` frame's process group (the shell keeps it; the kernel is told the mark and the stdin echo). */
  pgid?: number;
  /** A `started` frame's terminal size (the shell keeps it; the kernel is told only whether one was echoed). */
  pty?: PtySize;
  /** A `started` frame's job name and which run of it (the shell keeps them). */
  name?: string;
  run?: number;
  /** A final frame's end time (epoch seconds), when the endpoint's frame carries one. */
  ended?: number;
  /** Why the frame is `bad`. */
  note?: string;
}

const bad = (note: string): JobLine => ({ frame: { t: "bad" }, note });

/** A final frame with its `ended` time: absent stays absent (never the client's clock), a malformed one is `bad`. */
function withEnded(line: JobLine, v: Record<string, unknown>): JobLine {
  if (v.ended === undefined) return line;
  return typeof v.ended === "number" && wireCount(v.ended)
    ? { ...line, ended: v.ended }
    : bad("an ended that is not a count");
}

/** A non-negative integer of the wire: a byte count or an offset. */
const wireCount = (v: unknown): v is number =>
  Number.isSafeInteger(v) && (v as number) >= 0;

/** A 32-bit signed integer of the wire. */
const int32 = (v: unknown): v is number =>
  typeof v === "number" && (v | 0) === v;

/** The codes of a connection that was never made: refused, no route, a name that does not resolve. */
const NEVER_CONNECTED = new Set([
  "ECONNREFUSED",
  "ENOTFOUND",
  "EAI_AGAIN",
  "ENETUNREACH",
  "EHOSTUNREACH",
]);

function neverConnected(e: unknown, depth = 0): boolean {
  if (typeof e !== "object" || e === null || depth > 4) return false;
  const { code, cause, errors, message } = e as {
    code?: unknown;
    cause?: unknown;
    errors?: unknown;
    message?: unknown;
  };
  if (typeof code === "string" && NEVER_CONNECTED.has(code)) return true;
  // A runtime that names the code only in its message; `bad port` is fetch refusing a port it will not
  // connect to (1, among others): nothing was sent.
  if (
    typeof message === "string"
    && [...NEVER_CONNECTED, "bad port"].some((c) => message.includes(c))
  ) return true;
  if (neverConnected(cause, depth + 1)) return true;
  return Array.isArray(errors)
    && errors.some((x) => neverConnected(x, depth + 1));
}

/** One line of a job stream, read for the facts the kernel decides on. Never throws. */
export function decodeJobLine(line: Uint8Array, sentKey?: string): JobLine {
  let s = text(line);
  if (s.endsWith("\r")) s = s.slice(0, -1);
  if (s.trim() === "") return { frame: { t: "heartbeat" } };
  let v: unknown;
  try {
    v = JSON.parse(s);
  } catch (e) {
    return bad(`unparseable job frame (${errorText(e)}): ${s.slice(0, 200)}`);
  }
  if (!isRecord(v)) return bad(`unparseable job frame: ${s.slice(0, 200)}`);
  if (typeof v.error === "string") return bad(v.error);
  if (isRecord(v.attached)) {
    const { mark, from } = v.attached;
    return typeof mark === "string" && wireCount(from)
      ? { frame: { t: "attached", mark, from } }
      : bad("an `attached` frame without its mark and offset");
  }
  if (typeof v.started === "number") {
    const pty = ptySize(v.pty);
    return {
      frame: {
        t: "started",
        mark: typeof v.mark === "string" ? v.mark : "",
        stdin: v.stdin === true,
        pty: pty !== null,
        key: sentKey !== undefined && v.key === sentKey,
      },
      pgid: v.started,
      ...(pty === null ? {} : { pty }),
      ...(typeof v.name === "string" ? { name: v.name } : {}),
      ...(typeof v.run === "number" ? { run: v.run } : {}),
    };
  }
  const stream = typeof v.stdout === "string"
    ? "stdout"
    : typeof v.stderr === "string"
    ? "stderr"
    : null;
  if (stream !== null) {
    const data = fromBase64(String(v[stream]));
    if (!data) return bad("output is not standard base64");
    return { frame: { t: "output", len: data.length }, data, stream };
  }
  if (typeof v.gap === "number") {
    return wireCount(v.gap)
      ? { frame: { t: "gap", n: v.gap } }
      : bad("a gap that is not a count");
  }
  if (typeof v.shell_exit === "number") {
    return int32(v.shell_exit)
      ? { frame: { t: "shellExit", code: v.shell_exit } }
      : bad("a shell_exit that is not an integer");
  }
  if (typeof v.exit_code === "number") {
    if (!int32(v.exit_code)) return bad("an exit_code that is not an integer");
    return withEnded({ frame: { t: "exit", code: v.exit_code, signal: 0 } }, v);
  }
  if (typeof v.signal === "number") {
    if (!int32(v.signal)) return bad("a signal that is not an integer");
    return withEnded({ frame: { t: "exit", code: 0, signal: v.signal } }, v);
  }
  if (v.timed_out === true) return bad("the endpoint timed the job out");
  return { frame: { t: "heartbeat" } };
}
