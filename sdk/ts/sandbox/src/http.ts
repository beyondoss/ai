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
import type {
  DirEntry,
  EtagStat,
  Listing,
  SearchResult,
  Stat,
  Truncation,
} from "./files.js";
import { Kernel } from "./kernel/kernel.js";
import type { KFrame } from "./kernel/kernel.js";
import { writeStdin as writeThroughKernel } from "./stdin.js";
import type { Sent } from "./stdin.js";
import { after, duration } from "./time.js";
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
  type JobState,
  type KeepFields,
  type ListQuery,
  type MarkOptions,
  type MarksOptions,
  type PtyInfo,
  type PtySize,
  type Refusal,
  type RemoveOptions,
  type RemoveResult,
  type ReqOptions,
  type RunOptions,
  type RunResult,
  type SearchRouteQuery,
  silenceMs,
  type StdinOptions,
  type StdinWritten,
  type StoppedProcess,
  type StreamOptions,
  type Survivor,
  type Transport,
  type WriteCondition,
} from "./transport.js";
import {
  errorOf,
  fileError,
  isObject,
  type Operations,
  predates,
  said,
  type Schemas,
  target,
  type Unchecked,
} from "./v1.js";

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
const JOB_OP_TIMEOUT_MS = 30_000;
/** The most a file route may stay silent: before its answer, and between chunks of it. */
const FILE_TIMEOUT_MS = 120_000;
/** The most a write or an upload may take, answer included: its body is as large as the file. */
const TRANSFER_TIMEOUT_MS = 600_000;
/** A request body past this is an upload: the wait for its answer includes sending it. */
const LARGE_BODY = 1024 * 1024;
/** The most a stat, listing or search answer may hold: 10,000 matches of 500 characters fit. */
const FILE_ANSWER_CAP = 64 * 1024 * 1024;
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
  /**
   * The id of the sandbox this endpoint serves, for a backend whose answer for a gone sandbox is a `502` that
   * names it: a job handle then ends with `SandboxGoneError` instead of retrying. Default: none.
   */
  sandboxId?: string | undefined;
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

/** What one read of a body gives. Named through the reader: the DOM's own name for it is not in Node's types. */
type BodyRead = Awaited<
  ReturnType<ReadableStreamDefaultReader<Uint8Array>["read"]>
>;

/** One HTTP request of this client. */
export interface Request {
  method: "GET" | "POST" | "PUT" | "PATCH" | "DELETE";
  /** A function makes a fresh stream each time the request is sent. */
  body?: string | Uint8Array | (() => ReadableStream<Uint8Array>) | undefined;
  /**
   * The body can be made only once, so the request is never sent again. A token source is asked before it is sent,
   * since a `401` cannot be answered by retrying.
   */
  once?: boolean | undefined;
  headers?: Record<string, string> | undefined;
  /** The whole exchange's limit; absent: none. */
  deadlineMs?: number | undefined;
  /** What the deadline was, for the error that reports it. */
  overdue?: string | undefined;
  signal?: AbortSignal | undefined;
  /** Sent as `Keepalive-Ping-Interval`. */
  heartbeatSeconds?: number | undefined;
}

/**
 * The log parameters as a `POST`'s body: numbers and booleans as such, `job` as a list. A value that is not one stays
 * a string, for the endpoint to refuse.
 */
function queryBody(query: URLSearchParams): string {
  const body: Record<string, unknown> = {};
  const jobs: string[] = [];
  for (const [name, value] of query) {
    if (name === "job") {
      jobs.push(value);
      body[name] = jobs;
    } else if (
      ["run", "context", "limit", "tail", "follow_ms"].includes(name)
      && /^[0-9]+$/.test(value)
    ) body[name] = Number(value);
    else if (
      (name === "follow" || name === "all_scopes")
      && (value === "true" || value === "false")
    ) body[name] = value === "true";
    else body[name] = value;
  }
  return JSON.stringify(body);
}

/** The default transport: execd's `/v1` routes over HTTP. `url` is the sandbox's exec URL; the routes are beside it. */
export class HttpTransport implements Transport {
  readonly url: string;
  /** {@link HttpTransportOptions.sandboxId}; `""` with none. */
  readonly sandboxId: string;
  readonly jobs: JobOps;
  readonly files: FileRoutes;
  private readonly tokenSource: string | (() => Promise<string>) | undefined;
  private tokenValue: string | undefined;
  private readonly headers: Record<string, string>;
  private readonly cap: number;
  private readonly grace: number;
  private readonly fetchFn: typeof fetch;
  /** This endpoint was seen to serve `/v1`. */
  private v1: Promise<void> | undefined;
  /**
   * A request with no deadline of its own is given this plus the grace to be answered ({@link HttpTransport.send}).
   * A field only so tests can shorten it. @internal
   */
  headTimeoutMs: number = JOB_OP_TIMEOUT_MS;

  constructor(options: HttpTransportOptions) {
    this.url = options.url;
    this.sandboxId = options.sandboxId ?? "";
    this.tokenSource = options.token;
    this.tokenValue = typeof options.token === "string"
      ? options.token
      : undefined;
    this.headers = { ...options.headers };
    this.cap = options.maxResponseBytes ?? DEFAULT_MAX_RESPONSE_BYTES;
    this.grace = duration(
      "deadlineGraceMs",
      options.deadlineGraceMs ?? DEADLINE_GRACE_MS,
    );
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
    const ex = await this.startExec(command, args, options, false);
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
    options: StreamOptions = {},
  ): AsyncGenerator<Frame> {
    // The type forbids it; a caller without types is told before anything runs.
    if (options.stdin !== undefined) {
      throw new InvalidRequestError("a stream takes no stdin: use `run`");
    }
    const ex = await this.startExec(command, args, options, true);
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
   * An execd from before `/v1` takes a `POST` to any path as its own exec request: it would run what it was never
   * asked to, or run a command without its `env`. So before such a `POST`, ask a `/v1` route only a newer one answers.
   * Asked once per transport; a failure is not remembered.
   */
  proveV1(): Promise<void> {
    if (!this.v1) {
      const p = this.askV1();
      this.v1 = p;
      p.catch(() => {
        if (this.v1 === p) this.v1 = undefined;
      });
    }
    return this.v1;
  }

  private async askV1(): Promise<void> {
    const query: Operations["listJobs"]["parameters"]["query"] = { scope: "" };
    const v = await this.json(target("/v1/jobs", query), { method: "GET" });
    const list: Unchecked<Schemas["JobList"]> = v;
    if (!Array.isArray(list.jobs)) throw predates();
  }

  /** `POST /v1/exec`, once the status is a success. */
  private async startExec(
    command: string,
    args: string[],
    options: RunOptions,
    stream: boolean,
  ): Promise<Exchange> {
    const { cwd, env, stdin, timeoutMs, signal } = options;
    const body: Schemas["ExecRequest"] = { command, args };
    if (cwd !== undefined) body.cwd = cwd;
    if (env !== undefined && Object.keys(env).length > 0) {
      await this.proveV1();
      body.env = env;
    }
    if (stdin !== undefined) body.stdin = toBase64(stdin);
    if (timeoutMs !== undefined) duration("timeoutMs", timeoutMs);
    // `Infinity` is no limit: none is sent. The document takes a whole number.
    if (timeoutMs !== undefined && timeoutMs !== Infinity) {
      body.timeout_ms = Math.min(Math.ceil(timeoutMs), Number.MAX_SAFE_INTEGER);
    }
    if (stream) body.stream = true;
    const request: Request = {
      method: "POST",
      body: JSON.stringify(body),
      signal,
    };
    if (timeoutMs !== undefined && timeoutMs !== Infinity) {
      request.deadlineMs = timeoutMs + this.grace;
      request.overdue = this.overdue(timeoutMs);
    }
    return this.expect(target("/v1/exec"), request);
  }

  private overdue(timeoutMs: number): string {
    return `no answer within timeoutMs ${timeoutMs} ms plus ${this.grace} ms grace`;
  }

  /** The limit of a job request that is not a stream. */
  limits(): Pick<Request, "deadlineMs" | "overdue"> {
    return {
      deadlineMs: JOB_OP_TIMEOUT_MS + this.grace,
      overdue: this.overdue(JOB_OP_TIMEOUT_MS),
    };
  }

  /** {@link HttpTransport.call}, resolving once the status is a success; anything else is the typed error. */
  async expect(path: string, request: Request): Promise<Exchange> {
    const ex = await this.call(path, request);
    if (ex.res.ok) return ex;
    const status = ex.res.status;
    let body: Uint8Array;
    let over: boolean;
    try {
      ({ body, over } = await this.readCapped(ex));
    } finally {
      ex.close();
    }
    if (status === 405) throw predates();
    const quoted = excerpt(body);
    const msg = `exec endpoint ${this.url} returned ${status}: ${
      said(refusalText(body))
    }`;
    const after = retryAfterOf(ex.res);
    const typed = <E extends SandboxError>(e: E): E =>
      withAnswer(e, status, text(body), after);
    if (status === 401 || status === 403) {
      throw typed(withStatus(new AuthError(msg), status));
    }
    // 422 + over-cap: the body may be empty (Content-Length over the cap) or truncated, so `over` is then the
    // client's own verdict that the answer was too large (the command ran).
    if (status === 422 && (over || quoted.includes("cap"))) {
      throw typed(withStatus(new TooLargeError(msg), status));
    }
    throw typed(new EndpointError(msg, status));
  }

  /** A successful job answer's JSON object; an empty one (`204`) is `{}`. */
  async json(
    path: string,
    request: Request,
  ): Promise<Record<string, unknown>> {
    const ex = await this.expect(path, { ...this.limits(), ...request });
    try {
      const { body, over } = await this.readCapped(ex);
      if (over) {
        throw new TooLargeError("a job answer exceeded the response cap");
      }
      return ex.res.status === 204 ? {} : this.parseObject(body);
    } finally {
      ex.close();
    }
  }

  /** `POST v1/logs`, beside the exec URL (see {@link Transport.openLogs}). */
  async openLogs(
    query: URLSearchParams,
    options: { follow: boolean; signal?: AbortSignal },
  ): Promise<JobOpened> {
    return this.beside("v1/logs", new URLSearchParams(), {
      ...options,
      body: queryBody(query),
    });
  }

  /** `v1/logs/fields` and `v1/logs/aggregations` (see {@link Transport.queryLogs}). */
  async queryLogs(
    route: "fields" | "aggregations",
    query: URLSearchParams,
    options: { body?: string; signal?: AbortSignal },
  ): Promise<JobOpened> {
    // A read's parameters go in the body; aggregations has its own body and keeps them in the URL.
    const read = route === "fields";
    return this.beside(
      `v1/logs/${route}`,
      read ? new URLSearchParams() : query,
      {
        ...options,
        body: read ? queryBody(query) : options.body,
        follow: false,
      },
    );
  }

  /** One request to a path beside the exec URL, answered whatever its status and never retried but for a `401`. */
  private async beside(
    path: string,
    query: URLSearchParams,
    options: {
      follow: boolean;
      body: string | undefined;
      signal?: AbortSignal;
    },
  ): Promise<JobOpened> {
    const url = new URL(path, this.url);
    const own = new URL(this.url).searchParams;
    for (const [k, v] of [...own, ...query]) url.searchParams.append(k, v);
    const ex = await this.request(url.href, {
      method: "POST",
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
    const once = r.once === true;
    let ex = await this.send(url, r, once);
    if (
      !once && ex.res.status === 401 && typeof this.tokenSource === "function"
    ) {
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

  /**
   * How long a request with no deadline may wait for its answer to begin. The endpoint sends the head of a stream
   * at once, and of a one-shot exec within one heartbeat, so a longer silence is no answer. Never a limit on the
   * body: a command may say nothing for hours after its head.
   */
  private headLimitMs({ body, heartbeatSeconds }: Request): number {
    const beat = heartbeatSeconds === undefined
      ? 0
      : silenceMs(heartbeatSeconds);
    // `fetch` does not say when a body has left, so a large one (an exec's stdin) has the time an upload has.
    const upload =
      typeof body !== "function" && (body?.length ?? 0) > LARGE_BODY
        ? TRANSFER_TIMEOUT_MS
        : 0;
    return Math.max(this.headTimeoutMs + this.grace, beat, upload);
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
    } = r;
    // The limit of the whole exchange, else only of the wait for the response's head.
    const limitMs = deadlineMs ?? this.headLimitMs(r);
    const overdue = r.overdue ?? `no answer within ${limitMs} ms`;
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
    const cancel = after(limitMs, () => {
      timedOut = true;
      ctl.abort();
    });
    const detach = () => {
      cancel();
      signal?.removeEventListener("abort", onCallerAbort);
    };
    try {
      res = await this.fetchFn(url, {
        method: r.method,
        headers,
        ...(r.body === undefined
          ? {}
          : typeof r.body === "function"
          // A streamed body must say it sends before it reads.
          ? { body: r.body(), duplex: "half", ...streamed() }
          : { body: asBody(r.body) }),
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
    // It was answered: with no deadline, the body takes as long as it takes.
    if (deadlineMs === undefined) cancel();
    return {
      res: response,
      overdue,
      unbounded: deadlineMs === undefined,
      timedOut: () => timedOut,
      aborted: () => callerAborted,
      answered: cancel,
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
  ): Promise<BodyRead> {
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
        let next: BodyRead;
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
}

/** The `/v1/files` routes. */
class HttpFiles implements FileRoutes {
  private readonly t: HttpTransport;

  constructor(t: HttpTransport) {
    this.t = t;
  }

  async *read(
    path: string,
    { offset, max }: { offset: number; max: number },
  ): AsyncGenerator<Uint8Array> {
    // The bytes are all a read gives: no ETag is asked for, which would hash the whole file first.
    const query: Operations["readFile"]["parameters"]["query"] = {
      path,
      etag: false,
    };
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
      if (max !== 0) yield* this.chunks(ex);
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

  stat(path: string, etag: true): Promise<EtagStat>;
  stat(path: string, etag: boolean): Promise<Stat>;
  async stat(path: string, etag: boolean): Promise<Stat> {
    const query: Operations["statFile"]["parameters"]["query"] = { path };
    if (!etag) query.etag = false;
    const v = await this.answer(
      `stat ${path}`,
      target("/v1/files/stat", query),
      {
        method: "GET",
        deadlineMs: FILE_TIMEOUT_MS,
      },
    );
    return etag ? this.withEtag(v) : this.statOf(v);
  }

  async write(
    path: string,
    data: Uint8Array | ReadableStream<Uint8Array>,
    condition: WriteCondition,
  ): Promise<EtagStat> {
    const query: Operations["writeFile"]["parameters"]["query"] = { path };
    const url = target("/v1/files", query);
    const request: Request = {
      method: "PUT",
      headers: {
        "content-type": "application/octet-stream",
        ...asHeaders(condition),
      },
      deadlineMs: TRANSFER_TIMEOUT_MS,
    };
    if (data instanceof Uint8Array) {
      request.body = data;
      return this.withEtag(
        await this.answer(`write ${path}`, url, request),
      );
    }
    // Over HTTP/2 a `fetch` body that breaks arrives as a whole one, so a stream says where it ends. An execd
    // that does not know `framed` refuses it; there is no other way to send it.
    const source = framed(chunksOf(data));
    query.framed = true;
    const to = target("/v1/files", query);
    let body: SentBody | undefined;
    request.once = true;
    request.body = () => (body = sentBody(source)).stream;
    try {
      return this.withEtag(await this.answer(`write ${path}`, to, request));
    } catch (e) {
      const thrown = body?.failed ? body.failed.error : e;
      // A body that never left whole is one execd cannot have applied.
      if (!body?.whole && thrown instanceof SandboxError) {
        thrown.nothingWritten = true;
      }
      throw thrown;
    } finally {
      // Closed even if the request failed before it asked for the body.
      if (body) body.stop();
      else close(source);
    }
  }

  async list(query: ListQuery): Promise<Listing> {
    const v: Unchecked<Schemas["FileList"]> = await this.answer(
      `list ${query.path}`,
      target("/v1/files/list", query),
      { method: "GET", deadlineMs: FILE_TIMEOUT_MS },
    );
    const entries = this.arrayOf(v.entries, (e) => {
      const x: Unchecked<DirEntry> = e;
      const { path, kind, size, symlink } = x;
      if (
        typeof path !== "string" || !isKind(kind) || typeof size !== "number"
      ) throw this.malformed("a listing entry");
      const entry: DirEntry = { path, kind, size };
      if (typeof symlink === "string") entry.symlink = symlink;
      return entry;
    });
    return {
      entries,
      skippedUnreadable: this.skippedUnreadable(v.skipped_unreadable),
      ...this.truncation(v),
    };
  }

  async search(query: SearchRouteQuery): Promise<SearchResult> {
    const v: Unchecked<Schemas["FileSearch"]> = await this.answer(
      `search ${query.path}`,
      target("/v1/files/search", query),
      { method: "GET", deadlineMs: FILE_TIMEOUT_MS },
    );
    const matches = this.arrayOf(v.matches, (m) => {
      const x: Unchecked<Schemas["FileSearch"]["matches"][number]> = m;
      const { path, line, text: content, is_match: isMatch } = x;
      if (
        typeof path !== "string" || typeof line !== "number"
        || typeof content !== "string" || typeof isMatch !== "boolean"
      ) throw this.malformed("a match");
      return { path, line, text: content, isMatch };
    });
    return {
      matches,
      skippedUnreadable: this.skippedUnreadable(v.skipped_unreadable),
      ...this.truncation(v),
    };
  }

  /** `skipped_unreadable`, which execd leaves out when nothing was. */
  private skippedUnreadable(n: unknown = 0): number {
    if (typeof n !== "number") throw this.malformed("`skipped_unreadable`");
    return n;
  }

  async uploadArchive(
    path: string,
    source: () => AsyncIterator<Uint8Array>,
  ): Promise<void> {
    const query: Operations["writeArchive"]["parameters"]["query"] = { path };
    let body: SentBody | undefined;
    try {
      const ex = await this.t.call(target("/v1/files/archive", query), {
        method: "PUT",
        headers: { "content-type": "application/x-tar" },
        body: () => {
          body?.stop();
          body = sentBody(source());
          return body.stream;
        },
        deadlineMs: TRANSFER_TIMEOUT_MS,
      });
      try {
        if (ex.res.status !== 204) {
          throw await this.refusal(`upload to ${path}`, ex);
        }
      } finally {
        ex.close();
      }
    } catch (e) {
      throw body?.failed ? body.failed.error : e;
    } finally {
      body?.stop();
    }
  }

  async *downloadArchive(path: string): AsyncGenerator<Uint8Array> {
    const query: Operations["readArchive"]["parameters"]["query"] = { path };
    const ex = await this.t.call(target("/v1/files/archive", query), {
      method: "GET",
      deadlineMs: FILE_TIMEOUT_MS,
    });
    try {
      if (ex.res.status !== 200) {
        throw await this.refusal(`download ${path}`, ex);
      }
      yield* this.chunks(ex);
    } finally {
      ex.close();
    }
  }

  /** The body of an answer that began, chunk by chunk; a silent or cut connection throws. */
  private async *chunks(ex: Exchange): AsyncGenerator<Uint8Array> {
    ex.answered();
    const reader = ex.res.body?.getReader();
    if (!reader) return;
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
  }

  /** The JSON object of a successful answer. A listing is not a command's output, so no response cap applies. */
  private async answer(
    prefix: string,
    path: string,
    request: Request,
  ): Promise<Record<string, unknown>> {
    const ex = await this.t.call(path, request);
    try {
      if (!ex.res.ok) throw await this.refusal(prefix, ex);
      const { body, over } = await this.t.readCapped(ex, FILE_ANSWER_CAP);
      if (over) throw new TooLargeError(`${prefix}: the answer is too large`);
      return this.t.parseObject(body);
    } finally {
      ex.close();
    }
  }

  private statOf(v: Unchecked<Schemas["Stat"]>): Stat {
    const { path, kind, size, mtime, mode, writable, symlink } = v;
    if (
      typeof path !== "string" || !isKind(kind) || typeof size !== "number"
      || typeof mtime !== "string" || typeof mode !== "string"
      || typeof writable !== "boolean"
    ) throw this.malformed("a stat");
    const stat: Stat = { path, kind, size, mtime, mode, writable };
    if (typeof symlink === "string") stat.symlink = symlink;
    return stat;
  }

  private withEtag(v: Unchecked<Schemas["Stat"]>): EtagStat {
    if (typeof v.etag !== "string") throw this.malformed("a stat's etag");
    return { ...this.statOf(v), etag: v.etag };
  }

  private arrayOf<T>(v: unknown, one: (item: object) => T): T[] {
    if (!Array.isArray(v)) throw this.malformed("an answer with no list");
    return v.map((item: unknown) => {
      if (!isRecord(item)) throw this.malformed("a list item");
      return one(item);
    });
  }

  private truncation(
    v: Unchecked<Pick<Schemas["FileList"], "truncated" | "truncated_by">>,
  ): Truncation {
    if (v.truncated === false) return { truncated: false };
    const by = v.truncated_by;
    if (v.truncated !== true || (by !== "limit" && by !== "scan")) {
      throw this.malformed("`truncated`");
    }
    return { truncated: true, truncatedBy: by };
  }

  private malformed(what: string): ProtocolError {
    return new ProtocolError(
      `exec endpoint ${this.t.url} sent ${what} that is not one`,
    );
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

/** A request body being sent from a source of chunks. */
interface SentBody {
  stream: ReadableStream<Uint8Array>;
  /** The source ended and the body was closed: the endpoint may have all of it. */
  whole: boolean;
  /** What the source threw, which `fetch` would report as its own failure. */
  failed: { error: unknown } | undefined;
  /** The request is over: close the source, and send nothing more. */
  stop(): void;
}

/** Close a source nobody reads any longer. The request's own outcome is what its caller is told. */
function close(source: AsyncIterator<Uint8Array>): void {
  source.return?.().catch(() => {});
}

/** A body that holds one chunk of `source` at a time. */
function sentBody(source: AsyncIterator<Uint8Array>): SentBody {
  // Once stopped, the stream may already be cancelled, and the source may be ending because we closed it: what a
  // pending chunk brings is neither sent, nor the end of the body, nor an error.
  let stopped = false;
  const stop = () => {
    if (stopped) return;
    stopped = true;
    close(source);
  };
  const body: SentBody = {
    whole: false,
    failed: undefined,
    stop,
    stream: new ReadableStream<Uint8Array>({
      async pull(controller) {
        let next: IteratorResult<Uint8Array>;
        try {
          next = await source.next();
        } catch (error) {
          if (stopped) return;
          body.failed = { error };
          // An errored body ends the request short, so execd applies nothing.
          controller.error(error);
          return;
        }
        if (stopped) return;
        if (next.done) {
          body.whole = true;
          controller.close();
        } else controller.enqueue(next.value);
      },
      cancel: stop,
    }),
  };
  return body;
}

/**
 * The chunks of a caller's stream, which is taken for good: it stays locked, so sending it again is refused rather
 * than writing what is left of it. `return` cancels it, which also ends a read that is waiting.
 */
function chunksOf(
  stream: ReadableStream<Uint8Array>,
): AsyncIterator<Uint8Array> {
  if (stream.locked) {
    throw new InvalidRequestError(
      "the stream is locked: it is being read, or was already sent",
    );
  }
  const reader = stream.getReader();
  return {
    async next() {
      const r = await reader.read();
      return r.done
        ? { done: true, value: undefined }
        : { done: false, value: r.value };
    },
    async return() {
      await reader.cancel();
      return { done: true, value: undefined };
    },
  };
}

/** The most one frame of a framed body holds: its length is a `u32`. */
const FRAME_MAX = 0xffff_ffff;

/** A frame's length, big-endian. */
function frameLength(n: number): Uint8Array {
  const b = new Uint8Array(4);
  new DataView(b.buffer).setUint32(0, n);
  return b;
}

/**
 * `source` as a framed body: each chunk after its length, then a zero length once the source has ended, and only
 * then. An empty chunk is not sent: it would read as the end. `return` goes straight to the source, so it ends a
 * read that is waiting.
 */
function framed(
  source: AsyncIterator<Uint8Array>,
): AsyncIterator<Uint8Array> {
  let rest: Uint8Array = new Uint8Array(0);
  /** The frame whose length was just sent. */
  let frame: Uint8Array | undefined;
  let ended = false;
  return {
    async next() {
      if (frame) {
        const value = frame;
        frame = undefined;
        return { done: false, value };
      }
      while (rest.length === 0) {
        if (ended) return { done: true, value: undefined };
        const r = await source.next();
        if (r.done) {
          ended = true;
          return { done: false, value: frameLength(0) };
        }
        rest = r.value;
      }
      frame = rest.subarray(0, FRAME_MAX);
      rest = rest.subarray(frame.length);
      return { done: false, value: frameLength(frame.length) };
    },
    async return() {
      await source.return?.();
      return { done: true, value: undefined };
    },
  };
}

const isKind = (v: unknown): v is Stat["kind"] =>
  v === "file" || v === "directory" || v === "other";

/** `fetch` takes bytes over a plain buffer; bytes over a shared one are copied. */
function asBody(b: string | Uint8Array): string | Uint8Array<ArrayBuffer> {
  return typeof b === "string" || isOwned(b) ? b : new Uint8Array(b);
}

const isOwned = (b: Uint8Array): b is Uint8Array<ArrayBuffer> =>
  b.buffer instanceof ArrayBuffer;

/** A generated header object as `fetch` takes it. */
function asHeaders(h: object): Record<string, string> {
  const entries: [string, unknown][] = Object.entries(h);
  return Object.fromEntries(entries.map(([k, v]) => [k, String(v)]));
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
 * A refusal's body as the fields the client kernel reads (`Kernel.authority`). This only parses: a body that is
 * not a JSON object, or a field of another type, is a field that is not there.
 */
export function refusalOf(
  status: number,
  body: Uint8Array,
  sandboxIdOfEndpoint: string,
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
    ours: sandboxIdOfEndpoint,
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

/**
 * A refusal's body, for the layer that reads its `code` and words the error (`said`): execd's error shape whole, so
 * that it still parses, and anything else as much as an error quotes.
 */
function refusalText(body: Uint8Array): string {
  const whole = text(body);
  return errorOf(whole).message === undefined ? excerpt(body) : whole;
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
  answer: Record<string, unknown>,
  url: string,
  cap: number,
): RunResult {
  const v: Unchecked<Schemas["ExecResult"] & Schemas["Error"]> = answer;
  const code = v.exit_code;
  // A long command's `200` is sent before its end, so a refusal of the answer arrives as its body.
  if (code === undefined && v.error !== undefined) {
    const said = JSON.stringify(v);
    if (errorOf(said).code === "output_too_large") {
      throw withAnswer(tooLarge(url, cap), 422, said);
    }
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
  return {
    exitCode: code,
    stdout,
    stderr,
    ...(v.timed_out === true ? { timedOut: true } : {}),
    ...oomOf(v.oom_killed),
    ...backgroundOf(v.background, url),
  };
}

/** The `oom_killed` member of an answer, absent when the answer has none: absent is never `false`. */
function oomOf(v: unknown): { oomKilled?: boolean } {
  return typeof v === "boolean" ? { oomKilled: v } : {};
}

/** The `background` member of a result or a final frame, absent when the answer has none. */
function backgroundOf(
  v: unknown,
  url: string,
): { background?: StoppedProcess[] } {
  return v === undefined ? {} : { background: stoppedOf(v, url) };
}

function stoppedOf(v: unknown, url: string): StoppedProcess[] {
  const malformed = () =>
    new ProtocolError(
      `exec endpoint ${url}: \`background\` is not a list of {pid, argv0}`,
    );
  if (!Array.isArray(v)) throw malformed();
  return v.map((p: unknown) => {
    if (!isObject<StoppedProcess>(p)) throw malformed();
    const { pid, argv0 } = p;
    if (typeof pid !== "number" || typeof argv0 !== "string") throw malformed();
    return { pid, argv0 };
  });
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
  if (!isObject<Schemas["Frame"]>(v)) {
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
    out.push({
      type: "exit",
      code: v.exit_code,
      ...oomOf(v.oom_killed),
      ...backgroundOf(v.background, url),
    });
  } else if (typeof v.signal === "number" && Number.isInteger(v.signal)) {
    out.push({
      type: "signal",
      signal: v.signal,
      ...oomOf(v.oom_killed),
      ...backgroundOf(v.background, url),
    });
  } else if (v.timed_out === true) {
    out.push({ type: "timed_out", ...oomOf(v.oom_killed) });
  }
  if (out.length === 0) out.push("heartbeat");
  return out;
}

// ---- jobs ----------------------------------------------------------------------

function jobState(
  state: unknown,
  code: unknown,
): { state: JobState; code: number | null; rawState?: string } | null {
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
      // A state a newer sandbox added: the job is there, so it is listed, with the word it used.
      return typeof state === "string"
        ? { state: "unknown", code: c, rawState: state }
        : null;
  }
}

/** A job answer's `signal`, kept only where the state has a code to go with it. */
function jobSignal(
  v: Unchecked<Pick<Schemas["Job"], "signal">>,
  st: { state: JobState },
): { signal: number } | Record<string, never> {
  return (st.state === "exited" || st.state === "ended")
      && typeof v.signal === "number" && Number.isInteger(v.signal)
    ? { signal: v.signal }
    : {};
}

/** A terminal's size as the wire echoes it, or null when absent or not two integers from 1 to 1024. */
function ptySize(v: unknown): PtySize | null {
  if (!isObject<Schemas["Pty"]>(v)) return null;
  const { cols, rows } = v;
  const ok = (n: unknown): n is number =>
    typeof n === "number" && Number.isInteger(n) && n >= 1 && n <= 1024;
  return ok(cols) && ok(rows) ? { cols, rows } : null;
}

/** The `pty` member of a `list` entry or `read` answer: present on terminals only. */
function ptyInfo(
  v: Unchecked<Pick<Schemas["Job"], "pty">>,
): { pty: PtyInfo } | Record<string, never> {
  const size = ptySize(v.pty);
  return size && isObject<Schemas["PtyState"]>(v.pty)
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

function parseSurvivors(list: unknown): Survivor[] {
  return (Array.isArray(list) ? list : []).map((s): Survivor => {
    const rec: Unchecked<Schemas["Survivor"]> = isObject<Schemas["Survivor"]>(s)
      ? s
      : {};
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

/** How many per-job requests of one many-ids call are in flight at once. */
const JOBS_AT_ONCE = 16;

/** `f` of each item, at most {@link JOBS_AT_ONCE} at a time; the answers in the items' order. */
async function each<T, R>(
  items: T[],
  f: (item: T) => Promise<R>,
): Promise<R[]> {
  const out: R[] = [];
  let next = 0;
  const work = async (): Promise<void> => {
    for (let i = next++; i < items.length; i = next++) {
      const item = items[i];
      if (item !== undefined) out[i] = await f(item);
    }
  };
  await Promise.all(
    Array.from({ length: Math.min(items.length, JOBS_AT_ONCE) }, work),
  );
  return out;
}

/** The kernel's words for a stdin refusal (`crates/job-client`, `write.rs`): `/v1` names them by code. */
const STDIN_WORDS: ReadonlyMap<string, string> = new Map([
  ["gap", "gap"],
  ["no_stdin", "the job has no stdin"],
  ["terminal_hung_up", "the terminal hung up"],
  ["stdin_closed", "stdin is closed"],
  ["stale_writer", "another writer has the job's stdin"],
]);

/** `PATCH`'s body. The document types `notify` as never `null`, but `null` is how execd clears it. */
type Patch = Omit<Schemas["JobPatch"], "notify"> & {
  notify?: Schemas["JobPatch"]["notify"] | null;
};

const statusOf = (e: unknown): number | undefined =>
  e instanceof EndpointError ? e.status : undefined;

/** `409 mark_mismatch`: the id names another job than the one the request meant, and nothing was done. */
const markMismatch = (e: unknown): boolean =>
  e instanceof EndpointError && e.code === "mark_mismatch";

const otherJob = (id: string, cause?: unknown): JobGoneError =>
  new JobGoneError(`job ${id}: the id names another job now`, id, { cause });

class HttpJobs implements JobOps {
  private readonly t: HttpTransport;

  constructor(t: HttpTransport) {
    this.t = t;
  }

  private headers(req: ReqOptions = {}): Pick<Request, "heartbeatSeconds"> {
    checkHeartbeat(req.heartbeatSeconds);
    return { heartbeatSeconds: req.heartbeatSeconds };
  }

  /** A `POST` under `/v1/jobs/{id}`: see {@link HttpTransport.proveV1}. */
  private async post(
    path: string,
    body: string,
    req?: ReqOptions,
  ): Promise<Record<string, unknown>> {
    const headers = this.headers(req);
    await this.t.proveV1();
    return this.t.json(path, { method: "POST", body, ...headers });
  }

  private async patch(
    scope: string,
    id: string,
    body: Patch,
    req?: ReqOptions,
    kind: "resize" | "other" = "other",
  ): Promise<Record<string, unknown>> {
    const query: Operations["patchJob"]["parameters"]["query"] = { scope };
    try {
      return await this.t.json(target("/v1/jobs/{id}", query, id), {
        method: "PATCH",
        body: JSON.stringify(body),
        ...this.headers(req),
      });
    } catch (e) {
      if (markMismatch(e)) throw otherJob(id, e);
      throw await jobFailure(e, id, kind);
    }
  }

  async open(o: JobOpen): Promise<JobOpened> {
    const hb = o.heartbeatSeconds;
    checkHeartbeat(hb);
    let path: string;
    let request: Request;
    const stream = o.op !== "start" || o.hold;
    if (o.op === "start") {
      await this.t.proveV1();
      const { spec } = o;
      const body: Schemas["JobStartRequest"] = {
        id: o.id,
        command: spec.command,
        args: spec.args ?? [],
        label: spec.label ?? "",
        stdin_open: spec.stdinOpen === true,
        hold: o.hold,
      };
      if (spec.cwd !== undefined) body.cwd = spec.cwd;
      if (spec.env !== undefined && Object.keys(spec.env).length > 0) {
        body.env = spec.env;
      }
      if (spec.pty) body.pty = { cols: spec.pty.cols, rows: spec.pty.rows };
      if (spec.name !== undefined) body.name = spec.name;
      if (spec.retainBytes !== undefined) body.retain_bytes = spec.retainBytes;
      const query: Operations["startJob"]["parameters"]["query"] = {
        scope: o.scope,
      };
      path = target("/v1/jobs", query);
      request = { method: "POST", body: JSON.stringify(body) };
      if (spec.idempotencyKey !== undefined) {
        const key: NonNullable<
          Operations["startJob"]["parameters"]["header"]
        >["Idempotency-Key"] = spec.idempotencyKey;
        request.headers = { "idempotency-key": key };
      }
      // A held start is a stream with no limit; a kept one is a quick answer.
      if (!o.hold) request = { ...request, ...this.t.limits() };
    } else {
      const query: Operations["readJobOutput"]["parameters"]["query"] = {
        scope: o.scope,
        offset: o.offset,
        follow: true,
      };
      if (o.mark !== "") query.mark = o.mark;
      if (o.output !== undefined) query.output = o.output;
      path = target("/v1/jobs/{id}/output", query, o.id);
      request = { method: "GET" };
    }
    request.heartbeatSeconds = hb;
    if (o.signal !== undefined) request.signal = o.signal;
    const ex = await this.t.call(path, request);
    const status = ex.res.status;
    if (status === 405) {
      ex.close();
      throw predates();
    }
    if (!ex.res.ok) {
      try {
        const r = await this.t.readCapped(ex);
        return {
          status,
          retryAfterS: retryAfterOf(ex.res),
          detail: refusalText(r.body),
          refusal: refusalOf(status, r.body, this.t.sandboxId),
          lines: (async function*() {})(),
          close: () => {},
        };
      } finally {
        ex.close();
      }
    }
    if (!stream) {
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
    const query: Operations["listJobs"]["parameters"]["query"] = { scope };
    const answer: Unchecked<Schemas["JobList"]> = await this.t.json(
      target("/v1/jobs", query),
      { method: "GET", ...this.headers(req) },
    );
    if (!Array.isArray(answer.jobs)) throw badJob("list", answer);
    const out: JobInfoWire[] = [];
    for (const j of answer.jobs) {
      // Nothing is skipped: a row that breaks the contract fails the call.
      if (
        !isObject<Schemas["Job"]>(j) || typeof j.id !== "string"
        || !isJobId(j.id)
      ) throw badJob("list", j);
      const st = jobState(j.state, j.code);
      if (!st) throw badJob("list", j);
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
      if (!j.args.every((a) => typeof a === "string")) throw badJob("list", j);
      out.push({
        id: j.id,
        ...st,
        ...jobSignal(j, st),
        ...oomOf(j.oom_killed),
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
        args: j.args,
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
    const query: Operations["readJobOutput"]["parameters"]["query"] = {
      scope,
      offset,
      max,
    };
    let v: Unchecked<Schemas["JobOutput"]>;
    try {
      v = await this.t.json(target("/v1/jobs/{id}/output", query, id), {
        method: "GET",
        ...this.headers(req),
      });
    } catch (e) {
      // No such job: the state this interface calls `gone`.
      if (statusOf(e) === 404) {
        return {
          state: "gone",
          code: null,
          offset,
          end: offset,
          data: new Uint8Array(0),
        };
      }
      throw e;
    }
    const st = jobState(v.state, v.code);
    const data = typeof v.data === "string" ? fromBase64(v.data) : null;
    if (!st || data === null) throw badJob("read", v);
    let stderrRanges: [number, number][] | undefined;
    if (v.stderr_ranges !== undefined && v.stderr_ranges !== null) {
      if (!isRanges(v.stderr_ranges)) throw badJob("read", v);
      stderrRanges = v.stderr_ranges;
    }
    return {
      ...st,
      ...jobSignal(v, st),
      ...oomOf(v.oom_killed),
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
    req?: MarkOptions,
  ): Promise<void> {
    // An absent `notify` would leave the old one; this `keep` removes it.
    const body: Patch = {
      kept: true,
      notify: fields.notify
        ? { url: fields.notify.url, token: fields.notify.token }
        : null,
    };
    if (fields.num !== undefined) body.num = fields.num;
    if (fields.kind !== undefined) body.kind = fields.kind;
    if (fields.seen !== undefined) body.seen = fields.seen;
    if (req?.mark !== undefined) body.mark = req.mark;
    try {
      await this.patch(scope, id, body, req);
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
    req?: MarkOptions,
  ): Promise<void> {
    const body: Patch = { seen: offset };
    if (req?.mark !== undefined) body.mark = req.mark;
    await this.patch(scope, id, body, req);
  }

  async kill(
    scope: string,
    ids: string[],
    { remove, graceMs }: { remove: boolean; graceMs: number },
    req?: MarksOptions,
  ): Promise<Survivor[]> {
    const survivors = await each(ids, async (id): Promise<Survivor[]> => {
      const mark = req?.marks?.[id];
      try {
        if (remove) {
          const query: Operations["deleteJob"]["parameters"]["query"] = {
            scope,
            grace_ms: graceMs,
          };
          if (mark !== undefined) query.mark = mark;
          await this.t.json(target("/v1/jobs/{id}", query, id), {
            method: "DELETE",
            ...this.headers(req),
          });
          return [];
        }
        const query: Operations["stopJob"]["parameters"]["query"] = { scope };
        const body: Schemas["Stop"] = { grace_ms: graceMs };
        if (mark !== undefined) body.mark = mark;
        const v: Unchecked<Schemas["Survivors"]> = await this.post(
          target("/v1/jobs/{id}/stop", query, id),
          JSON.stringify(body),
          req,
        );
        return parseSurvivors(v.survivors);
      } catch (e) {
        if (statusOf(e) === 404) return [];
        if (markMismatch(e)) throw otherJob(id, e);
        // A `DELETE` that could not stop everything keeps the job and names what is left.
        if (e instanceof EndpointError && e.code === "survivors") {
          return parseSurvivors(errorOf(e.wire?.body ?? "").survivors);
        }
        throw e;
      }
    });
    return survivors.flat();
  }

  async remove(
    scope: string,
    ids: string[],
    req?: RemoveOptions,
  ): Promise<RemoveResult> {
    const skipped = await each(ids, (id) => this.removeEnded(scope, id, req));
    return {
      running: ids.filter((_, i) => skipped[i] === "running"),
      mismatch: ids.filter((_, i) => skipped[i] === "mismatch"),
    };
  }

  /**
   * `DELETE` stops a running job, so look first and delete only an ended one, and only the incarnation looked at: an
   * ended job never runs again. Why it was left, or nothing.
   */
  private async removeEnded(
    scope: string,
    id: string,
    req?: RemoveOptions,
  ): Promise<"running" | "mismatch" | undefined> {
    const query: Operations["getJob"]["parameters"]["query"] = { scope };
    try {
      const row: Unchecked<Schemas["Job"]> = await this.t.json(
        target("/v1/jobs/{id}", query, id),
        { method: "GET", ...this.headers(req) },
      );
      const named = req?.marks?.[id];
      if (typeof row.mark !== "string") throw badJob("remove", row);
      if (named !== undefined && named !== row.mark) return "mismatch";
      if (row.state !== "ended") return "running";
      const gone: Operations["deleteJob"]["parameters"]["query"] = {
        scope,
        mark: row.mark,
      };
      await this.t.json(target("/v1/jobs/{id}", gone, id), {
        method: "DELETE",
        ...this.headers(req),
      });
    } catch (e) {
      if (statusOf(e) === 404) return undefined;
      if (e instanceof EndpointError && e.code === "mark_mismatch") {
        return "mismatch";
      }
      throw e;
    }
    return undefined;
  }

  async writeStdin(
    scope: string,
    id: string,
    at: number | undefined,
    data: Uint8Array,
    eof: boolean,
    req?: StdinOptions,
  ): Promise<StdinWritten> {
    return writeThroughKernel(
      id,
      {
        at,
        length: data.length,
        take: req?.take === true,
        fence: req?.fence,
      },
      (request) =>
        this.writeOnce(
          scope,
          id,
          request === "take" ? undefined : {
            at: request.at,
            fence: request.fence,
            // `skip` bytes of the data are in the stream already.
            data: data.subarray(request.skip),
            eof,
          },
          req,
        ),
      req?.signal,
    );
  }

  /** One request of a stdin write, a send or (with no `send`) a take: the kernel's event for what came back. */
  private async writeOnce(
    scope: string,
    id: string,
    send:
      | {
        at: number;
        fence: number | undefined;
        data: Uint8Array;
        eof: boolean;
      }
      | undefined,
    req?: StdinOptions,
  ): Promise<Sent> {
    const query: Operations["writeJobStdin"]["parameters"]["query"] = {
      scope,
      timeout_ms: JOB_OP_TIMEOUT_MS,
    };
    if (send === undefined) query.take = true;
    else {
      query.at = send.at;
      query.eof = send.eof;
      if (send.fence !== undefined) query.fence = send.fence;
    }
    if (req?.mark !== undefined) query.mark = req.mark;
    const headers = this.headers(req);
    let ex: Exchange;
    try {
      await this.t.proveV1();
      ex = await this.t.call(target("/v1/jobs/{id}/stdin", query, id), {
        method: "POST",
        ...(send === undefined ? {} : { body: send.data }),
        headers: { "content-type": "application/octet-stream" },
        signal: req?.signal,
        ...this.t.limits(),
        ...headers,
      });
    } catch (e) {
      if (e instanceof TransportError || e instanceof TimeoutError) {
        return { ev: { t: "broke" }, detail: errorText(e) };
      }
      throw e;
    }
    try {
      const r = await this.t.readCapped(ex);
      const body = text(r.body);
      const said = errorOf(body);
      const code = typeof said.code === "string" ? said.code : "";
      if (code === "mark_mismatch") throw otherJob(id);
      let v: Unchecked<Schemas["StdinResult"]> = {};
      try {
        const j: unknown = JSON.parse(body);
        if (isObject<Schemas["StdinResult"]>(j)) v = j;
      } catch {
        // Not JSON: the kernel sees no `written` and no `error`.
      }
      const written = typeof v.written === "number" ? v.written : said.written;
      return {
        ev: {
          t: "answered",
          status: ex.res.status,
          retryAfterS: retryAfterOf(ex.res),
          closed: v.closed === true || code === "stdin_closed",
          ...(typeof written === "number" ? { written } : {}),
          ...(typeof v.fence === "number" ? { fence: v.fence } : {}),
          error: STDIN_WORDS.get(code)
            ?? (typeof said.message === "string" ? said.message : ""),
        },
        detail: refusalText(r.body),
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
    req?: MarkOptions,
  ): Promise<PtySize> {
    const body: Patch = { pty: { cols, rows } };
    if (req?.mark !== undefined) body.mark = req.mark;
    const row: Unchecked<Schemas["Job"]> = await this.patch(
      scope,
      id,
      body,
      req,
      "resize",
    );
    const size = ptySize(row.pty);
    if (!size) throw badJob("resize", row);
    return size;
  }

  async signal(
    scope: string,
    ids: string[],
    signal: string,
    req?: MarksOptions,
  ): Promise<string[]> {
    if (!isSignal(signal)) {
      throw new InvalidRequestError(
        `unsupported signal ${JSON.stringify(signal)}; one of ${
          JOB_SIGNALS.join(", ")
        }`,
      );
    }
    const query: Operations["signalJob"]["parameters"]["query"] = { scope };
    const sent = await each(ids, async (id) => {
      const body: Schemas["Signal"] = { signal };
      const mark = req?.marks?.[id];
      if (mark !== undefined) body.mark = mark;
      try {
        await this.post(
          target("/v1/jobs/{id}/signal", query, id),
          JSON.stringify(body),
          req,
        );
        return true;
      } catch (e) {
        if (markMismatch(e)) throw otherJob(id, e);
        // Not there, ended, or not yet started: not signalled.
        const status = statusOf(e);
        if (status === 404 || status === 409) return false;
        throw e;
      }
    });
    return ids.filter((_, i) => sent[i]);
  }

  async wipe(
    scope: string,
    { graceMs }: { graceMs: number },
    req?: ReqOptions,
  ): Promise<Survivor[]> {
    const query: Operations["wipeJobs"]["parameters"]["query"] = {
      scope,
      grace_ms: graceMs,
    };
    const v: Unchecked<Schemas["Survivors"]> = await this.t.json(
      target("/v1/jobs", query),
      { method: "DELETE", ...this.headers(req) },
    );
    return parseSurvivors(v.survivors);
  }
}

const isSignal = (s: string): s is Schemas["Signal"]["signal"] =>
  JOB_SIGNALS.includes(s);

const isRanges = (v: unknown): v is [number, number][] =>
  Array.isArray(v)
  && v.every((p) =>
    Array.isArray(p) && p.length === 2
    && p.every((n) => typeof n === "number" && Number.isInteger(n) && n >= 0)
  );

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
  /** A final frame's `oom_killed`, when the endpoint's frame carries one. */
  oomKilled?: boolean;
  /** Why the frame is `bad`. */
  note?: string;
}

const bad = (note: string): JobLine => ({ frame: { t: "bad" }, note });

/** A final frame with its `ended` time: absent stays absent (never the client's clock), a malformed one is `bad`. */
function withEnded(
  line: JobLine,
  v: Unchecked<Schemas["Frame"]>,
): JobLine {
  if (v.ended === undefined) return line;
  return typeof v.ended === "number" && wireCount(v.ended)
    ? { ...line, ended: v.ended }
    : bad("an ended that is not a count");
}

/** A non-negative integer of the wire: a byte count or an offset. */
const wireCount = (v: unknown): v is number =>
  typeof v === "number" && Number.isSafeInteger(v) && v >= 0;

/** A 32-bit signed integer of the wire. */
const int32 = (v: unknown): v is number =>
  typeof v === "number" && (v | 0) === v;

/**
 * What a streamed body asks of `fetch` under Node (undici). Without it, undici 7.24 (Node 24.15) fails a `401` to any
 * streamed body as a network error, to send it again with credentials it does not have: the caller would be told the
 * outcome is unknown, and a token would not be renewed. This client sends no cookies; its token is a header.
 */
function streamed(): { credentials?: "omit" } {
  return typeof process !== "undefined" && process.versions?.undici
    ? { credentials: "omit" }
    : {};
}

/**
 * The codes of a connection that was never made, so that no byte of the request left. The list is closed: a `true`
 * that is wrong would have a caller run something twice, so anything not on it stays an unknown outcome.
 */
const NEVER_CONNECTED = new Set([
  "ECONNREFUSED",
  // The name did not resolve.
  "ENOTFOUND",
  "EAI_AGAIN",
  // Node's `fetch`: the connect took too long.
  "UND_ERR_CONNECT_TIMEOUT",
  // The server's certificate was not accepted: checked in the TLS handshake, before any request byte.
  "CERT_HAS_EXPIRED",
  "CERT_NOT_YET_VALID",
  "DEPTH_ZERO_SELF_SIGNED_CERT",
  "ERR_TLS_CERT_ALTNAME_INVALID",
  "SELF_SIGNED_CERT_IN_CHAIN",
  "UNABLE_TO_GET_ISSUER_CERT",
  "UNABLE_TO_GET_ISSUER_CERT_LOCALLY",
  "UNABLE_TO_VERIFY_LEAF_SIGNATURE",
  // Alerts a server sends only in a handshake: no version or cipher in common.
  "ERR_SSL_TLSV1_ALERT_PROTOCOL_VERSION",
  "ERR_SSL_SSLV3_ALERT_HANDSHAKE_FAILURE",
  "ERR_SSL_SSL/TLS_ALERT_HANDSHAKE_FAILURE",
]);

/** Codes a connection that was made can fail with too: they count only from the `connect` call itself. */
const NEVER_CONNECTED_AT_CONNECT = new Set([
  "EADDRNOTAVAIL",
  "EHOSTUNREACH",
  "ENETDOWN",
  "ENETUNREACH",
  "ETIMEDOUT",
]);

/** What a runtime's `fetch` says about a connection it could not make. */
interface NetworkError {
  code: string;
  syscall: string;
  cause: unknown;
  errors: unknown[];
  message: string;
}

/**
 * Whether what `fetch` rejected with says that no connection was made. The first error down the `cause` chain that
 * has a `code` decides; several addresses tried (`errors`) must all say so.
 */
function neverConnected(e: unknown, depth = 0): boolean {
  if (typeof e !== "object" || e === null || depth > 4) return false;
  const { code, syscall, cause, errors, message }: Unchecked<NetworkError> = e;
  if (Array.isArray(errors) && errors.length > 0) {
    return errors.every((x) => neverConnected(x, depth + 1));
  }
  if (typeof code === "string") {
    return NEVER_CONNECTED.has(code)
      || (syscall === "connect" && NEVER_CONNECTED_AT_CONNECT.has(code));
  }
  // `fetch` refusing a port it will not connect to (1, among others) names no code.
  return message === "bad port" || neverConnected(cause, depth + 1);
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
  if (!isObject<Schemas["Frame"]>(v)) {
    return bad(`unparseable job frame: ${s.slice(0, 200)}`);
  }
  if (typeof v.error === "string") return bad(v.error);
  if (isObject<NonNullable<Schemas["Frame"]["attached"]>>(v.attached)) {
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
    return withEnded({
      frame: { t: "exit", code: v.exit_code, signal: 0 },
      ...oomOf(v.oom_killed),
    }, v);
  }
  if (typeof v.signal === "number") {
    if (!int32(v.signal)) return bad("a signal that is not an integer");
    return withEnded({
      frame: { t: "exit", code: 0, signal: v.signal },
      ...oomOf(v.oom_killed),
    }, v);
  }
  if (v.timed_out === true) return bad("the endpoint timed the job out");
  return { frame: { t: "heartbeat" } };
}
