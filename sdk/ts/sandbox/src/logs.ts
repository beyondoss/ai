/**
 * `sandbox.logs()`: the output of the sandbox's jobs as one list of typed entries, read from `GET /v1/logs`.
 *
 * The one promise is that no entry is lost or repeated while the loop runs. A `follow` stream is a list of entries
 * with `{"cursor": ".."}` frames between them, each covering everything before it: entries are handed over only
 * once their cursor frame arrived, so a connection that is cut drops what it had not covered and reads it again from
 * the last cursor. Nothing else is remembered.
 */

import { concat, text } from "./bytes.js";
import {
  AuthError,
  ConflictError,
  EndpointError,
  InvalidRequestError,
  NotOfferedError,
  ProtocolError,
  SandboxError,
  TimeoutError,
  TooLargeError,
  TransportError,
} from "./errors.js";
import { Kernel } from "./kernel/kernel.js";
import type { JobOpened, Transport } from "./transport.js";

interface LogBase {
  /** When it happened, RFC 3339 with nanoseconds. */
  t: string;
  /** The job's name, or its id when it has none. */
  job: string;
  /** Which run of the name; 0 for an unnamed job. */
  run: number;
  /** With `allScopes` only. */
  scope?: string;
}

/** A line of output. */
export interface LogLine extends LogBase {
  type: "line";
  stream: "stdout" | "stderr";
  /** Where its first byte is in the job's output. */
  offset: number;
  /** The text, exactly as written. */
  line: string;
  /** The line's level and message, when it has them. */
  level?: string;
  message?: string;
  /** A part of a line longer than 64 KiB; the next part continues it. */
  partial?: boolean;
  /** With `context`: `true` on the lines that matched. */
  match?: boolean;
}

/** A run started. */
export interface LogStarted extends LogBase {
  type: "started";
}

/** A run ended. */
export interface LogExited extends LogBase {
  type: "exited";
  /** The exit code (128 + `signal` when a signal killed it). */
  code: number;
  signal?: number;
}

/** Output that is missing here: `bytes` of it, when the sandbox knows (not for a program that was removed). */
export interface LogGap extends LogBase {
  type: "gap";
  bytes?: number;
}

export type LogEntry = LogLine | LogStarted | LogExited | LogGap;

export interface LogsOptions {
  /** What to match, such as `level:>=warn -path:/health`. */
  query?: string;
  /** Only this program, or these. */
  job?: string | string[];
  /** `"10m"`, `"2h"`, an RFC 3339 time or a `Date`. Included. */
  since?: string | Date;
  /** As `since`. Not included. A `follow` ends once it has passed. */
  until?: string | Date;
  /** The newest N matching lines. */
  tail?: number;
  /** Stop after this many lines; {@link Logs.cursor} then goes on. */
  limit?: number;
  /** Also give N lines around each match. */
  context?: number;
  /** Stay open and give new entries as they happen. */
  follow?: boolean;
  /** Every scope's jobs, where the token allows it. */
  allScopes?: boolean;
  /** Go on after an earlier read's {@link Logs.cursor}, with the same filters. */
  cursor?: string;
  /** The page before an earlier read's {@link Logs.before}. */
  before?: string;
  /** Stops the read. A `follow` loop then ends; any other read throws, since it is not complete. */
  signal?: AbortSignal;
  /** Called at each failed attempt to reopen a `follow` stream. It keeps trying until you stop it. */
  onReconnecting?: (status: { attempts: number; sinceMs: number }) => void;
}

/** The most lines one request may ask for. */
const PAGE_MAX = 10_000;
/** The lines a read with no `tail`, `since`, `limit` or `cursor` answers. */
const DEFAULT_TAIL = 100;
/** The most entry text held before it is handed over: one batch of a stream, or the pages of one tail. */
const HELD_MAX = 32 * 1024 * 1024;
const BACKOFF_FIRST_MS = 100;
const BACKOFF_MAX_MS = 5_000;

/**
 * The entries of one read, iterated once. Leaving the loop closes the connection.
 */
export class Logs implements AsyncIterable<LogEntry> {
  /**
   * After what you have been given: pass it back as `cursor`, with the same filters, to go on. The sandbox moves it
   * once per batch, so a loop left in the middle of a batch is given that batch again, and never skips.
   */
  cursor: string | undefined;
  /** Where the page before this read begins, when the sandbox keeps older entries: pass it back as `before`. */
  before: string | undefined;
  /** A `tail` that holds fewer lines than asked because the answer was cut short; `before` goes on. */
  truncated = false;
  readonly #entries: AsyncGenerator<LogEntry, void, void>;

  constructor(
    transport: Transport,
    scope: string,
    options: LogsOptions = {},
  ) {
    this.cursor = options.cursor;
    this.#entries = options.follow
      ? this.#follow(transport, scope, options)
      : this.#read(transport, scope, options);
  }

  [Symbol.asyncIterator](): AsyncGenerator<LogEntry, void, void> {
    return this.#entries;
  }

  async *#read(
    transport: Transport,
    scope: string,
    o: LogsOptions,
  ): AsyncGenerator<LogEntry, void, void> {
    const filters = filtersOf(scope, o);
    let remaining = o.limit;
    // A read of the newest lines: what it cut is older, and is read with `before`.
    const newest = o.tail !== undefined || o.before !== undefined
      || (o.cursor === undefined && o.since === undefined
        && o.limit === undefined);
    let q = new URLSearchParams(filters);
    put(q, "cursor", o.cursor);
    put(q, "before", o.before);
    put(q, "tail", o.tail);
    put(q, "limit", pageLimit(remaining));
    let page = await fetchPage(transport, q, o.signal);
    this.before = page.before;

    if (newest && page.more && page.before !== undefined) {
      const want = o.tail ?? DEFAULT_TAIL;
      const pages = [page.entries];
      let got = lineCount(page.entries);
      let held = page.size;
      let { more, before } = page as { more: boolean; before?: string };
      while (more && before !== undefined && got < want && held <= HELD_MAX) {
        q = new URLSearchParams(filters);
        put(q, "before", before);
        put(q, "tail", want - got);
        const older = await fetchPage(transport, q, o.signal);
        if (
          older.more && older.entries.length === 0 && older.before === before
        ) {
          throw noProgress();
        }
        pages.push(older.entries);
        got += lineCount(older.entries);
        held += older.size;
        ({ more, before } = older);
      }
      this.before = before;
      this.truncated = more && got < want;
      const all = pages.reverse().flat();
      for (const [i, e] of all.entries()) {
        if (i === all.length - 1) this.cursor = page.cursor ?? this.cursor;
        yield e;
      }
      if (all.length === 0) this.cursor = page.cursor ?? this.cursor;
      return;
    }

    for (;;) {
      const from = this.cursor;
      for (const [i, e] of page.entries.entries()) {
        if (i === page.entries.length - 1) {
          this.cursor = page.cursor ?? this.cursor;
        }
        yield e;
      }
      this.cursor = page.cursor ?? this.cursor;
      if (remaining !== undefined) remaining -= lineCount(page.entries);
      if (o.tail !== undefined || o.before !== undefined) {
        this.truncated = page.more;
        return;
      }
      if (!page.more || (remaining !== undefined && remaining <= 0)) return;
      if (page.entries.length === 0 && this.cursor === from) throw noProgress();
      if (this.cursor === undefined) throw noProgress();
      q = new URLSearchParams(filters);
      put(q, "cursor", this.cursor);
      put(q, "limit", pageLimit(remaining));
      page = await fetchPage(transport, q, o.signal);
      this.before = page.before;
    }
  }

  async *#follow(
    transport: Transport,
    scope: string,
    o: LogsOptions,
  ): AsyncGenerator<LogEntry, void, void> {
    const k = await Kernel.load();
    const filters = filtersOf(scope, o);
    let remaining = o.limit;
    if (remaining !== undefined && remaining <= 0) {
      throw new InvalidRequestError("`limit` is at least 1");
    }
    // The last cursor frame's, once one arrived: from then on the stream is read from it.
    let resume: string | undefined;
    let connected = false;
    let attempts = 0;
    let since = 0;
    for (;;) {
      const q = new URLSearchParams(filters);
      if (resume === undefined) {
        put(q, "cursor", o.cursor);
        put(q, "before", o.before);
        put(q, "tail", o.tail);
      } else put(q, "cursor", resume);
      put(q, "limit", pageLimit(remaining));
      q.set("follow", "true");

      let opened: JobOpened | undefined;
      let retryAfterS = 0;
      try {
        opened = await openLogs(transport, q, true, o.signal);
        if (opened.status >= 300) {
          const retry = k.classify("other", opened.status).t === "retry";
          if (!connected || !retry) {
            throw refused(opened, await bodyOf(opened), connected);
          }
          retryAfterS = opened.retryAfterS;
        } else {
          connected = true;
          let pending: LogEntry[] = [];
          let held = 0;
          for await (const line of opened.lines) {
            const f = frameOf(line);
            attempts = 0;
            if (f.error !== undefined) throw stopped(f.error);
            if (f.entry !== undefined) {
              held += line.length;
              if (held > HELD_MAX) {
                throw new TooLargeError(
                  `more than ${HELD_MAX} bytes of log entries came with no cursor after them`,
                );
              }
              pending.push(f.entry);
              continue;
            }
            if (f.cursor === undefined) continue; // a heartbeat
            this.before = f.before ?? this.before;
            if (f.more) this.truncated = true;
            for (const [i, e] of pending.entries()) {
              if (i === pending.length - 1) this.cursor = resume = f.cursor;
              yield e;
              if (
                e.type === "line" && e.match !== false
                && remaining !== undefined && --remaining === 0
              ) return;
            }
            this.cursor = resume = f.cursor;
            // The range is over: the only end a follow has of its own.
            if (f.end) return;
            pending = [];
            held = 0;
          }
        }
      } catch (e) {
        // Only a lost connection is read again. Before the first answer there is nothing to go on from.
        const lost = e instanceof TransportError || e instanceof TimeoutError;
        if (!lost || !connected) {
          if (o.signal?.aborted) return;
          throw e;
        }
      } finally {
        opened?.close();
      }
      if (o.signal?.aborted) return;
      // The stream ended without saying so: it was dropped, and is opened again.
      if (attempts === 0) since = Date.now();
      attempts++;
      o.onReconnecting?.({ attempts, sinceMs: Date.now() - since });
      const backoff = Math.min(
        BACKOFF_FIRST_MS * 2 ** Math.min(attempts - 1, 16),
        BACKOFF_MAX_MS,
      );
      await pause(
        Math.max(retryAfterS * 1000, backoff * (0.5 + Math.random() / 2)),
        o.signal,
      );
      if (o.signal?.aborted) return;
    }
  }
}

function filtersOf(scope: string, o: LogsOptions): URLSearchParams {
  const q = new URLSearchParams();
  if (o.allScopes) q.set("all_scopes", "true");
  else q.set("scope", scope);
  for (const j of typeof o.job === "string" ? [o.job] : o.job ?? []) {
    q.append("job", j);
  }
  put(q, "query", o.query);
  put(q, "since", o.since instanceof Date ? o.since.toISOString() : o.since);
  put(q, "until", o.until instanceof Date ? o.until.toISOString() : o.until);
  put(q, "context", o.context);
  return q;
}

function put(
  q: URLSearchParams,
  key: string,
  value: string | number | undefined,
): void {
  if (value !== undefined) q.set(key, String(value));
}

const pageLimit = (remaining: number | undefined): number | undefined =>
  remaining === undefined ? undefined : Math.min(remaining, PAGE_MAX);

/** The lines a `limit` or `tail` counts: not the `context` around a match. */
const lineCount = (entries: LogEntry[]): number =>
  entries.filter((e) => e.type === "line" && e.match !== false).length;

const noProgress = (): ProtocolError =>
  new ProtocolError(
    "the logs answer says there is more and gives nowhere further to go on from",
  );

async function openLogs(
  transport: Transport,
  q: URLSearchParams,
  follow: boolean,
  signal: AbortSignal | undefined,
): Promise<JobOpened> {
  if (!transport.openLogs) {
    throw new NotOfferedError("this transport does not read logs");
  }
  return transport.openLogs(q, {
    follow,
    ...(signal === undefined ? {} : { signal }),
  });
}

async function bodyOf(opened: JobOpened): Promise<Uint8Array> {
  const parts: Uint8Array[] = [];
  for await (const p of opened.lines) parts.push(p);
  return concat(parts);
}

interface Page {
  entries: LogEntry[];
  cursor: string | undefined;
  before: string | undefined;
  more: boolean;
  size: number;
}

async function fetchPage(
  transport: Transport,
  q: URLSearchParams,
  signal: AbortSignal | undefined,
): Promise<Page> {
  const opened = await openLogs(transport, q, false, signal);
  try {
    const body = await bodyOf(opened);
    if (opened.status >= 300) throw refused(opened, body, false);
    const v = json(body);
    if (!Array.isArray(v.entries) || typeof v.more !== "boolean") {
      throw new ProtocolError("unreadable logs answer: no `entries` or `more`");
    }
    return {
      entries: v.entries.map(entryOf),
      cursor: optional(v.cursor),
      before: optional(v.before),
      more: v.more,
      size: body.length,
    };
  } finally {
    opened.close();
  }
}

const optional = (v: unknown): string | undefined =>
  typeof v === "string" ? v : undefined;

function json(bytes: Uint8Array): Record<string, unknown> {
  let v: unknown;
  try {
    v = JSON.parse(text(bytes));
  } catch (e) {
    throw new ProtocolError(
      `unreadable logs answer: ${text(bytes.subarray(0, 200))}`,
      { cause: e },
    );
  }
  if (typeof v !== "object" || v === null || Array.isArray(v)) {
    throw new ProtocolError("unreadable logs answer: not an object");
  }
  return v as Record<string, unknown>;
}

function entryOf(v: unknown): LogEntry {
  const e = v as Record<string, unknown> | null;
  const ok = e !== null && typeof e === "object" && typeof e.t === "string"
    && typeof e.job === "string" && typeof e.run === "number"
    && (e.type === "started"
      || (e.type === "line" && typeof e.line === "string"
        && typeof e.offset === "number"
        && (e.stream === "stdout" || e.stream === "stderr"))
      || (e.type === "exited" && typeof e.code === "number")
      || (e.type === "gap"
        && (e.bytes === undefined || typeof e.bytes === "number")));
  if (!ok) {
    throw new ProtocolError(
      `unreadable log entry: ${JSON.stringify(v)?.slice(0, 200)}`,
    );
  }
  return e as unknown as LogEntry;
}

interface LogFrame {
  entry?: LogEntry;
  cursor?: string | undefined;
  before?: string | undefined;
  more?: boolean;
  end?: boolean;
  error?: unknown;
}

function frameOf(line: Uint8Array): LogFrame {
  if (line.length === 0) return {};
  const v = json(line);
  if (v.error !== undefined) return { error: v.error };
  if (v.type !== undefined) return { entry: entryOf(v) };
  return {
    cursor: optional(v.cursor),
    before: optional(v.before),
    more: v.more === true,
    end: v.end === true,
  };
}

/** `code` and `message` of an error, whether it is a sentence or an object. */
function errorParts(error: unknown): { code: string; message: string } {
  if (typeof error === "string") return { code: "", message: error };
  const e = (error ?? {}) as Record<string, unknown>;
  return {
    code: typeof e.code === "string" ? e.code : "",
    message: typeof e.message === "string" ? e.message : "",
  };
}

const INVALID = new Set([
  "cursor_query_mismatch",
  "invalid_request",
  "invalid_query",
]);

/** The error frame a stream ends with. */
function stopped(error: unknown): SandboxError {
  const { code, message } = errorParts(error);
  const detail = `the logs stream stopped: ${
    code ? `${code}: ` : ""
  }${message}`;
  if (INVALID.has(code)) return new InvalidRequestError(detail);
  if (code === "" || code === "conflict") return new ConflictError(detail);
  return new EndpointError(detail, 0);
}

function refused(
  opened: JobOpened,
  body: Uint8Array,
  connected: boolean,
): SandboxError {
  const { status } = opened;
  let parts = { code: "", message: text(body.subarray(0, 400)).trim() };
  try {
    const v = json(body);
    if (v.error !== undefined) parts = errorParts(v.error);
  } catch {
    // not JSON: the body's first bytes are the message
  }
  const detail = `logs returned ${status}: ${
    parts.code ? `${parts.code}: ` : ""
  }${parts.message}`;
  if (status === 401 || status === 403) return new AuthError(detail);
  if (status === 400) return new InvalidRequestError(detail);
  if (status === 409) return new ConflictError(detail);
  if ((status === 404 || status === 405) && !connected) {
    return new NotOfferedError(detail);
  }
  return new EndpointError(detail, status);
}

/** Wait `ms`, or until `signal` aborts. The wait alone does not keep the process up: the loop's caller does. */
function pause(ms: number, signal: AbortSignal | undefined): Promise<void> {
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
