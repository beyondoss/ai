/**
 * `sandbox.logs()`: the output of the sandbox's jobs as one list of typed entries, read from `QUERY /v1/logs`.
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
  InvalidQueryError,
  InvalidRequestError,
  NotOfferedError,
  ProtocolError,
  SandboxError,
  SearchBusyError,
  TimeoutError,
  TooLargeError,
  TransportError,
  withAnswer,
  withStatus,
} from "./errors.js";
import { Kernel } from "./kernel/kernel.js";
import { duration } from "./time.js";
import type { JobOpened, Transport } from "./transport.js";
import { isObject, type Operations, type Schemas } from "./v1.js";
import type { Unchecked } from "./v1.js";

/** A line of output. */
export type LogLine = Schemas["LogLine"];
/** A run started. */
export type LogStarted = Schemas["LogStarted"];
/** A run ended. */
export type LogExited = Schemas["LogExited"];
/** Output that is missing here: `bytes` of it, when the sandbox knows (not for a program that was removed). */
export type LogGap = Schemas["LogGap"];

/**
 * An entry of a type this client does not know, from a newer sandbox: `kind` is its `type` and `raw` is all of it,
 * unchecked. It is given in its place, so you learn there is something here which this version cannot read.
 */
export type LogUnknown = {
  type: "unknown";
  kind: string;
  raw: Record<string, unknown>;
};

export type LogEntry = Schemas["LogEntry"] | LogUnknown;

/** The query of `QUERY /v1/logs`: a parameter renamed or removed in the document fails the typecheck where it is set. */
type Query = NonNullable<Operations["readLogs"]["parameters"]["query"]>;

export interface LogsOptions {
  /** What to match, such as `level:>=warn -path:/health`. */
  query?: string;
  /** Only this program, or these. */
  job?: string | string[];
  /** Only this run of the name ({@link LogEntry.run}). */
  run?: number;
  /** Only this stream's lines. Default both. */
  stream?: "stdout" | "stderr" | "both";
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
  /**
   * How long to wait while other searches hold the sandbox's search turn before throwing `SearchBusyError`.
   * Counted from the first busy answer, and again after each answer that gets through. Default 30 000.
   */
  busyTimeoutMs?: number;
  /** Stops the read. A `follow` loop then ends; any other read throws, since it is not complete. */
  signal?: AbortSignal;
  /** Called at each failed attempt to reopen a `follow` stream. It keeps trying until you stop it. */
  onReconnecting?: (status: { attempts: number; sinceMs: number }) => void;
}

/** The most lines one request may ask for. */
const PAGE_MAX = 10_000;
/** The lines a read with no `tail`, `since`, `limit` or `cursor` answers. */
const DEFAULT_TAIL = 100;
/**
 * How much entry text is collected before it is handed over: one batch of a stream, or the pages of one `tail`,
 * which are read newest first and given oldest first. A `tail` stops asking once it holds this much, so it can
 * hold one answer (about 1 MiB) more.
 */
const HELD_MAX = 4 * 1024 * 1024;
const BUSY_TIMEOUT_MS = 30_000;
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
  /** A `tail` that holds fewer lines than asked because what it may hold was reached; `before` goes on. */
  truncated = false;
  /** Lines over 1 MiB that a `query` left out, unsearched, in what has been read so far. */
  skippedLongLines = 0;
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
    // A read of the newest lines: what does not fit one answer is older (read with `before`) or, with `context`,
    // the rest of a page (read with its `cursor`).
    const newest = o.tail !== undefined || o.before !== undefined
      || (o.cursor === undefined && o.since === undefined
        && o.limit === undefined);
    let q = new URLSearchParams(filters);
    put(q, "cursor", o.cursor);
    put(q, "before", o.before);
    put(q, "tail", o.tail);
    put(q, "limit", pageLimit(remaining));
    const fetch = async (q: URLSearchParams): Promise<Page> => {
      const page = await fetchPage(transport, q, o);
      this.skippedLongLines += page.skipped;
      return page;
    };
    let page = await fetch(q);
    this.before = page.before;

    if (newest) {
      const want = o.tail ?? DEFAULT_TAIL;
      const context = (o.context ?? 0) > 0;
      // Newest first here; each is in time order.
      const pages: LogEntry[][] = [];
      let got = 0;
      let held = 0;
      let paged = o.before !== undefined;
      let cursor = page.cursor;
      for (;;) {
        const entries = page.entries;
        const { before, more } = page;
        held += page.size;
        // A page too big for one answer also gives a cursor, which reads the rest of it. Without `context`, the
        // first answer's cursor is where new output begins instead.
        if (more && page.cursor !== undefined && (paged || context)) {
          let rest = page;
          while (rest.more && rest.cursor !== undefined && held <= HELD_MAX) {
            q = new URLSearchParams(filters);
            put(q, "cursor", rest.cursor);
            const next = await fetch(q);
            if (next.entries.length === 0 && next.cursor === rest.cursor) {
              throw noProgress();
            }
            entries.push(...next.entries);
            held += next.size;
            rest = next;
          }
          if (!paged) cursor = rest.cursor ?? cursor;
        }
        pages.push(entries);
        got += lineCount(entries);
        this.before = before;
        if (!more || before === undefined || got >= want || held > HELD_MAX) {
          this.truncated = more && got < want;
          break;
        }
        q = new URLSearchParams(filters);
        put(q, "before", before);
        put(q, "tail", want - got);
        page = await fetch(q);
        paged = true;
        if (page.more && page.entries.length === 0 && page.before === before) {
          throw noProgress();
        }
      }
      let all = pages.reverse().flat();
      // Two pages with `context` can share a line.
      if (context) all = once(all);
      for (const [i, e] of all.entries()) {
        if (i === all.length - 1) this.cursor = cursor ?? this.cursor;
        yield e;
      }
      this.cursor = cursor ?? this.cursor;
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
      if (!page.more || (remaining !== undefined && remaining <= 0)) return;
      if (page.entries.length === 0 && this.cursor === from) throw noProgress();
      if (this.cursor === undefined) throw noProgress();
      q = new URLSearchParams(filters);
      put(q, "cursor", this.cursor);
      put(q, "limit", pageLimit(remaining));
      page = await fetch(q);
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
    // Drops since the cursor last moved.
    let attempts = 0;
    let since = 0;
    // A read of the newest lines: what `truncated` is about.
    const newest = o.tail !== undefined
      || (o.cursor === undefined && o.since === undefined
        && o.limit === undefined);
    const busy = new Busy(o);
    for (;;) {
      const q = new URLSearchParams(filters);
      if (resume === undefined) {
        put(q, "cursor", o.cursor);
        put(q, "before", o.before);
        put(q, "tail", o.tail);
      } else put(q, "cursor", resume);
      put(q, "limit", pageLimit(remaining));
      put(q, "follow", true);

      let opened: JobOpened | undefined;
      let retryAfterS = 0;
      let turnLost: { retryAfterS: number; why: string } | undefined;
      // The sandbox ended the stream itself, at the limit it was asked for: nothing was lost.
      let atLimit = false;
      try {
        opened = await openLogs(transport, q, true, o.signal);
        if (opened.status >= 300) {
          const body = await bodyOf(opened);
          if (isSearchBusy(opened.status, body)) {
            turnLost = { retryAfterS: opened.retryAfterS, why: text(body) };
          } else {
            const retry = k.classify("other", opened.status).t === "retry";
            if (!connected || !retry) {
              throw refused(opened, body, connected, o.query);
            }
            retryAfterS = opened.retryAfterS;
          }
        } else {
          connected = true;
          let pending: LogEntry[] = [];
          let held = 0;
          for await (const line of opened.lines) {
            const f = frameOf(line);
            // Another search held the turn too long: wait, and open again.
            if (f.error !== undefined && f.code === "search_busy") {
              turnLost = { retryAfterS: 0, why: String(f.error) };
              break;
            }
            if (f.error !== undefined) throw stopped(f.error, f.code);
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
            busy.through();
            this.skippedLongLines += f.skipped ?? 0;
            this.before = f.before ?? this.before;
            if (f.more && newest && resume === undefined) this.truncated = true;
            if (f.cursor !== (resume ?? o.cursor)) attempts = 0;
            atLimit = f.more === true && remaining !== undefined;
            for (const [i, e] of pending.entries()) {
              if (i === pending.length - 1) this.cursor = resume = f.cursor;
              yield e;
            }
            this.cursor = resume = f.cursor;
            // Asked for no more lines than are left, so the whole batch is wanted and the cursor is right
            // behind it.
            if (remaining !== undefined) {
              remaining -= lineCount(pending);
              if (remaining <= 0) return;
            }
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
      // More than one request may ask for, or `context` lines counted against it: ask for the rest.
      if (atLimit && attempts === 0) continue;
      if (turnLost !== undefined) {
        await busy.wait(turnLost);
        if (o.signal?.aborted) return;
        continue;
      }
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

export function filtersOf(scope: string, o: LogsOptions): URLSearchParams {
  const q = new URLSearchParams();
  if (o.allScopes) put(q, "all_scopes", true);
  else put(q, "scope", scope);
  const job: keyof Query = "job";
  for (const j of typeof o.job === "string" ? [o.job] : o.job ?? []) {
    q.append(job, j);
  }
  put(q, "run", o.run);
  put(q, "stream", o.stream);
  put(q, "query", o.query);
  put(q, "since", o.since instanceof Date ? o.since.toISOString() : o.since);
  put(q, "until", o.until instanceof Date ? o.until.toISOString() : o.until);
  put(q, "context", o.context);
  return q;
}

function put(
  q: URLSearchParams,
  key: keyof Query,
  value: string | number | boolean | undefined,
): void {
  if (value !== undefined) q.set(key, String(value));
}

const pageLimit = (remaining: number | undefined): number | undefined =>
  remaining === undefined ? undefined : Math.min(remaining, PAGE_MAX);

/** Each line once, where it first comes; a match if either copy says it is one. */
function once(entries: LogEntry[]): LogEntry[] {
  const seen = new Map<string, number>();
  const out: LogEntry[] = [];
  for (const e of entries) {
    if (e.type !== "line") {
      out.push(e);
      continue;
    }
    const key = JSON.stringify([e.scope, e.job, e.run, e.stream, e.offset]);
    const at = seen.get(key);
    if (at === undefined) {
      seen.set(key, out.length);
      out.push(e);
    } else if (e.match === true) out[at] = e;
  }
  return out;
}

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

export async function bodyOf(opened: JobOpened): Promise<Uint8Array> {
  const parts: Uint8Array[] = [];
  for await (const p of opened.lines) parts.push(p);
  return concat(parts);
}

/** The waits for the sandbox's search turn since an answer last got through. */
export class Busy {
  #since: number | undefined;

  readonly #o: Pick<LogsOptions, "busyTimeoutMs" | "signal">;

  constructor(o: Pick<LogsOptions, "busyTimeoutMs" | "signal">) {
    if (o.busyTimeoutMs !== undefined) {
      duration("busyTimeoutMs", o.busyTimeoutMs);
    }
    this.#o = o;
  }

  through(): void {
    this.#since = undefined;
  }

  /** Waits as `Retry-After` says (a second without one) and up to a quarter more, or throws once it is too long. */
  async wait(said: { retryAfterS: number; why: string }): Promise<void> {
    const now = Date.now();
    this.#since ??= now;
    const ms = (said.retryAfterS || 1) * 1000 * (1 + Math.random() / 4);
    const limit = this.#o.busyTimeoutMs ?? BUSY_TIMEOUT_MS;
    if (now + ms - this.#since > limit) {
      throw new SearchBusyError(
        `the sandbox was busy with other log searches for ${limit} ms: ${said.why}`,
      );
    }
    await pause(ms, this.#o.signal);
  }
}

/** A `503` that says other searches held the turn: not a failure, only a wait. */
export function isSearchBusy(status: number, body: Uint8Array): boolean {
  if (status !== 503) return false;
  try {
    return errorParts(json(body).error).code === "search_busy";
  } catch {
    return false;
  }
}

interface Page {
  entries: LogEntry[];
  cursor: string | undefined;
  before: string | undefined;
  more: boolean;
  size: number;
  skipped: number;
}

async function fetchPage(
  transport: Transport,
  q: URLSearchParams,
  o: LogsOptions,
): Promise<Page> {
  const busy = new Busy(o);
  for (;;) {
    const opened = await openLogs(transport, q, false, o.signal);
    try {
      const body = await bodyOf(opened);
      if (isSearchBusy(opened.status, body)) {
        await busy.wait({
          retryAfterS: opened.retryAfterS,
          why: text(body),
        });
        continue;
      }
      return pageOf(opened, body, o);
    } finally {
      opened.close();
    }
  }
}

function pageOf(opened: JobOpened, body: Uint8Array, o: LogsOptions): Page {
  if (opened.status >= 300) throw refused(opened, body, false, o.query);
  const v: Unchecked<Schemas["LogsPage"]> = json(body);
  if (!Array.isArray(v.entries) || typeof v.more !== "boolean") {
    throw new ProtocolError("unreadable logs answer: no `entries` or `more`");
  }
  return {
    entries: v.entries.map(entryOf),
    cursor: optional(v.cursor),
    before: optional(v.before),
    more: v.more,
    size: body.length,
    skipped: count(v.skipped_long_lines),
  };
}

const count = (v: unknown): number => (typeof v === "number" ? v : 0);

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
  if (!isObject(v)) {
    throw new ProtocolError("unreadable logs answer: not an object");
  }
  return v;
}

const isString = (v: unknown): v is string => typeof v === "string";
const isNumber = (v: unknown): v is number => typeof v === "number";
const isBoolean = (v: unknown): v is boolean => typeof v === "boolean";

const unreadableEntry = (v: unknown): ProtocolError =>
  new ProtocolError(
    `unreadable log entry: ${JSON.stringify(v)?.slice(0, 200)}`,
  );

/** A member that must be there. */
function need<T>(v: unknown, is: (v: unknown) => v is T, entry: unknown): T {
  if (!is(v)) throw unreadableEntry(entry);
  return v;
}

/** A member that may be absent, and is its type when it is not. */
function may<T>(
  v: unknown,
  is: (v: unknown) => v is T,
  entry: unknown,
): T | undefined {
  return v === undefined || v === null ? undefined : need(v, is, entry);
}

/**
 * One entry, member by member: what the document names and nothing else. A `type` this client does not know is a
 * {@link LogUnknown}, so the read goes on past it; an entry whose `type` is not a string is `protocol`.
 */
function entryOf(v: unknown): LogEntry {
  if (!isObject(v)) throw unreadableEntry(v);
  switch (v.type) {
    case "line": {
      const e: Unchecked<Schemas["LogLine"]> = v;
      const stream = e.stream;
      if (stream !== "stdout" && stream !== "stderr") throw unreadableEntry(v);
      const out: LogLine = {
        type: "line",
        t: need(e.t, isString, v),
        job: need(e.job, isString, v),
        run: need(e.run, isNumber, v),
        stream,
        offset: need(e.offset, isNumber, v),
        line: need(e.line, isString, v),
      };
      const partial = may(e.partial, isBoolean, v);
      if (partial !== undefined) out.partial = partial;
      const level = may(e.level, isString, v);
      if (level !== undefined) out.level = level;
      const message = may(e.message, isString, v);
      if (message !== undefined) out.message = message;
      const match = may(e.match, isBoolean, v);
      if (match !== undefined) out.match = match;
      const cut = may(e.context_cut, isBoolean, v);
      if (cut !== undefined) out.context_cut = cut;
      const scope = may(e.scope, isString, v);
      if (scope !== undefined) out.scope = scope;
      return out;
    }
    case "started": {
      const e: Unchecked<Schemas["LogStarted"]> = v;
      const out: LogStarted = {
        type: "started",
        t: need(e.t, isString, v),
        job: need(e.job, isString, v),
        run: need(e.run, isNumber, v),
      };
      const scope = may(e.scope, isString, v);
      if (scope !== undefined) out.scope = scope;
      return out;
    }
    case "exited": {
      const e: Unchecked<Schemas["LogExited"]> = v;
      const out: LogExited = {
        type: "exited",
        t: need(e.t, isString, v),
        job: need(e.job, isString, v),
        run: need(e.run, isNumber, v),
        code: need(e.code, isNumber, v),
      };
      const signal = may(e.signal, isNumber, v);
      if (signal !== undefined) out.signal = signal;
      const scope = may(e.scope, isString, v);
      if (scope !== undefined) out.scope = scope;
      return out;
    }
    case "gap": {
      const e: Unchecked<Schemas["LogGap"]> = v;
      const out: LogGap = {
        type: "gap",
        t: need(e.t, isString, v),
        job: need(e.job, isString, v),
        run: need(e.run, isNumber, v),
      };
      const bytes = may(e.bytes, isNumber, v);
      if (bytes !== undefined) out.bytes = bytes;
      const scope = may(e.scope, isString, v);
      if (scope !== undefined) out.scope = scope;
      return out;
    }
    default:
      if (typeof v.type !== "string") throw unreadableEntry(v);
      return { type: "unknown", kind: v.type, raw: v };
  }
}

interface LogFrame {
  entry?: LogEntry;
  cursor?: string | undefined;
  before?: string | undefined;
  more?: boolean;
  end?: boolean;
  error?: unknown;
  skipped?: number;
  /** The error frame's, beside it. */
  code?: unknown;
}

function frameOf(line: Uint8Array): LogFrame {
  if (line.length === 0) return {};
  const v = json(line);
  const failed: Unchecked<Schemas["LogsErrorFrame"]> = v;
  if (failed.error !== undefined) {
    return { error: failed.error, code: failed.code };
  }
  if (v.type !== undefined) return { entry: entryOf(v) };
  const frame: Unchecked<Schemas["LogsCursorFrame"]> = v;
  return {
    cursor: optional(frame.cursor),
    before: optional(frame.before),
    more: frame.more === true,
    end: frame.end === true,
    skipped: count(frame.skipped_long_lines),
  };
}

/** `code` and `message` of an error, whether it is a sentence or an object. */
function errorParts(error: unknown): { code: string; message: string } {
  if (typeof error === "string") return { code: "", message: error };
  const e: Unchecked<Schemas["Error"]["error"]> =
    isObject<Schemas["Error"]["error"]>(error) ? error : {};
  return {
    code: typeof e.code === "string" ? e.code : "",
    message: typeof e.message === "string" ? e.message : "",
  };
}

/** The error frame a stream ends with: a sentence, with `code: "read_failed"` when the disk did not give output up. */
function stopped(error: unknown, code: unknown): SandboxError {
  const detail = `the logs stream stopped: ${String(error)}`;
  return code === "read_failed"
    ? withAnswer(
      new EndpointError(detail, 500),
      500,
      JSON.stringify({ code }),
    )
    : new ConflictError(detail);
}

export function refused(
  opened: JobOpened,
  body: Uint8Array,
  connected: boolean,
  query: string | undefined,
): SandboxError {
  return withAnswer(
    withStatus(refusal(opened, body, connected, query), opened.status),
    opened.status,
    text(body),
    opened.retryAfterS,
  );
}

function refusal(
  opened: JobOpened,
  body: Uint8Array,
  connected: boolean,
  query: string | undefined,
): SandboxError {
  const { status } = opened;
  let parts = { code: "", message: text(body.subarray(0, 400)).trim() };
  let at: unknown;
  try {
    const v: Unchecked<Schemas["Error"]> = json(body);
    if (v.error !== undefined) {
      parts = errorParts(v.error);
      // A query's mistake is placed by `error.at`, which the document's `Error` does not name.
      if (isObject<{ at: number }>(v.error)) at = v.error.at;
    }
  } catch {
    // not JSON: the body's first bytes are the message
  }
  const detail = `logs returned ${status}: ${
    parts.code ? `${parts.code}: ` : ""
  }${parts.message}`;
  if (status === 401 || status === 403) return new AuthError(detail);
  if (status === 400 && parts.code === "invalid_query") {
    return new InvalidQueryError(
      detail,
      typeof at === "number" && query !== undefined
        ? { at: utf16(query, at) }
        : {},
    );
  }
  if (status === 400) return new InvalidRequestError(detail);
  if (status === 409) return new ConflictError(detail);
  if ((status === 404 || status === 405) && !connected) {
    return new NotOfferedError(detail);
  }
  return new EndpointError(detail, status);
}

/** The index in `text` of its character number `chars`: a character outside the BMP is two units. */
const utf16 = (text: string, chars: number): number =>
  Array.from(text).slice(0, chars).join("").length;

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
