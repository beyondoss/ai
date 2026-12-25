/** The error vocabulary of FILES-OVER-EXEC.md section 3.1 (plus `unsupported`, which only a driver reports). */
import type { JobEnd } from "./job.js";

export type ErrorKind =
  | "not_found"
  | "is_directory"
  | "not_a_directory"
  | "permission_denied"
  | "io"
  | "invalid_query"
  | "conflict"
  | "too_large"
  | "auth"
  | "timeout"
  | "transport"
  | "protocol"
  | "endpoint"
  | "not_offered"
  | "invalid_request"
  | "output_lost";

/**
 * `said`, which a sandbox may have worded, with its control characters shown as `\x1b`: a terminal obeys them. The tab
 * and the newline stay.
 */
function printable(said: string): string {
  return said.replace(
    /[\u0000-\u0008\u000b-\u001f\u007f-\u009f]/g,
    (c) => `\\x${c.charCodeAt(0).toString(16).padStart(2, "0")}`,
  );
}

/** Every failure this package reports. `kind` is the spec's error kind; `detail` is free text, as the sandbox worded it. */
export class SandboxError extends Error {
  readonly kind: ErrorKind;
  readonly detail: string;
  /** The HTTP status, for errors that came from a non-2xx answer. */
  status: number | undefined = undefined;
  /**
   * `true`: the request cannot have been applied, because no connection was made ({@link ConnectError}) or a streamed
   * write's body never left whole. `false` says nothing either way: the `code` does.
   */
  nothingWritten = false;
  /** @internal What the answer said (see {@link withAnswer}). */
  wire: WireFields | undefined = undefined;

  constructor(kind: ErrorKind, detail: string, options?: { cause?: unknown }) {
    super(`${kind}: ${printable(detail)}`, options);
    this.name = new.target.name;
    this.kind = kind;
    this.detail = detail;
  }

  /**
   * A stable name of what went wrong, to branch on: the sandbox's own code when it answered with one (`job_exists`,
   * `name_taken`, ...), else this error's {@link kind}.
   */
  get code(): string {
    return this.wire?.code ?? inherited(this)?.code ?? this.kind;
  }

  /** What to do next, when there is something to say. */
  get hint(): string | undefined {
    const said = this.wire?.hint ?? inherited(this)?.hint;
    // The hint of `transport` and `timeout` is that the outcome is unknown; here it is not.
    if (
      said === undefined && this.nothingWritten
      && (this.kind === "transport" || this.kind === "timeout")
    ) {
      return "Nothing was written: send it again with a new stream.";
    }
    return said ?? hintFor(this.code);
  }

  /**
   * Whether sending the same request again is safe and may work: the sandbox said it did nothing (`429`, `503`), or
   * the connection was never made. `false` when the outcome is unknown, so a command is never run twice on this word.
   */
  get retryable(): boolean {
    const status = this.wire?.status;
    if (status !== undefined) return status === 429 || status === 503;
    return inherited(this)?.retryable ?? false;
  }

  /** The server's `Retry-After`, whole seconds; 0 when it sent none. */
  get retryAfterS(): number {
    return this.wire?.retryAfterS ?? inherited(this)?.retryAfterS ?? 0;
  }
}

/** What a refusal's answer said, as the error carries it. */
export interface WireFields {
  status: number;
  code: string | undefined;
  hint: string | undefined;
  retryAfterS: number;
  body: string;
}

/** The error this one was made from (`cause`), whose fields it keeps. */
function inherited(e: SandboxError): SandboxError | undefined {
  return e.cause instanceof SandboxError ? e.cause : undefined;
}

/**
 * `error`, carrying what the answer with this status and body said: its `code` (`/v1` puts it in `error.code`), a
 * `hint` and `Retry-After`.
 */
export function withAnswer<E extends SandboxError>(
  error: E,
  status: number,
  body: string,
  retryAfterS = 0,
): E {
  let code: string | undefined;
  let hint: string | undefined;
  let v: unknown;
  try {
    v = JSON.parse(body);
  } catch {
    // Not JSON: a proxy's own page names no code.
  }
  if (typeof v === "object" && v !== null) {
    const inner = "error" in v ? v.error : undefined;
    const holder = typeof inner === "object" && inner !== null ? inner : v;
    if ("code" in holder && typeof holder.code === "string") code = holder.code;
    if ("hint" in holder && typeof holder.hint === "string") {
      hint = printable(holder.hint);
    }
  }
  if (code === undefined && status === 401) code = "unauthorized";
  error.wire = { status, code, hint, retryAfterS, body };
  return error;
}

/** The sandbox sends no hint, so the client says what to do next for the codes where there is something to do. */
const HINTS: Readonly<Record<string, string>> = {
  ended_before_output: "Read `end` and `output` to see why the job stopped.",
  job_exists: "Pick another id, or remove the job first.",
  name_taken: "Kill the job that holds the name, or pick another name.",
  key_conflict: "Use a new idempotency key for a different command or id.",
  retain_over_budget: "Ask for fewer retainBytes, or remove running jobs.",
  invalid_retain_bytes: "retainBytes is at least 8 MiB.",
  directory_not_empty: "Delete it with recursive set.",
  job_not_found: "The job was removed or never started: list the jobs.",
  stdin_closed: "Start the job with stdin open, and write before closing it.",
  no_stdin: "Start the job with stdin open.",
  gap: "Send the bytes from `written` first.",
  disk_full: "Free disk space in the sandbox.",
  too_large: "The command ran. Narrow its output instead of running it again.",
  too_many_writes: "Wait for earlier writes, then send it again.",
  no_terminal_free: "Wait, then send it again.",
  search_busy: "Another log search is running: try again.",
  overloaded: "Wait for Retry-After, then send it again.",
  retiring: "Wait for Retry-After, then send it again.",
  unauthorized: "Check the token.",
  auth: "Check the token.",
  transport: "The outcome is unknown: check what happened before retrying.",
  timeout: "The outcome is unknown: check what happened before retrying.",
};

function hintFor(code: string): string | undefined {
  return Object.hasOwn(HINTS, code) ? HINTS[code] : undefined;
}

/** `error`, saying which HTTP status it came from (`0`: none did). */
export function withStatus<E extends SandboxError>(
  error: E,
  status: number,
): E {
  if (status !== 0) error.status = status;
  return error;
}

/** The endpoint could not be reached, or a stream broke. */
export class TransportError extends SandboxError {
  constructor(detail: string, options?: { cause?: unknown }) {
    super("transport", detail, options);
  }
}

/**
 * A stdin `write`, `writeAt` or `end` whose `signal` aborted. `written` counts the bytes of this call that the sandbox
 * said it took. With `exact` that is all there is: nothing of the call was sent. Without it `written` is a lower bound:
 * a request was cut, and the sandbox may have taken more of it than it had said. `job.stdin.position()` asks.
 */
export class StdinAbortedError extends TransportError {
  readonly written: number;
  readonly exact: boolean;

  constructor(
    id: string,
    written: number,
    exact: boolean,
    length: number,
    options?: { cause?: unknown },
  ) {
    super(
      `job ${id}: stdin: aborted; ${
        exact ? "nothing was sent" : `at least ${written}`
      } of ${length} bytes${exact ? "" : " got in"}`,
      options,
    );
    this.written = written;
    this.exact = exact;
    this.nothingWritten = exact;
  }

  override get hint(): string {
    return this.exact
      ? "Nothing was sent, so it is safe to send again."
      : "Ask `position()` how far the stream got before sending any of these bytes again.";
  }
}

/**
 * The connection was never made: refused, no route, the name did not resolve, the connect timed out, or the TLS
 * handshake failed. Nothing was sent, so nothing happened. A {@link TransportError}: a catch of that keeps working.
 */
export class ConnectError extends TransportError {
  override nothingWritten = true;

  override get retryable(): boolean {
    return true;
  }

  override get hint(): string | undefined {
    return "Nothing was sent, so it is safe to send again. If it keeps failing, check the URL.";
  }
}

/** The request deadline passed (not a command's own exit 124). */
export class TimeoutError extends SandboxError {
  constructor(detail: string, options?: { cause?: unknown }) {
    super("timeout", detail, options);
  }
}

/** HTTP 401 or 403. */
export class AuthError extends SandboxError {
  constructor(detail: string, options?: { cause?: unknown }) {
    super("auth", detail, options);
  }
}

/** The endpoint's answer exceeded the response cap. The command ran. */
export class TooLargeError extends SandboxError {
  constructor(detail: string, options?: { cause?: unknown }) {
    super("too_large", detail, options);
  }
}

/**
 * `collect()` met more output than its limit (`maxBytes`, default 16 MiB). It carries what was read: the job is
 * untouched, and the handle's position is after these bytes, so `output()` reads on from there.
 */
export class OutputTooLargeError extends TooLargeError {
  readonly output: Uint8Array;
  readonly stdout: Uint8Array;
  readonly stderr: Uint8Array;
  /** Bytes lost before they could be read. */
  readonly dropped: number;

  constructor(
    detail: string,
    read: {
      output: Uint8Array;
      stdout: Uint8Array;
      stderr: Uint8Array;
      dropped: number;
    },
  ) {
    super(detail);
    this.output = read.output;
    this.stdout = read.stdout;
    this.stderr = read.stderr;
    this.dropped = read.dropped;
  }

  override get code(): string {
    return "output_too_large";
  }
}

/** The endpoint answered with something that is not the protocol. */
export class ProtocolError extends SandboxError {
  constructor(detail: string, options?: { cause?: unknown }) {
    super("protocol", detail, options);
  }
}

/** The endpoint refused the request with another status. */
export class EndpointError extends SandboxError {
  readonly status: number;

  constructor(detail: string, status: number, options?: { cause?: unknown }) {
    super("endpoint", detail, options);
    this.status = status;
  }
}

/**
 * Other log searches held the sandbox's one search turn for longer than `busyTimeoutMs` (they run one at a
 * time). Nothing was lost: read again, from `logs.cursor` when there is one.
 */
export class SearchBusyError extends EndpointError {
  constructor(detail: string, options?: { cause?: unknown }) {
    super(detail, 503, options);
  }
}

/** The endpoint lacks the capability (it does not stream; it has no jobs). */
export class NotOfferedError extends SandboxError {
  constructor(detail: string, options?: { cause?: unknown }) {
    super("not_offered", detail, options);
  }
}

/** The caller's arguments cannot form a request; nothing was sent. */
export class InvalidRequestError extends SandboxError {
  constructor(detail: string, options?: { cause?: unknown }) {
    super("invalid_request", detail, options);
  }
}

/** A path (or its parent) does not exist. */
export class NotFoundError extends SandboxError {
  constructor(detail: string, options?: { cause?: unknown }) {
    super("not_found", detail, options);
  }
}

/** The path is a directory where a file was required. */
export class IsDirectoryError extends SandboxError {
  constructor(detail: string, options?: { cause?: unknown }) {
    super("is_directory", detail, options);
  }
}

/** The path is not a directory where one was required. */
export class NotADirectoryError extends SandboxError {
  constructor(detail: string, options?: { cause?: unknown }) {
    super("not_a_directory", detail, options);
  }
}

/** The sandbox refused access. */
export class PermissionDeniedError extends SandboxError {
  constructor(detail: string, options?: { cause?: unknown }) {
    super("permission_denied", detail, options);
  }
}

/** A command ran and failed for a reason that is not a more specific kind. */
export class IoError extends SandboxError {
  constructor(detail: string, options?: { cause?: unknown }) {
    super("io", detail, options);
  }
}

/** What is there refuses the change: a directory that is not empty, a job that exists. */
export class ConflictError extends SandboxError {
  constructor(detail: string, options?: { cause?: unknown }) {
    super("conflict", detail, options);
  }
}

/** A write's `ifUnchanged` or `createOnly` did not hold: nothing was written. */
export class PreconditionFailedError extends ConflictError {}

/** An upload puts a file where a directory is, or the reverse: nothing was changed. */
export class ArchiveConflictError extends ConflictError {}

/** An upload failed while it was being applied: `applied` paths are in place, `notApplied` are not. */
export class PartialUploadError extends IoError {
  readonly applied: string[];
  readonly notApplied: string[];

  constructor(detail: string, applied: string[], notApplied: string[]) {
    super(detail);
    this.applied = applied;
    this.notApplied = notApplied;
  }
}

/** The search pattern, glob or log query was rejected. */
export class InvalidQueryError extends SandboxError {
  /**
   * Where the query goes wrong, when the sandbox is sure: an index into the `query` you sent, in UTF-16 units as
   * `query.slice(at)` counts them (the sandbox counts characters; this is converted).
   */
  readonly at: number | undefined;

  constructor(detail: string, options?: { cause?: unknown; at?: number }) {
    super("invalid_query", detail, options);
    this.at = options?.at;
  }
}

// ---- job conditions: finer types of the kinds above, so a `catch (e instanceof NotFoundError)` keeps working ----

/**
 * The job does not exist, or was removed: `attach` answered 404, or `read` reported state `gone`.
 * Also a stdin `write` or a `keep`/`seen` to a job that is not there.
 */
export class JobGoneError extends NotFoundError {
  readonly id: string;

  constructor(detail: string, id: string, options?: { cause?: unknown }) {
    super(detail, options);
    this.id = id;
  }
}

/**
 * The sandbox no longer exists, and the backend itself said so (the client kernel's `SandboxGone`): a job handle
 * ends with this and with nothing less. An unreachable or refusing endpoint never ends a handle; only that answer does.
 */
export class SandboxGoneError extends NotFoundError {}

/** The session has ended, and the front said so (the client kernel's `SessionEnded`): the job's sandbox went with it. */
export class SessionEndedError extends NotFoundError {}

/** `start` of an id that already exists in the scope (409). The first job is left alone. */
export class JobExistsError extends ConflictError {
  readonly id: string;

  constructor(detail: string, id: string, options?: { cause?: unknown }) {
    super(detail, options);
    this.id = id;
  }
}

/**
 * `start` whose idempotency key was already used for another command or under another id (409
 * `key_conflict`): the id is part of what the call asked for. Nothing started; the first job is left alone.
 */
export class KeyConflictError extends ConflictError {
  readonly id: string;

  constructor(detail: string, id: string, options?: { cause?: unknown }) {
    super(detail, options);
    this.id = id;
  }
}

/** `start` refused because the sandbox's disk is full (507): there is no room for the job's output. */
export class DiskFullError extends IoError {
  constructor(detail: string, options?: { cause?: unknown }) {
    super(detail, options);
  }
}

/**
 * A stdin `write` the job cannot take (409): its stdin was never opened (`never_opened`), or is
 * closed, the job ended or its reader left (`closed`). Retrying cannot succeed. `written` is the
 * stream's length applied so far, when the endpoint says.
 */
/** `remove` of a job that is still running: kill it first. */
export class JobRunningError extends ConflictError {
  readonly id: string;

  constructor(detail: string, id: string, options?: { cause?: unknown }) {
    super(detail, options);
    this.id = id;
  }
}

const endText = (end: JobEnd): string =>
  end.type === "exited"
    ? `exited with code ${end.exitCode}`
    : end.type === "killed"
    ? `was killed by ${end.signal}`
    : "was lost (how it ended is unknown)";

/**
 * `waitForOutput`: the job ended and the text was not found. `dropped` or a `lost` end mean some output was never
 * read, so it may have been printed.
 */
export class EndedBeforeOutputError extends ConflictError {
  readonly id: string;
  /** How the job ended. */
  readonly end: JobEnd;
  /** The end of the output that was read, up to 4096 UTF-16 units. */
  readonly output: string;
  /** Bytes of output that were lost and so were never searched. */
  readonly dropped: number;

  constructor(
    id: string,
    what: string,
    end: JobEnd,
    output: string,
    dropped: number,
  ) {
    const unsure = dropped > 0
      ? `${what} was not in the output that was still kept, and ${dropped} bytes were dropped, so it may have been printed`
      : end.type === "lost"
      ? `${what} was not in the output that was read, and it may have been printed`
      : undefined;
    super(
      unsure === undefined
        ? `job ${id} ${endText(end)} without printing ${what}`
        : `job ${id} ${endText(end)}; ${unsure}`,
    );
    this.id = id;
    this.end = end;
    this.output = output;
    this.dropped = dropped;
  }

  override get code(): string {
    return "ended_before_output";
  }
}

/** Output was lost (past the sandbox's retained window) and the caller asked for `gaps: "error"`. */
export class OutputLostError extends SandboxError {
  /** How many bytes were lost, and the offset the loss was found at. */
  readonly bytes: number;
  readonly offset: number;

  constructor(
    detail: string,
    bytes: number,
    offset: number,
    options?: { cause?: unknown },
  ) {
    super("output_lost", detail, options);
    this.bytes = bytes;
    this.offset = offset;
  }
}

export class StdinClosedError extends ConflictError {
  readonly reason: "closed" | "never_opened" | "hung_up";
  readonly written: number | undefined;

  constructor(
    detail: string,
    reason: "closed" | "never_opened" | "hung_up",
    written?: number,
    options?: { cause?: unknown },
  ) {
    super(detail, options);
    this.reason = reason;
    this.written = written;
  }
}

/**
 * A positional stdin `write` that waited for the bytes before it and they never came (409 `gap`).
 * Writing the missing bytes first, then this one again, succeeds. `written` is the length applied.
 */
export class StdinGapError extends ConflictError {
  readonly written: number | undefined;

  constructor(detail: string, written?: number, options?: { cause?: unknown }) {
    super(detail, options);
    this.written = written;
  }
}

/**
 * Another writer took the job's stdin (409 `stale_writer`): another handle, or another process, wrote to it after it
 * lost track of an earlier write. Nothing more of this call lands. `written` counts the bytes of this call that the
 * sandbox had said it took (at least that many landed); `position` is the stream position the refusal said, which
 * may count the other writer's bytes. The handle's next `write` takes the stream back.
 */
export class StdinTakenError extends ConflictError {
  readonly written: number;
  readonly position: number | undefined;

  constructor(
    detail: string,
    written: number,
    position?: number,
    options?: { cause?: unknown },
  ) {
    super(`${detail}; at least ${written} bytes of this call got in`, options);
    this.written = written;
    this.position = position;
  }
}

/**
 * The exception class of `kind`, for code that has only the name (and optional HTTP status /
 * cause).
 */
export function errorFor(
  kind: ErrorKind,
  detail: string,
  options?: { cause?: unknown; status?: number },
): SandboxError {
  const { cause, status } = options ?? {};
  const o = cause !== undefined ? { cause } : undefined;
  return withStatus(classFor(kind, detail, status, o), status ?? 0);
}

function classFor(
  kind: ErrorKind,
  detail: string,
  status: number | undefined,
  o: { cause: unknown } | undefined,
): SandboxError {
  switch (kind) {
    case "not_found":
      return new NotFoundError(detail, o);
    case "is_directory":
      return new IsDirectoryError(detail, o);
    case "not_a_directory":
      return new NotADirectoryError(detail, o);
    case "permission_denied":
      return new PermissionDeniedError(detail, o);
    case "io":
      return new IoError(detail, o);
    case "invalid_query":
      return new InvalidQueryError(detail, o);
    case "conflict":
      return new ConflictError(detail, o);
    case "too_large":
      return new TooLargeError(detail, o);
    case "auth":
      return new AuthError(detail, o);
    case "timeout":
      return new TimeoutError(detail, o);
    case "transport":
      return new TransportError(detail, o);
    case "protocol":
      return new ProtocolError(detail, o);
    case "endpoint":
      return new EndpointError(detail, status ?? 0, o);
    case "not_offered":
      return new NotOfferedError(detail, o);
    case "invalid_request":
      return new InvalidRequestError(detail, o);
    case "output_lost":
      return new OutputLostError(detail, 0, 0, o);
  }
}

const OS_ERROR_NAMES = [
  "no such file or directory",
  "directory nonexistent",
  "nonexistent directory",
  "is a directory",
  "not a directory",
  "permission denied",
];

/**
 * The detail of a failed command: the first line of trimmed stderr; when that line names no OS
 * error, the lines through the first one that does (a path containing a newline splits the message).
 */
export function errorDetail(stderr: string): string {
  const lines = stderr.trim().split("\n");
  const at = lines.findIndex((l) => {
    const low = l.toLowerCase();
    return OS_ERROR_NAMES.some((n) => low.includes(n));
  });
  return (at < 0 ? lines[0] ?? "" : lines.slice(0, at + 1).join("\n"))
    .trimEnd();
}

/**
 * A command ran and failed (FILES-OVER-EXEC section 3.3): the first line of its stderr, classified
 * case-insensitively by the first rule that matches.
 */
export function classifyFailure(prefix: string, stderr: string): SandboxError {
  const line = errorDetail(stderr);
  const detail = `${prefix}: ${line === "" ? "command failed" : line}`;
  const m = line.toLowerCase();
  if (
    m.includes("no such file or directory")
    || m.includes("directory nonexistent")
    || m.includes("nonexistent directory")
  ) {
    return new NotFoundError(detail);
  }
  if (m.includes("is a directory")) {
    return new IsDirectoryError(detail);
  }
  if (m.includes("not a directory")) {
    return new NotADirectoryError(detail);
  }
  if (m.includes("permission denied")) {
    return new PermissionDeniedError(detail);
  }
  return new IoError(detail);
}
