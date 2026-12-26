/**
 * Layer 1: raw exec behind a small interface a user can replace (ssh, docker exec, a vendor SDK, a
 * test double). The HTTP implementation ({@link HttpTransport}) is the default, not the definition.
 * Everything in layer 2 ({@link Files}, {@link Jobs}) is built on this interface and nothing else: files go
 * through {@link Transport.files}; `mkdir` is a command.
 */

import type { EtagStat, Listing, SearchResult, Stat } from "./files.js";
import type { Operations, Schemas } from "./v1.js";

/** Options of one exec call. */
export interface RunOptions {
  /** Working directory in the sandbox. Helpers send none. */
  cwd?: string;
  /**
   * The endpoint's deadline for the command, in milliseconds. Default none, as the endpoint's own: the command runs
   * as long as it runs.
   */
  timeoutMs?: number;
  /** Bytes fed to the command's stdin, then closed. */
  stdin?: Uint8Array;
  /**
   * The command's own environment, over the endpoint's. An endpoint that predates it is proved
   * once and refused (`not_offered`): the command is never run without it.
   */
  env?: Record<string, string>;
  /**
   * Abort the request. For a stream, closes the connection so the sandbox kills the command (same
   * as stopping iteration). Reported as `transport` with detail mentioning abort.
   */
  signal?: AbortSignal;
}

/** Options of a stream: a stream takes no stdin, so it cannot be given any. */
export type StreamOptions = Omit<RunOptions, "stdin"> & { stdin?: never };

/**
 * What a command did: its exit code and the bytes it wrote. A command killed by signal S has
 * `exitCode` 128+S, a command that hit its timeout has `exitCode` 124 with stderr ending
 * `command exceeded its timeout`, and a command that cannot be started has `exitCode` 127.
 * None of these is an error.
 */
export interface RunResult {
  exitCode: number;
  /** The bytes the command wrote to stdout. */
  stdout: Uint8Array;
  /** The bytes the command wrote to stderr. */
  stderr: Uint8Array;
  /**
   * The command's time limit ended it. Absent: it did not, or the sandbox's execd is older than this field and does
   * not say (exit code 124 alone does not tell: a command can exit 124 itself).
   */
  timedOut?: true;
  /**
   * `true`: the kernel stopped a program in this command for memory, whatever the exit code says. `false`: it did
   * not. Absent: this server can't tell (exit code 137 alone does not).
   */
  oomKilled?: boolean;
  /**
   * Programs the command left running when it ended. They were killed: a one-shot command's processes end with it,
   * and what should keep running is a job. Absent: it left none, or the sandbox's execd is older than this field.
   */
  background?: StoppedProcess[];
}

/** A process a command left running, which was killed. */
export type StoppedProcess = NonNullable<
  Schemas["ExecResult"]["background"]
>[number];

/** One frame of a streamed command. Heartbeats are not frames. */
export type Frame =
  | { type: "stdout"; data: Uint8Array }
  | { type: "stderr"; data: Uint8Array }
  /** Not final: the command exited with `code` but processes of its group run on. */
  | { type: "shell_exit"; code: number }
  /** Final: the command exited. `background` as in {@link RunResult.background}. */
  | {
    type: "exit";
    code: number;
    /** As {@link RunResult.oomKilled}. */
    oomKilled?: boolean;
    background?: StoppedProcess[];
  }
  /** Final: the command was killed by `signal`. `oomKilled` and `background` as for `exit`. */
  | {
    type: "signal";
    signal: number;
    oomKilled?: boolean;
    background?: StoppedProcess[];
  }
  /** Final: the endpoint killed the command at `timeoutMs`. `oomKilled` as for `exit`. */
  | { type: "timed_out"; oomKilled?: boolean };

/** The state of a job as the sandbox reports it. */
export type JobState =
  | Schemas["Job"]["state"]
  | "lost"
  | "gone"
  /** A state this client does not know, from a newer sandbox; the word is in `rawState`. */
  | "unknown";

/** A terminal's size: both are integers from 1 to 1024. */
export type PtySize = Schemas["Pty"];

/** A terminal job's size and whether its terminal is still held (`open`: false once its keeper is gone). */
export interface PtyInfo extends PtySize {
  open: NonNullable<Schemas["PtyState"]["open"]>;
}

/** One job, as `list` reports it. */
export interface JobInfoWire extends
  Pick<
    Schemas["Job"],
    | "id"
    | "kept"
    | "num"
    | "kind"
    | "started"
    | "ended"
    | "label"
    | "mark"
    | "command"
    | "args"
    | "outputStart"
    | "outputEnd"
    /** The offset of the output a person has been shown. */
    | "seen"
    /** The name the job's output goes by in the logs; absent for a job started without one. */
    | "name"
    /** Which start under its name this is, as in the logs; present with `name`. */
    | "run"
  >
{
  state: JobState;
  /** With `state: "unknown"`: the word the sandbox used. */
  rawState?: string;
  /** The exit code (128+N when signal N killed the shell); null unless `exited` or `ended`. */
  code: Schemas["Job"]["code"];
  /** The signal that killed the shell; absent for a shell that exited, whatever its code. */
  signal?: NonNullable<Schemas["Job"]["signal"]>;
  /** Of an ended job. As {@link RunResult.oomKilled}. */
  oomKilled?: boolean;
  /** Present on a terminal job only. */
  pty?: PtyInfo;
}

/** What `start` answers: the process group and the mark of this incarnation of the id. */
export interface JobStarted
  extends Pick<Schemas["JobStarted"], "mark" | "name" | "run">
{
  pgid: Schemas["JobStarted"]["started"];
}

/** Options of a held job (`startHeld`, `follow`). */
export interface HeldOptions extends ReqOptions {
  /** Aborting detaches: the stream is closed and the iteration ends. It never kills a job. */
  signal?: AbortSignal;
  /**
   * Called when the handle has failed to reopen its stream 12 times in a row, and again at each
   * further failure. A status, not an end: the handle keeps trying until the job ends, the endpoint
   * refuses for good, or the caller stops iterating.
   */
  onReconnecting?: (status: { attempts: number; sinceMs: number }) => void;
}

/** Options of `follow` and `collect`. */
export interface AttachOptions extends HeldOptions {
  /** Attach only if the job is this incarnation; otherwise the job is gone (`JobGoneError`). */
  mark?: string;
  /** `false`: a status-only attach, which sends no output and no gap (default `true`). */
  output?: boolean;
  /** Remove the job's incarnation once its end was taken (the kernel's remove-on-exit-read; default off). */
  removeOnExit?: boolean;
}

/** Options of an op on one job. */
export interface MarkOptions extends ReqOptions {
  /**
   * The incarnation the request means. A job with another mark is left alone and the call is `JobGoneError`.
   * Absent: whichever job holds the id.
   */
  mark?: string;
}

/** Options of `writeStdin`. */
export interface StdinOptions extends MarkOptions {
  /**
   * Stop waiting. The call then closes its connection and ends at once with {@link StdinAbortedError}, which says how
   * much of the write got in. It never touches the job.
   */
  signal?: AbortSignal;
  /**
   * Take the stream before the first byte (wire `take`): no earlier write can land afterwards. For a writer that
   * does not know whether one is still on its way. A write with no `at` always takes.
   */
  take?: boolean;
  /** The fence an earlier write of this writer answered, to go on writing under it. */
  fence?: number;
}

/** Options of an op on several jobs. */
export interface MarksOptions extends ReqOptions {
  /** Per id, the mark of the incarnation the request means; a job with another mark is left alone. */
  marks?: Record<string, string>;
}

/** Options of `remove`. */
export type RemoveOptions = MarksOptions;

/** What `remove` skipped: jobs still running, and jobs whose mark was not the one named. */
export interface RemoveResult {
  running: string[];
  mismatch: string[];
}

/** One `read`: the state, where the data starts, where the output ends so far, and the bytes. */
export interface JobChunk extends
  Pick<
    Schemas["JobOutput"],
    /** Where `data` starts: later than asked when old output was dropped. */
    | "offset"
    /** The end of the job's output so far, whatever `max` was. */
    | "end"
  >
{
  state: JobState;
  /** With `state: "unknown"`: the word the sandbox used. */
  rawState?: string;
  code: Schemas["JobOutput"]["code"];
  /** The signal that killed the shell; absent for a shell that exited, whatever its code. */
  signal?: NonNullable<Schemas["JobOutput"]["signal"]>;
  /** Of an ended job. As {@link RunResult.oomKilled}. */
  oomKilled?: boolean;
  data: Uint8Array;
  /** Which bytes of `data` came from stderr, as absolute `[from, len]` offsets; absent when none. */
  stderrRanges?: [number, number][];
  /** Present on a terminal job only. A terminal's output is one stream: no `stderrRanges`. */
  pty?: PtyInfo;
}

/** What a job stream says: output, a gap, the shell's exit, and the final status. */
export type JobFrame =
  | {
    type: "started";
    pgid: number;
    mark: string;
    stdin?: boolean;
    pty?: PtySize;
    name?: string;
    run?: number;
  }
  /** The first frame of an attach: the job's mark and the offset the stream starts at. */
  | { type: "attached"; mark: string; from: number }
  /** `stream` is the pipe the bytes came from; concatenated, the pieces are the combined output. */
  | {
    type: "output";
    data: Uint8Array;
    stream: "stdout" | "stderr";
    /** The offset of `data`'s first byte, as the client kernel counted it (absent from a raw wire frame). */
    at?: number;
  }
  /** `bytes` of output from the requested offset are no longer kept. */
  | { type: "gap"; bytes: number }
  | { type: "shell_exit"; code: number }
  /** Final: the shell exited with `code`; `ended` is when (epoch seconds), absent from an endpoint that does not say. */
  | { type: "exit"; code: number; ended?: number; oomKilled?: boolean }
  /** Final: signal `signal` killed the shell (its status is 128+`signal`); `ended` and `oomKilled` as for `exit`. */
  | { type: "signal"; signal: number; ended?: number; oomKilled?: boolean };

/** One request of a held job (see {@link JobOps.open}). */
export type JobOpen =
  & {
    scope: string;
    id: string;
    heartbeatSeconds?: number;
    silenceMs: number;
    /** Cuts the request while it waits for its answer. The caller closes an answered stream itself. */
    signal?: AbortSignal;
  }
  & (
    | { op: "start"; spec: JobSpec; hold: boolean }
    | { op: "attach"; offset: number; mark: string; output?: boolean }
  );

/**
 * The fields of a refusal's JSON body that the kernel reads to tell the backend's own word (the sandbox is gone, the
 * session has ended) from a busy front. The shell only parses them; a field that is not there is `""` (`code`:
 * undefined).
 */
export interface Refusal {
  status: number;
  message: string;
  /** The body's `code` when it is a number. */
  code?: number;
  /** The body's `code` when it is a string. */
  codeText: string;
  /** The body's `sandboxId`. */
  sandboxId: string;
  /** The sandbox this endpoint is configured for; `""` when it names none. */
  ours: string;
}

/** The answer to one {@link JobOpen}. */
export interface JobOpened {
  /** The HTTP status. */
  status: number;
  /** The server's `Retry-After`, whole seconds; 0 when it sent none. */
  retryAfterS: number;
  /** What a refusal said, for the error that reports it. */
  detail: string;
  /** The parsed fields of a refusal's body, for the kernel to tell whose word it is. Absent on a success. */
  refusal?: Refusal;
  /**
   * The stream's lines, each without its newline, when the status is a success. It throws
   * `TransportError` or `TimeoutError` when the stream is cut or silent for `silenceMs`, and
   * `ProtocolError` for a line it cannot hold.
   */
  lines: AsyncIterable<Uint8Array>;
  /** Release the connection. */
  close(): void;
}

/** What `start` takes: the same command, arguments and directory as `run`, plus a label. */
export interface JobSpec {
  command: string;
  args?: string[];
  cwd?: string;
  label?: string;
  /**
   * The name the job's output goes by in the logs, where each start under it is a new run: 1 to 64 characters of
   * `[0-9a-z_-]`, held by one running job of the scope at a time (`name_taken`). An endpoint that does not echo it
   * is {@link NotOfferedError}.
   */
  name?: string;
  /**
   * The bytes of output the job keeps: from 8 MiB (the default) to the sandbox's budget for ended jobs
   * (`invalid_retain_bytes`), and only if it fits beside the running jobs (`retain_over_budget`). Not a
   * reservation. An endpoint older than this option ignores it without saying so.
   */
  retainBytes?: number;
  /** The command's own environment (see {@link RunOptions.env}). */
  env?: Record<string, string>;
  /** Keep the job's stdin open for `writeStdin`; default: empty (EOF at once). */
  stdinOpen?: boolean;
  /**
   * Run the command on a pseudo-terminal of this size (wire `pty`; cols and rows are integers from 1
   * to 1024). The job's stdin is open, its output is one stream (`stdout` only) and `writeStdin`
   * takes no `eof`. An endpoint that does not echo `pty` is {@link NotOfferedError}.
   */
  pty?: PtySize;
  /**
   * The start's idempotency key (wire `idempotency_key`): 1 to 128 characters of `[0-9A-Za-z._:-]`. A start that
   * carries the key of an earlier start of the same command, arguments, directory, environment, stdin and hold
   * answers that job and runs nothing; the same key with another command is `409`. Omitted, `Jobs.start` and
   * `Jobs.startHeld` generate one per call, so a start whose answer was lost can be sent again without running
   * twice; pass your own to make a re-run of a whole program return its job. Level 3 sends exactly what is given.
   */
  idempotencyKey?: string;
}

/** Every signal of the document: one added or removed there fails the typecheck here. */
const SIGNALS: Record<Schemas["Signal"]["signal"], true> = {
  SIGHUP: true,
  SIGINT: true,
  SIGQUIT: true,
  SIGUSR1: true,
  SIGUSR2: true,
  SIGTERM: true,
  SIGKILL: true,
};

/** The signals a job can be sent: names only. */
export const JOB_SIGNALS: string[] = Object.keys(SIGNALS);

/**
 * What a `writeStdin` left: bytes of the stdin stream applied so far, whether it is closed, and the fence it went
 * under, when it or an earlier write took the stream.
 */
export interface StdinWritten {
  written: number;
  closed: boolean;
  fence?: number;
}

/** A process that survived a `kill`. */
export interface Survivor {
  id?: string;
  detail: string;
}

/** A job id is 1 to 64 characters of `[0-9a-z_-]`. */
export function isJobId(s: string): boolean {
  return /^[0-9a-z_-]{1,64}$/.test(s);
}

/** The SIGTERM grace a `kill` or `wipe` gives a job before SIGKILL when the caller names none. */
export const DEFAULT_KILL_GRACE_MS = 300;

/** The silence limit of a stream whose heartbeat the client did not choose (the endpoint beats every 5 s). */
const DEFAULT_SILENCE_MS = 30_000;

/** The fewest and most whole seconds a request may ask `Keepalive-Ping-Interval` for. */
export const HEARTBEAT_MIN_S = 1;
export const HEARTBEAT_MAX_S = 240;

/**
 * How long a stream may go without any frame (a heartbeat is a frame) before it is presumed dead,
 * given the heartbeat the request asked for (`undefined`: the endpoint's own, 5 s). Two beats and
 * ten seconds of slack, never under today's 30 s, so a stream that asked for a 60 s beat is not
 * killed by its own client. A pure function of its argument: it moves into the client kernel
 * unchanged (B1).
 */
export function silenceMs(heartbeatSeconds?: number): number {
  if (heartbeatSeconds === undefined) return DEFAULT_SILENCE_MS;
  return Math.max(DEFAULT_SILENCE_MS, heartbeatSeconds * 2000 + 10_000);
}

/** Options that shape one request, whatever the op. */
export interface ReqOptions {
  /**
   * The heartbeat this request's stream runs at, whole seconds 1 to 240: sent as the
   * `Keepalive-Ping-Interval` request header. Absent: the endpoint's own (5 s).
   */
  heartbeatSeconds?: number;
}

/**
 * Where the sandbox reports a kept job's state changes (wire `notify`): `url` is an absolute `https` URL (`http` only
 * to `localhost`, `127.0.0.0/8` or `[::1]`), at most 2048 bytes, with no userinfo and no fragment; `token` is the
 * bearer the sandbox sends there, 1 to 512 bytes of `token68`. The sandbox checks the grammar and refuses a `keep`
 * whose `notify` fails it ({@link InvalidRequestError}, the rule named and never the token). A callback is a hint: a
 * receiver learns what happened the way a reattach does, with `list`. The token is sent once and is never held by a
 * handle, a log line or an error.
 */
export type Notify = NonNullable<Schemas["JobPatch"]["notify"]>;

/** What `keep` records. Wire names. */
export interface KeepFields
  extends Pick<Schemas["JobPatch"], "num" | "kind" | "seen">
{
  /** Where to report this job's state changes. A later `keep` without it removes it. */
  notify?: Notify;
}

/**
 * The sandbox's jobs: commands it keeps. `scope` is the opaque name of one session's jobs; `id` is
 * 1 to 64 characters of `[0-9a-z_-]`. Every wire op is here under its wire name, with every field it
 * takes. An op never reconnects and never retries.
 */
export interface JobOps {
  /**
   * One request of a held job, answered with the status the endpoint gave: a held start (`hold: true`,
   * the stream's first frame is `started`; if it closes before the job's final frame and no `keep`
   * arrived, the sandbox kills the job's group) or an attach (closing never kills). It never retries
   * and never throws for a refusal: the status is the answer, and `JobHandle` (the client kernel)
   * decides what it means. It throws only when no answer came (`TransportError`, `TimeoutError`).
   */
  open(open: JobOpen): Promise<JobOpened>;
  list(scope: string, req?: ReqOptions): Promise<JobInfoWire[]>;
  /** Up to `max` bytes from `offset`. An unknown or removed job answers state `gone`. */
  read(
    scope: string,
    id: string,
    offset: number,
    max: number,
    req?: ReqOptions,
  ): Promise<JobChunk>;
  /** Hand a held job to the sandbox for good, recording `num`, `kind` and `seen`. */
  keep(
    scope: string,
    id: string,
    fields: KeepFields,
    req?: MarkOptions,
  ): Promise<void>;
  /** Record the offset of the output a person has been shown (wire op `seen`). */
  seen(
    scope: string,
    id: string,
    offset: number,
    req?: MarkOptions,
  ): Promise<void>;
  kill(
    scope: string,
    ids: string[],
    fields: { remove: boolean; graceMs: number },
    req?: MarksOptions,
  ): Promise<Survivor[]>;
  remove(
    scope: string,
    ids: string[],
    req?: RemoveOptions,
  ): Promise<RemoveResult>;
  wipe(
    scope: string,
    fields: { graceMs: number },
    req?: ReqOptions,
  ): Promise<Survivor[]>;
  /**
   * Positional write to the job's stdin (see the spec's "Job stdin"). With no `at`: take the stream and write
   * from where it stands.
   */
  writeStdin(
    scope: string,
    id: string,
    at: number | undefined,
    data: Uint8Array,
    eof: boolean,
    req?: StdinOptions,
  ): Promise<StdinWritten>;
  /** Set a terminal job's size (wire op `resize`); absolute, so a retry is idempotent. */
  resize(
    scope: string,
    id: string,
    cols: number,
    rows: number,
    req?: MarkOptions,
  ): Promise<PtySize>;
  /** Send a named signal to each running job's group; the ids that were signalled. */
  signal(
    scope: string,
    ids: string[],
    signal: string,
    req?: MarksOptions,
  ): Promise<string[]>;
}

/** The query of `GET /v1/files/list`. */
export type ListQuery = Operations["listFiles"]["parameters"]["query"];

/** The query of `GET /v1/files/search`. */
export type SearchRouteQuery = Operations["searchFiles"]["parameters"]["query"];

/** The conditions of a `PUT /v1/files`. */
export type WriteCondition = NonNullable<
  Operations["writeFile"]["parameters"]["header"]
>;

/** The file routes (`/v1/files`). A refusal is the typed error of its code. */
export interface FileRoutes {
  /**
   * The bytes of `path` from `offset`, at most `max` of them (`Infinity`: to the end), in chunks as they arrive;
   * nothing for an offset at or past the end. A symlink is followed. Stopping the iteration drops the connection.
   */
  read(
    path: string,
    options: { offset: number; max: number },
  ): AsyncIterable<Uint8Array>;

  /** `DELETE /v1/files`: the path itself; a directory that is not empty needs `recursive`. */
  delete(path: string, recursive: boolean): Promise<void>;

  /** `GET /v1/files/stat`; the answer has an `etag` only when `etag` is asked. */
  stat(path: string, etag: true): Promise<EtagStat>;
  stat(path: string, etag: boolean): Promise<Stat>;

  /**
   * `PUT /v1/files`. A stream is sent as it is read and only once: the request is never retried. It is closed
   * however the call ends. What it throws is thrown, and nothing is written.
   */
  write(
    path: string,
    data: Uint8Array | ReadableStream<Uint8Array>,
    condition: WriteCondition,
  ): Promise<EtagStat>;

  /** `GET /v1/files/list`. */
  list(query: ListQuery): Promise<Listing>;

  /** `GET /v1/files/search`. */
  search(query: SearchRouteQuery): Promise<SearchResult>;

  /**
   * `PUT /v1/files/archive`: a tar, merged into the directory `path`, all of it or none. `body` gives the tar's
   * chunks from the start each time it is called. What it throws is thrown, and nothing is applied.
   */
  uploadArchive(
    path: string,
    body: () => AsyncIterator<Uint8Array>,
  ): Promise<void>;

  /** `GET /v1/files/archive`: the tar's chunks as they arrive. A cut connection throws. */
  downloadArchive(path: string): AsyncIterable<Uint8Array>;
}

/**
 * The layer-1 interface: one-shot exec, streaming exec, jobs and files. Everything in layer 2 works over
 * it.
 *
 * A transport reports failures as {@link SandboxError}s with the kinds of FILES-OVER-EXEC.md
 * section 3.2 (`transport`, `timeout`, `auth`, `too_large`, `endpoint`, `protocol`). A command that
 * ran and exited non-zero is a result, never an error.
 */
export interface Transport {
  /** Run a command to completion; its output is bytes. */
  run(
    command: string,
    args: string[],
    options?: RunOptions,
  ): Promise<RunResult>;

  /**
   * Stream a command: frames in order, the last one final (`exit`, `signal` or `timed_out`). The
   * command's lifetime is the iteration: when the consumer stops (`break`, `return()`, an
   * exception) the transport MUST close the stream so the sandbox kills the command. A stream that
   * ends without its final frame throws `transport`.
   */
  stream(
    command: string,
    args: string[],
    options?: StreamOptions,
  ): AsyncIterable<Frame>;

  /** The sandbox's jobs. */
  readonly jobs: JobOps;

  /** The sandbox's files. A transport without it does no file call but `mkdir` (`not_offered`). */
  readonly files?: FileRoutes;

  /**
   * One `POST /v1/logs` with this query, answered with the status the endpoint gave and never retried. With `follow`,
   * a success's `lines` are the stream's; otherwise, and for a refusal, `lines` yields the body. It throws only when
   * no answer came. A transport without it reads no logs.
   */
  openLogs?(
    query: URLSearchParams,
    options: { follow: boolean; signal?: AbortSignal },
  ): Promise<JobOpened>;

  /**
   * One `POST /v1/logs/fields` or `POST /v1/logs/aggregations` with this query, answered as {@link Transport.openLogs}
   * is without `follow`. A transport without it gives no log counts or fields.
   */
  queryLogs?(
    route: "fields" | "aggregations",
    query: URLSearchParams,
    options: { body?: string; signal?: AbortSignal },
  ): Promise<JobOpened>;
}
