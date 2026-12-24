import { concat, text, utf8 } from "./bytes.js";
import {
  classifyFailure,
  InvalidRequestError,
  NotADirectoryError,
  NotFoundError,
  NotOfferedError,
  SandboxError,
} from "./errors.js";
import type {
  FileRoutes,
  ListQuery,
  SearchRouteQuery,
  Transport,
  WriteCondition,
} from "./transport.js";
import type { Schemas } from "./v1.js";

/** What a path is, as `GET /v1/files/stat` says it. `mtime` is RFC 3339 with nanoseconds; `mode` is octal. */
export type Stat = Omit<Schemas["Stat"], "etag">;

/** A {@link Stat} with the file's ETag, for `ifUnchanged`. */
export type EtagStat = Stat & { etag: string };

export interface ReadOptions {
  /** Start at this byte; default 0. */
  offset?: number;
  /** At most this many bytes; default to the end of the file. */
  max?: number;
}

/** Guards a write against someone else's change: at most one of the two. */
export type WriteOptions =
  | {
    /** Write only if the file's ETag is still this one (`If-Match`). */
    ifUnchanged?: string | undefined;
    createOnly?: never;
  }
  | {
    /** Write only if nothing is at the path (`If-None-Match: *`). */
    createOnly: true;
    ifUnchanged?: never;
  };

export interface ListOptions {
  /** Keep files (at any depth) matching this; `!x` excludes. */
  glob?: string | undefined;
  /** How deep to go; default 1, or any depth with a `glob`. */
  depth?: number | undefined;
  /** 1 to 10000; default 1000. */
  limit?: number | undefined;
  /** `true`: leave out what `.gitignore` names, and `.git`. Default `false`: a folder lists what is in it. */
  ignore?: boolean | undefined;
}

/** Whether an answer was cut short, and by what. */
export type Truncation =
  | { truncated: false }
  | {
    truncated: true;
    truncatedBy: NonNullable<Schemas["FileList"]["truncated_by"]>;
  };

/** One entry of a listing; `path` is relative to the directory listed. */
export type DirEntry = Schemas["FileList"]["entries"][number];

export type Listing = Truncation & {
  entries: DirEntry[];
  /** Files and folders that could not be read, so may be missing from `entries`. */
  skippedUnreadable: number;
};

export interface SearchQuery {
  /** A regex (Rust `regex` syntax), or plain text with `literal`. */
  pattern: string;
  /** The directory, or the one file, to search. */
  path: string;
  literal?: boolean | undefined;
  ignoreCase?: boolean | undefined;
  /** Search files (at any depth) matching this; `!x` excludes. */
  glob?: string | undefined;
  /** Lines of context before and after each match, at most 100. */
  before?: number | undefined;
  after?: number | undefined;
  /** Matching lines, 1 to 10000; default 100. Context lines do not count. */
  limit?: number | undefined;
  /** `false`: search what `.gitignore` names, and `.git`, too. Default `true`. */
  ignore?: boolean | undefined;
}

/** A matching line, or (`isMatch: false`) a line of its context. */
export interface SearchMatch {
  /** Relative to the directory searched; `path` as given when it is a file. */
  path: string;
  /** 1-based. */
  line: number;
  /** A line over 500 characters is cut to 500, around its match, and says so. */
  text: string;
  isMatch: boolean;
}

/** The matches, sorted by path and line. */
export type SearchResult = Truncation & {
  matches: SearchMatch[];
  /** Files and folders that could not be read, so were not searched. */
  skippedUnreadable: number;
};

/**
 * Layer 2: files over any {@link Transport}. Every call is a `/v1/files` route (`transport.files`) but
 * {@link Files.mkdir}, which execd has no route for and is a command. Paths are absolute, or relative to
 * execd's root.
 */
export class Files {
  readonly transport: Pick<Transport, "run" | "files">;

  constructor(transport: Pick<Transport, "run" | "files">) {
    this.transport = transport;
  }

  private routes(): FileRoutes {
    return fileRoutes(this.transport);
  }

  /**
   * `null` when the path does not exist (a missing parent, a broken link, a path below a file). No ETag unless
   * asked: it is a hash of the whole file.
   */
  stat(path: string, options: { etag: true }): Promise<EtagStat | null>;
  stat(path: string): Promise<Stat | null>;
  async stat(
    path: string,
    options: { etag?: boolean } = {},
  ): Promise<Stat | null> {
    try {
      return await this.routes().stat(path, options.etag === true);
    } catch (e) {
      if (
        e instanceof SandboxError
        // `missing_path`: the empty path names nothing.
        && ["not_found", "not_a_directory", "missing_path"].includes(
          e.code ?? "",
        )
      ) return null;
      throw e;
    }
  }

  /**
   * Read `max` bytes (default: to the end) from `offset`. A symlink is followed; a directory, FIFO or device is
   * refused. Holds the whole answer: use {@link Files.readStream} for a large one.
   */
  async read(path: string, options: ReadOptions = {}): Promise<Uint8Array> {
    const chunks: Uint8Array[] = [];
    for await (const chunk of this.readStream(path, options)) {
      chunks.push(chunk);
    }
    const [first] = chunks;
    return chunks.length === 1 && first ? first : concat(chunks);
  }

  /** {@link Files.read} in chunks as they arrive, one request: nothing holds the file. */
  async *readStream(
    path: string,
    options: ReadOptions = {},
  ): AsyncGenerator<Uint8Array> {
    const offset = count("offset", options.offset, 0);
    const max = count("max", options.max, Infinity);
    try {
      yield* this.routes().read(path, { offset, max });
    } catch (e) {
      throw belowFile(e);
    }
  }

  /** {@link Files.read} the whole file as UTF-8 text. */
  async readText(path: string): Promise<string> {
    return text(await this.read(path));
  }

  /**
   * Replace the file's whole content, atomically, making missing parent directories. Keeps the file's owner and
   * mode, and writes through symlinks. A condition that does not hold is `PreconditionFailedError`, and nothing
   * is written.
   *
   * A stream is sent as it is read, never held whole, and no length is needed. It can be sent once: the call takes
   * it (it stays locked), closes it however the call ends, and never retries. If the stream fails, its own error is
   * thrown and nothing is written. Any other error says in `nothingWritten` whether the file can have changed. An
   * execd too old to be told where a stream ends refuses it (`InvalidRequestError`).
   */
  async write(
    path: string,
    data: Uint8Array | string | ReadableStream<Uint8Array>,
    options: WriteOptions = {},
  ): Promise<EtagStat> {
    const { ifUnchanged, createOnly } = options;
    if (ifUnchanged !== undefined && createOnly === true) {
      throw new InvalidRequestError(
        "give `ifUnchanged` or `createOnly`, not both",
      );
    }
    const condition: WriteCondition = {};
    if (ifUnchanged !== undefined) condition["If-Match"] = ifUnchanged;
    if (createOnly === true) condition["If-None-Match"] = "*";
    try {
      return await this.routes().write(
        path,
        typeof data === "string" ? utf8(data) : data,
        condition,
      );
    } catch (e) {
      throw belowFile(e);
    }
  }

  /**
   * Delete a file, symlink or directory: the path itself goes (a symlink, never its target), and a directory that
   * is not empty needs `recursive` (`ConflictError`). A path that is not there is `NotFoundError`. A path that
   * ends in `.` or `..`, or is only slashes, is refused: it names more than it looks.
   */
  async delete(
    path: string,
    options: { recursive?: boolean } = {},
  ): Promise<void> {
    if (path === "" || /^\/+$|(^|\/)\.\.?\/*$/.test(path)) {
      throw new InvalidRequestError(
        `\`path\` must name an entry, not ${JSON.stringify(path)}`,
      );
    }
    return this.routes().delete(path, options.recursive === true);
  }

  /** `mkdir -p`: idempotent. */
  async mkdir(path: string): Promise<void> {
    const r = await this.transport.run("mkdir", ["-p", "--", path], {
      timeoutMs: MKDIR_TIMEOUT_MS,
    });
    if (r.exitCode !== 0) {
      throw classifyFailure(`create ${path}`, text(r.stderr));
    }
  }

  /**
   * The entries of a directory, sorted by path. Everything is listed, ignored files and `.git` too, unless
   * `ignore` is set. Listing a file is `NotADirectoryError`.
   */
  async list(path: string, options: ListOptions = {}): Promise<Listing> {
    const query: ListQuery = { path };
    if (options.glob !== undefined) query.glob = options.glob;
    if (options.depth !== undefined) {
      query.depth = count("depth", options.depth, 0);
    }
    if (options.limit !== undefined) {
      query.limit = count("limit", options.limit, 0);
    }
    if (options.ignore !== true) query.ignore = false;
    return this.routes().list(query);
  }

  /**
   * Search file contents, in execd: every sandbox gives the same answer. Binary files are skipped, and so
   * are ignored files and `.git` unless `ignore` is `false`. A bad pattern or glob is `InvalidQueryError`.
   */
  async search(query: SearchQuery): Promise<SearchResult> {
    const { pattern, path, glob } = query;
    const q: SearchRouteQuery = { path, q: pattern };
    if (glob !== undefined) q.glob = glob;
    if (query.literal === true) q.literal = true;
    if (query.ignoreCase === true) q.ignore_case = true;
    if (query.before !== undefined) {
      q.before = count("before", query.before, 0);
    }
    if (query.after !== undefined) q.after = count("after", query.after, 0);
    if (query.limit !== undefined) q.limit = count("limit", query.limit, 0);
    if (query.ignore === false) q.ignore = false;
    return this.routes().search(q);
  }
}

/** A path below a file names nothing, as `stat` and every other client say. */
function belowFile(e: unknown): unknown {
  if (!(e instanceof NotADirectoryError)) return e;
  const missing = new NotFoundError(e.detail);
  missing.nothingWritten = e.nothingWritten;
  return missing;
}

/** The file routes of a transport, or `not_offered` for one without them. */
export function fileRoutes(t: Pick<Transport, "files">): FileRoutes {
  if (!t.files) {
    throw new NotOfferedError("this transport has no file routes");
  }
  return t.files;
}

/** The deadline of the one command. */
const MKDIR_TIMEOUT_MS = 120_000;

function count(name: string, v: number | undefined, dflt: number): number {
  if (v === undefined) return dflt;
  if (!Number.isInteger(v) || v < 0) {
    throw new InvalidRequestError(`\`${name}\` must be a non-negative integer`);
  }
  return v;
}
