import { concat, text, utf8 } from "./bytes.js";
import {
  classifyFailure,
  InvalidRequestError,
  NotADirectoryError,
  NotFoundError,
  NotOfferedError,
  SandboxError,
} from "./errors.js";
import { Searcher } from "./search-run.js";
import type { SearchEngine, SearchQuery, SearchResult } from "./search.js";
import type {
  FileRoutes,
  ListQuery,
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

export interface FilesOptions {
  /** Search with this engine instead of the one the probe finds. */
  searchEngine?: SearchEngine | undefined;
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

export type Listing = Truncation & { entries: DirEntry[] };

/**
 * Layer 2: files over any {@link Transport}. Every call is a `/v1/files` route (`transport.files`) but
 * {@link Files.mkdir}, which execd has no route for, and {@link Files.search}, which are commands. Paths are absolute, or relative to
 * execd's root.
 */
export class Files {
  readonly transport: Pick<Transport, "run" | "files">;

  private readonly searcher: Searcher;

  constructor(
    transport: Pick<Transport, "run" | "files">,
    options: FilesOptions = {},
  ) {
    this.transport = transport;
    this.searcher = new Searcher(transport, options.searchEngine);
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
   */
  async write(
    path: string,
    data: Uint8Array | string,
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
   * Search file contents with `rg`, GNU `grep` or busybox `grep`, whichever the sandbox has, as commands: the
   * engines differ (`.gitignore`, regex dialect).
   */
  search(query: SearchQuery): Promise<SearchResult> {
    return this.searcher.search(query);
  }
}

/** A path below a file names nothing, as `stat` and every other client say. */
function belowFile(e: unknown): unknown {
  return e instanceof NotADirectoryError ? new NotFoundError(e.detail) : e;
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
