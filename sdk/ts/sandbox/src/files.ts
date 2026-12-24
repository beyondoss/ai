import { concat, fromBase64, text, utf8 } from "./bytes.js";
import {
  classifyFailure,
  ConflictError,
  InvalidQueryError,
  InvalidRequestError,
  IoError,
  NotADirectoryError,
  NotFoundError,
  SandboxError,
  TimeoutError,
  withAnswer,
} from "./errors.js";
import { compileGlob } from "./glob.js";
import {
  DELETE_SCRIPT,
  DIRS_SCRIPT,
  GIT_SCRIPT,
  READ_SCRIPT,
  REMOVE_TEMP_SCRIPT,
  STAT_SCRIPT,
  WRITE_STDIN_SCRIPT,
} from "./scripts.js";
import {
  classifySearchFailure,
  excludedErrorRecords,
  finalize,
  grepArgs,
  isUnderGitDir,
  type LongLine,
  parseColonRecords,
  parseRecords,
  rgArgs,
  windowLongLines,
  withDefaults,
} from "./search.js";
import type { SearchEngine, SearchQuery, SearchResult } from "./search.js";
import type { RunResult, Transport } from "./transport.js";

/** Bytes per `read` command: 96 KiB, which is exactly 128 KiB of base64. */
export const READ_CHUNK = 96 * 1024;
/** Per-command timeout of helpers. */
export const COMMAND_TIMEOUT_MS = 120_000;
/** Timeout of the environment probe. */
export const PROBE_TIMEOUT_MS = 10_000;

/**
 * The environment probe: ONE `sh -c` that checks every tool the helpers choose between, printing
 * `name=1` or `name=0` per line. Sent once per sandbox, on the first file operation.
 */
export const PROBE_SCRIPT = [
  "rg --version >/dev/null 2>&1 && echo rg",
  "grep -rnZ -e __cap_probe__ -- /dev/null >/dev/null 2>&1; [ $? -le 1 ] && echo grep_null",
  "[ \"$(find /dev/null -maxdepth 0 -printf %y 2>/dev/null)\" = c ] && echo find_printf",
  "[ \"$(printf abc | dd iflag=skip_bytes,count_bytes skip=1 count=1 status=none 2>/dev/null | base64 -w0 2>/dev/null)\" = Yg== ] && echo read_window",
  "true",
].join("\n");

/** What the sandbox has, probed once (FILES-OVER-EXEC section 4). */
export interface Capabilities {
  /** `find -printf` works: listings are one command. */
  findPrintf: boolean;
  /** `dd iflag=skip_bytes,count_bytes` and `base64 -w0` work: files can be read. */
  readWindow: boolean;
  /** `rg` is present. */
  rg: boolean;
  /** `grep -Z` works. */
  grepNull: boolean;
  searchEngine: SearchEngine;
}

/** Probe results to force, so one sandbox can walk every rung of the fallback ladder. */
export interface CapabilityOverrides {
  findPrintf?: boolean | undefined;
  searchEngine?: SearchEngine | undefined;
}

export interface FilesOptions {
  /** Replace what the probes found (tests, or a sandbox you know better). */
  overrides?: CapabilityOverrides | undefined;
}

export interface Stat {
  kind: "file" | "dir" | "other";
  size: number;
  /** Epoch seconds, with the fraction `stat` reports (nanoseconds on GNU and busybox). */
  mtime: number;
  /** A real access check for the calling user, not mode bits. */
  writable: boolean;
}

export interface ReadOptions {
  /** Start at this byte; default 0. */
  offset?: number;
  /** At most this many bytes; default to the end of the file. */
  max?: number;
}

export interface ListOptions {
  includeHidden?: boolean;
  /** Entries kept; default 10000. */
  limit?: number;
}

export interface DirEntry {
  name: string;
  kind: "file" | "dir" | "other";
  size: number;
}

/** Run `SCRIPT` as `sh -c SCRIPT sh ARG...`: the variable parts arrive as `$1`, `$2`, ... */
export function sh(script: string, args: string[]): string[] {
  return ["-c", script, "sh", ...args];
}

function count(name: string, v: number | undefined, dflt: number): number {
  if (v === undefined) return dflt;
  if (!Number.isInteger(v) || v < 0) {
    throw new InvalidRequestError(`\`${name}\` must be a non-negative integer`);
  }
  return v;
}

async function randomHex64(): Promise<string> {
  const bytes = new Uint8Array(8);
  const c = (globalThis as { crypto?: Crypto }).crypto;
  if (c?.getRandomValues) c.getRandomValues(bytes);
  else (await import("node:crypto")).randomFillSync(bytes);
  return Array.from(bytes, (b) => b.toString(16).padStart(2, "0")).join("");
}

/**
 * Layer 2: files and search over ANY {@link Transport}. Built on `transport.run` and nothing else,
 * following FILES-OVER-EXEC.md. The sandbox is probed once (one round trip), on the first call.
 */
export class Files {
  readonly transport: Pick<Transport, "run">;
  private readonly overrides: CapabilityOverrides;
  private caps: Promise<Capabilities> | undefined;
  private readonly gitRoots = new Map<string, boolean>();

  constructor(transport: Pick<Transport, "run">, options: FilesOptions = {}) {
    this.transport = transport;
    this.overrides = options.overrides ?? {};
  }

  /**
   * What the probes found (after overrides). A probe request that fails at the transport level
   * (unreachable, `auth`, `endpoint`, `timeout`) throws and is not cached: a probe that did not run
   * says nothing about the sandbox.
   */
  capabilities(): Promise<Capabilities> {
    if (!this.caps) {
      const p = this.probe();
      this.caps = p;
      p.catch(() => {
        if (this.caps === p) this.caps = undefined;
      });
    }
    return this.caps;
  }

  private async probe(): Promise<Capabilities> {
    const r = await this.transport.run("sh", ["-c", PROBE_SCRIPT], {
      timeoutMs: PROBE_TIMEOUT_MS,
    });
    if (r.exitCode !== 0) {
      if (r.exitCode === 124) {
        throw new TimeoutError(
          `environment probe timed out after ${PROBE_TIMEOUT_MS / 1000}s`,
        );
      }
      throw new IoError(
        `environment probe failed: ${
          text(r.stderr).trim() || `exit ${r.exitCode}`
        }`,
      );
    }
    const found = new Set(
      text(r.stdout).split("\n").map((l) => l.trim()),
    );
    let hasRg = found.has("rg");
    let grepNull = found.has("grep_null");
    const o = this.overrides;
    switch (o.searchEngine) {
      case "rg":
        hasRg = true;
        grepNull = true;
        break;
      case "grep":
        hasRg = false;
        grepNull = true;
        break;
      case "busybox-grep":
        hasRg = false;
        grepNull = false;
        break;
    }
    return {
      findPrintf: o.findPrintf ?? found.has("find_printf"),
      readWindow: found.has("read_window"),
      rg: hasRg,
      grepNull,
      searchEngine: hasRg ? "rg" : grepNull ? "grep" : "busybox-grep",
    };
  }

  private async exec(
    command: string,
    args: string[],
    stdin?: Uint8Array,
  ): Promise<RunResult> {
    return this.transport.run(command, args, {
      timeoutMs: COMMAND_TIMEOUT_MS,
      ...(stdin !== undefined ? { stdin } : {}),
    });
  }

  // ---- stat ----------------------------------------------------------------------------------

  /**
   * `null` when the path does not exist (a missing parent, a broken link, a path below a file).
   * Exit 0/1 from the script are presence/absence; any other status is a failed stat (timeout,
   * signal, …) and must not be read as absence — that would let {@link Files.writeIfUnchanged}
   * with `expectedMtime: null` overwrite a file the client never successfully observed.
   */
  async stat(path: string): Promise<Stat | null> {
    const r = await this.exec("sh", sh(STAT_SCRIPT, [path]));
    const out = text(r.stdout);
    if (r.exitCode === 0) {
      return out.trim() === "" ? null : parseStat(out);
    }
    if (r.exitCode === 1) return null;
    if (r.exitCode === 124) {
      throw new TimeoutError(
        `stat ${path}: command exceeded its timeout of ${COMMAND_TIMEOUT_MS} ms`,
      );
    }
    throw new IoError(
      `stat ${path}: command exited ${r.exitCode}: ${
        text(r.stderr).trim().split("\n")[0] || "command failed"
      }`,
    );
  }

  // ---- read ----------------------------------------------------------------------------------

  /**
   * Read `max` bytes (default: to the end) from `offset`, one command per 96 KiB window. A symlink
   * is followed. Refuse `other` kinds yourself with {@link Files.stat}: `dd` on a FIFO with no
   * writer blocks until the command's timeout.
   */
  async read(path: string, options: ReadOptions = {}): Promise<Uint8Array> {
    const offset = count("offset", options.offset, 0);
    const max = count("max", options.max, Infinity);
    const caps = await this.capabilities();
    if (!caps.readWindow) {
      throw new IoError(
        `read ${path}: this target's dd or base64 does not support iflag=skip_bytes,count_bytes / -w0, so files cannot be read`,
      );
    }
    let out: Uint8Array[] = [];
    let got = 0;
    for (;;) {
      const want = Math.min(max - got, READ_CHUNK);
      const r = await this.exec(
        "sh",
        sh(READ_SCRIPT, [path, String(offset + got), String(want)]),
      );
      if (r.exitCode !== 0) {
        throw classifyFailure(`read ${path}`, text(r.stderr));
      }
      const chunk = fromBase64(text(r.stdout).trim());
      if (!chunk) {
        throw new IoError(
          `read ${path}: the command's output is not base64`,
        );
      }
      const short = chunk.length < want;
      if (out.length === 0 && (short || want === max)) return chunk;
      out.push(chunk);
      got += chunk.length;
      if (short || got >= max) return concat(out);
    }
  }

  /** {@link Files.read} the whole file as UTF-8 text. */
  async readText(path: string): Promise<string> {
    return text(await this.read(path));
  }

  // ---- write ---------------------------------------------------------------------------------

  /**
   * Replace the file's whole content, atomically: a temp file beside the file the path resolves
   * to, committed with `mv -f`. Keeps the file's mode, writes through symlinks, never leaves the
   * temp behind. The parent directory must exist.
   */
  async write(path: string, data: Uint8Array | string): Promise<void> {
    const bytes = typeof data === "string" ? utf8(data) : data;
    const suffix = await randomHex64();
    let failed: SandboxError | undefined;
    try {
      const r = await this.exec(
        "sh",
        sh(WRITE_STDIN_SCRIPT, [path, suffix, String(bytes.length)]),
        bytes,
      );
      if (r.exitCode !== 0) {
        failed = classifyFailure(`write ${path}`, text(r.stderr));
      }
    } catch (e) {
      // The compensating action for what the scripts cannot see (a transport error or a timeout
      // between chunks); then the failure is reported as it is.
      await this.exec("sh", sh(REMOVE_TEMP_SCRIPT, [path, suffix])).catch(
        () => {},
      );
      throw e;
    }
    if (failed) {
      await this.exec("sh", sh(REMOVE_TEMP_SCRIPT, [path, suffix])).catch(
        () => {},
      );
      throw failed;
    }
  }

  /**
   * Write only if the file's mtime (epoch seconds, with the fraction) is `expectedMtime`, as `stat`
   * gave it; `null` means the file must not exist. Throws `conflict` otherwise and writes nothing.
   * Two round trips and not a lock: it catches an edit between a read and a write, including one
   * in the same second, and misses one that restores the exact timestamp.
   */
  async writeIfUnchanged(
    path: string,
    data: Uint8Array | string,
    expectedMtime: number | null,
  ): Promise<void> {
    if (
      expectedMtime !== null
      && (!Number.isFinite(expectedMtime) || expectedMtime < 0)
    ) {
      throw new InvalidRequestError(
        "`expectedMtime` must be a non-negative number or null",
      );
    }
    const current = (await this.stat(path))?.mtime ?? null;
    if (current !== expectedMtime) {
      throw new ConflictError("the file changed since it was read");
    }
    await this.write(path, data);
  }

  // ---- mkdir ---------------------------------------------------------------------------------

  /**
   * Delete a file, symlink or directory, as `DELETE /v1/files` does: the path itself goes (a symlink, never its
   * target), and a directory that is not empty needs `recursive` (`ConflictError`). A path that is not there is
   * `NotFoundError`.
   */
  async delete(
    path: string,
    options: { recursive?: boolean } = {},
  ): Promise<void> {
    if (path === "") {
      throw new InvalidRequestError("`path` must not be empty");
    }
    const r = await this.transport.run(
      "sh",
      sh(DELETE_SCRIPT, [path, options.recursive === true ? "r" : ""]),
      { timeoutMs: COMMAND_TIMEOUT_MS },
    );
    if (r.exitCode === 0) return;
    if (r.exitCode === 124) {
      throw new TimeoutError(
        `delete ${path}: command exceeded its timeout of ${COMMAND_TIMEOUT_MS} ms`,
      );
    }
    const stderr = text(r.stderr);
    if (stderr.toLowerCase().includes("directory not empty")) {
      throw withAnswer(
        new ConflictError(
          `delete ${path}: directory not empty (pass recursive)`,
        ),
        409,
        JSON.stringify({ code: "directory_not_empty" }),
      );
    }
    throw classifyFailure(`delete ${path}`, stderr);
  }

  /** `mkdir -p`: idempotent. */
  async mkdir(path: string): Promise<void> {
    const r = await this.exec("mkdir", ["-p", "--", path]);
    if (r.exitCode !== 0) {
      throw classifyFailure(`create ${path}`, text(r.stderr));
    }
  }

  // ---- list ----------------------------------------------------------------------------------

  /** Entries of a directory (order unspecified). Listing a file gives none. */
  async list(path: string, options: ListOptions = {}): Promise<DirEntry[]> {
    const includeHidden = options.includeHidden ?? false;
    const limit = count("limit", options.limit, 10000);
    const caps = await this.capabilities();
    if (caps.findPrintf) {
      const r = await this.exec("find", [
        "-H",
        path,
        "-mindepth",
        "1",
        "-maxdepth",
        "1",
        "-printf",
        "%Y\\t%s\\t%f\\0",
      ]);
      if (r.exitCode !== 0 && r.stdout.length === 0) {
        throw classifyFailure(`ls ${path}`, text(r.stderr));
      }
      return parseDirEntries(text(r.stdout), limit, includeHidden);
    }
    // Busybox: type from a second pass restricted to directories.
    const base = ["-H", path, "-mindepth", "1", "-maxdepth", "1"];
    const listing = await this.exec("find", [...base, "-print0"]);
    if (listing.exitCode !== 0 && listing.stdout.length === 0) {
      throw classifyFailure(`ls ${path}`, text(listing.stderr));
    }
    const dirs = await this.exec("find", [...base, "-type", "d", "-print0"]);
    if (dirs.exitCode !== 0 && dirs.stdout.length === 0) {
      throw classifyFailure(`ls ${path}`, text(dirs.stderr));
    }
    const dirSet = new Set(
      text(dirs.stdout)
        .split("\0")
        .filter((r) => r !== ""),
    );
    const out: DirEntry[] = [];
    for (const raw of text(listing.stdout).split("\0")) {
      if (raw === "" || out.length >= limit) continue;
      const comps = raw.split("/").filter((c) => c !== "");
      const name = comps[comps.length - 1] ?? "";
      if (
        name === "" || name === ".." || (!includeHidden && name.startsWith("."))
      ) continue;
      out.push({ name, kind: dirSet.has(raw) ? "dir" : "file", size: 0 });
    }
    return out;
  }

  // ---- search --------------------------------------------------------------------------------

  /**
   * Search file contents with `rg`, GNU `grep` or busybox `grep`, whichever the sandbox has
   * ({@link Capabilities.searchEngine}); the engines differ (`.gitignore`, regex dialect), so say
   * which you used.
   */
  async search(query: SearchQuery): Promise<SearchResult> {
    if (typeof query.pattern !== "string" || typeof query.root !== "string") {
      throw new InvalidRequestError("`pattern` and `root` must be strings");
    }
    count("limit", query.limit, 100);
    count("before", query.before, 0);
    count("after", query.after, 0);
    const q = withDefaults(query);
    const caps = await this.capabilities();
    const engine = caps.searchEngine;
    const program = engine === "rg" ? "rg" : "grep";
    // `rg` is given only a restricting glob (an excluding one would prune directories), so a bad
    // excluding glob is rejected here and the exclusion applied to the hits below.
    const excluded = engine === "rg" && q.glob !== undefined && q.globExclude
      ? compileGlob(q.glob, false)
      : null;
    // Whose per-path errors are not worth a note: `rg` and busybox `grep` open the files an
    // excluding glob skips (it is applied to their hits).
    const skippedErrors = excluded
      ?? (engine === "busybox-grep" && q.glob !== undefined && q.globExclude
        ? compileGlob(q.glob, q.ignoreCase)
        : null);
    const args = engine === "rg"
      ? rgArgs(q, await this.rootInGitRepo(q.root))
      : grepArgs(q, engine === "grep");
    const r = await this.exec(program, args);

    const stdout = text(r.stdout);
    let stderr = text(r.stderr);
    let exitCode = r.exitCode;
    if (skippedErrors && stderr !== "") {
      const kept = await this.dropExcludedErrors(
        stderr,
        (p) => skippedErrors.test(p),
        q.root,
      );
      // Every complaint was about an excluded file: the run was a success.
      if (kept === "" && exitCode === 2) exitCode = 0;
      stderr = kept;
    }
    let skipped: string | null = null;
    if (exitCode !== 0 && exitCode !== 1) {
      if (exitCode === 124) {
        throw new TimeoutError(
          `${program} timed out after ${COMMAND_TIMEOUT_MS / 1000}s`,
        );
      }
      const f = classifySearchFailure(stderr, q.root);
      if (f.kind === "bad_regex") {
        const detail = stderr.trim();
        throw new InvalidQueryError(
          `bad regex: ${
            detail === "" ? `${program} rejected the pattern` : detail
          }`,
        );
      }
      if (f.kind === "missing_root") {
        throw f.line.includes("Not a directory")
          ? new NotADirectoryError(f.line)
          : new NotFoundError(f.line);
      }
      skipped = f.note;
    }

    const longs: LongLine[] = [];
    let hits = engine === "busybox-grep"
      ? parseColonRecords(stdout, q)
      : parseRecords(stdout, engine === "rg" ? true : "gnu", longs);
    if (longs.length > 0) {
      const second = await this.exec(
        "grep",
        ["-o", ...grepArgs({ ...q, before: 0, after: 0 }, true)],
      );
      if (second.exitCode >= 0 && second.exitCode <= 2) {
        windowLongLines(hits, longs, text(second.stdout));
      }
    }
    hits = hits.filter((h) => !isUnderGitDir(q.root, h.path));
    // Files only: the glob never decides whether a directory is descended. A root that is itself a
    // file is searched whatever the glob says.
    if (excluded) {
      hits = hits.filter((h) => h.path === q.root || !excluded.test(h.path));
    }
    const done = finalize(hits, q.limit);
    const first = stderr.trim().split("\n")[0] ?? "";
    let note = skipped ?? (first === "" ? null : first);
    if (
      note === null && engine === "grep" && q.glob !== undefined
    ) note = await this.unsearchableDirsNote(q.root);
    return { hits: done.hits, truncated: done.truncated, note };
  }

  /**
   * The note GNU `grep` does not give: a directory that can be listed but not entered. `grep`
   * cannot stat what is inside one and judges it by name alone, as a file, so with `--include` (or
   * `--exclude`) it skips the entry in silence. `find ! -executable` lists such directories (the
   * unreadable ones `grep` reports itself, so this is asked only when it said nothing and the search
   * had a glob). A `find` without `-executable`, or a transport error, gives no note.
   */
  private async unsearchableDirsNote(root: string): Promise<string | null> {
    let out: string;
    try {
      const r = await this.exec("find", [
        "-H",
        root,
        "-type",
        "d",
        "!",
        "-executable",
        "-print0",
      ]);
      out = text(r.stdout);
    } catch {
      return null;
    }
    const dirs = out.split("\0").filter((d) =>
      d !== "" && !isUnderGitDir(root, d)
    );
    return dirs.length === 0
      ? null
      : `${dirs.length} path(s) could not be searched; first: grep: ${
        dirs[0]
      }: Permission denied`;
  }

  /**
   * `stderr` without the per-path errors about files an excluding glob skips. The glob never
   * excludes a directory, though, and an unreadable directory named like it still hides files the
   * caller wanted, so the matching paths are asked about in one more command and the errors about
   * directories stay. A failed command keeps every error. Only when something matched.
   */
  private async dropExcludedErrors(
    stderr: string,
    excluded: (path: string) => boolean,
    root: string,
  ): Promise<string> {
    const records = excludedErrorRecords(stderr, excluded, root);
    if (records === null) return stderr;
    const matching = records.flatMap((r) => r.path === null ? [] : [r.path]);
    if (matching.length === 0) return stderr;
    let dirs: Set<string> | null = null;
    try {
      const r = await this.exec("sh", sh(DIRS_SCRIPT, matching));
      dirs = new Set(text(r.stdout).split("\0").filter((d) => d !== ""));
    } catch {
      dirs = null;
    }
    return records
      .filter((r) => r.path === null || dirs === null || dirs.has(r.path))
      .map((r) => r.record)
      .join("\n");
  }

  /** Whether `root` or an ancestor holds a `.git`, asked in the sandbox and cached per root. */
  private async rootInGitRepo(root: string): Promise<boolean> {
    const known = this.gitRoots.get(root);
    if (known !== undefined) return known;
    let inside = false;
    try {
      inside = (await this.exec("sh", sh(GIT_SCRIPT, [root]))).exitCode === 0;
    } catch {
      return false; // a failed probe counts as "not inside"; not cached
    }
    this.gitRoots.set(root, inside);
    return inside;
  }
}

/** Parse the first line of the stat script: `W<TAB>T<TAB>SIZE<TAB>MTIME` (`MTIME` is `SECS.FRAC`). */
export function parseStat(stdout: string): Stat | null {
  const line = stdout.split("\n")[0] ?? "";
  const parts = line.split("\t");
  if (parts.length < 3) return null;
  const size = parts[2]!.trim();
  if (!/^\d+$/.test(size)) return null;
  const raw = (parts[3] ?? "").trim();
  const mtime = /^\d+(\.\d+)?$/.test(raw) ? Number(raw) : 0;
  return {
    writable: parts[0] === "w",
    kind: parts[1] === "f" ? "file" : parts[1] === "d" ? "dir" : "other",
    size: Number(size),
    mtime,
  };
}

/** Parse NUL-terminated `TYPE<TAB>SIZE<TAB>NAME` records of `find -printf '%Y\t%s\t%f\0'`. */
export function parseDirEntries(
  stdout: string,
  limit: number,
  includeHidden: boolean,
): DirEntry[] {
  const out: DirEntry[] = [];
  for (const record of stdout.split("\0")) {
    if (out.length >= limit) break;
    if (record === "") continue;
    const a = record.indexOf("\t");
    if (a < 0) continue;
    const b = record.indexOf("\t", a + 1);
    if (b < 0) continue;
    const type = record.slice(0, a);
    const size = record.slice(a + 1, b);
    const name = record.slice(b + 1);
    if (!includeHidden && name.startsWith(".")) continue;
    if (type === "N" || type === "?") continue;
    const n = /^\d+$/.test(size.trim()) ? Number(size.trim()) : 0;
    out.push({
      name,
      kind: type === "f" ? "file" : type === "d" ? "dir" : "other",
      size: n,
    });
  }
  return out;
}
