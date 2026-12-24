/**
 * Search over {@link Transport.run}: execd's `/v1` search has no engine dialects, no note for what could not be
 * read and no window around a match on a long line, so search stays a command (FILES-OVER-EXEC 5.7).
 */
import { text } from "./bytes.js";
import {
  InvalidQueryError,
  InvalidRequestError,
  IoError,
  NotADirectoryError,
  NotFoundError,
  TimeoutError,
} from "./errors.js";
import { compileGlob } from "./glob.js";
import { DIRS_SCRIPT, GIT_SCRIPT } from "./scripts.js";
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

/** Per-command timeout of a search. */
const COMMAND_TIMEOUT_MS = 120_000;
/** Timeout of the engine probe. */
const PROBE_TIMEOUT_MS = 10_000;

/** ONE `sh -c` that says which engines there are, sent once per sandbox, on the first search. */
export const PROBE_SCRIPT = [
  "rg --version >/dev/null 2>&1 && echo rg",
  "grep -rnZ -e __cap_probe__ -- /dev/null >/dev/null 2>&1; [ $? -le 1 ] && echo grep_null",
  "true",
].join("\n");

function sh(script: string, args: string[]): string[] {
  return ["-c", script, "sh", ...args];
}

function count(name: string, v: number | undefined): void {
  if (v !== undefined && (!Number.isInteger(v) || v < 0)) {
    throw new InvalidRequestError(`\`${name}\` must be a non-negative integer`);
  }
}

export class Searcher {
  private readonly transport: Pick<Transport, "run">;
  private readonly forced: SearchEngine | undefined;
  private found: Promise<SearchEngine> | undefined;
  private readonly gitRoots = new Map<string, boolean>();

  constructor(transport: Pick<Transport, "run">, forced?: SearchEngine) {
    this.transport = transport;
    this.forced = forced;
  }

  /** The engine, probed once. A probe that failed to run is not cached: it says nothing about the sandbox. */
  engine(): Promise<SearchEngine> {
    if (this.forced !== undefined) return Promise.resolve(this.forced);
    if (!this.found) {
      const p = this.probe();
      this.found = p;
      p.catch(() => {
        if (this.found === p) this.found = undefined;
      });
    }
    return this.found;
  }

  private async probe(): Promise<SearchEngine> {
    const r = await this.transport.run("sh", ["-c", PROBE_SCRIPT], {
      timeoutMs: PROBE_TIMEOUT_MS,
    });
    if (r.exitCode === 124) {
      throw new TimeoutError(
        `environment probe timed out after ${PROBE_TIMEOUT_MS / 1000}s`,
      );
    }
    if (r.exitCode !== 0) {
      throw new IoError(
        `environment probe failed: ${
          text(r.stderr).trim() || `exit ${r.exitCode}`
        }`,
      );
    }
    const found = new Set(text(r.stdout).split("\n").map((l) => l.trim()));
    return found.has("rg")
      ? "rg"
      : found.has("grep_null")
      ? "grep"
      : "busybox-grep";
  }

  private exec(command: string, args: string[]): Promise<RunResult> {
    return this.transport.run(command, args, {
      timeoutMs: COMMAND_TIMEOUT_MS,
    });
  }

  /**
   * Search file contents with `rg`, GNU `grep` or busybox `grep`, whichever the sandbox has
   * ({@link Searcher.engine}); the engines differ (`.gitignore`, regex dialect), so say
   * which you used.
   */
  async search(query: SearchQuery): Promise<SearchResult> {
    if (typeof query.pattern !== "string" || typeof query.root !== "string") {
      throw new InvalidRequestError("`pattern` and `root` must be strings");
    }
    count("limit", query.limit);
    count("before", query.before);
    count("after", query.after);
    const q = withDefaults(query);
    const engine = await this.engine();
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
