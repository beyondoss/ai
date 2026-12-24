/**
 * The conformance driver's file ops. The driver contract (DRIVER.md, FILES-OVER-EXEC 5) is the one every client
 * shares; `Files` talks to execd's `/v1` routes and differs from it on purpose. Only this adapter bridges the
 * two, and every difference it hides is listed here:
 *
 * 1. `write` makes missing parents; the contract refuses a missing one.
 * 2. `stat` and `read` say `permission_denied` for a path that cannot be looked up; the contract says it is not
 *    there.
 * 3. `read` refuses a device; the contract reads it (`/dev/null` is empty).
 * 4. `list` of a file is `not_a_directory` and of a broken link `not_found`; the contract lists nothing.
 * 5. `list` gives a link its target's size; the contract gives the link's own.
 * 6. `list` has one way of listing; where `find` has no `-printf` (probed, or `find_printf: false` forced),
 *    the contract's is coarser: no sizes, a link is a `file`, and broken links are listed.
 * 7. `write_if_unchanged` guards by mtime; `Files.write` guards by ETag.
 * 8. `write` refuses a device as `invalid_request`; the contract fails to make its temp beside it, which is
 *    `permission_denied`.
 * 9. A `list` cut by its limit keeps the first names in byte order; the contract keeps whichever the directory
 *    gives first.
 * 10. A chain of links too long to follow is `invalid_request` to `write`; the contract says `io`.
 * 11. `upload` and `download` take a path relative to execd's root; the contract refuses one.
 * 12. `upload` onto a file is `archive_conflict`; the contract says `not_a_directory`.
 * 13. `download` of a tree holding an unreadable file ends as a cut transfer (`protocol`); the contract says
 *    `permission_denied`.
 * 14. `search` is not offered, so its cells are not in the matrix: `Files.search` is execd's one engine, and the
 *    contract's cells need the sandbox's own (grep dialects and ignore rules, `rg`'s CRLF handling).
 * 15. `write` or `upload` to a read-only file system is `permission_denied` (the message says why); the contract says `io`.
 */
import type { Transfer } from "./bulk.js";
import { utf8 } from "./bytes.js";
import {
  ArchiveConflictError,
  ConflictError,
  InvalidRequestError,
  IoError,
  NotADirectoryError,
  NotFoundError,
  PermissionDeniedError,
  SandboxError,
} from "./errors.js";
import type { Stat } from "./files.js";
import type { Sandbox } from "./sandbox.js";

/** The contract's search engines. The adapter only reports one: it offers no `search` (difference 14). */
type SearchEngine = "rg" | "grep" | "busybox-grep";

/** Probe results to force (`CONFORMANCE_CAPS`), so one sandbox can walk every rung. */
export interface Caps {
  findPrintf?: boolean | undefined;
  searchEngine?: SearchEngine | undefined;
}

export function capsFromEnv(raw: string | undefined): Caps {
  if (!raw) return {};
  const v: unknown = JSON.parse(raw);
  if (typeof v !== "object" || v === null) return {};
  const e = "search_engine" in v ? v.search_engine : undefined;
  const findPrintf = "find_printf" in v ? v.find_printf : undefined;
  return {
    ...(typeof findPrintf === "boolean" ? { findPrintf } : {}),
    ...(e === "rg" || e === "grep" || e === "busybox-grep"
      ? { searchEngine: e }
      : {}),
  };
}

const PROBE = [
  "rg --version >/dev/null 2>&1 && echo rg",
  "grep -rnZ -e __cap_probe__ -- /dev/null >/dev/null 2>&1; [ $? -le 1 ] && echo grep_null",
  "[ \"$(find /dev/null -maxdepth 0 -printf %y 2>/dev/null)\" = c ] && echo find_printf",
  "[ \"$(printf abc | dd iflag=skip_bytes,count_bytes skip=1 count=1 status=none 2>/dev/null | base64 -w0 2>/dev/null)\" = Yg== ] && echo read_window",
  "true",
].join("\n");

/** Follows the links of `$1` as a write does, then says whether the directory it lands in is there. */
const PARENT = [
  "t=$1; n=0",
  "while [ -L \"$t\" ] && [ $n -lt 40 ]; do",
  "  l=$(readlink \"$t\") || exit 1",
  "  case $l in /*) t=$l ;; *) t=${t%/*}/$l ;; esac",
  "  n=$((n + 1))",
  "done",
  "[ -L \"$t\" ] && exit 3",
  "d=${t%/*}",
  "[ -e \"${d:-/}\" ] && exit 0",
  "case $(LC_ALL=C ls -d \"$d\" 2>&1) in *\"No such file or directory\"*) exit 4 ;; esac",
].join("\n");

async function run(sb: Sandbox, script: string, path: string) {
  return sb.transport.run("sh", ["-c", script, "sh", path], {
    timeoutMs: 10_000,
  });
}

const probes = new WeakMap<Sandbox, boolean>();

/** `find_printf`, forced or probed once: the listing's shape follows it (difference 6). */
async function hasFindPrintf(sb: Sandbox, caps: Caps): Promise<boolean> {
  if (caps.findPrintf !== undefined) return caps.findPrintf;
  const known = probes.get(sb);
  if (known !== undefined) return known;
  const { find_printf } = await capabilities(sb, caps);
  probes.set(sb, find_printf);
  return find_printf;
}

export async function capabilities(sb: Sandbox, caps: Caps) {
  const r = await sb.transport.run("sh", ["-c", PROBE], { timeoutMs: 10_000 });
  if (r.exitCode !== 0) throw new IoError("environment probe failed");
  const found = new Set(new TextDecoder().decode(r.stdout).split("\n"));
  return {
    search_engine: caps.searchEngine
      ?? (found.has("rg")
        ? "rg"
        : found.has("grep_null")
        ? "grep"
        : "busybox-grep"),
    find_printf: caps.findPrintf ?? found.has("find_printf"),
    read_window: found.has("read_window"),
  };
}

/** Difference 2: what cannot be looked up is not there. */
async function lookup(sb: Sandbox, path: string): Promise<Stat | null> {
  try {
    return await sb.files.stat(path);
  } catch (e) {
    // A loop of links is a broken link too.
    if (
      e instanceof PermissionDeniedError
      || (e instanceof InvalidRequestError
        && e.detail.includes("symbolic links"))
    ) return null;
    throw e;
  }
}

/** Epoch seconds with the fraction, from `stat`'s RFC 3339. */
function seconds(rfc3339: string): number {
  const fraction = /\.(\d+)/.exec(rfc3339)?.[1] ?? "0";
  const whole = Date.parse(rfc3339.replace(/\.\d+/, "")) / 1000;
  return Number(`${whole}.${fraction}`);
}

export async function stat(sb: Sandbox, path: string) {
  const s = await lookup(sb, path);
  return s === null ? { exists: false } : {
    exists: true,
    kind: s.kind === "directory" ? "dir" : s.kind,
    size: s.size,
    mtime: seconds(s.mtime),
    writable: s.writable,
  };
}

export async function read(
  sb: Sandbox,
  path: string,
  options: { offset?: number; max?: number },
): Promise<Uint8Array> {
  try {
    return await sb.files.read(path, options);
  } catch (e) {
    if (!(e instanceof SandboxError)) throw e;
    const s = await lookup(sb, path);
    if (e instanceof PermissionDeniedError && s === null) {
      throw new NotFoundError(e.detail); // difference 2
    }
    if (e instanceof InvalidRequestError && s?.kind === "other") {
      return new Uint8Array(); // difference 3
    }
    throw e;
  }
}

function onReadOnlyDisk(e: unknown): e is PermissionDeniedError {
  return e instanceof PermissionDeniedError
    && e.detail.includes("read-only file system");
}

/** Differences 1, 8, 10 and 15. */
export async function write(
  sb: Sandbox,
  path: string,
  data: Uint8Array,
): Promise<void> {
  const { exitCode } = await run(sb, PARENT, path);
  if (exitCode === 3) {
    throw new IoError(`write ${path}: too many levels of symbolic links`);
  }
  if (exitCode === 4) {
    const parent = path.slice(0, path.lastIndexOf("/")) || "/";
    throw new NotFoundError(
      `write ${path}: parent directory ${parent} does not exist: No such file or directory (os error 2)`,
    );
  }
  try {
    await sb.files.write(path, data);
  } catch (e) {
    if (onReadOnlyDisk(e)) throw new IoError(e.detail);
    if (!(e instanceof InvalidRequestError)) throw e;
    if (e.detail.includes("not a regular")) {
      throw new PermissionDeniedError(e.detail);
    }
    if (e.detail.includes("symbolic links")) throw new IoError(e.detail);
    throw e;
  }
}

function absolute(path: string): void {
  if (!path.startsWith("/")) {
    throw new InvalidRequestError(`\`path\` must be absolute, not ${path}`);
  }
}

/** Differences 11, 12 and 15. */
export async function upload(
  sb: Sandbox,
  sources: string | string[],
  path: string,
): Promise<Transfer> {
  absolute(path);
  try {
    return await sb.upload(sources, path);
  } catch (e) {
    if (onReadOnlyDisk(e)) throw new IoError(e.detail);
    if (
      e instanceof ArchiveConflictError
      && (await lookup(sb, path))?.kind === "file"
    ) throw new NotADirectoryError(e.detail);
    throw e;
  }
}

const UNREADABLE =
  "find \"$1\" -type f -exec sh -c 'for f; do [ -r \"$f\" ] || exit 9; done' sh {} +";

/** Differences 11 and 13. */
export async function download(
  sb: Sandbox,
  path: string,
  local: string,
): Promise<Transfer> {
  absolute(path);
  try {
    return await sb.download(path, local);
  } catch (e) {
    if (
      e instanceof SandboxError && e.kind === "protocol"
      && (await run(sb, UNREADABLE, path)).exitCode !== 0
    ) throw new PermissionDeniedError(e.detail);
    throw e;
  }
}

/** Difference 7. */
export async function writeIfUnchanged(
  sb: Sandbox,
  path: string,
  data: Uint8Array,
  expected: number | null,
): Promise<void> {
  if (expected !== null && (!Number.isFinite(expected) || expected < 0)) {
    throw new InvalidRequestError(
      "`expected_mtime` must be a non-negative number or null",
    );
  }
  const s = await lookup(sb, path);
  if ((s === null ? null : seconds(s.mtime)) !== expected) {
    throw new ConflictError("the file changed since it was read");
  }
  await write(sb, path, data);
}

interface Entry {
  name: string;
  kind: "file" | "dir" | "other";
  size: number;
}

const BROKEN =
  "find -H \"$1\" -mindepth 1 -maxdepth 1 -type l ! -exec test -e {} \\; -print0";

const NAMES = "find -H \"$1\" -mindepth 1 -maxdepth 1 -print0";

async function entriesOf(
  sb: Sandbox,
  path: string,
  findPrintf: boolean,
): Promise<Entry[]> {
  let listed;
  try {
    listed = (await sb.files.list(path, { limit: 10_000 })).entries;
  } catch (e) {
    // Difference 4.
    if (e instanceof NotADirectoryError && (await lookup(sb, path)) !== null) {
      return [];
    }
    if (
      e instanceof NotFoundError
      && (await run(sb, "[ -L \"$1\" ]", path)).exitCode === 0
    ) return [];
    throw e;
  }
  const entries = listed.map((e): Entry => {
    if (!findPrintf) { // difference 6
      const dir = e.kind === "directory" && e.symlink === undefined;
      return { name: e.path, kind: dir ? "dir" : "file", size: 0 };
    }
    return {
      name: e.path,
      kind: e.kind === "directory" ? "dir" : e.kind,
      // Difference 5.
      size: e.symlink === undefined ? e.size : utf8(e.symlink).length,
    };
  });
  if (!findPrintf) {
    const r = await run(sb, BROKEN, path);
    for (const p of new TextDecoder().decode(r.stdout).split("\0")) {
      if (p === "") continue;
      entries.push({
        name: p.slice(p.lastIndexOf("/") + 1),
        kind: "file",
        size: 0,
      });
    }
  }
  return entries;
}

export async function list(
  sb: Sandbox,
  caps: Caps,
  path: string,
  includeHidden: boolean,
  limit: number,
): Promise<{ entries: Entry[] }> {
  const all = await entriesOf(sb, path, await hasFindPrintf(sb, caps));
  const kept = all.filter((e) => includeHidden || !e.name.startsWith("."));
  if (kept.length <= limit) return { entries: kept };
  // Difference 9.
  const r = await run(sb, NAMES, path);
  const order = new Map(
    new TextDecoder().decode(r.stdout).split("\0").map((
      p,
      i,
    ) => [p.slice(p.lastIndexOf("/") + 1), i]),
  );
  kept.sort((a, b) => (order.get(a.name) ?? 0) - (order.get(b.name) ?? 0));
  return { entries: kept.slice(0, limit) };
}
