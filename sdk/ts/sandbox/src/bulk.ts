/**
 * Bulk copy: `upload` and `download` of whole trees as a tar stream over `/v1/files/archive`.
 *
 * Layer 2 like {@link Files}: built only on {@link Transport}. The archive is written and read by
 * this package (`tar.ts`), so the client's machine needs no `tar`. The local side of a download is
 * untrusted input and is extracted by rules that never write through a link.
 */
import * as fs from "node:fs";
import * as fsp from "node:fs/promises";
import { basename } from "node:path";
import { text } from "./bytes.js";
import {
  errorFor,
  InvalidRequestError,
  IoError,
  IsDirectoryError,
  NotADirectoryError,
  SandboxError,
} from "./errors.js";
import type { ErrorKind } from "./errors.js";
import { fileRoutes } from "./files.js";
import {
  archiveError,
  END_BLOCKS,
  padLen,
  T_CONTIG,
  T_DIR,
  T_FILE,
  T_HARD,
  T_SYMLINK,
  TarParser,
  writeHeader,
} from "./tar.js";
import type { TarEntry, TarSink } from "./tar.js";
import type { Transport } from "./transport.js";

/** The pieces an upload's tar is sent in. */
const CHUNK_BYTES = 1024 * 1024;

/** A link a download did not make: its target is absolute or leads out of the folder. */
export interface SkippedLink {
  /** Where it would have been, relative to the folder. */
  path: string;
  /** What it points at, as the archive says it. */
  target: string;
}

/**
 * What a copy moved: files, directories (not the root), links, and bytes of file content. A download also says which
 * links it left out: `skippedLinks` lists the first 1,000 and `skippedLinkCount` counts them all. `links` does not
 * count them.
 */
export interface Transfer {
  files: number;
  dirs: number;
  links: number;
  bytes: number;
  skippedLinks: SkippedLink[];
  skippedLinkCount: number;
}

const nothing = (): Transfer => ({
  files: 0,
  dirs: 0,
  links: 0,
  bytes: 0,
  skippedLinks: [],
  skippedLinkCount: 0,
});

/** The skipped links a download lists, and the ones it remembers so that a hard link to one is skipped too. */
const SKIPPED_LISTED = 1000;
const SKIPPED_REMEMBERED = 10_000;
/** The bytes of a skipped link's path or target that are kept: Linux makes nothing longer. */
const PATH_MAX = 4096;

/** A local filesystem failure in the spec's vocabulary, from the OS error code. */
export function localError(path: string, e: unknown): SandboxError {
  if (e instanceof SandboxError) return e;
  const err = e as NodeJS.ErrnoException;
  const msg = err instanceof Error ? err.message : String(e);
  let kind: ErrorKind = "io";
  switch (err?.code) {
    case "ENOENT":
      kind = "not_found";
      break;
    case "EACCES":
    case "EPERM":
      kind = "permission_denied";
      break;
    case "ENOTDIR":
      kind = "not_a_directory";
      break;
    case "EISDIR":
      kind = "is_directory";
      break;
  }
  return errorFor(kind, `${path}: ${msg}`, { cause: e });
}

// ---- upload -----------------------------------------------------------------------------------

const strict = new TextDecoder("utf-8", { fatal: true });

function validUtf8(b: Uint8Array): boolean {
  try {
    strict.decode(b);
    return true;
  } catch {
    return false;
  }
}

const SLASH = Buffer.from("/");

/**
 * The archive of `sources`, in chunks of `chunk` bytes (the last one may be shorter).
 * An async generator: the tree is read as the consumer asks for chunks, so a call holds a chunk or
 * two and not the archive.
 */
async function* build(
  sources: string | string[],
  chunk: number,
  counts: Transfer,
): AsyncGenerator<Uint8Array, void, void> {
  let buf = Buffer.allocUnsafe(chunk);
  let pos = 0;

  async function* put(bytes: Uint8Array): AsyncGenerator<Uint8Array> {
    let o = 0;
    while (o < bytes.length) {
      const n = Math.min(chunk - pos, bytes.length - o);
      buf.set(bytes.subarray(o, o + n), pos);
      pos += n;
      o += n;
      if (pos === chunk) {
        yield buf;
        buf = Buffer.allocUnsafe(chunk);
        pos = 0;
      }
    }
  }

  async function* add(name: Buffer, path: Buffer): AsyncGenerator<Uint8Array> {
    const shown = path.toString();
    if (!validUtf8(name)) {
      throw new InvalidRequestError(`${shown}: the name is not valid UTF-8`);
    }
    let st: fs.Stats;
    try {
      st = await fsp.lstat(path);
    } catch (e) {
      throw localError(shown, e);
    }
    const e: TarEntry = {
      name,
      kind: T_FILE,
      mode: st.mode & 0o777,
      size: 0,
      mtime: Math.max(0, Math.floor(st.mtimeMs / 1000)),
      link: new Uint8Array(),
    };
    if (st.isDirectory()) {
      e.kind = T_DIR;
      yield* put(writeHeader(e));
      counts.dirs++;
      let names: Buffer[];
      try {
        names = await fsp.readdir(path, { encoding: "buffer" });
      } catch (err) {
        throw localError(shown, err);
      }
      names.sort(Buffer.compare);
      for (const n of names) {
        const child = name.length === 0 ? n : Buffer.concat([name, SLASH, n]);
        yield* add(child, Buffer.concat([path, SLASH, n]));
      }
    } else if (st.isSymbolicLink()) {
      e.kind = T_SYMLINK;
      e.mode = 0o777;
      try {
        e.link = await fsp.readlink(path, { encoding: "buffer" });
      } catch (err) {
        throw localError(shown, err);
      }
      yield* put(writeHeader(e));
      counts.links++;
    } else if (st.isFile()) {
      e.size = st.size;
      yield* put(writeHeader(e));
      let fh: fsp.FileHandle;
      try {
        fh = await fsp.open(path, "r");
      } catch (err) {
        throw localError(shown, err);
      }
      try {
        let left = e.size;
        while (left > 0) {
          const want = Math.min(left, 64 * 1024, chunk - pos);
          let got: number;
          try {
            got = (await fh.read(buf, pos, want, null)).bytesRead;
          } catch (err) {
            throw localError(shown, err);
          }
          if (got === 0) {
            throw new IoError(`${shown}: changed while being archived`);
          }
          pos += got;
          left -= got;
          counts.bytes += got;
          if (pos === chunk) {
            yield buf;
            buf = Buffer.allocUnsafe(chunk);
            pos = 0;
          }
        }
      } finally {
        await fh.close();
      }
      yield* put(new Uint8Array(padLen(e.size)));
      counts.files++;
    } else {
      const what = st.isFIFO()
        ? "a FIFO"
        : st.isSocket()
        ? "a socket"
        : "a device";
      throw new InvalidRequestError(`${shown}: ${what} cannot be uploaded`);
    }
  }

  if (typeof sources === "string") {
    let st: fs.Stats;
    try {
      st = await fsp.stat(sources);
    } catch (e) {
      throw localError(sources, e);
    }
    if (!st.isDirectory()) {
      throw new NotADirectoryError(
        `${sources}: Not a directory (os error 20)`,
      );
    }
    let names: Buffer[];
    try {
      names = await fsp.readdir(Buffer.from(sources), { encoding: "buffer" });
    } catch (e) {
      throw localError(sources, e);
    }
    names.sort(Buffer.compare);
    for (const n of names) {
      yield* add(n, Buffer.concat([Buffer.from(sources), SLASH, n]));
    }
  } else {
    for (const p of sources) {
      const base = basename(p);
      if (base === "" || base === "/") {
        throw new InvalidRequestError(`${p}: no base name`);
      }
      yield* add(Buffer.from(base), Buffer.from(p));
    }
  }
  yield* put(END_BLOCKS);
  if (pos > 0) yield buf.subarray(0, pos);
}

/**
 * Upload `sources` into the sandbox directory `remoteDir` (created if missing), overwriting what has the same
 * name and keeping the rest: all of it, or nothing. `sources` is a local directory (its contents land directly
 * in `remoteDir`) or a list of paths (each lands under its base name). A file where a directory is, or the
 * reverse, is `ArchiveConflictError`.
 */
export async function upload(
  transport: Pick<Transport, "files">,
  sources: string | string[],
  remoteDir: string,
): Promise<Transfer> {
  let counts = nothing();
  await fileRoutes(transport).uploadArchive(remoteDir, () => {
    counts = nothing();
    return build(sources, CHUNK_BYTES, counts);
  });
  return counts;
}

// ---- extraction -------------------------------------------------------------------------------

/** A name for a message: control characters escaped as a debug print would, and bytes that are not UTF-8 as `\\xNN`. */
function shown(name: Uint8Array): string {
  if (!validUtf8(name)) {
    return Array.from(
      name,
      (b) =>
        b >= 0x20 && b < 0x7f && b !== 0x5c
          ? String.fromCharCode(b)
          : `\\x${b.toString(16).padStart(2, "0")}`,
    ).join("");
  }
  return text(name).replace(/[\u0000-\u001f\u007f\\"]/g, (c) => {
    switch (c) {
      case "\n":
        return "\\n";
      case "\t":
        return "\\t";
      case "\r":
        return "\\r";
      case "\\":
        return "\\\\";
      case "\"":
        return "\\\"";
      default:
        return `\\u{${c.charCodeAt(0).toString(16)}}`;
    }
  });
}

function unsafeMember(name: Uint8Array, why: string): SandboxError {
  return archiveError(`unsafe archive member ${shown(name)}: ${why}`);
}

/**
 * A name or link target read the way rule 1 reads it: the components below the root, as the bytes they are (a Linux
 * name need not be UTF-8, and `/` and `.` are the same bytes in any of them).
 */
function components(
  name: Uint8Array,
  windows: boolean,
): Uint8Array[] | string {
  if (name.includes(0)) return "it has a NUL";
  if (name[0] === 0x2f) return "it is absolute";
  const out = split(name);
  if (out.some(isParent)) return "it has a \"..\" component";
  return windows && out.some(notWindowsName)
    ? "Windows has no such name"
    : out;
}

/**
 * What Windows takes for something other than a file of that name: `\` is a separator, `:` a drive or a stream, a
 * trailing dot or space is dropped, and a device's name is the device.
 */
const NOT_WINDOWS_NAME =
  /[\x00-\x1f<>:"|?*\\]|[. ]$|^(con|prn|aux|nul|conin\$|conout\$|(com|lpt)[0-9]) *(\.|$)/i;

const notWindowsName = (c: Uint8Array): boolean =>
  !isParent(c) && NOT_WINDOWS_NAME.test(Buffer.from(c).toString("latin1"));

const isParent = (c: Uint8Array): boolean =>
  c.length === 2 && c[0] === 0x2e && c[1] === 0x2e;

/** The components of a path, without the empty ones and `.`. */
function split(path: Uint8Array): Uint8Array[] {
  const out: Uint8Array[] = [];
  let start = 0;
  for (let i = 0; i <= path.length; i++) {
    if (i < path.length && path[i] !== 0x2f) continue;
    const c = path.subarray(start, i);
    start = i + 1;
    if (c.length > 0 && !(c.length === 1 && c[0] === 0x2e)) out.push(c);
  }
  return out;
}

/** Whether `path` is a directory itself, not a link to one. */
function isRealDirectory(path: Buffer): boolean {
  try {
    return fs.lstatSync(path).isDirectory();
  } catch {
    return false;
  }
}

/** `dir` and the components below it, as a path of bytes. */
function below(dir: Buffer, comps: Uint8Array[]): Buffer {
  const parts: Uint8Array[] = [dir];
  for (const c of comps) parts.push(SLASH, c);
  return Buffer.concat(parts);
}

/** A set key that keeps every byte of the name apart. */
const keyOf = (comps: Uint8Array[]): string =>
  comps.map((c) => Buffer.from(c).toString("latin1")).join("/");

interface Open {
  fd: number;
  path: Buffer;
  mode: number;
  mtime: number;
}

/** Extracts an untrusted archive under a directory by the rules of section 5.8. */
export class Extractor implements TarSink {
  readonly counts = nothing();
  private current: Open | undefined;
  private dirs: Array<
    { depth: number; path: Buffer; mode: number; mtime: number }
  > = [];
  private files = new Set<string>();
  private skipped = new Set<string>();

  private readonly root: string;
  private readonly windows: boolean;

  constructor(root: string, windows = process.platform === "win32") {
    this.root = root;
    this.windows = windows;
  }

  /** Make every directory above the last of `comps` a real directory; the member's path. */
  private parents(name: Uint8Array, comps: Uint8Array[]): Buffer {
    let p: Buffer = Buffer.from(this.root);
    for (const c of comps.slice(0, -1)) {
      p = below(p, [c]);
      let st: fs.Stats | undefined;
      try {
        st = fs.lstatSync(p);
      } catch (e) {
        if ((e as NodeJS.ErrnoException).code !== "ENOENT") {
          throw localError(shown(p), e);
        }
      }
      if (st === undefined) {
        try {
          fs.mkdirSync(p, { mode: 0o755 });
          fs.chmodSync(p, 0o755);
        } catch (e) {
          throw localError(shown(p), e);
        }
      } else if (!st.isDirectory()) {
        throw unsafeMember(
          name,
          "a parent is not a directory (a link or a file)",
        );
      }
    }
    return below(p, [comps[comps.length - 1]!]);
  }

  /** Remove a non-directory in the way of a member; true when a directory is there. */
  private clear(path: Buffer): boolean {
    let st: fs.Stats;
    try {
      st = fs.lstatSync(path);
    } catch (e) {
      if ((e as NodeJS.ErrnoException).code === "ENOENT") return false;
      throw localError(shown(path), e);
    }
    if (st.isDirectory()) return true;
    try {
      fs.unlinkSync(path);
    } catch (e) {
      throw localError(shown(path), e);
    }
    return false;
  }

  /**
   * Why a link leads out of the root, read from where it stands (`at`); `false` when it stays inside. A `..` is
   * followed only out of a directory that is there as itself: such a directory is never replaced, while any other name
   * may be, or become, a link whose own target is what `..` would then leave. Every link written passes this, so going
   * through one stays inside.
   */
  private leadsOut(target: Uint8Array, at: Uint8Array[]): boolean {
    if (target[0] === 0x2f) return true;
    const comps = split(target);
    if (this.windows && comps.some(notWindowsName)) return true;
    const here = [...at];
    for (const c of comps) {
      if (!isParent(c)) {
        here.push(c);
      } else if (
        here.length > 0
        && isRealDirectory(below(Buffer.from(this.root), here))
      ) {
        here.pop();
      } else {
        return true;
      }
    }
    return false;
  }

  /** Report a link that is not made. Whatever stands where it would have been is left as it is. */
  private skip(comps: Uint8Array[], target: Uint8Array): void {
    const cut = (b: Uint8Array) => text(b.subarray(0, PATH_MAX));
    if (this.skipped.size < SKIPPED_REMEMBERED) this.skipped.add(keyOf(comps));
    if (this.counts.skippedLinks.length < SKIPPED_LISTED) {
      this.counts.skippedLinks.push({
        path: comps.map(cut).join("/").slice(0, PATH_MAX),
        target: cut(target),
      });
    }
    this.counts.skippedLinkCount++;
  }

  private isDirectory(path: Buffer): SandboxError {
    return new IsDirectoryError(
      `${shown(path)}: Is a directory (os error 21)`,
    );
  }

  begin(e: TarEntry): void {
    const comps = components(e.name, this.windows);
    if (typeof comps === "string") throw unsafeMember(e.name, comps);
    if (comps.length === 0) {
      // The root: sets nothing on the directory the caller chose.
      if (e.kind === T_DIR) return;
      throw unsafeMember(e.name, "it names the root");
    }
    const key = keyOf(comps);
    switch (e.kind) {
      case T_DIR: {
        const path = this.parents(e.name, comps);
        if (!this.clear(path)) {
          try {
            fs.mkdirSync(path, { mode: 0o700 });
          } catch (err) {
            throw localError(shown(path), err);
          }
        }
        this.dirs.push({
          depth: comps.length,
          path,
          mode: e.mode,
          mtime: e.mtime,
        });
        this.counts.dirs++;
        break;
      }
      case T_FILE:
      case T_CONTIG: {
        const path = this.parents(e.name, comps);
        if (this.clear(path)) throw this.isDirectory(path);
        let fd: number;
        try {
          // "wx" is O_CREAT|O_EXCL, which never follows a link at the final component.
          fd = fs.openSync(path, "wx", 0o600);
        } catch (err) {
          throw localError(shown(path), err);
        }
        this.files.add(key);
        this.counts.files++;
        this.current = { fd, path, mode: e.mode, mtime: e.mtime };
        break;
      }
      case T_SYMLINK: {
        const path = this.parents(e.name, comps);
        if (this.leadsOut(e.link, comps.slice(0, -1))) {
          this.skip(comps, e.link);
          break;
        }
        if (this.clear(path)) throw this.isDirectory(path);
        try {
          fs.symlinkSync(Buffer.from(e.link), path);
        } catch (err) {
          throw localError(shown(path), err);
        }
        this.counts.links++;
        break;
      }
      case T_HARD: {
        // A hard link names its target from the root.
        let out = this.leadsOut(e.link, []);
        let tkey = "";
        if (!out) {
          const target = components(e.link, this.windows);
          if (typeof target === "string") {
            throw unsafeMember(e.name, `its link target is unsafe: ${target}`);
          }
          tkey = keyOf(target);
          if (!this.files.has(tkey)) {
            // A link to a skipped link has nothing to name. Once too many were skipped to remember them all, so
            // does any link to what was not written.
            out = this.skipped.has(tkey)
              || this.skipped.size === SKIPPED_REMEMBERED;
            if (!out) {
              throw unsafeMember(
                e.name,
                "a hard link must name a file this archive already wrote",
              );
            }
          }
        }
        if (out) {
          this.parents(e.name, comps);
          this.skip(comps, e.link);
          break;
        }
        const path = this.parents(e.name, comps);
        if (this.clear(path)) throw this.isDirectory(path);
        const src = below(Buffer.from(this.root), split(e.link));
        let ok = false;
        try {
          ok = fs.lstatSync(src).isFile();
        } catch {
          ok = false;
        }
        if (!ok) throw unsafeMember(e.name, "its link target is not a file");
        try {
          fs.linkSync(src, path);
        } catch (err) {
          throw localError(shown(path), err);
        }
        this.files.add(key);
        this.counts.links++;
        break;
      }
      default:
        throw new IoError(
          `${shown(e.name)}: unsupported member type '${
            String.fromCharCode(e.kind)
          }'`,
        );
    }
  }

  data(bytes: Uint8Array): void {
    const cur = this.current;
    if (!cur) return;
    let o = 0;
    try {
      while (o < bytes.length) {
        o += fs.writeSync(cur.fd, bytes, o, bytes.length - o);
      }
    } catch (e) {
      throw localError(shown(cur.path), e);
    }
    this.counts.bytes += bytes.length;
  }

  end(): void {
    const cur = this.current;
    if (!cur) return;
    this.current = undefined;
    try {
      fs.fchmodSync(cur.fd, cur.mode & 0o777);
      fs.futimesSync(cur.fd, cur.mtime, cur.mtime);
    } catch (e) {
      throw localError(shown(cur.path), e);
    } finally {
      fs.closeSync(cur.fd);
    }
  }

  /** Release an open file after a failure. */
  abort(): void {
    if (this.current) {
      try {
        fs.closeSync(this.current.fd);
      } catch {
        // already closed
      }
      this.current = undefined;
    }
  }

  /** The directories' modes and mtimes, deepest first. */
  finish(): Transfer {
    this.dirs.sort((a, b) => b.depth - a.depth);
    for (const d of this.dirs) {
      try {
        fs.chmodSync(d.path, d.mode & 0o777);
        fs.utimesSync(d.path, d.mtime, d.mtime);
      } catch (e) {
        throw localError(shown(d.path), e);
      }
    }
    this.dirs = [];
    return this.counts;
  }
}

function makeDir(dir: string): void {
  try {
    fs.mkdirSync(dir, { recursive: true });
  } catch (e) {
    throw localError(dir, e);
  }
}

/**
 * Extract an archive already in memory under `localDir` (created if missing): the local half of a
 * download.
 */
export function extract(archive: Uint8Array, localDir: string): Transfer {
  makeDir(localDir);
  const parser = new TarParser();
  const ex = new Extractor(localDir);
  try {
    parser.feed(archive, ex);
    parser.finish();
    return ex.finish();
  } finally {
    ex.abort();
  }
}

// ---- download ---------------------------------------------------------------------------------

/**
 * Download `remotePath` (a directory's contents, or one file) into `localDir`, created if missing.
 * The archive is streamed through the extractor and never held whole. An archive that does not arrive
 * whole throws; what was extracted before that stays in `localDir`.
 */
export async function download(
  transport: Pick<Transport, "files">,
  remotePath: string,
  localDir: string,
): Promise<Transfer> {
  const archive = fileRoutes(transport).downloadArchive(remotePath);
  makeDir(localDir);
  const parser = new TarParser();
  const ex = new Extractor(localDir);
  try {
    // A throw leaves the loop, which drops the connection.
    for await (const chunk of archive) parser.feed(chunk, ex);
    parser.finish();
    return ex.finish();
  } finally {
    ex.abort();
  }
}
