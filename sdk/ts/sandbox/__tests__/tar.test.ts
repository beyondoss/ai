import {
  chmodSync,
  existsSync,
  lstatSync,
  mkdirSync,
  mkdtempSync,
  readdirSync,
  readFileSync,
  readlinkSync,
  rmSync,
  symlinkSync,
} from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { afterEach, describe, expect, it } from "vitest";
import { extract, Extractor } from "../src/bulk.js";
import { concat } from "../src/bytes.js";
import { SandboxError } from "../src/errors.js";
import {
  END_BLOCKS,
  padLen,
  T_DIR,
  T_FILE,
  TarParser,
  writeHeader,
} from "../src/tar.js";
import type { TarEntry, TarSink } from "../src/tar.js";

const enc = new TextEncoder();
const dirs: string[] = [];
function tmp(): string {
  const d = mkdtempSync(join(tmpdir(), "bulk-test-"));
  dirs.push(d);
  return d;
}
afterEach(() => {
  while (dirs.length) rmSync(dirs.pop()!, { recursive: true, force: true });
});

// ---- hand-built archives ----------------------------------------------------------------------

type M = [
  name: string,
  kind: string,
  data: string | Uint8Array,
  link: string,
  mode: number,
];

function rawTar(members: M[], opts: { end?: boolean; corrupt?: boolean } = {}) {
  const parts: Uint8Array[] = [];
  for (const [name, kind, data, link, mode] of members) {
    const d = typeof data === "string" ? enc.encode(data) : data;
    const h = new Uint8Array(512);
    h.set(enc.encode(name));
    h.set(enc.encode(mode.toString(8).padStart(7, "0")), 100);
    h.set(enc.encode("0000000"), 108);
    h.set(enc.encode("0000000"), 116);
    h.set(enc.encode(d.length.toString(8).padStart(11, "0")), 124);
    h.set(enc.encode((1500000000).toString(8).padStart(11, "0")), 136);
    h.fill(0x20, 148, 156);
    h[156] = kind.charCodeAt(0);
    h.set(enc.encode(link), 157);
    h.set(enc.encode("ustar"), 257);
    h[263] = 0x30;
    h[264] = 0x30;
    let sum = 0;
    for (const b of h) sum += b;
    h.set(enc.encode(sum.toString(8).padStart(6, "0")), 148);
    h[154] = 0;
    h[155] = 0x20;
    if (opts.corrupt) h[0]! ^= 1;
    parts.push(h, d, new Uint8Array(padLen(d.length)));
  }
  if (opts.end !== false) parts.push(new Uint8Array(1024));
  return Buffer.concat(parts);
}
const file = (
  name: string,
  data = "x",
  mode = 0o644,
): M => [name, "0", data, "", mode];

const dir = (name: string): M => [name, "5", "", "", 0o755];
const link = (
  name: string,
  target: string,
): M => [name, "2", "", target, 0o777];

function entries(): {
  sink: TarSink;
  seen: Array<{ e: TarEntry; data: Buffer }>;
} {
  const seen: Array<{ e: TarEntry; data: Buffer }> = [];
  return {
    seen,
    sink: {
      begin: (e) => seen.push({ e, data: Buffer.alloc(0) }),
      data: (b) => {
        const s = seen[seen.length - 1]!;
        s.data = Buffer.concat([s.data, b]);
      },
      end: () => undefined,
    },
  };
}

describe("tar", () => {
  const entry = (
    name: string,
    kind: number,
    size: number,
    link = "",
  ): TarEntry => ({
    name: enc.encode(name),
    kind,
    mode: 0o640,
    size,
    mtime: 1_700_000_000,
    link: enc.encode(link),
  });

  it("reads back what it writes at every chunk size", () => {
    const long = "d".repeat(150);
    const tgt = "t".repeat(130);
    const parts: Uint8Array[] = [];
    const add = (e: TarEntry, data = "") => {
      parts.push(
        writeHeader(e),
        enc.encode(data),
        new Uint8Array(padLen(data.length)),
      );
    };
    add(entry("a.txt", T_FILE, 5), "hello");
    add(entry("sub", T_DIR, 0));
    add(entry(`sub/${long}`, T_FILE, 3), "xyz");
    add(entry("l", 50, 0, tgt));
    add(entry("e", T_FILE, 0));
    parts.push(END_BLOCKS);
    const a = Buffer.concat(parts);
    for (const step of [1, 7, 511, 512, 513, 100_000]) {
      const p = new TarParser();
      const { sink, seen } = entries();
      for (let i = 0; i < a.length; i += step) {
        p.feed(a.subarray(i, i + step), sink);
      }
      p.finish();
      expect(seen.map((s) => Buffer.from(s.e.name).toString())).toEqual([
        "a.txt",
        "sub/",
        `sub/${long}`,
        "l",
        "e",
      ]);
      expect(seen[0]!.data.toString()).toBe("hello");
      expect(seen[2]!.data.toString()).toBe("xyz");
      expect(Buffer.from(seen[3]!.e.link).toString()).toBe(tgt);
      expect(seen[0]!.e.mode).toBe(0o640);
      expect(seen[0]!.e.mtime).toBe(1_700_000_000);
    }
  });

  it("writes base-256 sizes and reads them", () => {
    const big = 9 * 1024 ** 3;
    const h = writeHeader(entry("big", T_FILE, big));
    expect(h[124]).toBe(0x80);
    const p = new TarParser();
    const { sink, seen } = entries();
    p.feed(h, sink);
    expect(seen[0]!.e.size).toBe(big);
  });

  it("refuses a bad checksum and an archive without its end", () => {
    const { sink } = entries();
    const p = new TarParser();
    p.feed(rawTar([file("a")], { end: false }), sink);
    expect(() => p.finish()).toThrow(/end-of-archive/);
    expect(() =>
      new TarParser().feed(rawTar([file("a")], { corrupt: true }), sink)
    )
      .toThrow(/checksum/);
  });

  it("applies pax path and size, and ustar prefix", () => {
    const rec = (k: string, v: string) => {
      const body = ` ${k}=${v}\n`;
      let len = body.length + 1;
      while (String(len).length + body.length !== len) {
        len = String(len).length + body.length;
      }
      return `${len}${body}`;
    };
    const recs = rec("path", "pax/name") + rec("size", "3");
    const x = rawTar([["PaxHeader", "x", recs, "", 0]], { end: false });
    const f = rawTar([["short", "0", "abc", "", 0o600]], { end: false });
    const p = new TarParser();
    const { sink, seen } = entries();
    p.feed(Buffer.concat([x, f, new Uint8Array(1024)]), sink);
    p.finish();
    expect(Buffer.from(seen[0]!.e.name).toString()).toBe("pax/name");
    expect(seen[0]!.data.toString()).toBe("abc");

    const u = Buffer.from(rawTar([file("file.txt", "deep")]));
    u.set(enc.encode("pre/fix"), 345);
    u.fill(0x20, 148, 156);
    let sum = 0;
    for (let i = 0; i < 512; i++) sum += u[i]!;
    u.set(enc.encode(sum.toString(8).padStart(6, "0")), 148);
    u[154] = 0;
    const p2 = new TarParser();
    const s2 = entries();
    p2.feed(u, s2.sink);
    expect(Buffer.from(s2.seen[0]!.e.name).toString()).toBe("pre/fix/file.txt");
  });

  it("applies pax g defaults to later members and refuses a non-safe pax size", () => {
    const rec = (k: string, v: string) => {
      const body = ` ${k}=${v}\n`;
      let len = body.length + 1;
      while (String(len).length + body.length !== len) {
        len = String(len).length + body.length;
      }
      return `${len}${body}`;
    };
    const g = rawTar(
      [["./PaxHeaders.", "g", rec("path", "from-g"), "", 0]],
      { end: false },
    );
    const f = rawTar([["short", "0", "x", "", 0o600]], { end: false });
    const p = new TarParser();
    const { sink, seen } = entries();
    p.feed(Buffer.concat([g, f, new Uint8Array(1024)]), sink);
    p.finish();
    expect(Buffer.from(seen[0]!.e.name).toString()).toBe("from-g");

    const bad = rawTar(
      [["PaxHeader", "x", rec("size", "1e20"), "", 0]],
      { end: false },
    );
    expect(() => new TarParser().feed(bad, entries().sink)).toThrow(/pax size/);
  });
});

// ---- the extractor's rules --------------------------------------------------------------------

describe("extraction rules", () => {
  const run = (
    t: Uint8Array,
    prefill?: (local: string, outside: string) => void,
  ) => {
    const root = tmp();
    const local = join(root, "local");
    const outside = join(root, "outside");
    mkdirSync(local);
    mkdirSync(outside);
    prefill?.(local, outside);
    let err: unknown;
    let res;
    try {
      res = extract(t, local);
    } catch (e) {
      err = e;
    }
    expect(readdirSync(root).sort(), "nothing beside local and outside")
      .toEqual([
        "local",
        "outside",
      ]);
    expect(readdirSync(outside), "outside stays empty").toEqual([]);
    return { err: err as SandboxError | undefined, res, local };
  };
  const refused = (
    t: Uint8Array,
    why: RegExp,
    pre?: Parameters<typeof run>[1],
  ) => {
    const { err } = run(t, pre);
    expect(err?.kind).toBe("protocol");
    expect(err?.detail).toMatch(/^unsafe archive member /);
    expect(err?.detail).toMatch(why);
  };

  it("skips and reports a link that leads out", () => {
    const skips = (members: Parameters<typeof rawTar>[0], want: object[]) => {
      const { err, res, local } = run(rawTar(members));
      expect(err).toBeUndefined();
      expect(res?.skippedLinks).toEqual(want);
      expect(res?.skippedLinkCount).toBe(want.length);
      for (const { path } of want as Array<{ path: string }>) {
        expect(() => lstatSync(join(local, path))).toThrow(/ENOENT/);
      }
    };
    skips([link("l", "/etc/passwd")], [{ path: "l", target: "/etc/passwd" }]);
    skips([dir("d/"), link("d/l", "../../x")], [{
      path: "d/l",
      target: "../../x",
    }]);
    // `a` is the folder itself, so `a/..` is outside it though it reads as inside.
    skips([link("a", "."), link("b", "a/..")], [{ path: "b", target: "a/.." }]);
    // Not there yet, so it could still become a link.
    skips([link("b", "later/..")], [{ path: "b", target: "later/.." }]);
    skips([link("s", "/etc"), ["h", "1", "", "s", 0o644]], [
      { path: "s", target: "/etc" },
      { path: "h", target: "s" },
    ]);
  });

  it("lists a bounded number of skipped links and counts them all", () => {
    const { err, res } = run(rawTar(
      Array.from({ length: 1001 }, (_, i) => link(`l${i}`, "/x")),
    ));
    expect(err).toBeUndefined();
    expect(res?.skippedLinks).toHaveLength(1000);
    expect(res?.skippedLinkCount).toBe(1001);
    expect(res?.links).toBe(0);
  });

  it("keeps a link that stays inside", () => {
    const { err, local } = run(rawTar([
      dir("d/"),
      dir("d/e/"),
      file("d/f"),
      link("d/e/up", "../f"),
      link("d/top", ".."),
      link("d/through", "e/../f"),
      link("dangling", "d/none"),
    ]));
    expect(err).toBeUndefined();
    expect(readlinkSync(join(local, "d/e/up"))).toBe("../f");
    expect(readlinkSync(join(local, "d/through"))).toBe("e/../f");
  });

  it("refuses .. and absolute names", () => {
    refused(rawTar([file("../escape.txt")]), /\.\./);
    refused(rawTar([file("a/b/../../../escape.txt")]), /\.\./);
    refused(rawTar([file("a/..")]), /\.\./);
    refused(rawTar([["../d/", "5", "", "", 0o755]]), /\.\./);
    refused(rawTar([file("/tmp/bulk-ts-abs.txt")]), /absolute/);
    expect(existsSync("/tmp/bulk-ts-abs.txt")).toBe(false);
  });

  it("refuses a name Windows reads as something else, there", () => {
    const at = (root: string, archive: Uint8Array) => {
      const ex = new Extractor(root, true);
      new TarParser().feed(archive, ex);
      return ex.counts;
    };
    const names = [
      "..\\up",
      "C:evil",
      "a/C:\\evil",
      "f:stream",
      "a./b",
      ".. /b",
      "b ",
      "NUL",
      "com1.txt",
    ];
    for (const name of names) {
      const root = tmp();
      expect(() => at(root, rawTar([file(name)])), name).toThrow(/Windows/);
      expect(readdirSync(root), name).toEqual([]);
      const { links, skippedLinkCount } = at(root, rawTar([link("l", name)]));
      expect([links, skippedLinkCount], name).toEqual([0, 1]);
    }
    expect(at(tmp(), rawTar([file("console/.env"), file("com10")])).files)
      .toBe(2);
  });

  it("checks a name that is not UTF-8 by its bytes", () => {
    const odd = (s: string) => Buffer.from(s, "latin1").toString("latin1");
    // rawTar writes names as UTF-8, so the raw byte goes in through the header writer.
    const archive = (name: string) =>
      concat([
        writeHeader({
          name: Buffer.from(odd(name), "latin1"),
          kind: "0".charCodeAt(0),
          mode: 0o644,
          size: 0,
          mtime: 0,
          link: new Uint8Array(),
        }),
        END_BLOCKS,
      ]);
    refused(archive("\xff/../../escape"), /\.\./);
    refused(archive("/\xff"), /absolute/);
    const { err, local } = run(archive("d\xff/f\xfe"));
    expect(err).toBeUndefined();
    expect(
      existsSync(Buffer.from(`${local}/d\xff/f\xfe`, "latin1")),
    ).toBe(true);
  });

  it("never writes through a link", () => {
    refused(
      rawTar([link("up", "."), file("up/escape.txt")]),
      /not a directory/,
    );
    refused(
      rawTar([file("link/f.txt")]),
      /not a directory/,
      (l, o) => symlinkSync(o, join(l, "link")),
    );
    const r = run(
      rawTar([["link/", "5", "", "", 0o755], file("link/f.txt", "safe")]),
      (l, o) => symlinkSync(o, join(l, "link")),
    );
    expect(r.err).toBeUndefined();
    expect(lstatSync(join(r.local, "link")).isDirectory()).toBe(true);
    const r2 = run(
      rawTar([file("link", "now a file")]),
      (l, o) => symlinkSync(join(o, "t"), join(l, "link")),
    );
    expect(readFileSync(join(r2.local, "link"), "utf8")).toBe("now a file");
  });

  it("makes hard links only to files it wrote", () => {
    const h = run(
      rawTar([file("a", "data"), ["b", "1", "", "a", 0o644], [
        "./c",
        "1",
        "",
        "./a",
        0o644,
      ]]),
    );
    expect(readFileSync(join(h.local, "c"), "utf8")).toBe("data");
    refused(rawTar([["h", "1", "", "never", 0o644]]), /already wrote/);
    refused(
      rawTar([file("a"), link("s", "a"), [
        "h",
        "1",
        "",
        "s",
        0o644,
      ]]),
      /already wrote/,
    );
  });

  it("reports unsupported types as io and malformed archives as protocol", () => {
    expect(run(rawTar([["dev", "3", "", "", 0o644]])).err).toMatchObject({
      kind: "io",
      detail: expect.stringMatching(/unsupported member type/),
    });
    expect(run(rawTar([file("a")], { corrupt: true })).err?.kind).toBe(
      "protocol",
    );
    expect(run(rawTar([file("a")], { end: false })).err?.kind).toBe("protocol");
    expect(
      run(Buffer.from("this is not a tar archive at all".repeat(40))).err?.kind,
    ).toBe("protocol");
  });

  it("normalizes names, masks set-id and applies directory modes last", () => {
    const r = run(rawTar([
      ["./", "5", "", "", 0o700],
      ["a/./b//c.txt", "0", "x", "", 0o4755],
      ["d/", "5", "", "", 0o555],
      ["d/f", "0", "f", "", 0o444],
    ]));
    expect(r.err).toBeUndefined();
    expect(lstatSync(join(r.local, "a/b/c.txt")).mode & 0o7777).toBe(0o755);
    expect(lstatSync(join(r.local, "d")).mode & 0o777).toBe(0o555);
    expect(lstatSync(join(r.local, "d/f")).mtimeMs / 1000).toBe(1500000000);
    chmodSync(join(r.local, "d"), 0o755);
  });

  it("will not replace a directory by a file", () => {
    const { err } = run(rawTar([file("d")]), (l) => mkdirSync(join(l, "d")));
    expect(err?.kind).toBe("is_directory");
  });
});
