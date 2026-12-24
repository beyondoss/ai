/** Every file call against a real `execd`: what each does, and each refusal. */
import { randomBytes } from "node:crypto";
import {
  chmodSync,
  mkdirSync,
  mkdtempSync,
  readdirSync,
  readFileSync,
  readlinkSync,
  rmSync,
  symlinkSync,
  writeFileSync,
} from "node:fs";
import { connect as dial, createServer } from "node:net";
import type { AddressInfo } from "node:net";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { afterAll, describe, expect, inject, it } from "vitest";
import { Files, Sandbox } from "../src/index.js";

const execd = inject("execd");
const d = execd ? describe : describe.skip;

const locals: string[] = [];
const local = () => {
  const dir = mkdtempSync(join(tmpdir(), "files-test-"));
  locals.push(dir);
  return dir;
};
afterAll(() => {
  while (locals.length) rmSync(locals.pop()!, { recursive: true, force: true });
});

let n = 0;
/** A directory in execd's root, which this process shares: what a call did is read straight from disk. */
function scratch(): string {
  const dir = `${execd!.root}/files-${process.pid}-${++n}`;
  mkdirSync(dir);
  return dir;
}
const connect = () => Sandbox.connect({ url: execd!.url, token: execd!.token });
const code = (p: Promise<unknown>) =>
  p.then(
    () => "ok",
    (e: { code: string }) => e.code,
  );
const failed = (p: Promise<unknown>) =>
  p.then(
    () => {
      throw new Error("it did not fail");
    },
    (e: unknown) => e,
  );

d("files over /v1", () => {
  it("writes, making parents, and guards a write with ifUnchanged and createOnly", async () => {
    const sb = await connect();
    const f = `${scratch()}/a/b/f`;
    const first = await sb.files.write(f, "one", { createOnly: true });
    expect(readFileSync(f, "utf8")).toBe("one");
    expect(first).toMatchObject({ path: f, kind: "file", size: 3 });
    expect(await code(sb.files.write(f, "x", { createOnly: true }))).toBe(
      "precondition_failed",
    );
    const second = await sb.files.write(f, "two", {
      ifUnchanged: first.etag,
    });
    expect(second.etag).not.toBe(first.etag);
    const stale = await failed(
      sb.files.write(f, "three", { ifUnchanged: first.etag }),
    );
    expect(stale).toMatchObject({
      name: "PreconditionFailedError",
      kind: "conflict",
      status: 412,
    });
    expect(readFileSync(f, "utf8")).toBe("two");
    expect(await code(sb.files.write(`${f}/under`, "x"))).toBe("not_found");
    expect(await code(sb.files.write(join(f, ".."), "x"))).toBe("is_directory");
  });

  it("stats, with an etag only when asked, and null for what is not there", async () => {
    const sb = await connect();
    const dir = scratch();
    writeFileSync(`${dir}/f`, "abc");
    const bare = await sb.files.stat(`${dir}/f`);
    expect(bare).toMatchObject({ kind: "file", size: 3, writable: true });
    expect(bare).not.toHaveProperty("etag");
    expect((await sb.files.stat(`${dir}/f`, { etag: true }))?.etag).toMatch(
      /^"[0-9a-f]+"$/,
    );
    expect(await sb.files.stat(dir)).toMatchObject({ kind: "directory" });
    expect(await sb.files.stat(`${dir}/none`)).toBeNull();
    expect(await sb.files.stat(`${dir}/f/under`)).toBeNull();
  });

  it("reads windows of a file, and refuses what is not one", async () => {
    const sb = await connect();
    const dir = scratch();
    const data = randomBytes(300_000);
    writeFileSync(`${dir}/bin`, data);
    expect(Buffer.from(await sb.files.read(`${dir}/bin`))).toEqual(data);
    expect(
      Buffer.from(
        await sb.files.read(`${dir}/bin`, { offset: 98_000, max: 5 }),
      ),
    ).toEqual(data.subarray(98_000, 98_005));
    expect(await sb.files.read(`${dir}/bin`, { offset: 400_000 }))
      .toHaveLength(0);
    expect(await code(sb.files.read(`${dir}/none`))).toBe("not_found");
    expect(await code(sb.files.read(dir))).toBe("is_directory");
  });

  it("lists a folder with everything in it, or without what is ignored, and says when it cut", async () => {
    const sb = await connect();
    const dir = scratch();
    for (const p of [".git", "built"]) mkdirSync(`${dir}/${p}`);
    writeFileSync(`${dir}/.gitignore`, "built/\n*.log\n");
    for (const f of ["a.log", "a.ts", "built/out"]) {
      writeFileSync(`${dir}/${f}`, "needle\n");
    }
    const names = async (o = {}) =>
      (await sb.files.list(dir, o)).entries.map((e) => e.path);
    expect(await names()).toEqual([
      ".git",
      ".gitignore",
      "a.log",
      "a.ts",
      "built",
    ]);
    expect(await names({ ignore: true })).toEqual([".gitignore", "a.ts"]);
    expect(await names({ glob: "*.ts" })).toEqual(["a.ts"]);
    expect(await names({ depth: 2 })).toContain("built/out");
    expect(await sb.files.list(dir, { limit: 2 })).toMatchObject({
      truncated: true,
      truncatedBy: "limit",
    });
    expect((await sb.files.list(dir)).truncated).toBe(false);
    expect(await code(sb.files.list(`${dir}/a.ts`))).toBe("not_a_directory");
    expect(await code(sb.files.list(`${dir}/none`))).toBe("not_found");
    expect(await code(sb.files.list(dir, { limit: 0 }))).toBe(
      "invalid_request",
    );
  });

  it("says how much a listing could not read", async () => {
    const sb = await connect();
    const dir = scratch();
    mkdirSync(`${dir}/shut`, { mode: 0o000 });
    writeFileSync(`${dir}/a`, "x");
    expect((await sb.files.list(dir)).skippedUnreadable).toBe(0);
    expect((await sb.files.list(dir, { depth: 2 })).skippedUnreadable).toBe(1);
  });

  it("searches in execd, with context, limits, what it skipped and its errors", async () => {
    const sb = await connect();
    const dir = scratch();
    mkdirSync(`${dir}/.git`);
    writeFileSync(`${dir}/.gitignore`, "*.log\n");
    writeFileSync(`${dir}/.git/x`, "needle\n");
    writeFileSync(`${dir}/b.log`, "needle\n");
    writeFileSync(`${dir}/a.ts`, "one\nneedle here\nthree\nNEEDLE\n");
    writeFileSync(`${dir}/secret`, "needle\n", { mode: 0o000 });
    const q = { pattern: "needle", path: dir };
    expect(await sb.files.search({ ...q, before: 1, after: 1 })).toEqual({
      truncated: false,
      skippedUnreadable: 1,
      matches: [
        { path: "a.ts", line: 1, text: "one", isMatch: false },
        { path: "a.ts", line: 2, text: "needle here", isMatch: true },
        { path: "a.ts", line: 3, text: "three", isMatch: false },
      ],
    });
    expect(
      await sb.files.search({ ...q, ignoreCase: true, limit: 1 }),
    ).toMatchObject({ truncated: true, truncatedBy: "limit" });
    const paths = async (options: object) =>
      (await sb.files.search({ ...q, ...options })).matches.map((m) => m.path);
    expect(await paths({ ignore: false })).toEqual([".git/x", "a.ts", "b.log"]);
    expect(await paths({ glob: "!*.ts" })).toEqual([]);
    expect(await paths({ pattern: "need.e", literal: true })).toEqual([]);
    expect(await code(sb.files.search({ ...q, pattern: "(" }))).toBe(
      "invalid_query",
    );
    expect(await code(sb.files.search({ ...q, limit: 0 }))).toBe(
      "invalid_request",
    );
    await expect(sb.files.search({ ...q, path: `${dir}/none` })).rejects
      .toMatchObject({ kind: "not_found" });
  });

  it("deletes, and refuses a path that names more than it looks", async () => {
    const sb = await connect();
    const dir = scratch();
    mkdirSync(`${dir}/d`);
    writeFileSync(`${dir}/d/f`, "x");
    // Against a transport that cannot delete anything: a guard that let one of these through must not reach a
    // real execd.
    const sent: string[] = [];
    const guarded = new Files({
      run: () => Promise.reject(new Error("no commands")),
      files: {
        ...sb.transport.files!,
        delete: (path) => {
          sent.push(path);
          return Promise.resolve();
        },
      },
    });
    for (const p of [`${dir}/d/..`, `${dir}/d/.`, "..", "/", "//"]) {
      expect(await code(guarded.delete(p, { recursive: true })), p).toBe(
        "invalid_request",
      );
    }
    expect(sent).toEqual([]);
    expect(await code(sb.files.delete(`${dir}/d`))).toBe(
      "directory_not_empty",
    );
    await sb.files.delete(`${dir}/d`, { recursive: true });
    expect(readdirSync(dir)).toEqual([]);
  });

  it("writes a stream whole, and nothing of one that fails part-way", async () => {
    const sb = await connect();
    const f = `${scratch()}/f`;
    const data = randomBytes(3_000_000);
    const stream = (fail?: Error) => {
      let at = 0;
      return new ReadableStream<Uint8Array>({
        pull(c) {
          if (at < data.length) {
            c.enqueue(data.subarray(at, at += 100_000));
          } else if (fail) c.error(fail);
          else c.close();
        },
      });
    };
    await sb.files.write(f, stream(), { createOnly: true });
    expect(readFileSync(f).equals(data)).toBe(true);
    const broke = new Error("source broke");
    writeFileSync(f, "old");
    expect(await failed(sb.files.write(f, stream(broke)))).toBe(broke);
    expect(readFileSync(f, "utf8")).toBe("old");
  });

  it("uploads a tree over what is there, all of it or none", async () => {
    const sb = await connect();
    const dir = scratch();
    const src = local();
    mkdirSync(`${src}/sub`);
    writeFileSync(`${src}/sub/a`, "new a");
    writeFileSync(`${src}/big`, randomBytes(3_000_000));
    symlinkSync("sub/a", `${src}/link`);
    mkdirSync(`${dir}/to/sub`, { recursive: true });
    writeFileSync(`${dir}/to/sub/a`, "old");
    writeFileSync(`${dir}/to/keep`, "kept");
    expect(await sb.upload(src, `${dir}/to`)).toEqual({
      files: 2,
      dirs: 1,
      links: 1,
      bytes: 3_000_005,
      skippedLinks: [],
      skippedLinkCount: 0,
    });
    expect(readFileSync(`${dir}/to/sub/a`, "utf8")).toBe("new a");
    expect(readFileSync(`${dir}/to/keep`, "utf8")).toBe("kept");
    expect(readlinkSync(`${dir}/to/link`)).toBe("sub/a");
    expect(readFileSync(`${dir}/to/big`)).toEqual(
      readFileSync(`${src}/big`),
    );

    mkdirSync(`${dir}/clash/big`, { recursive: true });
    const clash = await failed(sb.upload(src, `${dir}/clash`));
    expect(clash).toMatchObject({
      name: "ArchiveConflictError",
      code: "archive_conflict",
    });
    expect(readdirSync(`${dir}/clash`)).toEqual(["big"]);
  });

  it("applies nothing of an upload whose local side fails part-way", async () => {
    const sb = await connect();
    const dir = scratch();
    const src = local();
    writeFileSync(`${src}/a`, randomBytes(4_000_000));
    writeFileSync(`${src}/z`, "unreadable");
    chmodSync(`${src}/z`, 0o000);
    expect(await code(sb.upload(src, `${dir}/to`))).toBe("permission_denied");
    // execd drops what it staged once it sees the body cut off, which the client does not wait for.
    await expect.poll(() => readdirSync(dir)).toEqual([]);
  });

  it("downloads a tree, and through a symlinked root", async () => {
    const sb = await connect();
    const dir = scratch();
    mkdirSync(`${dir}/tree/sub`, { recursive: true });
    writeFileSync(`${dir}/tree/sub/f`, "f");
    symlinkSync("tree", `${dir}/root`);
    const out = local();
    expect(await sb.download(`${dir}/root`, out)).toMatchObject({
      files: 1,
      dirs: 1,
    });
    expect(readFileSync(`${out}/sub/f`, "utf8")).toBe("f");
    const one = local();
    await sb.download(`${dir}/tree/sub/f`, one);
    expect(readdirSync(one)).toEqual(["f"]);
    expect(await code(sb.download(`${dir}/none`, local()))).toBe("not_found");
  });

  it("fails a download that the sandbox cannot read all of", async () => {
    const sb = await connect();
    const dir = scratch();
    writeFileSync(`${dir}/a`, randomBytes(200_000));
    writeFileSync(`${dir}/z`, "secret");
    chmodSync(`${dir}/z`, 0o000);
    const e = await failed(sb.download(dir, local()));
    expect(e).toHaveProperty("kind");
    console.log("unreadable file:", String(e));
  });

  it("fails a download whose connection is cut half way", async () => {
    const dir = scratch();
    writeFileSync(`${dir}/big`, randomBytes(8_000_000));
    const target = new URL(execd!.url);
    let cutAfter = Infinity;
    const proxy = createServer((from) => {
      const to = dial(Number(target.port), target.hostname);
      let seen = 0;
      from.pipe(to);
      to.on("data", (chunk) => {
        seen += chunk.length;
        if (seen > cutAfter) {
          from.destroy();
          to.destroy();
        } else from.write(chunk);
      });
      to.on("end", () => from.end());
      to.on("error", () => from.destroy());
      from.on("error", () => to.destroy());
    });
    await new Promise<void>((r) => proxy.listen(0, "127.0.0.1", r));
    try {
      const { port } = proxy.address() as AddressInfo;
      const sb = await Sandbox.connect({
        url: `http://127.0.0.1:${port}/exec`,
        token: execd!.token,
      });
      cutAfter = 3_000_000;
      expect(await code(sb.download(dir, local()))).toBe("transport");
    } finally {
      proxy.close();
    }
  });
});

d("names that are not plain text, against execd", () => {
  it("downloads a file whose name is not UTF-8 by its bytes", async () => {
    const sb = await connect();
    const dir = scratch();
    const odd = Buffer.from([0x6e, 0xff, 0x2e, 0x74]);
    const path = (root: string) =>
      Buffer.concat([Buffer.from(`${root}/`), odd]);
    writeFileSync(path(dir), "odd");
    writeFileSync(`${dir}/plain`, "plain");
    const to = local();
    await sb.download(dir, to);
    expect(readFileSync(path(to), "utf8")).toBe("odd");
    expect(readFileSync(`${to}/plain`, "utf8")).toBe("plain");
  });

  it("refuses a path with a lone surrogate as an invalid request", async () => {
    const sb = await connect();
    expect(await code(sb.files.stat("a\ud800b"))).toBe("invalid_request");
  });
});
