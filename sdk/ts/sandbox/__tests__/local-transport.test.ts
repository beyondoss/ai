import { spawn } from "node:child_process";
import { mkdtempSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { afterAll, describe, expect, it } from "vitest";
import { Files, SandboxError } from "../src/index.js";
import type {
  Frame,
  JobOps,
  RunOptions,
  RunResult,
  Transport,
} from "../src/index.js";

const refuse = (what: string) => (): never => {
  throw new SandboxError("not_offered", `this transport has no ${what}`);
};

/**
 * Bring your own transport: raw exec on this machine, no HTTP anywhere. The file helpers that are commands work
 * over it; it has no file routes, so reading and deleting are `not_offered`. It has no streaming and no jobs, so it throws
 * `not_offered` from them: the transport's own business, not a capability the client probes.
 */
class LocalTransport implements Transport {
  calls = 0;
  readonly jobs: JobOps = {
    open: refuse("jobs"),
    keep: refuse("jobs"),
    seen: refuse("jobs"),
    list: refuse("jobs"),
    read: refuse("jobs"),
    kill: refuse("jobs"),
    remove: refuse("jobs"),
    wipe: refuse("jobs"),
    writeStdin: refuse("jobs"),
    resize: refuse("jobs"),
    signal: refuse("jobs"),
  };

  stream(): AsyncIterable<Frame> {
    return refuse("stream")();
  }

  run(
    command: string,
    args: string[],
    options: RunOptions = {},
  ): Promise<RunResult> {
    this.calls++;
    return new Promise((resolve, reject) => {
      const child = spawn(command, args, {
        cwd: options.cwd,
        stdio: ["pipe", "pipe", "pipe"],
        detached: true,
      });
      const out: Buffer[] = [];
      const err: Buffer[] = [];
      child.stdout.on("data", (c: Buffer) => out.push(c));
      child.stderr.on("data", (c: Buffer) => err.push(c));
      child.on("error", (e: NodeJS.ErrnoException) =>
        e.code === "ENOENT"
          ? resolve({
            exitCode: 127,
            stdout: new Uint8Array(),
            stderr: new TextEncoder().encode(`${command}: not found`),
          })
          : reject(e));
      child.on("close", (code, signal) =>
        resolve({
          exitCode: code
            ?? (signal ? 128 + (signal === "SIGKILL" ? 9 : 15) : 1),
          stdout: new Uint8Array(Buffer.concat(out)),
          stderr: new Uint8Array(Buffer.concat(err)),
        }));
      child.stdin.on("error", () => {});
      child.stdin.end(options.stdin ? Buffer.from(options.stdin) : undefined);
    });
  }
}

/** What a file holds, read by a command: this transport has no file routes. */
async function cat(t: LocalTransport, path: string): Promise<string> {
  return new TextDecoder().decode((await t.run("cat", [path])).stdout);
}

const dir = mkdtempSync(join(tmpdir(), "sandbox-ts-local-"));
afterAll(() => rmSync(dir, { recursive: true, force: true }));

describe("a user's own transport", () => {
  it("runs the file helpers over it", async () => {
    const t = new LocalTransport();
    const files = new Files(t);
    expect((await files.capabilities()).readWindow).toBe(true);
    await files.write(`${dir}/a.txt`, "hello\nworld needle\n");
    expect(await cat(t, `${dir}/a.txt`)).toBe("hello\nworld needle\n");
    expect(await files.stat(`${dir}/a.txt`)).toMatchObject({
      kind: "file",
      size: 19,
    });
    expect((await files.list(dir)).map((e) => e.name)).toEqual(["a.txt"]);
    const hit = (await files.search({ pattern: "needle", root: dir })).hits[0];
    expect(hit).toMatchObject({ line: 2, text: "world needle", isMatch: true });
    await expect(files.read(`${dir}/a.txt`)).rejects.toMatchObject({
      kind: "not_offered",
    });
  });

  it("says a missing parent directory in plain words, with no temp file or script line", async () => {
    const files = new Files(new LocalTransport());
    const missing = `${dir}/no/such/dir`;
    const err = await files.write(`${missing}/f`, "x").then(
      () => null,
      (e) => e,
    );
    expect(err).toMatchObject({ kind: "not_found" });
    expect(err.detail).toBe(
      `write ${missing}/f: parent directory ${missing} does not exist: No such file or directory (os error 2)`,
    );
    expect(err.detail).not.toMatch(/\.tmp\.|sh: \d+/);
    expect((await files.list(dir)).map((e) => e.name)).not.toContain("no");
  });

  it("writes content of 100 kB through stdin, in one command, with no probe", async () => {
    const t = new LocalTransport();
    const files = new Files(t);
    const data = new Uint8Array(100_000).map((_, i) => 97 + (i % 26));
    await files.write(`${dir}/big`, data);
    expect(t.calls).toBe(1);
    expect(await cat(t, `${dir}/big`)).toBe(new TextDecoder().decode(data));
  });

  it("refuses to write through a transport that drops stdin: the size check fails the write", async () => {
    class DropsStdin extends LocalTransport {
      override run(c: string, a: string[], o: RunOptions = {}) {
        const { stdin: _drop, ...rest } = o;
        return super.run(c, a, rest);
      }
    }
    await new Files(new LocalTransport()).write(`${dir}/precious`, "keep me");
    await expect(new Files(new DropsStdin()).write(`${dir}/precious`, "new"))
      .rejects.toMatchObject({
        kind: "io",
        detail: expect.stringContaining("short write"),
      });
    const t = new LocalTransport();
    const plain = new Files(t);
    expect(await cat(t, `${dir}/precious`)).toBe("keep me");
    expect(
      (await plain.list(dir)).map((e) => e.name).filter((n) =>
        n.startsWith("precious")
      ),
    ).toEqual(["precious"]);
  });
});
