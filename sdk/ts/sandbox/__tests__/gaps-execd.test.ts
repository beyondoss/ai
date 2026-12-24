/**
 * No time limit unless the caller sets one, the parts of execd's API beyond exec (file delete, job names, output
 * limit, log fields and counts), and what an error says.
 */
import { createServer } from "node:http";
import type { IncomingMessage, ServerResponse } from "node:http";
import type { AddressInfo } from "node:net";
import { describe, expect, inject, it } from "vitest";
import { HttpTransport, Sandbox, SandboxError } from "../src/index.js";

const execd = inject("execd");
const d = execd ? describe : describe.skip;

let n = 0;
const connect = () =>
  Sandbox.connect({
    url: execd!.url,
    token: execd!.token,
    scope: `gaps-${process.pid}-${++n}`,
  });

async function server(
  handle: (req: IncomingMessage, res: ServerResponse, body: string) => void,
) {
  const s = createServer((req, res) => {
    let body = "";
    req.on("data", (c) => (body += String(c)));
    req.on("end", () => handle(req, res, body));
  });
  await new Promise<void>((r) => s.listen(0, "127.0.0.1", r));
  return {
    url: `http://127.0.0.1:${(s.address() as AddressInfo).port}/exec`,
    close: () => {
      s.closeAllConnections();
      s.close();
    },
  };
}

const failure = async (p: Promise<unknown>): Promise<SandboxError> => {
  try {
    await p;
  } catch (e) {
    if (e instanceof SandboxError) return e;
    throw e;
  }
  throw new Error("it did not fail");
};

describe("time limits", () => {
  it("sends no limit unless the caller sets one", async () => {
    const seen: unknown[] = [];
    const s = await server((_req, res, body) => {
      seen.push((JSON.parse(body) as { timeout_ms?: unknown }).timeout_ms);
      res.end(JSON.stringify({ exit_code: 0, stdout: "", stderr: "" }));
    });
    try {
      const t = new HttpTransport({ url: s.url });
      await t.run("true", []);
      await t.run("true", [], { timeoutMs: 5000 });
      expect(seen).toEqual([undefined, 5000]);
    } finally {
      s.close();
    }
  });

  it(
    "names the caller's limit when no answer comes",
    { timeout: 45_000 },
    async () => {
      const s = await server(() => {});
      try {
        const t = new HttpTransport({ url: s.url });
        const e = await failure(t.run("true", [], { timeoutMs: 7 }));
        expect(e.kind).toBe("timeout");
        expect(e.message).toContain("timeoutMs 7 ms");
      } finally {
        s.close();
      }
    },
  );
});

d("what execd offers", () => {
  it("deletes files and directories", async () => {
    const sb = await connect();
    const dir = `${execd!.root}/del-${++n}`;
    await sb.files.mkdir(`${dir}/a`);
    await sb.files.write(`${dir}/a/f`, "x");
    const e = await failure(sb.files.delete(dir));
    expect([e.kind, e.code]).toEqual(["conflict", "directory_not_empty"]);
    await sb.files.delete(`${dir}/a/f`);
    await sb.files.delete(dir, { recursive: true });
    expect(await sb.files.stat(dir)).toBeNull();
    expect((await failure(sb.files.delete(dir))).kind).toBe("not_found");
  });

  it("names a job, bounds its output, and counts its log lines", async () => {
    const sb = await connect();
    const start = new Date(Date.now() - 60_000);
    const job = await sb.jobs.start(
      "sh",
      ["-c", `echo '{"level":"error","ms":5}'; echo '{"level":"info","ms":7}'`],
      { name: "web", retainBytes: 16 * 1024 * 1024 },
    );
    await job.wait();
    const info = await job.info();
    expect([info.name, info.run]).toEqual(["web", 1]);

    const fields = await sb.logFields({ job: "web" });
    expect(fields.fields.map((f) => f.name)).toContain("level");
    const counts = await sb.logCounts({
      start,
      end: new Date(Date.now() + 60_000),
      calculations: [{ op: "count" }],
    });
    expect(counts.series[0]?.total).toBe(2);
  });

  it("says code, hint and whether to retry", async () => {
    const sb = await connect();
    const first = await sb.jobs.start("sleep", ["30"], { name: "held" });
    const taken = await failure(sb.jobs.start("true", [], { name: "held" }));
    expect([taken.kind, taken.code, taken.retryable]).toEqual([
      "conflict",
      "name_taken",
      false,
    ]);
    expect(taken.hint).toContain("name");
    const exists = await failure(sb.jobs.start("true", [], { id: first.id }));
    expect([exists.kind, exists.code]).toEqual(["conflict", "job_exists"]);
    const small = await failure(
      sb.jobs.start("true", [], { retainBytes: 5 }),
    );
    expect(small.code).toBe("invalid_retain_bytes");
    const gone = await failure(sb.jobs.get("nope"));
    expect(gone.code).toBe("not_found");
    await first.kill();
  });

  it("says a refused connection is safe to retry", async () => {
    const t = new HttpTransport({ url: "http://127.0.0.1:1/exec" });
    const e = await failure(t.run("true", []));
    expect([e.retryable, typeof e.hint]).toEqual([true, "string"]);
  });
});
