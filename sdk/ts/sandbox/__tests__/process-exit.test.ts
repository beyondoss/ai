/**
 * Whether a program that uses the package stays up exactly as long as its calls do. Each case is a child process: a
 * test runner's own process never exits, so it cannot show either.
 */
import { spawn } from "node:child_process";
import { mkdtempSync, rmSync, writeFileSync } from "node:fs";
import type { ServerResponse } from "node:http";
import { tmpdir } from "node:os";
import { join, resolve } from "node:path";
import { pathToFileURL } from "node:url";
import { build } from "tsdown";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { fakeEndpoint, json } from "./fake-endpoint.js";
import type { Handler } from "./fake-endpoint.js";

let dir: string;
beforeAll(async () => {
  dir = mkdtempSync(join(tmpdir(), "process-exit-"));
  await build({
    config: false,
    entry: { index: resolve(import.meta.dirname, "../src/index.ts") },
    outDir: dir,
    format: "esm",
    dts: false,
    logLevel: "silent",
  });
});
afterAll(() => rmSync(dir, { recursive: true, force: true }));

const row = {
  id: "j",
  mark: "00ff",
  command: "cat",
  args: [],
  outputStart: 0,
  outputEnd: 0,
  state: "running",
  code: null,
  kept: true,
  num: null,
  kind: null,
  seen: 0,
  started: 1,
  ended: 0,
  label: "",
};

const ended = (res: ServerResponse): void => {
  res.writeHead(200, { "content-type": "application/x-ndjson" });
  res.end("{\"attached\":{\"mark\":\"00ff\",\"from\":0}}\n{\"exit_code\":0}\n");
};

/** Run `body` in a new `node` with `job`, a handle of the fake endpoint's one job; how it ended and what it said. */
async function program(handler: Handler, body: string) {
  const e = await fakeEndpoint((seen, res, req) => {
    const job = seen.body.job as Record<string, unknown>;
    if (job.op === "list") return json(res, 200, { jobs: [row] });
    handler(seen, res, req);
  });
  const script = join(dir, `${Math.random().toString(36).slice(2)}.mjs`);
  const index = pathToFileURL(join(dir, "index.mjs")).href;
  writeFileSync(
    script,
    `import { Sandbox } from ${JSON.stringify(index)};
const sb = await Sandbox.connect({ url: ${JSON.stringify(e.url)} });
const job = await sb.jobs.get("j");
${body}
`,
  );
  try {
    const child = spawn(process.execPath, [script], { timeout: 20_000 });
    let out = "";
    child.stdout.on("data", (d: Buffer) => out += d.toString());
    child.stderr.on("data", (d: Buffer) => out += d.toString());
    const began = Date.now();
    const code = await new Promise<number | null>((r) => child.on("close", r));
    return { code, out: out.trim(), ms: Date.now() - began };
  } finally {
    await e.close();
  }
}

/** Well under every retry wait, deadline and silence limit a leaked timer would hold the process for. */
const PROMPT_MS = 8000;

describe("a program stays up while a call is waiting, and no longer", () => {
  it("a connection dropped under wait(): the wait completes before the program ends", async () => {
    let dropped = false;
    const r = await program((_, res, req) => {
      if (!dropped) {
        dropped = true;
        req.socket.destroy();
      } else ended(res);
    }, `console.log((await job.wait({ timeoutMs: 60_000 })).type);`);
    expect(r).toMatchObject({ code: 0, out: "exited" });
    expect(r.ms).toBeLessThan(PROMPT_MS);
  });

  it("a connection dropped under stdin.write(): the write completes before the program ends", async () => {
    let dropped = false;
    const r = await program((seen, res, req) => {
      const { take } = seen.body.job as { take?: boolean };
      if (!dropped) {
        dropped = true;
        req.socket.destroy();
        // A handle from `get` takes the stream before it writes.
      } else json(res, 200, take ? { written: 0, fence: 1 } : { written: 2 });
    }, `await job.stdin.writeAt(0, "hi"); console.log("written");`);
    expect(r).toMatchObject({ code: 0, out: "written" });
    expect(r.ms).toBeLessThan(PROMPT_MS);
  });

  const aborted = `const c = new AbortController();
setTimeout(() => c.abort(), 300);
await job.wait({ signal: c.signal }).catch((e) => console.log(e.name));`;

  it("an abort during a retry wait ends the program at once", async () => {
    const r = await program((_, res) => {
      res.writeHead(503, { "retry-after": "60" });
      res.end();
    }, aborted);
    expect(r).toMatchObject({ code: 0, out: "AbortError" });
    expect(r.ms).toBeLessThan(PROMPT_MS);
  });

  it("an abort of a request not yet answered ends the program at once", async () => {
    const r = await program(() => {}, aborted);
    expect(r).toMatchObject({ code: 0, out: "AbortError" });
    expect(r.ms).toBeLessThan(PROMPT_MS);
  });
});
