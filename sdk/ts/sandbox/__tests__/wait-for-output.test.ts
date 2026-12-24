import { afterEach, describe, expect, inject, it } from "vitest";
import {
  EndedBeforeOutputError,
  InvalidRequestError,
  Sandbox,
  TimeoutError,
} from "../src/index.js";
import { Matcher, REGEXP_WINDOW } from "../src/match-output.js";
import { fakeEndpoint, json, ok } from "./fake-endpoint.js";

const execd = inject("execd");
const d = execd ? describe : describe.skip;
let n = 0;

const connect = () =>
  Sandbox.connect({
    url: execd!.url,
    token: execd!.token,
    scope: `ts-wait-${process.pid}-${++n}`,
  });

const failure = async (p: Promise<unknown>): Promise<unknown> =>
  p.then(() => undefined, (e: unknown) => e);

d("job.waitForOutput, against a loopback execd", () => {
  const sh = async (script: string) =>
    (await connect()).jobs.start("sh", ["-c", script]);

  it("counts a line printed before the call, and never stops the job", async () => {
    const job = await sh("echo listening; sleep 30");
    await new Promise((r) => setTimeout(r, 300));
    await job.waitForOutput("listening", { timeoutMs: 5000 });
    await job.waitForOutput(/list\w+/, { timeoutMs: 5000 });
    expect((await job.info()).state).toBe("running");
    await job.kill();
  });

  it("finds text and a multi-byte character split across chunks, on stderr too", async () => {
    const job = await sh(
      "printf rea; sleep 0.3; printf 'dy caf\\303'; sleep 0.3; printf '\\251\\n'; "
        + "printf ste >&2; sleep 0.3; printf 'rr\\n' >&2",
    );
    await job.waitForOutput("ready café", { timeoutMs: 5000 });
    await job.waitForOutput("sterr", { timeoutMs: 5000 });
  });

  it("does not move the handle: output() still yields everything", async () => {
    const job = await sh("echo one; echo two");
    await job.waitForOutput("two", { timeoutMs: 5000 });
    let text = "";
    for await (const c of job.output({ encoding: "utf8" })) text += c.data;
    expect(text).toBe("one\ntwo\n");
  });

  it("works on a terminal", async () => {
    const sb = await connect();
    const term = await sb.jobs.start("sh", ["-c", "echo on-a-terminal"], {
      pty: { cols: 80, rows: 24 },
    });
    await term.waitForOutput("on-a-terminal", { timeoutMs: 5000 });
  });

  it("a job that ends first throws how it ended and the end of its output", async () => {
    const job = await sh("echo booting; echo 'no port' >&2; exit 7");
    const e = await failure(job.waitForOutput("listening"));
    expect(e).toBeInstanceOf(EndedBeforeOutputError);
    const err = e as EndedBeforeOutputError;
    expect(err.code).toBe("ended_before_output");
    expect(err.end).toMatchObject({ type: "exited", exitCode: 7 });
    expect(err.output).toContain("no port");
    expect(err.dropped).toBe(0);
    expect(err.message).toContain("without printing");
  });

  it("does not claim the text was never printed when output was dropped", async () => {
    const job = await sh(
      "echo needle; head -c 20000000 /dev/zero | tr '\\0' x; echo",
    );
    await job.wait();
    const e = await failure(job.waitForOutput("needle"));
    expect(e).toBeInstanceOf(EndedBeforeOutputError);
    const err = e as EndedBeforeOutputError;
    expect(err.dropped).toBeGreaterThan(0);
    expect(err.message).toContain("may have been printed");
    expect(err.message).not.toContain("without printing");
    expect(err.output.length).toBeLessThanOrEqual(4096);
  });

  it("finds a match at the end of a lot of output", async () => {
    const job = await sh(
      "head -c 5000000 /dev/zero | tr '\\0' x; echo; echo ready in 42 ms",
    );
    await job.waitForOutput(/^ready in \d+ ms$/m, { timeoutMs: 20_000 });
  });

  it("`^` does not match where the held text happens to start", async () => {
    const job = await sh(
      "head -c 100000 /dev/zero | tr '\\0' x; sleep 0.3; printf ready",
    );
    await expect(job.waitForOutput(/^ready/)).rejects.toBeInstanceOf(
      EndedBeforeOutputError,
    );
    await expect(job.waitForOutput(/^ready/m)).rejects.toBeInstanceOf(
      EndedBeforeOutputError,
    );
  });

  it("a global or sticky expression is not changed, and matches from anywhere", async () => {
    const job = await sh("echo aaa ready");
    const re = /ready/gy;
    re.lastIndex = 1;
    await job.waitForOutput(re, { timeoutMs: 5000 });
    expect(re.lastIndex).toBe(1);
  });

  it("timeoutMs and signal stop the wait, not the job", async () => {
    const job = await sh("sleep 30");
    await expect(job.waitForOutput("x", { timeoutMs: 200 })).rejects
      .toBeInstanceOf(TimeoutError);
    const c = new AbortController();
    setTimeout(() => c.abort(new Error("enough")), 200);
    await expect(job.waitForOutput("x", { signal: c.signal })).rejects.toThrow(
      "enough",
    );
    expect((await job.info()).state).toBe("running");
    await job.kill();
  });

  it("refuses an empty string", async () => {
    const job = await sh("true");
    await expect(job.waitForOutput("")).rejects.toBeInstanceOf(
      InvalidRequestError,
    );
  });

  it("JobEnd narrows: exited, killed", async () => {
    const exited = await (await sh("exit 3")).wait();
    expect(exited).toMatchObject({
      type: "exited",
      exitCode: 3,
      signal: null,
      status: 3,
    });
    const killed = await (await sh("kill -KILL $$")).wait();
    expect(killed).toMatchObject({
      type: "killed",
      exitCode: null,
      signal: "SIGKILL",
      status: 137,
    });
    // The point of the union: the code is a number once the type is known.
    if (exited.type === "exited") {
      const code: number = exited.exitCode;
      expect(code).toBe(3);
    }
  });
});

describe("a job the sandbox lost", () => {
  const closers: Array<() => Promise<void>> = [];
  afterEach(async () => {
    while (closers.length) await closers.pop()!();
  });

  const row = (over: Record<string, unknown>) => ({
    id: "j",
    mark: "00ff",
    command: "sh",
    args: [],
    outputStart: 0,
    outputEnd: 0,
    state: "ended",
    code: -1,
    kept: true,
    num: null,
    kind: null,
    seen: 0,
    started: 1700000000,
    ended: 1700000001,
    label: "",
    ...over,
  });

  it("is `lost`, not an exit with code -1", async () => {
    for (const listed of [row({}), row({ state: "lost", code: null })]) {
      const f = await fakeEndpoint((seen, res) => {
        const job = seen.body.job as { op: string } | undefined;
        if (job === undefined) return json(res, 200, ok());
        if (job.op === "list") return json(res, 200, { jobs: [listed] });
        res.writeHead(200, { "content-type": "application/x-ndjson" });
        res.end(
          `${JSON.stringify({ attached: { mark: "00ff", from: 0 } })}\n`
            + `${JSON.stringify({ exit_code: -1, ended: 1700000001 })}\n`,
        );
      });
      closers.push(f.close);
      const sb = await Sandbox.connect({ url: f.url });
      const job = await sb.jobs.get("j");
      expect((await job.info()).end).toMatchObject({
        type: "lost",
        exitCode: null,
        status: null,
      });
      expect(await job.wait()).toMatchObject({ type: "lost", exitCode: null });
    }
  });
});

describe("what waitForOutput holds is bounded", () => {
  it("keeps only enough to finish a match, however much is printed", () => {
    for (const needle of ["needle", /nee+dle/]) {
      const m = new Matcher(needle);
      const chunk = "x".repeat(1000);
      for (let i = 0; i < 10_000; i++) expect(m.push(chunk)).toBe(false);
      expect(m.held).toBeLessThanOrEqual(
        typeof needle === "string" ? needle.length : REGEXP_WINDOW + 1,
      );
    }
  });
});
