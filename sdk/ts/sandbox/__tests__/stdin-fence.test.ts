/**
 * The fault the stdin fence closes: a write held on its way arrives after the client went on. A proxy in front of a
 * real execd holds it, and lets it go only just before the next write with bytes, so it lands first if it can.
 */
import { createServer, request } from "node:http";
import type { IncomingMessage, OutgoingHttpHeaders } from "node:http";
import { afterEach, describe, expect, inject, it } from "vitest";
import { Sandbox } from "../src/index.js";
import type { Job } from "../src/job.js";

const execd = inject("execd");
const d = execd ? describe : describe.skip;

const closers: Array<() => void> = [];
afterEach(() => closers.splice(0).forEach((c) => c()));

async function proxy() {
  let arm = false;
  let held: (() => Promise<number>) | undefined;
  let arrived = (): void => {};
  let late: number | undefined;
  const stdin: string[] = [];
  let requests = 0;

  const forward = (
    method: string,
    url: string,
    headers: OutgoingHttpHeaders,
    body: Buffer,
  ): Promise<IncomingMessage> =>
    new Promise((resolve, reject) => {
      request(new URL(url, execd!.url), { method, headers }, resolve)
        .on("error", reject)
        .end(body);
    });

  const server = createServer((req, res) => {
    const chunks: Buffer[] = [];
    req.on("data", (c: Buffer) => chunks.push(c));
    req.on("end", () => {
      void (async () => {
        const { method = "GET", url = "/", headers } = req;
        const body = Buffer.concat(chunks);
        requests++;
        const write = url.includes("/stdin");
        if (write) stdin.push(url);
        if (write && body.length > 0) {
          if (arm) {
            arm = false;
            // Its caller is answered too, if it is still there.
            held = async () => {
              const r = await forward(method, url, headers, body);
              res.writeHead(r.statusCode ?? 502, r.headers);
              r.pipe(res);
              return r.statusCode ?? 0;
            };
            arrived();
            return;
          }
          if (held) {
            const go = held;
            held = undefined;
            late = await go();
          }
        }
        const r = await forward(method, url, headers, body);
        res.writeHead(r.statusCode ?? 502, r.headers);
        r.pipe(res);
      })().catch(() => res.destroy());
    });
  });
  await new Promise<void>((r) => server.listen(0, "127.0.0.1", r));
  closers.push(() => {
    server.closeAllConnections();
    server.close();
  });
  const { port } = server.address() as { port: number };
  const sb = await Sandbox.connect({
    url: `http://127.0.0.1:${port}${new URL(execd!.url).pathname}`,
    token: execd!.token,
  });
  return {
    sb,
    stdin,
    requests: () => requests,
    /** The status execd gave the held write, once it was let go. */
    late: () => late,
    /** Hold the next write with bytes; resolves once it is held. */
    hold(): Promise<void> {
      arm = true;
      return new Promise((r) => (arrived = r));
    },
  };
}

/** A job that prints the first four bytes of its input, on a pipe or a terminal. */
async function four(sb: Sandbox, pty: boolean): Promise<Job> {
  if (!pty) return sb.jobs.start("head", ["-c", "4"], { stdin: true });
  const job = await sb.jobs.start(
    "sh",
    ["-c", "stty raw -echo; echo ready; head -c 4"],
    { pty: { cols: 80, rows: 24 } },
  );
  await job.waitForOutput("ready");
  return job;
}

async function printed(sb: Sandbox, job: Job): Promise<string> {
  const out = await (await sb.jobs.get(job.id)).collect({ from: 0 });
  return new TextDecoder().decode(out.stdout).replace("ready\n", "");
}

d.each([["a pipe", false], ["a terminal", true]])(
  "a write held on its way, on %s",
  (_, pty) => {
    it("cannot land after the handle stopped it and wrote on", async () => {
      const p = await proxy();
      const job = await four(p.sb, pty);
      const stop = new AbortController();
      const arrived = p.hold();
      const old = job.stdin.write("old;", { signal: stop.signal }).catch(
        (e: unknown) => e,
      );
      await arrived;
      stop.abort();
      expect(await old).toMatchObject({ name: "StdinAbortedError" });
      await job.stdin.write("new;");
      expect(await printed(p.sb, job)).toBe("new;");
      expect(p.late()).toBe(409);
    }, 20_000);

    it(
      "cannot land after a second handle wrote, and its caller is told",
      async () => {
        const p = await proxy();
        const first = await four(p.sb, pty);
        const second = await p.sb.jobs.get(first.id);
        const arrived = p.hold();
        const old = first.stdin.write("old;").catch((e: unknown) => e);
        await arrived;
        await second.stdin.write("new;");
        expect(await printed(p.sb, second)).toBe("new;");
        expect(p.late()).toBe(409);
        expect(await old).toMatchObject({
          name: "StdinTakenError",
          written: 0,
        });
      },
      20_000,
    );
  },
);

d("a new job's handle", () => {
  it("sends one request a write, and takes nothing", async () => {
    const p = await proxy();
    const before = p.requests();
    const job = await p.sb.jobs.start("cat", [], { stdin: true });
    for (let i = 0; i < 100; i++) await job.stdin.write("x");
    expect(p.requests() - before).toBe(101);
    expect(p.stdin).toHaveLength(100);
    expect(p.stdin.filter((u) => /[?&](take|fence)=/.test(u))).toEqual([]);
    await job.kill({ remove: true });
  }, 30_000);
});
