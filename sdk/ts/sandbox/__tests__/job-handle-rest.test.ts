import { connect as dial, createServer } from "node:net";
import type { Server, Socket } from "node:net";
import { setTimeout as sleep } from "node:timers/promises";
import { afterEach, describe, expect, inject, it } from "vitest";
import { HttpTransport, refusalOf } from "../src/http.js";
import {
  InvalidRequestError,
  JobGoneError,
  KeyConflictError,
  OutputTooLargeError,
  Sandbox,
  SandboxGoneError,
  SessionEndedError,
  StdinAbortedError,
  TimeoutError,
} from "../src/index.js";
import type { Job, PtyJob } from "../src/job.js";
import { Jobs } from "../src/jobs.js";
import { Kernel } from "../src/kernel/kernel.js";
import { fakeEndpoint, json } from "./fake-endpoint.js";

const execd = inject("execd");
const d = execd ? describe : describe.skip;
let n = 0;
const scope = () => `ts-rest-${process.pid}-${++n}`;

const closers: Array<() => Promise<void> | void> = [];
afterEach(async () => {
  while (closers.length) await closers.pop()!();
});

async function connect(name: string, url = execd!.url): Promise<Sandbox> {
  return Sandbox.connect({ url, token: execd!.token, scope: name });
}

/** A TCP relay in front of the endpoint whose connections a test can cut: the holder's connection dropping. */
async function relay(target: string): Promise<{
  url: string;
  cut(): void;
  open(): number;
}> {
  const to = new URL(target);
  const live = new Set<Socket>();
  const server: Server = createServer((c) => {
    const up = dial(Number(to.port), to.hostname);
    live.add(c).add(up);
    c.pipe(up).pipe(c);
    for (const s of [c, up]) {
      s.on("close", () => {
        live.delete(s);
        c.destroy();
        up.destroy();
      });
      s.on("error", () => {});
    }
  });
  await new Promise<void>((r) => server.listen(0, "127.0.0.1", r));
  closers.push(() => {
    for (const s of live) s.destroy();
    server.close();
  });
  const { port } = server.address() as { port: number };
  return {
    url: `http://127.0.0.1:${port}${to.pathname}`,
    cut: () => {
      for (const s of live) s.destroy();
    },
    open: () => live.size,
  };
}

/** Poll `f` until it returns a value, up to `ms`: wait for the thing, never race it. */
async function until<T>(
  f: () => Promise<T | undefined>,
  ms = 15_000,
): Promise<T> {
  const stop = Date.now() + ms;
  for (;;) {
    const v = await f();
    if (v !== undefined) return v;
    if (Date.now() > stop) throw new Error("timed out waiting");
    await sleep(50);
  }
}

d("hold, keep and notify, against a loopback execd", () => {
  it("a held job dies with its connection until keep, and keep releases it", async () => {
    // The connection the holder keeps goes through a relay, so the test can cut it.
    const direct = await connect(scope());
    const via = await relay(execd!.url);
    const sb = await connect(scope(), via.url);

    // Not kept: the cut kills the group.
    const lost = await sb.jobs.start("sh", ["-c", "echo up; sleep 60"], {
      id: "lost",
      hold: true,
    });
    expect((await lost.info()).kept).toBe(false);
    via.cut();
    const view = direct.jobs.scope(sb.jobs.name);
    const end = await until(async () => {
      const j = await view.get("lost");
      const i = await j.info();
      return i.end ?? undefined;
    });
    expect(end.signal).not.toBeNull();

    // Kept: the cut kills nothing, and the held connection is released by keep.
    const kept = await sb.jobs.start("sh", ["-c", "echo up; sleep 60"], {
      id: "kept",
      hold: true,
    });
    await kept.keep({ num: 3, kind: "dev" });
    expect(await kept.info()).toMatchObject({
      kept: true,
      num: 3,
      kind: "dev",
      state: "running",
    });
    via.cut();
    // The cut is processed by the sandbox in well under this; the job must still be there.
    await sleep(1500);
    const again = await view.get("kept");
    expect((await again.info()).state).toBe("running");
    await again.kill();
  });

  it("a held job is an ordinary handle while held: output, wait and cursor work", async () => {
    const sb = await connect(scope());
    const job = await sb.jobs.start("sh", ["-c", "echo held; exit 4"], {
      hold: true,
    });
    let out = "";
    for await (const c of job.output({ encoding: "utf8" })) out += c.data;
    expect(out).toBe("held\n");
    expect((await job.wait()).exitCode).toBe(4);
    await job.keep(); // after the end: still fine
  });

  it("a start that fails with hold leaves nothing held", async () => {
    const sb = await connect(scope());
    await sb.jobs.start("true", [], { id: "twice" });
    await expect(
      sb.jobs.start("true", [], { id: "twice", hold: true }),
    ).rejects.toMatchObject({ kind: "conflict" });
  });

  it("keep with a notify records it; a notify the grammar refuses refuses the keep and never says the token", async () => {
    const sb = await connect(scope());
    const job = await sb.jobs.start("sh", ["-c", "sleep 30"]);
    const token = "s3cr3t-token-value";
    const refused = await job
      .keep({ num: 1, notify: { url: "ftp://example.test/x", token } })
      .catch((e: unknown) => e);
    expect(refused).toBeInstanceOf(InvalidRequestError);
    expect(String((refused as Error).message)).not.toContain(token);
    expect((await job.info()).num).toBeNull(); // the refused keep recorded nothing
    // Reachable or not, a well-formed notify is recorded: the callback is a hint, and the keep stands.
    await job.keep({
      num: 1,
      kind: "dev",
      notify: { url: "http://127.0.0.1:9/hook", token },
    });
    expect(await job.info()).toMatchObject({ kept: true, num: 1 });
    await job.keep({ num: 1, kind: "dev" }); // the latest keep governs: this one removes the notify
    await job.kill();
  });

  it("the README's held-job example: hold, then keep with a number, a kind and a notify", async () => {
    const sb = await connect(scope());
    process.env.HOOK_TOKEN = "hook-token-value";
    // The README's example, line for line.
    const job = await sb.jobs.start("sh", ["-c", "echo up; sleep 600"], {
      hold: true,
    });
    await job.keep({
      num: 3,
      kind: "dev",
      notify: {
        url: "https://hooks.example.test/jobs",
        token: process.env.HOOK_TOKEN!,
      },
    });
    const { startedAt, endedAt } = await job.info();
    expect(startedAt).toBeInstanceOf(Date);
    expect(endedAt).toBeNull();
    await job.kill();
  });

  it("info carries when the job started and ended, read from the wire", async () => {
    const sb = await connect(scope());
    const before = Date.now();
    const job = await sb.jobs.start("sh", ["-c", "sleep 30"]);
    const running = await job.info();
    expect(running.endedAt).toBeNull();
    expect(Math.abs(running.startedAt.getTime() - before)).toBeLessThan(5000);
    await job.kill();
    await job.wait();
    const ended = await until(async () => {
      const i = await job.info();
      return i.endedAt === null ? undefined : i;
    });
    expect(ended.endedAt!.getTime()).toBeGreaterThanOrEqual(
      ended.startedAt.getTime(),
    );
  });
});

/** `id` again, on a new job: the one a handle of the old job must never reach. */
async function reused(
  sb: Sandbox,
  id: string,
  options: { pty?: { cols: number; rows: number } } = {},
) {
  const old = await sb.jobs.start("sleep", ["60"], {
    id,
    stdin: true,
    ...options,
  });
  await old.kill({ remove: true });
  const fresh = await sb.jobs.start("cat", [], {
    id,
    stdin: true,
    ...options,
  });
  return { old, fresh };
}

d(
  "a handle acts on its own job and loses nothing, against a loopback execd",
  () => {
    it("writes and end of one handle go out in order, and a failed write fails the ones behind it", async () => {
      const sb = await connect(scope());
      const job = await sb.jobs.start("cat", [], { stdin: true });
      await Promise.all([
        job.stdin.write("first;"),
        job.stdin.write("second-longer;"),
        job.stdin.write("third;"),
        job.stdin.end(),
      ]);
      expect(new TextDecoder().decode((await job.collect()).stdout)).toBe(
        "first;second-longer;third;",
      );

      const cat = await sb.jobs.start("cat", [], { stdin: true });
      const big = new Uint8Array(128 * 1024 + 1);
      const [first, second, third] = await Promise.allSettled([
        cat.stdin.write(big),
        cat.stdin.write("after the hole"),
        cat.stdin.end(),
      ]);
      expect(first).toMatchObject({ reason: { kind: "invalid_request" } });
      for (const r of [second, third]) {
        expect(r).toMatchObject({ reason: { kind: "conflict" } });
        expect(String((r as PromiseRejectedResult).reason)).toContain(
          "not sent",
        );
      }
      // A write made after the failure was seen is the caller's own decision.
      await cat.stdin.write("on");
      await cat.stdin.end();
      expect(new TextDecoder().decode((await cat.collect()).stdout)).toBe("on");
    });

    it("a replayed start that adds a name is KeyConflictError and leaves the job running", async () => {
      const sb = await connect(scope());
      const options = { id: "server", idempotencyKey: `k-${Date.now()}` };
      const job = await sb.jobs.start("sleep", ["60"], options);
      await expect(
        sb.jobs.start("sleep", ["60"], { ...options, name: "web" }),
      ).rejects.toBeInstanceOf(KeyConflictError);
      expect((await job.info()).state).toBe("running");
      await job.kill({ remove: true });
    });

    it("every call of an old handle is JobGoneError and leaves the job that has its id alone", async () => {
      const sb = await connect(scope());
      const { old, fresh } = await reused(sb, "again");
      const calls: Array<[string, () => Promise<unknown>]> = [
        ["signal", () => old.signal("SIGTERM")],
        ["kill", () => old.kill()],
        ["kill and remove", () => old.kill({ remove: true })],
        ["remove", () => old.remove()],
        ["keep", () => old.keep({ num: 7 })],
        ["markSeen", () => old.markSeen(3)],
        ["stdin.write", () => old.stdin.write("INJECTED")],
        ["stdin.end", () => old.stdin.end()],
      ];
      for (const [name, call] of calls) {
        await expect(call(), name).rejects.toBeInstanceOf(JobGoneError);
      }
      expect(await fresh.info()).toMatchObject({
        state: "running",
        num: null,
        seen: 0,
        outputEnd: 0,
      });
      await fresh.kill({ remove: true });
    });

    it("an old terminal handle's resize changes nothing", async () => {
      const sb = await connect(scope());
      const { old, fresh } = await reused(sb, "term", {
        pty: { cols: 80, rows: 24 },
      });
      await expect((old as PtyJob).resize(11, 7)).rejects.toBeInstanceOf(
        JobGoneError,
      );
      expect((await fresh.info()).pty).toEqual({ cols: 80, rows: 24 });
      await fresh.kill({ remove: true });
    });

    it("a character split across a break is given whole by the next output, and by a resumed cursor", async () => {
      const sb = await connect(scope());
      // "a", the first byte of "é"; its second byte and "b" once stdin says so.
      const split = () =>
        sb.jobs.start(
          "sh",
          ["-c", "printf 'a\\303'; read l; printf '\\251b'"],
          { stdin: true },
        );
      const first = async (job: Job) => {
        for await (const c of job.output({ encoding: "utf8" })) return c.data;
        throw new Error("no output");
      };

      const a = await split();
      expect(await first(a)).toBe("a");
      await a.stdin.write("go\n");
      let rest = "";
      for await (const c of a.output({ encoding: "utf8" })) rest += c.data;
      expect(rest).toBe("éb");

      const b = await split();
      expect(await first(b)).toBe("a");
      await b.stdin.write("go\n");
      const resumed = await sb.jobs.resume(b.cursor);
      let after = "";
      for await (const c of resumed.output({ encoding: "utf8" })) {
        after += c.data;
      }
      expect(after).toBe("éb");

      const c = await split();
      expect(await first(c)).toBe("a");
      await c.stdin.write("go\n");
      expect(new TextDecoder().decode((await c.collect()).stdout)).toBe("éb");
    });

    it("collect holds at most maxBytes, and its error carries what was read", async () => {
      const sb = await connect(scope());
      const job = await sb.jobs.start("sh", [
        "-c",
        "echo out; echo err >&2; sleep 0.3; head -c 100000 /dev/zero",
      ]);
      const e = await job.collect({ maxBytes: 1000, remove: true }).catch((
        x: unknown,
      ) => x);
      expect(e).toBeInstanceOf(OutputTooLargeError);
      const big = e as OutputTooLargeError;
      expect(big.code).toBe("output_too_large");
      expect(new TextDecoder().decode(big.stdout)).toContain("out\n");
      expect(new TextDecoder().decode(big.stderr)).toBe("err\n");
      expect(big.output.length).toBeLessThanOrEqual(1000);
      // Not removed, and the handle reads on from where the error stopped.
      let more = 0;
      for await (const c of job.output()) more += c.data.length;
      expect(big.output.length + more).toBe(8 + 100000);

      const all = await job.collect({ from: 0, maxBytes: 100_008 });
      expect(all.stdout.length).toBe(100_004);
      expect(new TextDecoder().decode(all.stderr)).toBe("err\n");
      await job.remove();
    });

    it("removeEnded leaves a job that took the id after it looked, and its output", async () => {
      const name = scope();
      const sb = await connect(name);
      const old = await sb.jobs.start("echo", ["old"], { id: "again" });
      await old.wait();
      let swapped = false;
      const between: typeof fetch = async (input, init) => {
        const res = await fetch(input, init);
        const url = new URL(String(input));
        if (
          !swapped && url.pathname.endsWith("/v1/jobs")
          && url.searchParams.get("scope") === name
        ) {
          // Between the list and the remove: the job goes, the id is used again, and that job ends.
          const body = await res.arrayBuffer();
          swapped = true;
          await old.remove();
          const fresh = await sb.jobs.start("echo", ["new"], { id: "again" });
          await fresh.wait();
          return new Response(body, res);
        }
        return res;
      };
      const jobs = new Jobs(
        new HttpTransport({
          url: execd!.url,
          token: execd!.token,
          fetch: between,
        }),
        name,
      );
      expect(await jobs.removeEnded()).toEqual([]);
      expect(swapped).toBe(true);
      const kept = await (await sb.jobs.get("again")).collect();
      expect(new TextDecoder().decode(kept.stdout)).toBe("new\n");
    });

    it(
      "an aborted write to a job that is not reading leaves a stream the next write continues",
      async () => {
        const sb = await connect(scope());
        const job = await sb.jobs.start("sh", ["-c", "sleep 3; cat"], {
          stdin: true,
        });
        const began = Date.now();
        const e = await job.stdin.write(new Uint8Array(128 * 1024).fill(0x61), {
          signal: AbortSignal.timeout(300),
        }).then(() => "resolved", (e: unknown) => e);
        expect(Date.now() - began).toBeLessThan(2_000);
        expect(e).toBeInstanceOf(StdinAbortedError);
        const { written } = e as StdinAbortedError;
        const applied = await job.stdin.position();
        expect(applied).toBeGreaterThanOrEqual(written);
        expect(applied).toBeLessThan(128 * 1024);
        await job.stdin.write("END");
        await job.stdin.end();
        const out = new TextDecoder().decode((await job.collect()).stdout);
        expect(out.length).toBe(applied + 3);
        expect(out).toBe("a".repeat(applied) + "END");
      },
      20_000,
    );

    it(
      "a terminal that is not reading takes a stopped write later, and no other write before that",
      async () => {
        const sb = await connect(scope());
        const size = 32 * 1024;
        const job = await sb.jobs.start(
          "sh",
          ["-c", "stty raw -echo; echo ready; sleep 3; head -c 32769 | wc -c"],
          { pty: { cols: 80, rows: 24 } },
        );
        await job.waitForOutput("ready");
        const e = await job.stdin.write(new Uint8Array(size).fill(0x61), {
          signal: AbortSignal.timeout(500),
        }).then(() => "resolved", (e: unknown) => e);
        expect(e).toBeInstanceOf(StdinAbortedError);
        await expect(job.stdin.write("b")).rejects.toMatchObject({
          kind: "conflict",
        });
        await expect.poll(() => job.stdin.position(), { timeout: 10_000 }).toBe(
          size,
        );
        await job.stdin.write("b");
        await job.waitForOutput("32769", { timeoutMs: 10_000 });
      },
      30_000,
    );
  },
);

describe("the backend's own word that the sandbox is gone ends a handle", () => {
  const E2B = "https://8081-gonebox1.e2b.app/exec";

  /** A job endpoint (list and attach) whose attach answers `answer`, for a transport told which sandbox it serves. */
  async function endpoint(answer: [number, unknown]) {
    const fake = await fakeEndpoint((seen, res) => {
      const job = seen.body.job as Record<string, unknown>;
      if (job.op === "list") {
        json(res, 200, {
          jobs: [
            {
              id: "j1",
              mark: "00ff",
              command: "x",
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
            },
          ],
        });
        return;
      }
      json(res, answer[0], answer[1]);
    });
    closers.push(fake.close);
    const t = new HttpTransport({
      url: E2B,
      sandboxId: "gonebox1",
      fetch: (url, init) => {
        const { pathname, search } = new URL(String(url));
        return globalThis.fetch(new URL(pathname + search, fake.url), init);
      },
    });
    return new Jobs(t, "s");
  }

  it("E2B's answer for a deleted sandbox ends the handle as SandboxGoneError", async () => {
    const jobs = await endpoint([
      502,
      {
        sandboxId: "gonebox1",
        message: "The sandbox was not found",
        code: 502,
      },
    ]);
    const job = await jobs.get("j1");
    // A bounded wait, so that a kernel that did not end the handle fails here rather than waiting for ever.
    await expect(job.wait({ timeoutMs: 20_000 })).rejects.toBeInstanceOf(
      SandboxGoneError,
    );
  });

  it("Beyond's ended session ends it as SessionEndedError", async () => {
    const jobs = await endpoint([
      401,
      { code: "session_ended", message: "session ended" },
    ]);
    const job = await jobs.get("j1");
    await expect(job.wait({ timeoutMs: 20_000 })).rejects.toBeInstanceOf(
      SessionEndedError,
    );
  });

  it("a proxy's bare 502, or another sandbox's answer, is a busy front: the handle keeps waiting", async () => {
    for (
      const answer of [
        [502, { error: "bad gateway" }],
        [
          502,
          {
            sandboxId: "someoneelse",
            message: "The sandbox was not found",
            code: 502,
          },
        ],
      ] as Array<[number, unknown]>
    ) {
      const jobs = await endpoint(answer);
      const job = await jobs.get("j1");
      const e = await job.wait({ timeoutMs: 1200 }).catch((x: unknown) => x);
      expect(e).toBeInstanceOf(TimeoutError);
    }
  });

  it("the shell only parses: a body that is not JSON, or a field of another type, is a field that is not there", async () => {
    const k = await Kernel.load();
    const said = (status: number, body: string) =>
      k.authority(refusalOf(status, new TextEncoder().encode(body), "abc"));
    expect(
      said(
        502,
        "{\"sandboxId\":\"abc\",\"message\":\"The sandbox was not found\",\"code\":502}",
      ),
    ).toBe("sandbox_gone");
    expect(said(502, "not json")).toBe("none");
    expect(
      said(
        502,
        "{\"sandboxId\":\"abc\",\"message\":\"The sandbox was not found\",\"code\":\"502\"}",
      ),
    ).toBe("none");
    expect(said(401, "{\"code\":\"session_ended\"}")).toBe("session_ended");
    expect(said(401, "{\"code\":\"nope\"}")).toBe("none");
    // An endpoint that names no sandbox cannot be told it is gone.
    expect(
      k.authority(
        refusalOf(
          502,
          new TextEncoder().encode(
            "{\"sandboxId\":\"abc\",\"message\":\"The sandbox was not found\",\"code\":502}",
          ),
          "",
        ),
      ),
    ).toBe("none");
  });

  it("a job that is not there is still JobGoneError, never SandboxGone", async () => {
    const jobs = await endpoint([404, { error: "no such job" }]);
    const job = await jobs.get("j1");
    await expect(job.wait()).rejects.toBeInstanceOf(JobGoneError);
  });
});
