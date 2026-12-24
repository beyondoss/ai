import { connect as dial, createServer } from "node:net";
import type { Server, Socket } from "node:net";
import { setTimeout as sleep } from "node:timers/promises";
import { afterEach, describe, expect, inject, it } from "vitest";
import { HttpTransport, refusalOf } from "../src/http.js";
import {
  InvalidRequestError,
  JobGoneError,
  Sandbox,
  SandboxGoneError,
  SessionEndedError,
  TimeoutError,
} from "../src/index.js";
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

describe("the backend's own word that the sandbox is gone ends a handle", () => {
  const E2B = "https://8081-gonebox1.e2b.app/exec";

  /** A job endpoint (list and attach) whose attach answers `answer`, reached under a URL named like an E2B sandbox's. */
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
    const url = "https://8081-abc.e2b.app/exec";
    const said = (status: number, body: string) =>
      k.authority(refusalOf(status, new TextEncoder().encode(body), url));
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
          "http://127.0.0.1:1/exec",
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
