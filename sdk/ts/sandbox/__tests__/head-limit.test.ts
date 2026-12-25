/**
 * A request with no deadline of its own still has a limit on the wait for its answer to BEGIN, and none on the rest.
 * The limit is 60 s; the tests shorten it (`headTimeoutMs` plus `deadlineGraceMs`).
 */
import type { ServerResponse } from "node:http";
import { afterEach, describe, expect, it } from "vitest";
import { HttpTransport, Sandbox, TimeoutError } from "../src/index.js";
import { fakeEndpoint, ok } from "./fake-endpoint.js";
import type { Handler } from "./fake-endpoint.js";

const closers: Array<() => Promise<void>> = [];
afterEach(async () => {
  while (closers.length) await closers.pop()!();
});

/** The wait for a response head here: 200 ms. A late answer comes well after it. */
const LATE_MS = 700;
const MARK = "00ff00ff00ff00ff1a";

async function sandbox(handler: Handler) {
  const e = await fakeEndpoint(handler);
  closers.push(e.close);
  const sb = await Sandbox.connect({ url: e.url, deadlineGraceMs: 100 });
  (sb.transport as HttpTransport).headTimeoutMs = 100;
  return { sb, requests: e.requests };
}

const never: Handler = () => {};

const head = (res: ServerResponse, type: string, status = 200): void => {
  res.writeHead(status, { "content-type": type });
  res.flushHeaders();
};
const NDJSON = "application/x-ndjson";
const line = (v: unknown): string => `${JSON.stringify(v)}\n`;

/** A kept job's start, answered; every other request is `rest`'s. */
const started = (rest: Handler): Handler => (seen, res, req) => {
  const job = seen.body.job as Record<string, unknown> | undefined;
  if (job?.op !== "start") return rest(seen, res, req);
  res.writeHead(201, { "content-type": "application/json" });
  res.end(
    JSON.stringify({ started: 7, mark: MARK, key: job.idempotency_key }),
  );
};

const drain = async (s: AsyncIterable<unknown>): Promise<unknown[]> => {
  const all = [];
  for await (const x of s) all.push(x);
  return all;
};

async function until(done: () => boolean): Promise<void> {
  const end = Date.now() + 3000;
  while (!done()) {
    if (Date.now() > end) throw new Error("it never happened");
    await new Promise((r) => setTimeout(r, 10));
  }
}

describe("a request that is never answered", () => {
  it.each(
    [
      ["exec", (sb: Sandbox) => sb.exec("true")],
      [
        "exec with timeoutMs: Infinity",
        (sb: Sandbox) => sb.exec("true", [], { timeoutMs: Infinity }),
      ],
      ["stream", (sb: Sandbox) => drain(sb.stream("true"))],
      [
        "a follow of the logs",
        (sb: Sandbox) => drain(sb.logs({ follow: true })),
      ],
    ] as const,
  )("%s fails with TimeoutError", async (_, call) => {
    const { sb, requests } = await sandbox(never);
    const e = await call(sb).then(() => "answered", (e: unknown) => e);
    expect(e).toBeInstanceOf(TimeoutError);
    expect(String(e)).toContain("no answer within 200 ms");
    expect(requests).toHaveLength(1);
  }, 3000);

  it("a held start is sent again, with the same key", async () => {
    const { sb, requests } = await sandbox(never);
    const ctl = new AbortController();
    const p = sb.jobs.start("true", [], { hold: true, signal: ctl.signal })
      .catch((e: unknown) => e);
    await until(() => requests.length >= 2);
    ctl.abort();
    await p;
    const keys = requests.map((r) => r.headers["idempotency-key"]);
    expect(keys[0]).toBeTruthy();
    expect(new Set(keys).size).toBe(1);
  }, 5000);

  it.each(
    [
      ["output()", "output"],
      ["wait()", "wait"],
      ["waitForOutput()", "waitForOutput"],
    ] as const,
  )("a job's %s attaches again", async (_, op) => {
    const { sb, requests } = await sandbox(started(never));
    const job = await sb.jobs.start("true");
    const ctl = new AbortController();
    const o = { signal: ctl.signal };
    const p = (op === "output"
      ? drain(job.output(o))
      : op === "wait"
      ? job.wait(o)
      : job.waitForOutput("x", o)).catch((e: unknown) => e);
    const attaches = () =>
      requests.filter((r) => r.path.endsWith("/output")).length;
    await until(() => attaches() >= 2);
    ctl.abort();
    await p;
  }, 5000);
});

describe("the limit is on the response head only", () => {
  /** The head at once, the body after the limit has long passed: a command that says nothing for a while. */
  const slowBody = (type: string, body: string): Handler => (_, res) => {
    head(res, type);
    setTimeout(() => res.end(body), LATE_MS);
  };

  it("an exec's body may come late", async () => {
    const { sb } = await sandbox(
      slowBody("application/json", JSON.stringify(ok("late"))),
    );
    expect((await sb.exec("true")).stdoutText).toBe("late");
  });

  it("a stream's frames may come late", async () => {
    const { sb } = await sandbox(slowBody(NDJSON, line({ exit_code: 0 })));
    expect(await drain(sb.stream("true"))).toEqual([{ type: "exit", code: 0 }]);
  });

  it("an attach's end may come late", async () => {
    const { sb, requests } = await sandbox(started((_, res) => {
      head(res, NDJSON);
      res.write(line({ attached: { mark: MARK, from: 0 } }));
      setTimeout(() => res.end(line({ exit_code: 0 })), LATE_MS);
    }));
    const job = await sb.jobs.start("true");
    expect(await job.wait()).toMatchObject({ exitCode: 0 });
    expect(requests).toHaveLength(2);
  });

  it("a heartbeatSeconds of the caller's gives the head longer", async () => {
    const { sb, requests } = await sandbox(started((_, res) => {
      setTimeout(() => {
        head(res, NDJSON);
        res.end(
          line({ attached: { mark: MARK, from: 0 } }) + line({ exit_code: 0 }),
        );
      }, LATE_MS);
    }));
    const job = await sb.jobs.start("true");
    expect(await job.wait({ heartbeatSeconds: 240 })).toMatchObject({
      exitCode: 0,
    });
    expect(requests).toHaveLength(2);
  });

  const lateAnswer: Handler = (_, res) => {
    setTimeout(() => {
      res.writeHead(200, { "content-type": "application/json" });
      res.end(JSON.stringify(ok("done")));
    }, LATE_MS);
  };

  it("a caller's own timeoutMs is the limit instead", async () => {
    const { sb } = await sandbox(lateAnswer);
    const r = await sb.exec("true", [], { timeoutMs: 5000 });
    expect(r.stdoutText).toBe("done");
  });

  it("a large stdin has the time of an upload to be answered", async () => {
    const { sb } = await sandbox(lateAnswer);
    const r = await sb.exec("cat", [], {
      stdin: new Uint8Array(2 * 1024 * 1024),
    });
    expect(r.stdoutText).toBe("done");
  });
});
