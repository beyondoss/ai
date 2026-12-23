import { createServer } from "node:http";
import type { IncomingMessage, ServerResponse } from "node:http";
import type { AddressInfo } from "node:net";
import { afterEach, describe, expect, inject, it } from "vitest";
import {
  ConflictError,
  EndpointError,
  HttpTransport,
  InvalidRequestError,
  NotOfferedError,
  Sandbox,
  TransportError,
} from "../src/index.js";
import type { LogEntry, Logs, LogsOptions } from "../src/index.js";

// ---- a server that speaks the wire of `GET /v1/logs` ------------------------------------------

const T = "2026-12-22T17:00:00.000000000Z";
const line = (n: number): LogEntry => ({
  type: "line",
  t: T,
  job: "web",
  run: 1,
  stream: "stdout",
  offset: n,
  line: `n${n}`,
});
const lines = (from: number, to: number) =>
  Array.from({ length: to - from }, (_, i) => line(from + i));

/** What one `follow` connection does: by default it sends everything from the cursor, then stays open. */
interface Conn {
  /** Drop the connection after this many bytes of the body. */
  cut?: number;
  /** End the body cleanly instead of staying open. */
  end?: boolean;
  status?: number;
  retryAfter?: number;
  error?: unknown;
  /** The range is over: the last cursor frame says so, and the body ends. */
  over?: boolean;
}

/** A cursor is how many entries were given, and of which query. */
const cursorOf = (at: number, query: string) => `c.${at}.${query}`;

async function server(
  log: LogEntry[],
  script: Conn[] = [],
  batch = 3,
) {
  const seen: URLSearchParams[] = [];
  let closed = 0;
  const srv = createServer((req: IncomingMessage, res: ServerResponse) => {
    const url = new URL(req.url ?? "/", "http://x");
    const q = url.searchParams;
    seen.push(q);
    res.on("close", () => closed++);
    const fail = (status: number, code: string, headers = {}) => {
      res.writeHead(status, {
        "content-type": "application/json",
        ...headers,
      });
      res.end(JSON.stringify({ error: { code, message: `no: ${code}` } }));
    };
    if (req.method !== "GET" || url.pathname !== "/v1/logs") {
      return fail(404, "not_found");
    }
    const conn: Conn = script.shift() ?? {};
    if (conn.status !== undefined) {
      return fail(
        conn.status,
        conn.status === 409 ? "conflict" : "busy",
        conn.retryAfter ? { "retry-after": String(conn.retryAfter) } : {},
      );
    }
    const query = `${q.get("query") ?? ""}.${q.getAll("job").join("+")}`;
    let at = 0;
    const cursor = q.get("cursor");
    if (cursor !== null) {
      const [, n, ...rest] = cursor.split(".");
      if (rest.join(".") !== query) return fail(400, "cursor_query_mismatch");
      at = Number(n);
    }
    const tail = q.get("tail");
    const before = q.get("before");
    if (q.get("follow") === "true") {
      if (tail !== null) at = Math.max(0, log.length - Number(tail));
      let body = "{}\n";
      while (at < log.length) {
        const to = Math.min(at + batch, log.length);
        for (const e of log.slice(at, to)) body += `${JSON.stringify(e)}\n`;
        at = to;
        body += `${JSON.stringify({ cursor: cursorOf(at, query) })}\n`;
      }
      if (conn.over) {
        body += `${
          JSON.stringify({ cursor: cursorOf(at, query), end: true })
        }\n`;
      }
      if (conn.error !== undefined) {
        body += `${JSON.stringify({ error: conn.error })}\n`;
      }
      res.writeHead(200, { "content-type": "application/x-ndjson" });
      if (conn.cut !== undefined) {
        res.write(body.slice(0, conn.cut), () => res.socket?.destroy());
      } else if (conn.end || conn.over || conn.error !== undefined) {
        res.end(body);
      } else res.write(body);
      return;
    }
    // One JSON answer. A page is at most `batch` entries, whatever `limit` allows.
    let from: number;
    let to: number;
    let more: boolean;
    if (tail !== null || before !== null) {
      to = before === null ? log.length : Number(before);
      const want = Number(tail ?? 100);
      from = Math.max(0, to - Math.min(want, batch));
      more = to - from < want && from > 0;
    } else {
      from = at;
      to = Math.min(
        log.length,
        at + Math.min(batch, Number(q.get("limit") ?? batch)),
      );
      more = to < log.length;
    }
    res.writeHead(200, { "content-type": "application/json" });
    res.end(JSON.stringify({
      entries: log.slice(from, to),
      cursor: cursorOf(before === null ? to : log.length, query),
      before: from > 0 ? String(from) : null,
      more,
    }));
  });
  await new Promise<void>((r) => srv.listen(0, "127.0.0.1", r));
  const { port } = srv.address() as AddressInfo;
  const stop = () =>
    new Promise<void>((r) => {
      srv.closeAllConnections();
      srv.close(() => r());
    });
  stops.push(stop);
  const sandbox = new Sandbox(
    new HttpTransport({ url: `http://127.0.0.1:${port}/exec` }),
  );
  return { sandbox, seen, closed: () => closed };
}

const stops: Array<() => Promise<void>> = [];
afterEach(async () => {
  await Promise.all(stops.splice(0).map((s) => s()));
});

/** The first `n` entries of a follow, then leave. */
async function take(logs: Logs, n: number): Promise<LogEntry[]> {
  const got: LogEntry[] = [];
  for await (const e of logs) {
    got.push(e);
    if (got.length === n) break;
  }
  return got;
}

async function all(logs: Logs): Promise<LogEntry[]> {
  const got: LogEntry[] = [];
  for await (const e of logs) got.push(e);
  return got;
}

const offsets = (es: LogEntry[]) =>
  es.map((e) => (e.type === "line" ? e.offset : e.type));
const range = (from: number, to: number) =>
  Array.from({ length: to - from }, (_, i) => from + i);

const failure = async (p: Promise<unknown>) =>
  p.then(() => expect.unreachable("it did not fail"), (e: unknown) => e);

describe("logs without follow", () => {
  it("pages until `more` is false, with the same filters on every page", async () => {
    const s = await server(lines(0, 8));
    const logs = s.sandbox.logs({
      query: "level:>=warn",
      job: ["web", "api"],
      since: "10m",
      context: 2,
    });
    expect(offsets(await all(logs))).toEqual(range(0, 8));
    expect(s.seen).toHaveLength(3);
    for (const q of s.seen) {
      expect(q.get("scope")).toBe("default");
      expect(q.get("query")).toBe("level:>=warn");
      expect(q.getAll("job")).toEqual(["web", "api"]);
      expect(q.get("since")).toBe("10m");
      expect(q.get("context")).toBe("2");
    }
    expect(s.seen.map((q) => q.get("cursor")?.split(".")[1])).toEqual([
      undefined,
      "3",
      "6",
    ]);
    expect(logs.cursor).toBe("c.8.level:>=warn.web+api");
  });

  it("`limit` is the most lines in all, and the cursor goes on from there", async () => {
    const s = await server(lines(0, 8));
    const first = s.sandbox.logs({ limit: 5 });
    expect(offsets(await all(first))).toEqual(range(0, 5));
    expect(s.seen.map((q) => q.get("limit"))).toEqual(["5", "2"]);
    const rest = s.sandbox.logs({ cursor: first.cursor! });
    expect(offsets(await all(rest))).toEqual(range(5, 8));
  });

  it("a tail the sandbox cut short is filled with the pages before it, in order", async () => {
    const s = await server(lines(0, 20));
    const logs = s.sandbox.logs({ tail: 8 });
    expect(offsets(await all(logs))).toEqual(range(12, 20));
    expect(s.seen.map((q) => [q.get("tail"), q.get("before")])).toEqual([
      ["8", null],
      ["5", "17"],
      ["2", "14"],
    ]);
    expect(logs.truncated).toBe(false);
    expect(logs.before).toBe("12");
    expect(logs.cursor).toBe("c.20..");
  });

  it("every scope is asked for by name, and takes no scope", async () => {
    const s = await server([]);
    await all(s.sandbox.logs({ allScopes: true, job: "web" }));
    expect(s.seen[0]!.get("all_scopes")).toBe("true");
    expect(s.seen[0]!.has("scope")).toBe(false);
  });

  it("a cursor of another query is raised, never started over", async () => {
    const s = await server(lines(0, 4));
    const e = await failure(
      all(s.sandbox.logs({ query: "a", cursor: "c.1.b." })),
    );
    expect(e).toBeInstanceOf(InvalidRequestError);
    expect(String(e)).toContain("cursor_query_mismatch");
    expect(s.seen).toHaveLength(1);
  });

  it("an endpoint with no logs route is `not_offered`", async () => {
    const s = await server([], [{ status: 404 }]);
    expect(await failure(all(s.sandbox.logs()))).toBeInstanceOf(
      NotOfferedError,
    );
  });
});

describe("logs with follow", () => {
  const follow: LogsOptions = { follow: true, query: "x" };

  it(
    "goes on from the last cursor after a cut at ANY byte: nothing lost, nothing repeated",
    async () => {
      const log = lines(0, 7);
      const whole = [log.slice(0, 3), log.slice(3, 6), log.slice(6)].reduce(
        (n, b, i) =>
          n + b.map((e) => `${JSON.stringify(e)}\n`).join("").length
          + `${JSON.stringify({ cursor: cursorOf([3, 6, 7][i]!, "x.") })}\n`
            .length,
        "{}\n".length,
      );
      const at = async (cut: number) => {
        // The first connection breaks at `cut`; the second at once; the third is whole.
        const s = await server(log, [{ cut }, { cut: 1 }]);
        const got = await take(s.sandbox.logs(follow), 7);
        expect(offsets(got), `cut at byte ${cut}`).toEqual(range(0, 7));
      };
      // Every byte of the body, many at a time: each waits its own backoffs out.
      for (let from = 1; from < whole; from += 64) {
        await Promise.all(range(from, Math.min(from + 64, whole)).map(at));
      }
    },
    60_000,
  );

  it("a cut between a line and its cursor frame drops the line and reads it again", async () => {
    const log = lines(0, 6);
    const first = "{}\n"
      + log.slice(0, 3).map((e) => `${JSON.stringify(e)}\n`).join("")
      + `${JSON.stringify({ cursor: cursorOf(3, "x.") })}\n`
      + `${JSON.stringify(log[3])}\n`;
    const s = await server(log, [{ cut: first.length }]);
    const logs = s.sandbox.logs({ ...follow, tail: 100 });
    expect(offsets(await take(logs, 6))).toEqual(range(0, 6));
    // The reconnect is from the cursor, without the `tail` that began the read.
    expect(s.seen[1]!.get("cursor")).toBe("c.3.x.");
    expect(s.seen[1]!.has("tail")).toBe(false);
    expect(s.seen[1]!.get("follow")).toBe("true");
    expect(s.seen[1]!.get("query")).toBe("x");
    expect(logs.cursor).toBe("c.6.x.");
  });

  it("a stream that ends is opened again, and a busy answer is waited out", async () => {
    const log = lines(0, 3);
    const said: number[] = [];
    const s = await server(log, [{ end: true }, { status: 503 }, {
      status: 429,
      retryAfter: 1,
    }]);
    const logs = s.sandbox.logs({
      ...follow,
      onReconnecting: (r) => {
        said.push(r.attempts);
        if (said.length === 1) log.push(line(3));
      },
    });
    const started = Date.now();
    expect(offsets(await take(logs, 4))).toEqual(range(0, 4));
    expect(said).toEqual([1, 2, 3]);
    expect(Date.now() - started).toBeGreaterThanOrEqual(1000);
  });

  it("the cursor covers what you were given: left inside a batch it repeats that batch, never skips", async () => {
    const s = await server(lines(0, 9));
    const logs = s.sandbox.logs(follow);
    await take(logs, 5);
    expect(logs.cursor).toBe("c.3.x.");
    const again = s.sandbox.logs({ ...follow, cursor: logs.cursor! });
    expect(offsets(await take(again, 6))).toEqual(range(3, 9));
    // The last entry of a batch carries its cursor.
    const whole = s.sandbox.logs(follow);
    await take(whole, 6);
    expect(whole.cursor).toBe("c.6.x.");
  });

  it("leaving the loop closes the connection", async () => {
    const s = await server(lines(0, 3));
    await take(s.sandbox.logs(follow), 1);
    await expect.poll(s.closed).toBe(1);
  });

  it("an abort ends a follow that has nothing to say, and closes it", async () => {
    const s = await server(lines(0, 2));
    const stop = new AbortController();
    const got: LogEntry[] = [];
    for await (const e of s.sandbox.logs({ ...follow, signal: stop.signal })) {
      got.push(e);
      if (got.length === 2) setTimeout(() => stop.abort(), 20);
    }
    expect(got).toHaveLength(2);
    await expect.poll(s.closed).toBe(1);
    expect(s.seen).toHaveLength(1);
  });

  it("`limit` ends the follow", async () => {
    const s = await server(lines(0, 9));
    expect(offsets(await all(s.sandbox.logs({ ...follow, limit: 4 })))).toEqual(
      range(0, 4),
    );
  });

  it("an error frame is raised", async () => {
    for (
      const [error, kind] of [
        ["the cursor is past the end", ConflictError],
        [{ code: "conflict", message: "past" }, ConflictError],
        [{ code: "cursor_query_mismatch", message: "q" }, InvalidRequestError],
        [{ code: "internal_error", message: "i" }, EndpointError],
      ] as const
    ) {
      const s = await server(lines(0, 2), [{ error }]);
      expect(await failure(all(s.sandbox.logs(follow)))).toBeInstanceOf(kind);
      expect(s.seen).toHaveLength(1);
    }
  });

  it("a `409` on a reconnect is raised, never hidden by starting over", async () => {
    const s = await server(lines(0, 3), [{ end: true }, { status: 409 }]);
    const got: LogEntry[] = [];
    const e = await failure((async () => {
      for await (const x of s.sandbox.logs(follow)) got.push(x);
    })());
    expect(e).toBeInstanceOf(ConflictError);
    expect(got).toHaveLength(3);
    expect(s.seen).toHaveLength(2);
  });

  it("an endpoint that was never reached fails at once", async () => {
    const sb = new Sandbox(
      new HttpTransport({ url: "http://127.0.0.1:1/exec" }),
    );
    expect(await failure(all(sb.logs(follow)))).toBeInstanceOf(TransportError);
  });

  it("ends when the sandbox says the range is over", async () => {
    const s = await server(lines(0, 5), [{ over: true }]);
    const logs = s.sandbox.logs({ ...follow, until: "1m" });
    expect(offsets(await all(logs))).toEqual(range(0, 5));
    expect(s.seen).toHaveLength(1);
    expect(s.seen[0]!.get("until")).toBe("1m");
    expect(logs.cursor).toBe("c.5.x.");
  });

  it("a cut just before the end frame is a drop: it resumes, then ends", async () => {
    const log = lines(0, 3);
    const sent = "{}\n" + log.map((e) => `${JSON.stringify(e)}\n`).join("")
      + `${JSON.stringify({ cursor: cursorOf(3, "x.") })}\n`;
    // The reconnect has nothing left in the range: only the end frame.
    const s = await server(log, [{ over: true, cut: sent.length }, {
      over: true,
    }]);
    expect(offsets(await all(s.sandbox.logs({ ...follow, until: "1m" }))))
      .toEqual(range(0, 3));
    expect(s.seen).toHaveLength(2);
    expect(s.seen[1]!.get("cursor")).toBe("c.3.x.");
    expect(s.seen[1]!.get("until")).toBe("1m");
  });

  it("resumed past `until` it gives nothing and ends", async () => {
    const s = await server(lines(0, 3), [{ over: true }]);
    const logs = s.sandbox.logs({ ...follow, until: "1m", cursor: "c.3.x." });
    expect(await all(logs)).toEqual([]);
    expect(logs.cursor).toBe("c.3.x.");
    expect(s.seen).toHaveLength(1);
  });

  it("a gap may not know its size", async () => {
    const gap = { type: "gap", t: T, job: "web", run: 1 } as const;
    const s = await server([gap, line(0)]);
    expect(await all(s.sandbox.logs())).toEqual([gap, line(0)]);
  });
});

// ---- the real execd: reading without `follow` -------------------------------------------------

const execd = inject("execd");

(execd ? describe : describe.skip)("logs against a loopback execd", () => {
  it("reads output and exits in order, pages, and goes on from a cursor", async () => {
    const sb = await Sandbox.connect({
      url: execd!.url,
      token: execd!.token,
      scope: `logs-${process.pid}`,
    });
    const run = async (script: string) => {
      const job = await sb.jobs.start("sh", ["-c", script]);
      await job.wait();
      return job;
    };
    const job = await run("echo one; echo two; exit 3");
    const first = sb.logs({ tail: 10_000 });
    const got = await all(first);
    expect(got.map((e) => e.type === "line" ? e.line : e.type)).toEqual([
      "started",
      "one",
      "two",
      "exited",
    ]);
    expect(got[3]).toMatchObject({ type: "exited", code: 3, job: job.id });

    // Past a page of the server's own size: every line comes, once.
    await run("seq 1 2500");
    const next = sb.logs({ cursor: first.cursor! });
    const nums = (await all(next)).flatMap((e) =>
      e.type === "line" ? [e.line] : []
    );
    expect(nums).toEqual(range(1, 2501).map(String));
    expect(await all(sb.logs({ cursor: next.cursor! }))).toEqual([]);

    const some = sb.logs({ limit: 7 });
    expect((await all(some)).filter((e) => e.type === "line")).toHaveLength(7);

    const wrong = await failure(
      all(sb.logs({ cursor: first.cursor!, job: "other" })),
    );
    expect(wrong).toBeInstanceOf(InvalidRequestError);
    expect(String(wrong)).toContain("cursor_query_mismatch");
  });
});
