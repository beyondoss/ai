import { afterEach, describe, expect, it } from "vitest";
import { text, utf8 } from "../src/bytes.js";
import {
  ConflictError,
  DiskFullError,
  IoError,
  JobExistsError,
  JobGoneError,
  KeyConflictError,
  NotFoundError,
  ProtocolError,
  StdinClosedError,
  StdinGapError,
} from "../src/errors.js";
import { decodeJobLine, HttpTransport } from "../src/http.js";
import { JobCalls } from "../src/job-calls.js";
import { Jobs } from "../src/jobs.js";
import { silenceMs } from "../src/transport.js";
import { fakeEndpoint, json, refused } from "./fake-endpoint.js";

const closers: Array<() => Promise<void>> = [];
afterEach(async () => {
  while (closers.length) await closers.pop()!();
});
const b64 = (s: string) => Buffer.from(s).toString("base64");
const line = (v: unknown) => utf8(JSON.stringify(v));

/** An endpoint that keeps start keys echoes the one it was sent beside `started`. */
function echoKey(b: any, v: any): unknown {
  const k = b?.job?.idempotency_key;
  return k !== undefined && v !== null && typeof v === "object"
      && "started" in v && !("key" in v)
    ? { ...v, key: k }
    : v;
}

describe("job frames keep their stream", () => {
  it("decodes stdout and stderr frames apart, and the stdin echo", () => {
    expect(decodeJobLine(line({ stdout: b64("a") }))).toMatchObject({
      frame: { t: "output", len: 1 },
      stream: "stdout",
    });
    expect(decodeJobLine(line({ stderr: b64("b") }))).toMatchObject({
      frame: { t: "output", len: 1 },
      stream: "stderr",
    });
    expect(decodeJobLine(line({ started: 7, stdin: true }))).toMatchObject({
      pgid: 7,
      frame: { t: "started", stdin: true },
    });
    expect(decodeJobLine(line({ started: 7 }))).toMatchObject({
      frame: { t: "started", stdin: false },
    });
    expect(decodeJobLine(line({ shell_exit: 3 })).frame).toEqual({
      t: "shellExit",
      code: 3,
    });
  });

  it("reads the time a final frame carries, leaves it absent when the endpoint sends none, and refuses a malformed one", () => {
    expect(
      decodeJobLine(line({ exit_code: 3, ended: 1700000000 })),
    ).toMatchObject({ frame: { t: "exit", code: 3 }, ended: 1700000000 });
    expect(
      decodeJobLine(line({ signal: 9, ended: 1700000001 })),
    ).toMatchObject({ frame: { t: "exit", signal: 9 }, ended: 1700000001 });
    // Absent stays absent: never this client's clock.
    expect(decodeJobLine(line({ exit_code: 3 })).ended).toBeUndefined();
    for (const ended of [-1, 1.5, "1700000000", null]) {
      expect(decodeJobLine(line({ exit_code: 0, ended })).frame).toEqual({
        t: "bad",
      });
    }
  });

  it("reads a final frame's oom_killed, and leaves it absent when the endpoint sends none", () => {
    for (const last of [{ exit_code: 137 }, { signal: 9 }]) {
      for (const oom_killed of [true, false]) {
        expect(decodeJobLine(line({ ...last, oom_killed, ended: 1 })))
          .toMatchObject({ oomKilled: oom_killed, ended: 1 });
      }
      expect("oomKilled" in decodeJobLine(line(last))).toBe(false);
      expect("oomKilled" in decodeJobLine(line({ ...last, oom_killed: null })))
        .toBe(false);
    }
  });

  it("reads the mark an endpoint echoes, and says `bad` for what is not a frame", () => {
    expect(
      decodeJobLine(line({ attached: { mark: "00ff", from: 9 } })).frame,
    ).toEqual({ t: "attached", mark: "00ff", from: 9 });
    expect(decodeJobLine(line({ started: 7, mark: "00ff" })).frame).toEqual({
      t: "started",
      mark: "00ff",
      stdin: false,
      pty: false,
      key: false,
    });
    expect(
      decodeJobLine(line({ started: 7, mark: "00ff", key: "k" }), "k").frame,
    ).toMatchObject({ key: true });
    expect(
      decodeJobLine(line({ started: 7, mark: "00ff", key: "j" }), "k").frame,
    ).toMatchObject({ key: false });
    for (
      const v of [
        { error: "boom" },
        { gap: -1 },
        { exit_code: 1.5 },
        {
          timed_out: true,
        },
      ]
    ) {
      expect(decodeJobLine(line(v)).frame).toEqual({ t: "bad" });
    }
    expect(decodeJobLine(utf8("{nope")).frame).toEqual({ t: "bad" });
  });
});

describe("job ops over HTTP", () => {
  async function jobs(answer: (body: any) => [number, unknown]) {
    const seen: any[] = [];
    const e = await fakeEndpoint((r, res) => {
      const b = r.body as any;
      seen.push(b);
      const [status, v] = answer(b);
      json(res, status, echoKey(b, v));
    });
    closers.push(e.close);
    return { t: new HttpTransport({ url: e.url }), seen };
  }

  it("reads a job read's oom_killed", async () => {
    const { t } = await jobs(() => [200, {
      state: "ended",
      code: 137,
      oom_killed: true,
      offset: 0,
      end: 0,
      data: "",
    }]);
    expect((await t.jobs.read("s", "aa", 0, 10)).oomKilled).toBe(true);
  });

  it("reads stderr_ranges", async () => {
    const { t } = await jobs(() => [200, {
      state: "ended",
      code: 0,
      offset: 0,
      end: 9,
      data: b64("AAABBBCCC"),
      stderr_ranges: [[3, 3]],
    }]);
    const c = await t.jobs.read("s", "aa", 0, 100);
    expect(c.stderrRanges).toEqual([[3, 3]]);
    expect(text(c.data)).toBe("AAABBBCCC");
  });

  it("writes positionally and maps the errors", async () => {
    const { t, seen } = await jobs((b) =>
      b.job.at === 0
        ? [200, { written: 3 }]
        : b.job.at === 1
        ? [409, {
          error: {
            code: "stdin_closed",
            message: "stdin is closed",
            written: 3,
          },
        }]
        : [404, { error: { code: "job_not_found", message: "no such job" } }]
    );
    expect(await t.jobs.writeStdin("s", "aa", 0, utf8("abc"), true)).toEqual({
      written: 3,
      closed: false,
    });
    expect(seen[0].job).toMatchObject({ op: "write", at: 0, eof: true });
    const kind = async (p: Promise<unknown>) =>
      p.then(() => "ok", (e) => e.kind);
    expect(await kind(t.jobs.writeStdin("s", "aa", 1, utf8("x"), false))).toBe(
      "conflict",
    );
    expect(await kind(t.jobs.writeStdin("s", "aa", 2, utf8("x"), false))).toBe(
      "not_found",
    );
    expect(
      await kind(
        t.jobs.writeStdin("s", "aa", 0, new Uint8Array(128 * 1024 + 1), false),
      ),
    ).toBe("invalid_request");
  });

  it("a busy answer or a short write is waited out and the same position sent again", async () => {
    let busy = 1;
    const { t, seen } = await jobs((b) => {
      if (b.job.op !== "write") return [200, {}];
      if (busy-- > 0) {
        return [429, {
          error: { code: "too_many_writes", message: "too many writes wait" },
        }];
      }
      // The endpoint takes two bytes of a request, then the rest.
      return b.job.at === 5 ? [200, { written: 7 }] : [200, { written: 9 }];
    });
    const w = await t.jobs.writeStdin("s", "aa", 5, utf8("abcd"), true);
    expect(w).toEqual({ written: 9, closed: false });
    const sent = seen.filter((b) => b.job.op === "write").map((b) => [
      b.job.at,
      text(Buffer.from(b.job.data, "base64")),
    ]);
    // 429: the same bytes at the same position; the short write: the rest from what the endpoint holds.
    expect(sent).toEqual([[5, "abcd"], [5, "abcd"], [7, "cd"]]);
  });

  it("signals by name only", async () => {
    const { t, seen } = await jobs(() => [200, { sent: ["aa"] }]);
    expect(await t.jobs.signal("s", ["aa"], "SIGINT")).toEqual(["aa"]);
    expect(seen[0].job).toMatchObject({ op: "signal", signal: "SIGINT" });
    await expect(t.jobs.signal("s", ["aa"], "SIGSTOP")).rejects.toMatchObject({
      kind: "invalid_request",
    });
  });

  it("sends no env, and no start, to an endpoint from before /v1", async () => {
    // Such an endpoint takes every POST as its own exec request and answers any other method 405.
    const e = await fakeEndpoint((r, res) => {
      if (r.method !== "POST") return json(res, 405, { error: "POST" });
      json(res, 200, { exit_code: 0, stdout: "", stderr: "" });
    }, { v1: false });
    closers.push(e.close);
    const t = new HttpTransport({ url: e.url });
    await expect(t.run("true", [], { env: { A: "1" } })).rejects.toMatchObject({
      kind: "not_offered",
    });
    await expect(new JobCalls(t).start("s", "aa", { command: "true" })).rejects
      .toMatchObject({ kind: "not_offered" });
    expect(e.requests.filter((r) => r.method === "POST")).toEqual([]);
  });

  it("sends an idempotency key: one per start call, the caller's when given, checked", async () => {
    const { t, seen } = await jobs(() => [200, { started: 5, mark: "0a" }]);
    const jobsApi = new JobCalls(t);
    await jobsApi.start("s", "aa", { command: "true" });
    await jobsApi.start("s", "ab", { command: "true" });
    const [first, second] = seen.map((b) => b.job.idempotency_key);
    expect(first).not.toEqual(second);
    for (const k of [first, second]) {
      expect(k).toMatch(/^[0-9A-Za-z._:-]{1,128}$/);
    }
    await jobsApi.start("s", "ac", {
      command: "true",
      idempotencyKey: "deploy-2026-11-24",
    });
    expect(seen[2].job.idempotency_key).toBe("deploy-2026-11-24");
    for (const bad of ["", "a b", "k/1", "k".repeat(129)]) {
      await expect(
        jobsApi.start("s", "ad", { command: "true", idempotencyKey: bad }),
      ).rejects.toMatchObject({ kind: "invalid_request" });
    }
    expect(seen).toHaveLength(3);
  });

  it("an endpoint that ignores start keys is not_offered: a kept start is stopped, a held one is let go", async () => {
    const ops: string[] = [];
    const k = await fakeEndpoint((r, res) => {
      const op = (r.body as any).job.op as string;
      ops.push(op);
      json(
        res,
        200,
        op === "start" ? { started: 5, mark: "0a" } : { survivors: [] },
      );
    });
    closers.push(k.close);
    await expect(
      new JobCalls(new HttpTransport({ url: k.url })).start("s", "aa", {
        command: "true",
      }),
    ).rejects.toMatchObject({ kind: "not_offered" });
    expect(ops).toEqual(["start", "delete"]);
    const e = await fakeEndpoint((_r, res) => {
      res.writeHead(200, { "content-type": "application/x-ndjson" });
      res.end("{\"started\":42,\"mark\":\"00ff\"}\n{\"exit_code\":0}\n");
    });
    closers.push(e.close);
    await expect((async () => {
      for await (
        const _ of new JobCalls(new HttpTransport({ url: e.url })).startHeld(
          "s",
          "aa",
          {
            command: "true",
          },
        )
      );
    })()).rejects.toMatchObject({ kind: "not_offered" });
  });

  it("kills a job whose stdin_open was ignored", async () => {
    const { t, seen } = await jobs((b) =>
      b.job.op === "start"
        ? [200, { started: 5, mark: "0a1b" }]
        : [200, { survivors: [] }]
    );
    await expect(
      new JobCalls(t).start("s", "aa", { command: "cat", stdinOpen: true }),
    ).rejects.toMatchObject({ kind: "not_offered" });
    expect(seen.map((b) => b.job.op)).toEqual(["start", "delete"]);
  });
});

describe("typed job errors (each a subclass of today's kind)", () => {
  async function failing(status: number, body: unknown) {
    const e = await fakeEndpoint((_r, res) => json(res, status, body));
    closers.push(e.close);
    return new HttpTransport({ url: e.url });
  }
  const fail = (p: Promise<unknown>) => p.then(() => undefined, (e) => e);

  it("start: a 409 key_conflict is KeyConflictError, a ConflictError that is not JobExistsError", async () => {
    const e = await fail(
      new JobCalls(
        await failing(409, {
          error: {
            code: "key_conflict",
            message: "the key was used for a different command or id",
          },
        }),
      ).start("s", "aa", { command: "true" }),
    );
    expect(e).toBeInstanceOf(KeyConflictError);
    expect(e).toBeInstanceOf(ConflictError);
    expect(e).not.toBeInstanceOf(JobExistsError);
  });

  it("start: 409 is JobExistsError, 507 is DiskFullError", async () => {
    const exists = await fail(
      new JobCalls(
        await failing(409, {
          error: { code: "job_exists", message: "the job exists" },
        }),
      ).start(
        "s",
        "aa",
        {
          command: "true",
        },
      ),
    );
    expect(exists).toBeInstanceOf(JobExistsError);
    expect(exists).toBeInstanceOf(ConflictError);
    expect(exists).toMatchObject({ kind: "conflict", id: "aa" });
    const full = await fail(
      new JobCalls(await failing(507, { error: "the sandbox's disk is full" }))
        .start(
          "s",
          "aa",
          { command: "true" },
        ),
    );
    expect(full).toBeInstanceOf(DiskFullError);
    expect(full).toBeInstanceOf(IoError);
    expect(full).toMatchObject({ kind: "io" });
  });

  it("attach 404 and read `gone` are the same JobGoneError (a NotFoundError)", async () => {
    const t = await failing(404, {
      error: { code: "job_not_found", message: "no such job" },
    });
    const gone = await fail(
      (async () => {
        for await (const _ of new JobCalls(t).follow("s", "aa", 0)) {
          /* none */
        }
      })(),
    );
    expect(gone).toBeInstanceOf(JobGoneError);
    expect(gone).toBeInstanceOf(NotFoundError);
    expect(gone).toMatchObject({ kind: "not_found", id: "aa" });
    const read = await failing(200, {
      state: "gone",
      code: null,
      offset: 0,
      end: 0,
      data: "",
    });
    // Level 3 keeps the wire's `gone`; level 2 says JobGoneError.
    expect(await read.jobs.read("s", "aa", 0, 10)).toMatchObject({
      state: "gone",
    });
    const sb = new JobCalls(read);
    expect(await fail(sb.read("s", "aa"))).toBeInstanceOf(JobGoneError);
  });

  it("stdin: told apart as the reference client tells them (jobs_native.rs write_stdin)", async () => {
    const w = (status: number, body: unknown) =>
      failing(status, body).then((t) =>
        fail(t.jobs.writeStdin("s", "aa", 0, utf8("x"), false))
      );
    const never = await w(409, {
      error: { code: "no_stdin", message: "the job has no stdin" },
    });
    expect(never).toBeInstanceOf(StdinClosedError);
    expect(never).toMatchObject({ reason: "never_opened", kind: "conflict" });
    const closed = await w(409, {
      error: { code: "stdin_closed", message: "stdin is closed", written: 7 },
    });
    expect(closed).toBeInstanceOf(StdinClosedError);
    expect(closed).toMatchObject({ reason: "closed", written: 7 });
    const gap = await w(409, {
      error: { code: "gap", message: "gap", written: 2 },
    });
    expect(gap).toBeInstanceOf(StdinGapError);
    expect(gap).toMatchObject({ written: 2 });
    for (const e of [never, closed, gap]) {
      expect(e).toBeInstanceOf(ConflictError);
    }
    const hung = await w(409, {
      error: {
        code: "terminal_hung_up",
        message: "the terminal hung up",
        written: 4,
      },
    });
    expect(hung).toMatchObject({ reason: "hung_up", written: 4 });
    const big = await w(413, {
      error: { code: "too_large", message: "a write is at most 131072 bytes" },
    });
    expect(big).toMatchObject({ kind: "invalid_request" });
    const gone = await w(404, {
      error: { code: "job_not_found", message: "no such job" },
    });
    expect(gone).toBeInstanceOf(JobGoneError);
    const odd = await w(500, {
      error: { code: "internal_error", message: "boom" },
    });
    expect(odd).toMatchObject({ kind: "endpoint", status: 500 });
    const none = await w(404, {
      error: { code: "job_not_found", message: "no such job" },
    });
    expect(none).toBeInstanceOf(JobGoneError);
  });
});

describe("the wire options, under their wire names", () => {
  async function recorder(answer: unknown = {}) {
    const e = await fakeEndpoint((_r, res) => json(res, 200, answer));
    closers.push(e.close);
    return { t: new HttpTransport({ url: e.url }), e };
  }

  it("keep, seen and kill/wipe grace_ms", async () => {
    const { t, e } = await recorder({ survivors: [] });
    await t.jobs.keep("s", "aa", { num: 3, kind: "background", seen: 120 });
    await t.jobs.seen("s", "aa", 9);
    await t.jobs.kill("s", ["aa"], { remove: true, graceMs: 2500 });
    await t.jobs.wipe("s", { graceMs: 7 });
    expect(e.requests.map((r) => [r.method, r.path, r.query])).toEqual([
      ["PATCH", "/v1/jobs/aa", { scope: "s" }],
      ["PATCH", "/v1/jobs/aa", { scope: "s" }],
      ["DELETE", "/v1/jobs/aa", { scope: "s", grace_ms: "2500" }],
      ["DELETE", "/v1/jobs", { scope: "s", grace_ms: "7" }],
    ]);
    // An absent `notify` would leave the old one, so `keep` names it: `null` removes it.
    expect(e.requests.slice(0, 2).map((r) => r.body.job)).toEqual([
      {
        op: "keep",
        scope: "s",
        id: "aa",
        kept: true,
        notify: null,
        num: 3,
        kind: "background",
        seen: 120,
      },
      { op: "seen", scope: "s", id: "aa", seen: 9 },
    ]);
    // Layer 2: the default is 300 ms, and a named grace goes through.
    const jobs = new JobCalls(t);
    await jobs.kill("s", ["aa"]);
    await jobs.kill("s", ["aa"], { graceMs: 50 });
    await jobs.wipe("s", { graceMs: 20 });
    const graces = e.requests.slice(4).map((r) => (r.body.job as any).grace_ms);
    expect(graces).toEqual([300, 50, 20]);
  });

  it("a held start sends hold: true with stream, and the heartbeat header", async () => {
    const e = await fakeEndpoint((r, res) => {
      res.writeHead(200, { "content-type": "application/x-ndjson" });
      const key = (r.body as any).job.idempotency_key;
      res.end(
        `{"started":42,"mark":"00ff","key":"${key}"}\n{"exit_code":0}\n`,
      );
    });
    closers.push(e.close);
    const t = new HttpTransport({ url: e.url });
    const frames = [];
    for await (
      const f of new JobCalls(t).startHeld("s", "aa", { command: "true" }, {
        heartbeatSeconds: 60,
      })
    ) frames.push(f);
    expect(frames.map((f) => f.type)).toEqual(["started", "exit"]);
    expect(e.requests[0]!.body).toMatchObject({
      stream: true,
      job: { op: "start", hold: true },
    });
    expect(e.requests[0]!.headers["keepalive-ping-interval"]).toBe("60");
  });

  it("Keepalive-Ping-Interval is 1 to 240 whole seconds, checked before anything is sent", async () => {
    const { t, e } = await recorder({ jobs: [] });
    await t.jobs.list("s", { heartbeatSeconds: 240 });
    expect(e.requests[0]!.headers["keepalive-ping-interval"]).toBe("240");
    await t.jobs.list("s");
    expect(e.requests[1]!.headers["keepalive-ping-interval"]).toBeUndefined();
    for (const bad of [0, 241, 1.5, -1, Number.NaN]) {
      await expect(t.jobs.list("s", { heartbeatSeconds: bad })).rejects
        .toMatchObject({ kind: "invalid_request" });
    }
    expect(e.requests).toHaveLength(2);
  });

  it("the silence limit follows the heartbeat the request chose", () => {
    expect(silenceMs()).toBe(30_000);
    expect(silenceMs(1)).toBe(30_000);
    expect(silenceMs(5)).toBe(30_000);
    // A 60 s beat would be killed by today's 30 s limit; two beats and slack hold.
    expect(silenceMs(60)).toBe(130_000);
    expect(silenceMs(240)).toBe(490_000);
  });
});

describe("the mark on the wire", () => {
  async function answering(
    answer: (b: { job: Record<string, unknown> }) => [number, unknown],
  ) {
    const bodies: Array<{ job: Record<string, any> }> = [];
    const e = await fakeEndpoint((r, res) => {
      const b = r.body as { job: Record<string, any> };
      bodies.push(b);
      const [status, v] = answer(b);
      json(res, status, echoKey(b, v));
    });
    closers.push(e.close);
    return { t: new HttpTransport({ url: e.url }), bodies };
  }

  it("a job id may hold `-` and `_` and be 64 long, and no more", async () => {
    const { t } = await answering(() => [200, { started: 5, mark: "0a" }]);
    const jobs = new JobCalls(t);
    for (const ok of ["a-b_c", "-", "_", "z".repeat(64)]) {
      expect(await jobs.start("s", ok, { command: "true" })).toEqual({
        pgid: 5,
        mark: "0a",
      });
    }
    for (const bad of ["", "A", "a.b", "a/b", "z".repeat(65)]) {
      await expect(jobs.start("s", bad, { command: "true" })).rejects
        .toMatchObject({ kind: "invalid_request" });
    }
  });

  it("start without a mark is not_offered; held start too", async () => {
    const { t } = await answering(() => [200, { started: 5 }]);
    await expect(new JobCalls(t).start("s", "aa", { command: "true" })).rejects
      .toMatchObject({ kind: "not_offered" });
    const e = await fakeEndpoint((_r, res) => {
      res.writeHead(200, { "content-type": "application/x-ndjson" });
      res.end("{\"started\":42}\n{\"exit_code\":0}\n");
    });
    closers.push(e.close);
    const h = new HttpTransport({ url: e.url });
    await expect((async () => {
      for await (
        const _ of new JobCalls(h).startHeld("s", "aa", { command: "true" })
      ) {
        /* none */
      }
    })()).rejects.toMatchObject({ kind: "not_offered" });
  });

  it("list carries mark, command, args and the output window", async () => {
    const { t } = await answering(() => [
      200,
      {
        jobs: [{
          id: "aa",
          state: "running",
          code: null,
          mark: "0a1b",
          command: "sh",
          args: ["-c", "x"],
          outputStart: 2,
          outputEnd: 9,
        }],
      },
    ]);
    expect((await t.jobs.list("s"))[0]).toMatchObject({
      mark: "0a1b",
      command: "sh",
      args: ["-c", "x"],
      outputStart: 2,
      outputEnd: 9,
    });
  });

  it("a list entry that names no mark, command or args is not_offered", async () => {
    for (const drop of ["mark", "command", "args"]) {
      const entry: Record<string, unknown> = {
        id: "aa",
        state: "running",
        code: null,
        mark: "m1",
        command: "sh",
        args: [],
      };
      delete entry[drop];
      const { t } = await answering(() => [200, { jobs: [entry] }]);
      await expect(t.jobs.list("s")).rejects.toMatchObject({
        kind: "not_offered",
      });
    }
  });

  async function attaching(body: string) {
    const bodies: Array<{ job: Record<string, any> }> = [];
    const e = await fakeEndpoint((r, res) => {
      bodies.push(r.body as { job: Record<string, any> });
      res.writeHead(200, { "content-type": "application/x-ndjson" });
      res.end(body);
    });
    closers.push(e.close);
    return { jobs: new JobCalls(new HttpTransport({ url: e.url })), bodies };
  }

  it("attach sends mark and output, yields `attached` first, and collect exposes it", async () => {
    const { jobs, bodies } = await attaching(
      "{\"attached\":{\"mark\":\"0a1b\",\"from\":4}}\n{\"exit_code\":0}\n",
    );
    const out = await jobs.collect("s", "aa", 4, {
      mark: "0a1b",
      output: false,
    });
    expect(out.attached).toEqual({ mark: "0a1b", from: 4 });
    expect(bodies[0]!.job).toMatchObject({
      op: "attach",
      offset: 4,
      mark: "0a1b",
      output: false,
    });
    const frames = [];
    for await (const f of jobs.follow("s", "aa")) frames.push(f.type);
    // The stream starts at 4 for a follow from 0: the kernel tells the consumer of the 4 bytes between.
    expect(frames).toEqual(["attached", "gap", "exit"]);
    expect(bodies[1]!.job).not.toHaveProperty("mark");
  });

  it("an attach that does not begin with `attached` is not_offered", async () => {
    const { jobs } = await attaching("{\"exit_code\":0}\n");
    await expect(jobs.collect("s", "aa")).rejects.toMatchObject({
      kind: "not_offered",
    });
  });

  it("remove deletes only an ended job, the incarnation it looked at", async () => {
    const rows: Record<string, unknown> = {
      a: { state: "running", mark: "01" },
      b: { state: "ended", mark: "02" },
      c: { state: "ended", mark: "03" },
    };
    const e = await fakeEndpoint((r, res) => {
      const row = rows[r.path.slice("/v1/jobs/".length)];
      if (row === undefined) return refused(res, 404, "job_not_found");
      if (r.method === "GET") return json(res, 200, row);
      res.writeHead(204).end();
    });
    closers.push(e.close);
    const jobs = new JobCalls(new HttpTransport({ url: e.url }));
    expect(
      await jobs.remove("s", ["a", "b", "c", "d"], { marks: { b: "other" } }),
    ).toEqual({ running: ["a"], mismatch: ["b"] });
    expect(
      e.requests.filter((r) => r.method === "DELETE").map((r) => [
        r.path,
        r.query,
      ]),
    ).toEqual([["/v1/jobs/c", { scope: "s", mark: "03" }]]);
    expect(await jobs.remove("s", [])).toEqual({ running: [], mismatch: [] });
  });
});

describe("job terminals", () => {
  async function jobs(answer: (body: any) => [number, unknown]) {
    const seen: any[] = [];
    const e = await fakeEndpoint((r, res) => {
      const b = r.body as any;
      seen.push(b);
      const [status, v] = answer(b);
      json(res, status, echoKey(b, v));
    });
    closers.push(e.close);
    return { t: new HttpTransport({ url: e.url }), seen };
  }
  const fail = (p: Promise<unknown>) => p.then(() => undefined, (e) => e);

  it("sends pty on start and accepts the echo", async () => {
    const { t, seen } = await jobs(() => [
      200,
      { started: 5, mark: "ab", stdin: true, pty: { cols: 80, rows: 24 } },
    ]);
    expect(
      await new JobCalls(t).start("s", "aa", {
        command: "sh",
        pty: { cols: 80, rows: 24 },
      }),
    ).toEqual({ pgid: 5, mark: "ab" });
    expect(seen[0].job.pty).toEqual({ cols: 80, rows: 24 });
  });

  it("fails closed and stops the job when the endpoint does not echo pty", async () => {
    const { t, seen } = await jobs((b) =>
      b.job.op === "start"
        ? [200, { started: 5, mark: "ab" }]
        : [200, { survivors: [] }]
    );
    await expect(
      new JobCalls(t).start("s", "aa", {
        command: "sh",
        pty: { cols: 80, rows: 24 },
      }),
    ).rejects.toMatchObject({ kind: "not_offered" });
    expect(seen.map((b) => b.job.op)).toEqual(["start", "delete"]);
  });

  it("sends no pty member for a job without a terminal", async () => {
    const { t, seen } = await jobs(() => [200, { started: 5, mark: "ab" }]);
    await new JobCalls(t).start("s", "aa", { command: "true" });
    expect("pty" in seen[0].job).toBe(false);
  });

  it("refuses a bad size before sending anything", async () => {
    const { t, seen } = await jobs(() => [200, { cols: 1, rows: 1 }]);
    const jobs2 = new JobCalls(t);
    for (const [c, r] of [[0, 24], [1025, 24], [80, 0], [80.5, 24]]) {
      expect(await fail(jobs2.resize("s", "aa", c!, r!))).toMatchObject({
        kind: "invalid_request",
      });
    }
    expect(
      await fail(
        jobs2.start("s", "aa", { command: "sh", pty: { cols: 0, rows: 1 } }),
      ),
    ).toMatchObject({ kind: "invalid_request" });
    expect(seen).toHaveLength(0);
  });

  it("resizes and types the refusals", async () => {
    const { t, seen } = await jobs((b) =>
      b.job.id === "aa"
        ? [200, { pty: { cols: b.job.cols, rows: b.job.rows } }]
        : b.job.id === "bb"
        ? [404, { error: { code: "job_not_found", message: "no such job" } }]
        : b.job.id === "cc"
        ? [409, {
          error: { code: "no_terminal", message: "the job has no terminal" },
        }]
        : [400, {
          error: {
            code: "invalid_pty",
            message: "pty: cols and rows are integers from 1 to 1024",
          },
        }]
    );
    expect(await t.jobs.resize("s", "aa", 120, 40)).toEqual({
      cols: 120,
      rows: 40,
    });
    expect(seen[0].job).toMatchObject({
      op: "resize",
      id: "aa",
      cols: 120,
      rows: 40,
    });
    expect(await fail(t.jobs.resize("s", "bb", 1, 1))).toBeInstanceOf(
      JobGoneError,
    );
    const conflict = await fail(t.jobs.resize("s", "cc", 1, 1));
    expect(conflict).toBeInstanceOf(ConflictError);
    expect(await fail(t.jobs.resize("s", "dd", 1, 1))).toMatchObject({
      kind: "invalid_request",
    });
  });

  it("maps a terminal's write refusals: eof is invalid, a hangup is stdin closed with written", async () => {
    const { t } = await jobs((b) =>
      b.job.eof === true
        ? [400, {
          error: {
            code: "terminal_has_no_eof",
            message: "a terminal has no end of input: write 0x04 (Ctrl-D)",
          },
        }]
        : [409, {
          error: {
            code: "terminal_hung_up",
            message: "the terminal hung up",
            written: 4,
          },
        }]
    );
    expect(await fail(t.jobs.writeStdin("s", "aa", 0, utf8("x"), true)))
      .toMatchObject({
        kind: "invalid_request",
      });
    const e = await fail(t.jobs.writeStdin("s", "aa", 4, utf8("x"), false));
    expect(e).toBeInstanceOf(StdinClosedError);
    expect(e.reason).toBe("hung_up");
    expect(e.written).toBe(4);
  });

  it("reads pty on list and read entries, and on the started frame", async () => {
    const base = {
      mark: "ab",
      command: "sh",
      args: [],
      outputStart: 0,
      outputEnd: 0,
    };
    const { t } = await jobs((b) =>
      b.job.op === "list"
        ? [200, {
          jobs: [
            {
              ...base,
              id: "aa",
              state: "running",
              pty: { cols: 120, rows: 40, open: true },
            },
            { ...base, id: "bb", state: "running" },
          ],
        }]
        : [200, {
          state: "running",
          offset: 0,
          end: 0,
          data: "",
          pty: { cols: 80, rows: 24, open: false },
        }]
    );
    const list = await t.jobs.list("s");
    expect(list[0]!.pty).toEqual({ cols: 120, rows: 40, open: true });
    expect("pty" in list[1]!).toBe(false);
    expect((await t.jobs.read("s", "aa", 0, 10)).pty).toEqual({
      cols: 80,
      rows: 24,
      open: false,
    });
    expect(
      decodeJobLine(
        line({
          started: 7,
          mark: "ab",
          stdin: true,
          pty: { cols: 80, rows: 24 },
        }),
      ),
    ).toMatchObject({
      frame: { t: "started", mark: "ab", stdin: true, pty: true },
      pgid: 7,
      pty: { cols: 80, rows: 24 },
    });
  });
});

describe("a list from a newer or a broken sandbox", () => {
  const row = (over: Record<string, unknown>) => ({
    id: "aa",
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
    ...over,
  });
  const listing = async (jobs: unknown[]) => {
    const e = await fakeEndpoint((_, res) => json(res, 200, { jobs }));
    try {
      return await new Jobs(new HttpTransport({ url: e.url }), "s").list();
    } finally {
      await e.close();
    }
  };

  it("lists a job in a state it does not know, with the sandbox's word", async () => {
    expect(await listing([row({ state: "paused" })])).toMatchObject([
      { id: "aa", state: "unknown", rawState: "paused", end: null },
    ]);
  });

  it("says an ended row's oom_killed on its end, and leaves it absent when the row does", async () => {
    const ended = { state: "ended", code: 137, ended: 2 };
    const [yes, no, unsaid] = await listing([
      row({ ...ended, oom_killed: true }),
      row({ ...ended, oom_killed: false }),
      row(ended),
    ]);
    expect(yes!.end?.oomKilled).toBe(true);
    expect(no!.end?.oomKilled).toBe(false);
    expect("oomKilled" in unsaid!.end!).toBe(false);
  });

  it("skips no row: one that breaks the contract is a ProtocolError", async () => {
    for (
      const bad of [
        row({ id: "NOT AN ID" }),
        row({ state: 3 }),
        row({ state: "ended", code: null }),
        row({ args: [1] }),
        "not a row",
      ]
    ) {
      await expect(listing([row({}), bad])).rejects.toBeInstanceOf(
        ProtocolError,
      );
    }
  });
});
