import type { ServerResponse } from "node:http";
import { afterEach, describe, expect, it } from "vitest";
import { ConflictError, StdinAbortedError } from "../src/errors.js";
import { HttpTransport } from "../src/http.js";
import { JobCalls } from "../src/job-calls.js";
import { Job, PtyJob } from "../src/job.js";
import { Kernel } from "../src/kernel/kernel.js";
import { fakeEndpoint, json, refused } from "./fake-endpoint.js";
import type { Seen } from "./fake-endpoint.js";

const MARK = "m1";
const text = (s: Seen) =>
  Buffer.from((s.body.job as { data: string }).data, "base64").toString();

interface Write {
  at: number;
  data: string;
  eof: boolean;
}

/** How the fake answers one stdin request: a position, or nothing at all (a job that reads nothing). */
type Answer = number | "hang" | "busy" | "unauthorized";

const closers: Array<() => Promise<void>> = [];
afterEach(async () => {
  await Promise.all(closers.splice(0).map((c) => c()));
});

async function rig(
  answers: (w: Write, n: number) => Answer,
  { pty = false, fromGet = false } = {},
) {
  const writes: Write[] = [];
  const hung: ServerResponse[] = [];
  let closed = 0;
  const e = await fakeEndpoint((seen, res) => {
    const job = seen.body.job as { at: number; eof: boolean };
    const w = { at: job.at, data: text(seen), eof: job.eof };
    writes.push(w);
    const a = answers(w, writes.length);
    if (a === "hang") {
      hung.push(res);
      res.on("close", () => closed++);
    } else if (a === "busy") refused(res, 503, "overloaded");
    else if (a === "unauthorized") refused(res, 401, "unauthorized");
    else json(res, 200, { written: a });
  });
  closers.push(e.close);
  const k = await Kernel.load();
  const at = {
    scope: "s",
    id: "aa",
    mark: MARK,
    pid: 0,
    position: 0,
    stdin: fromGet ? undefined : true,
    pty: pty ? { cols: 80, rows: 24 } : undefined,
  };
  const calls = new JobCalls(new HttpTransport({ url: e.url }));
  const job = pty ? new PtyJob(calls, k, at) : new Job(calls, k, at);
  return { job, writes, hung, closed: () => closed };
}

/** Aborts once `seen()` holds. */
function abortWhen(seen: () => boolean): AbortSignal {
  const c = new AbortController();
  const look = (): void => {
    if (seen()) c.abort();
    else setTimeout(look, 5);
  };
  look();
  return c.signal;
}

const rejection = (p: Promise<unknown>): Promise<unknown> =>
  p.then(() => "resolved", (e: unknown) => e);

const until = async (seen: () => boolean): Promise<void> => {
  while (!seen()) await new Promise((r) => setTimeout(r, 5));
};

const T = { timeout: 5_000 };

describe("a stdin call whose signal aborts", () => {
  it.each(["write", "end", "writeAt"] as const)(
    "%s ends at once and closes its connection",
    T,
    async (call) => {
      const { job, writes, closed } = await rig(() => "hang");
      const signal = abortWhen(() => writes.length === 1);
      const e = await rejection(
        call === "write"
          ? job.stdin.write("hello", { signal })
          : call === "end"
          ? job.stdin.end({ signal })
          : job.stdin.writeAt(0, "hello", { signal }),
      );
      expect(e).toBeInstanceOf(StdinAbortedError);
      expect(e).toMatchObject({
        kind: "transport",
        written: 0,
        exact: false,
        nothingWritten: false,
      });
      await until(() => closed() === 1);
    },
  );

  it(
    "before anything is sent: exactly nothing, and the position stands",
    T,
    async () => {
      const { job, writes } = await rig((w) => w.at + w.data.length);
      const e = await rejection(
        job.stdin.write("hello", { signal: AbortSignal.abort() }),
      );
      expect(e).toMatchObject({
        written: 0,
        exact: true,
        nothingWritten: true,
      });
      expect(writes).toHaveLength(0);
      await job.stdin.write("x");
      expect(writes).toEqual([{ at: 0, data: "x", eof: false }]);
    },
  );

  it(
    "`written` counts what the sandbox said it took of this call, and the next write asks where the stream is",
    T,
    async () => {
      const { job, writes } = await rig((_, n) =>
        n === 1 ? 10 : n === 2 ? 13 : n === 3 ? "hang" : n === 4 ? 15 : 17
      );
      await job.stdin.write("0123456789");
      const e = await rejection(
        job.stdin.write("abcdefgh", {
          signal: abortWhen(() => writes.length === 3),
        }),
      );
      expect(e).toMatchObject({ written: 3, exact: false });
      await job.stdin.write("XY");
      expect(writes.slice(3)).toEqual([
        { at: 0, data: "", eof: false },
        { at: 15, data: "XY", eof: false },
      ]);
    },
  );

  it("while it waits to send again, too", T, async () => {
    const { job, writes } = await rig(() => "busy");
    const e = await rejection(
      job.stdin.write("hello", {
        signal: abortWhen(() => writes.length === 3),
      }),
    );
    expect(e).toBeInstanceOf(StdinAbortedError);
    const sent = writes.length;
    await new Promise((r) => setTimeout(r, 500));
    expect(writes).toHaveLength(sent);
  });

  it(
    "writes queued behind it fail and send nothing, as behind a failed one",
    T,
    async () => {
      const { job, writes } = await rig((w) =>
        w.data === "a" ? "hang" : w.at + w.data.length
      );
      const signal = abortWhen(() => writes.length === 1);
      const all = [
        rejection(job.stdin.write("a", { signal })),
        rejection(job.stdin.write("b")),
        rejection(job.stdin.end()),
      ];
      const [first, ...behind] = await Promise.all(all);
      expect(first).toBeInstanceOf(StdinAbortedError);
      for (const e of behind) {
        expect(e).toBeInstanceOf(ConflictError);
        expect(String(e)).toContain("not sent");
      }
      expect(writes).toHaveLength(1);
    },
  );

  it(
    "aborted while it waits its turn: ends at once, the one ahead is untouched, those behind are not sent",
    T,
    async () => {
      const { job, writes } = await rig((w) =>
        w.data === "a" ? "hang" : w.at + w.data.length
      );
      const ahead = new AbortController();
      const first = rejection(job.stdin.write("a", { signal: ahead.signal }));
      await until(() => writes.length === 1);
      const stop = new AbortController();
      const second = rejection(job.stdin.write("b", { signal: stop.signal }));
      const third = rejection(job.stdin.write("c"));
      stop.abort();
      expect(await second).toMatchObject({ written: 0, exact: true });
      expect(String(await third)).toContain("not sent");
      ahead.abort();
      expect(await first).toBeInstanceOf(StdinAbortedError);
      expect(writes.map((w) => w.data)).toEqual(["a"]);
    },
  );

  it(
    "a call made after a queued abort still waits its turn, and then goes",
    T,
    async () => {
      const { job, writes, hung } = await rig((w) =>
        w.data === "a" ? "hang" : w.at + w.data.length
      );
      const first = job.stdin.write("a");
      await until(() => writes.length === 1);
      expect(
        await rejection(job.stdin.write("b", { signal: AbortSignal.abort() })),
      ).toMatchObject({ written: 0, exact: true });
      const later = job.stdin.write("c");
      await new Promise((r) => setTimeout(r, 100));
      expect(writes).toHaveLength(1);
      json(hung[0]!, 200, { written: 1 });
      await Promise.all([first, later]);
      expect(writes.at(-1)).toEqual({ at: 1, data: "c", eof: false });
    },
  );

  it(
    "a handle from `get` that was stopped while asking where the stream is sent none of its bytes",
    T,
    async () => {
      const { job, writes } = await rig(() => "hang", { fromGet: true });
      const e = await rejection(
        job.stdin.write("hello", {
          signal: abortWhen(() => writes.length === 1),
        }),
      );
      expect(e).toMatchObject({ written: 0, exact: true });
    },
  );

  it(
    "a terminal is refused further writes until it has taken all of the stopped one",
    T,
    async () => {
      let taken = 2;
      const { job, writes } = await rig(
        (w, n) =>
          n === 1 ? "hang" : w.data === "" ? taken : w.at + w.data.length,
        { pty: true },
      );
      await rejection(
        job.stdin.write("hello", {
          signal: abortWhen(() => writes.length === 1),
        }),
      );
      const early = await rejection(job.stdin.write("x"));
      expect(early).toBeInstanceOf(ConflictError);
      expect(String(early)).toContain("still be taking");
      expect(writes.map((w) => w.data)).toEqual(["hello", ""]);
      expect(await job.stdin.position()).toBe(2);
      taken = 5;
      await job.stdin.write("x");
      expect(writes.at(-1)).toEqual({ at: 5, data: "x", eof: false });
    },
  );

  it(
    "any failed write is followed by asking where the stream is, not by the old position",
    T,
    async () => {
      const { job, writes } = await rig((w, n) =>
        n === 1 ? 2 : n === 2 ? "unauthorized" : w.data === "" ? 2 : 4
      );
      await expect(job.stdin.write("abcd")).rejects.toMatchObject({
        kind: "auth",
      });
      await job.stdin.write("XY");
      expect(writes.slice(2)).toEqual([
        { at: 0, data: "", eof: false },
        { at: 2, data: "XY", eof: false },
      ]);
    },
  );
});
