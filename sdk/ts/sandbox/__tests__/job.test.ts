import { describe, expect, inject, it } from "vitest";
import {
  JobGoneError,
  JobRunningError,
  OutputLostError,
  PtyJob,
  Sandbox,
} from "../src/index.js";
import type { Job } from "../src/index.js";

const execd = inject("execd");
const d = execd ? describe : describe.skip;
const dec = (b: Uint8Array) => new TextDecoder().decode(b);
let n = 0;
const scope = () => `ts-job-${process.pid}-${++n}`;

async function connect(name: string): Promise<Sandbox> {
  return Sandbox.connect({ url: execd!.url, token: execd!.token, scope: name });
}

d("the Job handle, against a loopback execd", () => {
  it("the happy path: start, output, wait, remove", async () => {
    const sb = await connect(scope());
    // The README's example, line for line.
    const job = await sb.jobs.start("sh", [
      "-c",
      "echo one; echo two >&2; exit 3",
    ]);
    let text = "";
    for await (const chunk of job.output()) text += dec(chunk.data);
    const { exitCode, signal } = await job.wait({ remove: true });
    expect(text.split("\n").sort().join("")).toBe("onetwo");
    expect([exitCode, signal]).toEqual([3, null]);
    expect(await sb.jobs.list()).toEqual([]);
  });

  it("the end says when the job ended, the same time info reports", async () => {
    const sb = await connect(scope());
    const job = await sb.jobs.start("sh", ["-c", "exit 0"]);
    const end = await job.wait();
    expect(end.endedAt).toBeInstanceOf(Date);
    expect(end.endedAt!.getTime()).toBeGreaterThan(1_000_000_000_000);
    const info = await job.info();
    expect(info.endedAt).toEqual(end.endedAt);
    expect(info.end?.endedAt).toEqual(end.endedAt);
  });

  it("chunks carry offsets, streams and the cursor resumes where it stopped", async () => {
    const sb = await connect(scope());
    const job = await sb.jobs.start("sh", [
      "-c",
      "printf aaaa; sleep 0.3; printf bbbb; sleep 0.3; printf cc",
    ]);
    const first: string[] = [];
    for await (const c of job.output()) {
      expect(c.offset).toBe(first.join("").length);
      expect(c.end).toBe(c.offset + c.data.length);
      expect(c.stream).toBe("stdout");
      first.push(dec(c.data));
      break; // detach: the job runs on
    }
    const cursor = job.cursor;
    expect(cursor.startsWith("j1.")).toBe(true);
    const again = await sb.jobs.resume(cursor);
    expect(again.mark).toBe(job.mark);
    let rest = "";
    for await (const c of again.output()) rest += dec(c.data);
    expect(first.join("") + rest).toBe("aaaabbbbcc");
    expect((await again.wait()).exitCode).toBe(0);
    // A truncated cursor fails loudly.
    await expect(sb.jobs.resume(cursor.slice(0, -1))).rejects.toMatchObject({
      kind: "invalid_request",
    });
  });

  it("text mode decodes per stream and keeps byte offsets", async () => {
    const sb = await connect(scope());
    const job = await sb.jobs.start("printf", ["h\\303\\251llo"]);
    const parts: string[] = [];
    let end = 0;
    for await (const c of job.output({ encoding: "utf8" })) {
      parts.push(c.data);
      end = c.end;
    }
    expect(parts.join("")).toBe("héllo");
    expect(end).toBe(6);
  });

  it("wait is memoized, never kills on timeout, and reports a signal by name", async () => {
    const sb = await connect(scope());
    const job = await sb.jobs.start("sh", ["-c", "sleep 30"]);
    await expect(job.wait({ timeoutMs: 200 })).rejects.toMatchObject({
      kind: "timeout",
    });
    expect((await job.info()).state).toBe("running");
    await job.signal("SIGKILL");
    const end = await job.wait();
    expect(end).toEqual({
      type: "killed",
      exitCode: null,
      signal: "SIGKILL",
      status: 137,
      endedAt: expect.any(Date),
    });
    expect(await job.wait()).toBe(end);
  });

  it("kill takes the whole group; remove refuses a running job and a reused id", async () => {
    const sb = await connect(scope());
    const job = await sb.jobs.start("sh", ["-c", "sleep 60 & sleep 60"], {
      id: "sleeper",
    });
    await expect(job.remove()).rejects.toBeInstanceOf(JobRunningError);
    expect(await job.kill()).toEqual([]);
    await job.wait();
    await job.remove();
    await job.remove(); // an id with no job: nothing to do
    const again = await sb.jobs.start("true", [], { id: "sleeper" });
    await again.wait();
    await expect(job.info()).rejects.toBeInstanceOf(JobGoneError);
    await expect(job.remove()).rejects.toBeInstanceOf(JobGoneError);
    await expect(sb.jobs.resume(job.cursor)).rejects.toBeInstanceOf(
      JobGoneError,
    );
  });

  it("collect returns both streams and the end; remove: true deletes it", async () => {
    const sb = await connect(scope());
    const job = await sb.jobs.start("sh", ["-c", "echo out; echo err >&2"]);
    const c = await job.collect({ remove: true });
    expect(dec(c.stdout)).toBe("out\n");
    expect(dec(c.stderr)).toBe("err\n");
    expect(c.end.exitCode).toBe(0);
    expect(await sb.jobs.list()).toEqual([]);
  });

  it("get takes the current incarnation; removeEnded and wipe clear the scope", async () => {
    const sb = await connect(scope());
    const a = await sb.jobs.start("true", [], { id: "a" });
    await a.wait();
    const got = await sb.jobs.get("a");
    expect(got.mark).toBe(a.mark);
    await expect(sb.jobs.get("nope")).rejects.toBeInstanceOf(JobGoneError);
    const running = await sb.jobs.start("sleep", ["30"], { id: "r" });
    expect(await sb.jobs.removeEnded()).toEqual(["a"]);
    expect((await sb.jobs.list()).map((j) => j.id)).toEqual(["r"]);
    expect(await sb.jobs.wipe()).toEqual([]);
    expect(await sb.jobs.list()).toEqual([]);
    expect(running.id).toBe("r");
  });

  it("a start repeated with the same key returns the same job and runs nothing twice", async () => {
    const sb = await connect(scope());
    const a = await sb.jobs.start("sh", ["-c", "echo x"], {
      id: "k",
      idempotencyKey: "same-key",
    });
    const b = await sb.jobs.start("sh", ["-c", "echo x"], {
      id: "k",
      idempotencyKey: "same-key",
    });
    expect(b.mark).toBe(a.mark);
    await expect(
      sb.jobs.start("sh", ["-c", "echo y"], { id: "k" }),
    ).rejects.toMatchObject({ kind: "conflict" });
  });

  it("stdin writes append at the handle's position; a handle from get asks first", async () => {
    const sb = await connect(scope());
    const job = await sb.jobs.start("cat", [], { id: "cat", stdin: true });
    await job.stdin.write("hello ");
    const other = await sb.jobs.get("cat");
    expect(await other.stdin.position()).toBe(6);
    await other.stdin.write("world");
    await other.stdin.end();
    const c = await job.collect();
    expect(dec(c.output)).toBe("hello world");
  });

  it("keep and markSeen are what list reports, and output starts from seen", async () => {
    const sb = await connect(scope());
    const job = await sb.jobs.start("sh", ["-c", "printf abcdef"]);
    await job.wait();
    await job.keep({ num: 7, kind: "bash" });
    await job.markSeen(3);
    const info = await job.info();
    expect(info).toMatchObject({ kept: true, num: 7, kind: "bash", seen: 3 });
    let rest = "";
    for await (const c of job.output({ from: "seen" })) rest += dec(c.data);
    expect(rest).toBe("def");
  });

  it("a terminal job has one stream and resizes", async () => {
    const sb = await connect(scope());
    const job = await sb.jobs.start("sh", ["-c", "echo hi; sleep 1"], {
      pty: { cols: 80, rows: 24 },
    });
    expect(job).toBeInstanceOf(PtyJob);
    await job.resize(100, 30);
    const c = await job.collect();
    expect(dec(c.output)).toContain("hi");
    const first = (await sb.jobs.get(job.id)) as Job;
    expect(first).toBeInstanceOf(PtyJob);
    for await (const ch of first.output()) {
      expect(ch.stream).toBe("pty");
    }
  });

  it("the README's xterm-style viewer: the terminal outlives the viewer, and the handle sets its size on the way back", async () => {
    const sb = await connect(scope());
    // An interactive shell on a terminal.
    const term = await sb.jobs.start("sh", [], { pty: { cols: 80, rows: 24 } });
    await term.stdin.write("stty size\n");
    // The viewer shows the screen until the program has answered.
    let shown = "";
    for await (const c of term.output({ encoding: "utf8" })) {
      shown += c.data;
      if (shown.includes("24 80")) break;
    }
    // The viewer goes away (a closed tab, a dropped connection); the terminal runs on. It keeps its cursor.
    const cursor = term.cursor;
    // It comes back from the cursor, as the same terminal, and sizes it to its new window.
    const view = (await sb.jobs.resume(cursor)) as PtyJob;
    expect(view).toBeInstanceOf(PtyJob);
    await view.resize(120, 40);
    await view.stdin.write("stty size; exit\n");
    let screen = "";
    for await (const c of view.output({ encoding: "utf8" })) screen += c.data;
    // What the program saw: 80 columns before the viewer left, 120 once it was back.
    expect(shown).toContain("24 80");
    expect(screen).toContain("40 120");
    expect((await view.wait({ remove: true })).exitCode).toBe(0);
  });

  it("aborting output detaches and leaves the job running", async () => {
    const sb = await connect(scope());
    const job = await sb.jobs.start("sh", ["-c", "sleep 30"]);
    const ac = new AbortController();
    setTimeout(() => ac.abort(new Error("stop")), 200);
    await expect(async () => {
      for await (const _ of job.output({ signal: ac.signal })) { /* none */ }
    }).rejects.toThrow("stop");
    expect((await job.info()).state).toBe("running");
    await job.kill();
  });

  it("gaps: error throws OutputLostError", async () => {
    // A gap needs 8 MiB past the retained window; the error class is checked in the kernel tests.
    expect(new OutputLostError("x", 1, 2)).toMatchObject({
      kind: "output_lost",
      bytes: 1,
      offset: 2,
    });
  });
});
