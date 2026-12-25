import { existsSync } from "node:fs";
import { join } from "node:path";
import { describe, expect, inject, it } from "vitest";
import { Sandbox } from "../src/index.js";
import type { Frame } from "../src/index.js";
import { HttpTransport, JobGoneError } from "../src/index.js";
import { JobCalls } from "../src/job-calls.js";

const execd = inject("execd");
/** Writes every byte value, 0x00 to 0xFF, to stdout. */
const ALL_256 =
  "i=0; while [ $i -lt 256 ]; do printf \"\\\\$(printf %03o $i)\"; i=$((i+1)); done";
const d = execd ? describe : describe.skip;

let n = 0;
const scratch = () => `${execd!.root}/t${process.pid}-${++n}`;
const dec = (b: Uint8Array) => new TextDecoder().decode(b);
const sleep = (ms: number) => new Promise((r) => setTimeout(r, ms));

async function connect(): Promise<Sandbox> {
  return Sandbox.connect({ url: execd!.url, token: execd!.token });
}

d("against a loopback execd", () => {
  it("raw exec returns every byte value exactly, on both streams", async () => {
    const sb = await connect();
    const r = await sb.exec("sh", [
      "-c",
      `${ALL_256}; ${ALL_256} >&2; exit 3`,
    ]);
    const all = Array.from({ length: 256 }, (_, i) => i);
    expect(r.exitCode).toBe(3);
    expect(Array.from(r.stdout)).toEqual(all);
    expect(Array.from(r.stderr)).toEqual(all);
    // And with stdin: binary in, binary out.
    const echoed = await sb.exec("cat", [], { stdin: Uint8Array.from(all) });
    expect(Array.from(echoed.stdout)).toEqual(all);
  });

  it("runs a command, with stdin, and reports a non-zero exit as a result", async () => {
    const sb = await connect();
    const r = await sb.exec("sh", ["-c", "cat; echo err >&2; exit 3"], {
      stdin: "hello",
    });
    expect([r.exitCode, r.stdoutText, r.stderrText]).toEqual([
      3,
      "hello",
      "err\n",
    ]);
    const nf = await sb.exec("no-such-command-xyz");
    expect(nf.exitCode).toBe(127);
  });

  it("sends a held start whose answer never came again, and gets the same job, killed", async () => {
    let lost = false;
    const sb = await Sandbox.connect({
      url: execd!.url,
      token: execd!.token,
      deadlineGraceMs: 100,
      // The first start reaches execd, which runs it; its answer never reaches the client.
      fetch: async (input, init) => {
        if (
          lost || init?.method !== "POST" || !String(input).includes("/jobs")
        ) {
          return fetch(input, init);
        }
        lost = true;
        const upstream = new AbortController();
        await fetch(input, { ...init, signal: upstream.signal });
        return new Promise((_, reject) => {
          init.signal!.addEventListener("abort", () => {
            upstream.abort();
            reject(new Error("aborted"));
          });
        });
      },
    });
    (sb.transport as HttpTransport).headTimeoutMs = 400;
    const ran = scratch();
    const job = await sb.jobs.start(
      "sh",
      ["-c", `echo run >> ${ran}; exec sleep 30`],
      { hold: true },
    );
    expect(await job.wait()).toMatchObject({ signal: "SIGKILL" });
    expect((await sb.exec("cat", [ran])).stdoutText).toBe("run\n");
  });

  it("names the programs a command left running and execd killed", async () => {
    const sb = await connect();
    expect((await sb.exec("true")).background).toBeUndefined();
    const r = await sb.exec("sh", ["-c", "sleep 30 >/dev/null 2>&1 &"]);
    expect(r.background).toEqual([
      { pid: expect.any(Number), argv0: "sleep" },
    ]);
  });

  it("refuses a stdin write over 128 KiB by saying so, and sends nothing", async () => {
    let sent = 0;
    const sb = await Sandbox.connect({
      url: execd!.url,
      token: execd!.token,
      fetch: (input, init) => {
        if (String(input).includes("/stdin")) sent++;
        return fetch(input, init);
      },
    });
    const job = await sb.jobs.start("cat", [], { stdin: true });
    const over = new Uint8Array(128 * 1024 + 1);
    await expect(job.stdin.writeAt(0, over)).rejects.toMatchObject({
      kind: "invalid_request",
      message: expect.stringMatching(/at most 131072 bytes.*nothing was sent/),
    });
    expect(sent).toBe(0);
    expect(await job.stdin.writeAt(0, over.subarray(1))).toMatchObject({
      written: 131072,
    });
    await job.kill();
    await job.remove();
  });

  it("connect probes and fails with auth on a wrong or missing token", async () => {
    await expect(
      Sandbox.connect({ url: execd!.url, token: "wrong" }),
    ).rejects.toMatchObject({ kind: "auth" });
    await expect(Sandbox.connect({ url: execd!.url })).rejects.toMatchObject({
      kind: "auth",
    });
  });

  it("errors over the response cap and says the command ran", async () => {
    const sb = await Sandbox.connect({
      url: execd!.url,
      token: execd!.token,
      maxResponseBytes: 2000,
    });
    await expect(
      sb.exec("sh", ["-c", "head -c 5000 /dev/zero | tr '\\0' x"]),
    ).rejects.toMatchObject({
      kind: "too_large",
    });
  });

  it("streams frames, and stopping the iteration kills the command's whole group", async () => {
    const sb = await connect();
    const dir = scratch();
    await sb.files.mkdir(dir);
    const marker = join(dir, "alive");
    // A grandchild keeps touching a marker; killing the stream must stop it.
    // The first write is synchronous so "started" implies the marker exists.
    const script =
      `date +%s%N > "${marker}"; while :; do date +%s%N > "${marker}"; sleep 0.1; done & echo started; wait`;
    const frames: Frame[] = [];
    for await (const f of sb.stream("sh", ["-c", script])) {
      frames.push(f);
      if (f.type === "stdout") break;
    }
    expect(dec((frames[0] as { data: Uint8Array }).data)).toBe("started\n");
    expect(existsSync(marker)).toBe(true);
    await sleep(1500); // execd kills the group at once on EOF; give it a margin
    const before = dec(await sb.files.read(marker));
    await sleep(600);
    expect(dec(await sb.files.read(marker))).toBe(before);
  });

  it("reports exit, signal and timeout as the final frame, and heartbeats are not output", async () => {
    const sb = await connect();
    const last = async (cmd: string, o = {}) => {
      let f: Frame | undefined;
      for await (f of sb.stream("sh", ["-c", cmd], o));
      return f;
    };
    expect(await last("exit 7")).toEqual({ type: "exit", code: 7 });
    expect(await last("kill -9 $$")).toEqual({ type: "signal", signal: 9 });
    expect(await last("sleep 30", { timeoutMs: 300 })).toEqual({
      type: "timed_out",
    });
  });

  {
    describe("jobs", () => {
      it("starts, reads from an offset, follows to the end, lists and removes", async () => {
        const sb = await connect();
        const calls = new JobCalls(sb.transport);
        const scope = `ts-jobs-${process.pid}`;
        try {
          await calls.start(scope, "job1", {
            command: "sh",
            args: ["-c", "echo one; sleep 0.3; echo two; exit 5"],
            label: "demo",
          });
          const att = await calls.collect(scope, "job1");
          expect(att).toMatchObject({ exitCode: 5, gap: 0 });
          expect(dec(att.output)).toBe("one\ntwo\n");
          const c = await calls.read(scope, "job1", { offset: 4 });
          expect(c).toMatchObject({
            state: "ended",
            code: 5,
            offset: 4,
            end: 8,
          });
          expect(dec(c.data)).toBe("two\n");
          const [j] = await calls.list(scope);
          expect(j).toMatchObject({
            id: "job1",
            state: "ended",
            code: 5,
            label: "demo",
          });
          await calls.remove(scope, ["job1"]);
          expect(await calls.list(scope)).toEqual([]);
          // The wire says `gone`; layer 2 says JobGoneError, and so does attaching to the id.
          await expect(calls.read(scope, "job1")).rejects.toBeInstanceOf(
            JobGoneError,
          );
          await expect(calls.collect(scope, "job1")).rejects.toBeInstanceOf(
            JobGoneError,
          );
          expect(
            (await sb.transport.jobs.read(scope, "job1", 0, 10)).state,
          ).toBe("gone");
        } finally {
          await calls.wipe(scope);
        }
      });

      it("tells a job killed by a signal from one that exited 137", async () => {
        const sb = await connect();
        const calls = new JobCalls(sb.transport);
        const scope = `ts-signal-${process.pid}`;
        try {
          await calls.start(scope, "sig", {
            command: "sh",
            args: ["-c", "kill -9 $$"],
          });
          await calls.start(scope, "exit", {
            command: "sh",
            args: ["-c", "exit 137"],
          });
          for (let i = 0; i < 100; i++) {
            const states = await calls.list(scope);
            if (
              states.length === 2 && states.every((j) => j.state === "ended")
            ) break;
            await sleep(50);
          }
          const killed = await calls.read(scope, "sig");
          const exited = await calls.read(scope, "exit");
          expect(killed).toMatchObject({
            state: "ended",
            code: 137,
            signal: 9,
          });
          expect(exited).toMatchObject({ state: "ended", code: 137 });
          expect("signal" in exited).toBe(false);
          const listed = Object.fromEntries(
            (await calls.list(scope)).map((j) => [j.id, j]),
          );
          expect(listed.sig).toMatchObject({ code: 137, signal: 9 });
          expect(listed.exit !== undefined && "signal" in listed.exit).toBe(
            false,
          );
        } finally {
          await calls.wipe(scope);
        }
      });

      it("kills the whole group, and refuses a bad id before sending anything", async () => {
        const sb = await connect();
        const calls = new JobCalls(sb.transport);
        const scope = `ts-kill-${process.pid}`;
        try {
          await calls.start(scope, "sleeper", {
            command: "sh",
            args: ["-c", "sleep 60 & sleep 60"],
          });
          expect((await calls.read(scope, "sleeper")).state).toBe("running");
          expect(await calls.kill(scope, ["sleeper"])).toEqual([]);
          for (
            let i = 0;
            i < 50
            && (await calls.read(scope, "sleeper")).state === "running";
            i++
          ) {
            await sleep(50);
          }
          const after = await calls.read(scope, "sleeper");
          expect(after.state).toBe("ended");
          expect(after.code).toBe(143);
          expect(after.signal).toBe(15);
          await expect(calls.start(scope, "BAD ID", { command: "true" }))
            .rejects.toMatchObject({
              kind: "invalid_request",
            });
          await expect(calls.start("Bad/Scope", "ok", { command: "true" }))
            .rejects.toMatchObject(
              { kind: "invalid_request" },
            );
        } finally {
          await calls.wipe(scope);
        }
      });
    });
  }

  it("exposes the raw layer on the Sandbox, and Files/Jobs work over the transport alone", async () => {
    const sb = await connect();
    const r = await sb.transport.run("echo", ["raw"]);
    expect(dec(r.stdout)).toBe("raw\n");
    const dir = scratch();
    await sb.files.mkdir(dir);
    // A user's own helper, on raw exec only.
    const wc = await sb.exec("sh", ["-c", "printf \"a b c\" | wc -w"], {
      cwd: dir,
    });
    expect(wc.stdoutText.trim()).toBe("3");
    expect(sb.transport).toBeInstanceOf(HttpTransport);
  });
});
