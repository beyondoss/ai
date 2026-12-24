/**
 * `sandbox.logs()` against a real execd: what the fake server of `logs.test.ts` can only claim.
 */
import { connect as dial, createServer } from "node:net";
import type { AddressInfo, Socket } from "node:net";
import { describe, expect, inject, it } from "vitest";
import { InvalidQueryError, Sandbox } from "../src/index.js";
import type { LogEntry, LogLine } from "../src/index.js";

const execd = inject("execd");
const d = execd ? describe : describe.skip;

let n = 0;
/** A sandbox handle whose jobs, and so whose logs, are its own. */
const connect = (url = execd!.url) =>
  Sandbox.connect({
    url,
    token: execd!.token,
    scope: `logs-${process.pid}-${++n}`,
  });

/** Lines `row 000001 ...` to `row <count>`, each about `width` bytes; every `hit`th (from `hit / 2`) says `HIT`. */
const rows = (count: number, width: number, hit = 0) =>
  `awk 'BEGIN{for(i=0;i<${count};i++) printf "row %06d %s %0${width}d\\n", i, (${hit} && i%${
    hit || 1
  }==int(${hit}/2)) ? "HIT" : "x", 0}'`;

async function run(sb: Sandbox, script: string): Promise<void> {
  const job = await sb.jobs.start("sh", ["-c", script]);
  await job.wait();
}

const numbers = (entries: LogEntry[]) =>
  entries.filter((e): e is LogLine => e.type === "line").map((e) =>
    Number(e.line.split(" ")[1])
  );
const upTo = (from: number, to: number) =>
  Array.from({ length: to - from }, (_, i) => from + i);

async function collect(logs: AsyncIterable<LogEntry>): Promise<LogEntry[]> {
  const out: LogEntry[] = [];
  for await (const e of logs) out.push(e);
  return out;
}

/** execd behind a TCP relay that drops each of the first `cuts` connections after `bytes` of answer. */
async function cutting(cuts: number, bytes: number) {
  const to = new URL(execd!.url);
  let cut = 0;
  const open = new Set<Socket>();
  const relay = createServer((from) => {
    const up = dial(Number(to.port), to.hostname);
    open.add(from).add(up);
    let left = Number.POSITIVE_INFINITY;
    from.on("data", (first) => {
      if (first.includes("QUERY /v1/logs") && cut < cuts) {
        cut++;
        left = bytes;
      }
    });
    from.pipe(up);
    up.on("data", (chunk) => {
      if (chunk.length < left) {
        left -= chunk.length;
        from.write(chunk);
      } else {
        from.end(chunk.subarray(0, left));
        up.destroy();
      }
    });
    up.on("end", () => from.end());
    for (const s of [from, up]) s.on("error", () => {});
  });
  await new Promise<void>((r) => relay.listen(0, "127.0.0.1", r));
  const url = new URL(execd!.url);
  url.port = String((relay.address() as AddressInfo).port);
  return {
    url: url.href,
    cut: () => cut,
    close: () => {
      for (const s of open) s.destroy();
      relay.close();
    },
  };
}

d("logs against a loopback execd", () => {
  it("a follow over cut connections gives every line once", async () => {
    const relay = await cutting(5, 3_000);
    try {
      const sb = await connect(relay.url);
      await sb.jobs.start("sh", ["-c", rows(3_000, 100)]);
      const got: LogEntry[] = [];
      for await (const e of sb.logs({ follow: true, since: "1h" })) {
        got.push(e);
        if (e.type === "exited") break;
      }
      expect(relay.cut()).toBe(5);
      expect(numbers(got)).toEqual(upTo(0, 3_000));
    } finally {
      relay.close();
    }
  });

  it("a follow stopped at its `limit` goes on from `cursor` with nothing twice", async () => {
    const sb = await connect();
    await run(sb, rows(10, 40));
    for (const limit of [4, 10]) {
      const first = sb.logs({ follow: true, since: "1h", limit });
      const head = await collect(first);
      expect(numbers(head)).toEqual(upTo(0, limit));
      const rest = sb.logs({ cursor: first.cursor! });
      const all = [...head, ...await collect(rest)];
      expect(numbers(all)).toEqual(upTo(0, 10));
      expect(all.map((e) => e.type).filter((t) => t !== "line").sort())
        .toEqual(["exited", "started"]);
    }
  });

  it("a search with more than one answer of matches gives each once, oldest first or as a tail", async () => {
    const sb = await connect();
    await run(sb, rows(6_000, 400, 1));
    for (const options of [{ since: "1h" }, { tail: 6_000 }]) {
      const logs = sb.logs({ query: "HIT", ...options });
      expect(numbers(await collect(logs))).toEqual(upTo(0, 6_000));
      expect(logs.truncated).toBe(false);
    }
  });

  it("context over more than one answer gives each line once, matches marked", async () => {
    const sb = await connect();
    await run(sb, rows(6_000, 400, 100));
    const got = await collect(sb.logs({ query: "HIT", context: 50 }));
    expect(numbers(got)).toEqual(upTo(0, 6_000));
    expect(numbers(got.filter((e) => e.type === "line" && e.match === true)))
      .toEqual(upTo(0, 60).map((i) => 50 + 100 * i));
  });

  it("scrolls back with `before` to the first line", async () => {
    const sb = await connect();
    await run(sb, rows(5_000, 300));
    let logs = sb.logs({ tail: 700 });
    let got = numbers(await collect(logs));
    while (logs.before !== undefined) {
      logs = sb.logs({ before: logs.before, tail: 700 });
      got = [...numbers(await collect(logs)), ...got];
    }
    expect(got).toEqual(upTo(0, 5_000));
  });

  it("a bad query says where, counted as JavaScript counts", async () => {
    const sb = await connect();
    const query = "café 😀 n:[1 5]";
    const e = await collect(sb.logs({ query })).then(
      () => undefined,
      (e: unknown) => e,
    );
    expect(e).toBeInstanceOf(InvalidQueryError);
    expect(query.slice((e as InvalidQueryError).at)).toBe("5]");
  });

  it("a follower that falls behind is told of the gap, and goes on to the end", async () => {
    const sb = await connect();
    const job = await sb.jobs.start("sh", [
      "-c",
      `echo "row 000000 first"; sleep 1; ${rows(200_000, 200)}`,
    ]);
    const got: LogEntry[] = [];
    for await (const e of sb.logs({ follow: true })) {
      // Stall at the first entry until the job has written everything, far more than execd keeps.
      if (got.length === 0) await job.wait();
      got.push(e);
      if (e.type === "exited") break;
    }
    expect(got.some((e) => e.type === "gap" && (e.bytes ?? 0) > 0)).toBe(true);
    const seen = numbers(got);
    expect(seen.at(-1)).toBe(199_999);
    expect(seen.length).toBeLessThan(200_000);
    // After the first line (printed twice by the script), strictly forward.
    expect(seen.slice(1).every((v, i, all) => i === 0 || v > all[i - 1]!)).toBe(
      true,
    );
  });

  // Full logs: three programs, each near all execd keeps of one. A search of them takes many turns, so
  // with eight at once most are told `search_busy`.
  it(
    "eight searches at once over full logs all end with the full result",
    async () => {
      const sb = await connect();
      await Promise.all(
        [0, 1, 2].map(() => run(sb, rows(35_000, 200, 1_000))),
      );
      const search = async (options: object) =>
        numbers(await collect(sb.logs({ query: "HIT", ...options }))).sort((
          a,
          b,
        ) => a - b);
      const want = upTo(0, 35).flatMap((i) => Array(3).fill(500 + 1_000 * i));
      const got = await Promise.all(
        upTo(0, 8).map((i) =>
          search(i % 2 ? { tail: 1_000 } : { since: "1h" })
        ),
      );
      for (const each of got) expect(each).toEqual(want);
    },
    300_000,
  );
});
