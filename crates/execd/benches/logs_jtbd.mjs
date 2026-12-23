// What people come to logs for, timed as a client sees it: from the first request to the last byte the person
// needs, every round trip counted. The sandbox's REST API through the TypeScript SDK (`sandbox.logs()`), plain
// HTTP where the SDK has no call. `benches/logs_jtbd.sh` builds what this needs and runs it.
//
//   node logs_jtbd.mjs --bin execd [--insight-bin execd] [--cpus 1|all] [--shapes web,..] [--n 30] [--out f.json]
//
// --cpus 1: execd and every job are held to CPU 0 and 512 MiB (a cgroup, when sudo gives one); the client runs
// elsewhere. `cpu` is the CPU time execd spent on one go of the job: at one go a second it is that job's cost to
// whatever else the sandbox is doing.

import { spawn, spawnSync } from "node:child_process";
import {
  copyFileSync,
  mkdtempSync,
  readdirSync,
  readFileSync,
  readlinkSync,
  rmSync,
  writeFileSync,
} from "node:fs";
import { connect, createServer } from "node:net";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { parseArgs } from "node:util";

const { values: A } = parseArgs({
  options: {
    bin: { type: "string" },
    "insight-bin": { type: "string" },
    cpus: { type: "string", default: "all" },
    shapes: { type: "string", default: "web,build,test,crash,busy,full,view" },
    n: { type: "string", default: "30" },
    seed: { type: "string", default: "7" },
    out: { type: "string" },
    only: { type: "string", default: "" },
    passes: { type: "string", default: "time,memory" },
    after: { type: "string", default: "60" },
    "view-minutes": { type: "string", default: "10" },
    "cost-of-work": { type: "string", default: "web,full" },
    sdk: {
      type: "string",
      default:
        new URL("../../../sdk/ts/sandbox/dist/index.mjs", import.meta.url)
          .pathname,
    },
  },
});
const { Sandbox, HttpTransport } = await import(A.sdk);
const N = Number(A.n);
const ONE = A.cpus === "1";
const sleep = (ms) => new Promise((r) => setTimeout(r, ms));
const now = () => performance.now();
const epoch = () => performance.timeOrigin + performance.now();
const pct = (xs, q) => {
  const s = [...xs].sort((a, b) => a - b);
  return s.length ? s[Math.min(s.length - 1, Math.floor(s.length * q))] : NaN;
};
const mean = (xs) => xs.reduce((a, b) => a + b, 0) / xs.length;
const round = (x) => (x >= 100 ? Math.round(x) : Math.round(x * 10) / 10);
if (ONE) spawnSync("taskset", ["-a", "-p", "-c", "1-7", String(process.pid)]);

// ---------------------------------------------------------------------------------------------- the sandboxes

/** mulberry32 */
function rng(seed) {
  let a = seed >>> 0;
  return () => {
    a = (a + 0x6d2b79f5) >>> 0;
    let t = a;
    t = Math.imul(t ^ (t >>> 15), t | 1);
    t ^= t + Math.imul(t ^ (t >>> 7), t | 61);
    return ((t ^ (t >>> 14)) >>> 0) / 4294967296;
  };
}
const pick = (r, xs) => xs[Math.floor(r() * xs.length)];
const MIB = 1 << 20;

/** Lines from `line(i)` until `bytes`, the planted ones at their fraction of the way. */
function fill(bytes, line, planted = []) {
  const out = [];
  let size = 0;
  const due = [...planted].sort((a, b) => a[0] - b[0]);
  for (let i = 0; size < bytes; i++) {
    while (due.length && size >= due[0][0] * bytes) {
      const l = due.shift()[1];
      out.push(l);
      size += l.length + 1;
    }
    const l = line(i);
    out.push(l);
    size += l.length + 1;
  }
  return out.join("\n") + "\n";
}

const json = {
  make(seed, bytes, planted) {
    const r = rng(seed);
    const paths = [
      "/api/users",
      "/api/orders",
      "/api/cart",
      "/health",
      "/api/search",
      "/static/app.js",
    ];
    return fill(bytes, (i) => {
      const x = r();
      const level = x < 0.01 ? "error" : x < 0.05 ? "warn" : "info";
      const status = level === "error"
        ? pick(r, [500, 502, 503])
        : level === "warn"
        ? pick(r, [404, 429])
        : 200;
      return JSON.stringify({
        level,
        msg: level === "error"
          ? `request failed ERR-${1000 + Math.floor(r() * 50)}`
          : "request served",
        method: pick(r, ["GET", "GET", "GET", "POST"]),
        path: pick(r, paths),
        status,
        duration_ms: Math.floor(r() * r() * 900),
        user_id: `u_${1000 + Math.floor(r() * 4000)}`,
        req: `r-${i.toString(36)}-${Math.floor(r() * 1e9).toString(36)}`,
      });
    }, planted);
  },
};
const NEEDLE =
  `{"level":"error","msg":"payment gateway timeout NEEDLE-42","status":504,"user_id":"u_4242","path":"/api/pay"}`;
const plainNeedle =
  "error: payment gateway timeout NEEDLE-42 for u_4242 (ERR-1042)";

function buildLog(seed, bytes, planted) {
  const r = rng(seed);
  const pkgs = [
    "react",
    "typescript",
    "esbuild",
    "tokio",
    "serde",
    "webpack",
    "lodash",
    "openssl-sys",
  ];
  return fill(bytes, (i) => {
    const p = pick(r, pkgs);
    const v = `${Math.floor(r() * 20)}.${Math.floor(r() * 30)}.${
      Math.floor(r() * 10)
    }`;
    switch (Math.floor(r() * 6)) {
      case 0:
        return `\u001b[32m   Compiling\u001b[0m ${p} v${v}`;
      case 1:
        return `npm http fetch GET 200 https://registry.npmjs.org/${p}/-/${p}-${v}.tgz ${
          Math.floor(r() * 400)
        }ms (cache miss)`;
      case 2:
        return `\u001b[33mnpm warn\u001b[0m deprecated ${p}@${v}: this version is no longer supported`;
      case 3:
        return `  gcc -O2 -fPIC -I/usr/include -c src/${p}_${i}.c -o build/obj/${p}_${i}.o`;
      case 4:
        return `src/components/${p}.tsx:${i % 400}:${
          i % 80
        } - warning TS6133: 'x${i}' is declared but its value is never read.`;
      default:
        return `[${i % 100}/100] bundling chunk ${p}-${
          Math.floor(r() * 1e9).toString(16)
        }.js`;
    }
  }, planted);
}

function testLog(seed, bytes, planted) {
  const r = rng(seed);
  return fill(bytes, (i) => {
    if (r() < 0.004) {
      return `FAIL tests/unit/cart_${i}.test.ts > totals > rounds\n  AssertionError: expected ${i} to equal ${
        i + 1
      }  ERR-${
        1000 + (i % 50)
      }\n      at Object.<anonymous> (tests/unit/cart_${i}.test.ts:${
        i % 90
      }:11)\n      at processTicksAndRejections (node:internal/process/task_queues:95:5)`;
    }
    return ` \u001b[32m✓\u001b[0m tests/unit/${
      pick(r, ["cart", "user", "order", "auth"])
    }_${i}.test.ts > case ${i} (${Math.floor(r() * 40)} ms)`;
  }, planted);
}

const q = (s) => `'${s.replaceAll("'", `'\\''`)}'`;

/** A file of output, cut at line ends into `parts`, and the script that prints them a little apart. */
function chunked(dir, name, text, parts, pause, stderr = false) {
  const files = [];
  let at = 0;
  for (let k = 1; k <= parts && at < text.length; k++) {
    let end = k === parts
      ? text.length
      : text.indexOf("\n", Math.floor((text.length * k) / parts)) + 1;
    if (end <= at) end = text.length;
    const f = join(dir, `${name}.${k}`);
    writeFileSync(f, text.slice(at, end));
    files.push(f);
    at = end;
  }
  const to = stderr ? " >&2" : "";
  return `for f in ${
    files.map(q).join(" ")
  }; do cat "$f"${to}; sleep ${pause}; done`;
}

/** Each shape: its jobs, in the order they are started (`together` run at once), and what one looks for in it. */
const SHAPES = {
  web(dir, seed) {
    const text = json.make(seed, Math.floor(7.6 * MIB), [[0.6, NEEDLE]]);
    return {
      jobs: [{ name: "web", script: chunked(dir, "web", text, 100, 0.03) }],
      job: "web",
      json: true,
    };
  },
  build(dir, seed) {
    const text = buildLog(seed, 4 * MIB, [[0.6, plainNeedle]]);
    return {
      jobs: [{
        name: "build",
        script: chunked(dir, "build", text, 60, 0.03) + "; exit 2",
      }],
      job: "build",
    };
  },
  test(dir, seed) {
    const text = testLog(seed, 2 * MIB, [[0.6, plainNeedle]]);
    return {
      jobs: [{
        name: "test",
        script: chunked(dir, "test", text, 40, 0.03) + "; exit 1",
      }],
      job: "test",
    };
  },
  crash(dir, seed) {
    const r = rng(seed);
    const jobs = [];
    for (let run = 1; run <= 200; run++) {
      const lines = Array.from(
        { length: 20 },
        (_, i) =>
          JSON.stringify({
            level: "info",
            msg: "starting worker",
            step: i,
            run,
            req: Math.floor(r() * 1e9),
          }),
      );
      if (run === 120) lines.push(NEEDLE);
      lines.push(
        JSON.stringify({
          level: "error",
          msg: "panic: connection refused ERR-1001",
          run,
          status: 500,
          user_id: `u_${1000 + run}`,
        }),
      );
      const f = join(dir, `crash.${run}`);
      writeFileSync(f, lines.join("\n") + "\n");
      jobs.push({ name: "worker", script: `cat ${q(f)}; exit 1`, wait: true });
    }
    return { jobs, job: "worker", json: true };
  },
  busy(dir, seed) {
    const big = json.make(seed, Math.floor(7.6 * MIB), [[0.6, NEEDLE]]);
    const jobs = [{ name: "big", script: chunked(dir, "big", big, 100, 0.04) }];
    for (let k = 0; k < 20; k++) {
      const quiet = json.make(seed + k + 1, 3000);
      jobs.push({
        name: `quiet${k}`,
        script: chunked(dir, `quiet${k}`, quiet, 10, 0.4),
      });
    }
    return { jobs, together: true, job: "big", json: true };
  },
  full(dir, seed) {
    const files = [0, 1, 2, 3].map((k) =>
      json.make(seed + k, Math.floor(7.9 * MIB), k === 2 ? [[0.6, NEEDLE]] : [])
    );
    const scripts = files.map((t, k) => chunked(dir, `full${k}`, t, 8, 0.02));
    // 32 programs of 7.9 MiB, ended: the ended jobs' 256 MiB. The needle is in the 19th's alone.
    const jobs = Array.from({ length: 32 }, (_, i) => ({
      name: `svc${String(i).padStart(2, "0")}`,
      script: scripts[i === 18 ? 2 : [0, 1, 3][i % 3]],
      wait: true,
    }));
    return { jobs, job: "svc18", json: true };
  },
};

// ------------------------------------------------------------------------------------------------------ execd

const freePort = () =>
  new Promise((done) => {
    const s = createServer();
    s.listen(0, "127.0.0.1", () => {
      const p = s.address().port;
      s.close(() => done(p));
    });
  });

let CGROUP;
function cgroup() {
  if (!ONE || CGROUP !== undefined) return CGROUP;
  const d = "/sys/fs/cgroup/jtbd";
  const sh =
    `mkdir -p ${d} && echo +memory > /sys/fs/cgroup/cgroup.subtree_control; echo 536870912 > ${d}/memory.max && echo 0 > ${d}/memory.swap.max; test -f ${d}/memory.max`;
  CGROUP = spawnSync("sudo", ["-n", "sh", "-c", sh]).status === 0 ? d : null;
  return CGROUP;
}
function confine(pid) {
  if (ONE && cgroup()) {
    spawnSync("sudo", [
      "-n",
      "sh",
      "-c",
      `echo ${pid} > ${CGROUP}/cgroup.procs`,
    ]);
  }
}

async function start(bin) {
  const port = await freePort();
  const root = mkdtempSync(join(tmpdir(), "jtbd-"));
  // A copy of its own: servers measured side by side would otherwise share the binary's pages, and each's Pss
  // would be a fraction of what a sandbox, which has one, holds.
  const own = join(mkdtempSync(join(tmpdir(), "jtbd-bin-")), "execd");
  copyFileSync(bin, own);
  const env = {
    ...process.env,
    EXECD_LISTEN: `127.0.0.1:${port}`,
    EXECD_ROOT: root,
    EXECD_HOME: root,
  };
  // The shell joins the cgroup and takes its CPU before it becomes execd, so every job it starts is in both.
  const pre = ONE && cgroup()
    ? `echo $$ | sudo -n tee ${CGROUP}/cgroup.procs >/dev/null; `
    : "";
  const argv = ONE ? ["taskset", "-c", "0", own] : [own];
  const p = spawn("sh", ["-c", `${pre}exec ${argv.map(q).join(" ")}`], {
    env,
    stdio: "ignore",
  });
  for (let i = 0;; i++) {
    const up = await new Promise((r) => {
      const c = connect(port, "127.0.0.1", () => (c.destroy(), r(true)));
      c.on("error", () => r(false));
    });
    if (up) break;
    if (i > 500) throw new Error("execd did not start");
    await sleep(20);
  }
  const base = `http://127.0.0.1:${port}`;
  // Every request the SDK makes: when it was sent, when its last byte came, and how many there were.
  const wire = [];
  const counted = async (url, init) => {
    const x = { sent: now(), bytes: 0, done: undefined, url: String(url) };
    wire.push(x);
    const res = await globalThis.fetch(url, init);
    x.head = now();
    if (!res.body) return res;
    const body = res.body.pipeThrough(
      new TransformStream({
        transform: (c, o) => ((x.bytes += c.length), o.enqueue(c)),
        flush: () => void (x.done = now()),
      }),
    );
    return new Response(body, { status: res.status, headers: res.headers });
  };
  const sb = new Sandbox(
    new HttpTransport({ url: `${base}/exec`, fetch: counted }),
  );
  const rpc = async (command, args, job) => {
    const res = await fetch(`${base}/exec`, {
      method: "POST",
      body: JSON.stringify({ command, args, cwd: root, job }),
    });
    const text = await res.text();
    if (!res.ok) throw new Error(`${res.status} ${text}`);
    return text;
  };
  const ticks = 100;
  const cpu = () => {
    const f = readFileSync(`/proc/${p.pid}/stat`, "utf8").split(") ")[1].split(
      " ",
    );
    return ((Number(f[11]) + Number(f[12])) * 1000) / ticks;
  };
  const rss = () =>
    Number(
      /VmHWM:\s+(\d+)/.exec(readFileSync(`/proc/${p.pid}/status`, "utf8"))?.[1]
        ?? 0,
    ) / 1024;
  const stop = async () => {
    const gone = new Promise((r) => p.on("exit", r));
    p.kill("SIGTERM");
    await gone;
    rmSync(root, { recursive: true, force: true });
    rmSync(join(own, ".."), { recursive: true, force: true });
  };
  return { base, root, sb, rpc, wire, cpu, rss, stop, pid: p.pid, own };
}

async function load(x, shape) {
  const list = async () =>
    JSON.parse(await x.rpc("true", [], { op: "list", scope: "default" })).jobs;
  const ended = async (ids) => {
    for (const until = now() + 120_000;; await sleep(20)) {
      const rows = await list();
      if (
        ids.every((id) => rows.find((r) => r.id === id)?.state !== "running")
      ) return;
      if (now() > until) throw new Error("jobs did not end");
    }
  };
  const ids = [];
  for (const [i, j] of shape.jobs.entries()) {
    const id = `j${i}`;
    await x.rpc("sh", ["-c", j.script], {
      op: "start",
      scope: "default",
      id,
      name: j.name,
      hold: false,
    });
    ids.push(id);
    if (!shape.together) await ended([id]);
  }
  await ended(ids);
}

// --------------------------------------------------------------------------------------------- the workflows

const lines = (es) => es.filter((e) => e.type === "line").length;
/** What a screen does with an entry. */
const show = (
  e,
) => (e.type === "line"
  ? `${e.t} ${e.job} ${e.line}`
  : `${e.t} ${e.job} ${e.type} ${e.code ?? e.bytes ?? ""}`);

/** Iterate a read to its end, or until `enough(entries)`. */
async function collect(read, enough) {
  const got = [];
  let first;
  for await (const e of read) {
    first ??= now();
    show(e);
    got.push(e);
    if (enough?.(got)) break;
  }
  return { got, first };
}

/** One workflow, `N` times. `go` answers what it saw; its wall time, requests, bytes and CPU are counted here. */
async function measure(x, go, n = N) {
  const t0 = now();
  await go(); // warm
  // A go of more than five seconds is taken five times, not thirty: the column says which.
  if (now() - t0 > 5000) n = Math.min(n, 5);
  const wall = [], first = [], server = [], reqs = [], bytes = [];
  let seen;
  const c0 = x.cpu();
  for (let i = 0; i < n; i++) {
    x.wire.length = 0;
    const t = now();
    seen = await go();
    const end = now();
    wall.push(end - t);
    if (seen?.first !== undefined) first.push(seen.first - t);
    reqs.push(x.wire.length);
    bytes.push(x.wire.reduce((a, w) => a + w.bytes, 0));
    server.push(x.wire.reduce((a, w) => a + ((w.done ?? end) - w.sent), 0));
  }
  return {
    n,
    p50: pct(wall, 0.5),
    p95: pct(wall, 0.95),
    first95: first.length ? pct(first, 0.95) : undefined,
    wire95: pct(server, 0.95),
    requests: mean(reqs),
    kib: mean(bytes) / 1024,
    cpu_ms: (x.cpu() - c0) / n,
    lines: seen?.got ? lines(seen.got) : undefined,
    note: seen?.note,
  };
}

/** The same read as the `logs` op gives it: the reader with no REST between. */
async function measureOp(x, job) {
  const xs = [];
  for (let i = 0; i < N; i++) {
    const t = now();
    await x.rpc("true", [], { op: "logs", scope: "default", ...job });
    xs.push(now() - t);
  }
  return pct(xs, 0.95);
}

/** The workflows of a shape. `prep` finds what one needs (a time, a page's token) and answers one go of it. */
function workflows(shape) {
  const job = shape.job;
  const read = (opts, enough) => async (x) => () =>
    collect(x.sb.logs(opts), enough);
  const answer = (opts) => async (x) => async () => {
    const l = x.sb.logs(opts);
    const r = await collect(l);
    r.note = l.truncated ? "TRUNCATED" : undefined;
    return r;
  };
  // "Something broke at 3:02": a time in the middle, taken from a line there.
  const middle = async (x) => {
    const all =
      (await collect(x.sb.logs({ job, since: "1h" }), (g) => g.length > 40_000))
        .got.filter((e) => e.type === "line");
    return all[Math.floor(all.length / 2)].t;
  };
  const back = async (x, pages) => {
    const top = x.sb.logs();
    await collect(top);
    let before = top.before;
    for (let i = 0; i < pages && before; i++) {
      const p = x.sb.logs({ before, tail: 100 });
      await collect(p);
      before = p.before;
    }
    return before;
  };
  // The first screen of a hunt is the newest 100 matches; "all" is every match of the last day.
  const hunts = shape.json
    ? [["level:error", "level:error"], ["a user id", "user_id:u_4242"], [
      "status:>=500",
      "status:>=500",
    ], ["a pattern", "msg:/NEEDLE-[0-9]+/"]]
    : [["a word", "error"], ["a user id", "u_4242"], [
      "a pattern",
      "/NEEDLE-[0-9]+/",
    ]];
  return [
    // First, while what was loaded is younger than the ten minutes it asks for.
    {
      flow: "j agent: errors of the last 10m",
      bar: 200,
      prep: answer({
        query: shape.json ? "level:>=error" : "error OR FAIL",
        since: "10m",
      }),
    },
    { flow: "b open: newest 100", bar: 50, prep: read(), op: { tail: 100 } },
    {
      flow: "b open: one program's newest 100",
      bar: 50,
      prep: read({ job }),
      op: { tail: 100, names: [job] },
    },
    {
      flow: "c crash: newest 100 of the program, exit among them",
      bar: 50,
      prep: async (x) => async () => {
        const r = await collect(x.sb.logs({ job }));
        if (!r.got.some((e) => e.type === "exited")) {
          r.note = "NO EXIT IN ANSWER";
        }
        return r;
      },
    },
    {
      flow: "d jump: since=T limit=100",
      bar: 50,
      prep: async (x) => {
        const since = await middle(x);
        return () => collect(x.sb.logs({ since, limit: 100 }));
      },
      op: async (x) => ({ since: await middle(x), limit: 100 }),
    },
    {
      flow: "d jump: since=T, the first 100 of a loop left there",
      bar: 50,
      prep: async (x) => {
        const since = await middle(x);
        return () => collect(x.sb.logs({ since }), (g) => g.length >= 100);
      },
    },
    {
      flow: "e scroll: 10 pages back (all ten)",
      prep: async (x) => async () => {
        const top = x.sb.logs();
        await collect(top);
        let before = top.before, got = 0, pages = 0;
        for (; pages < 10 && before; pages++) {
          const p = x.sb.logs({ before, tail: 100 });
          got += lines((await collect(p)).got);
          before = p.before;
        }
        return { note: `${pages} pages, ${got} lines` };
      },
    },
    {
      flow: "e scroll: one page, 10 back",
      bar: 200,
      prep: async (x) => {
        const before = await back(x, 8);
        return () => collect(x.sb.logs({ before, tail: 100 }));
      },
    },
    ...hunts.flatMap(([label, query]) => [
      {
        flow: `f hunt ${label}: first screen`,
        bar: 200,
        prep: answer({ query }),
        op: { query, tail: 100 },
      },
      {
        flow: `f hunt ${label}: all of them`,
        prep: answer({ query, since: "24h" }),
      },
    ]),
    {
      flow: "g one match, 20 lines around",
      bar: 50,
      prep: read({ query: "NEEDLE", context: 20, tail: 1 }),
      op: { query: "NEEDLE", context: 20, tail: 1 },
    },
    // h, i: on a build that has the routes.
    {
      flow: "h worse? errors over time",
      bar: 200,
      insight: true,
      prep: async (x) => () => chart(x),
    },
    {
      flow: "i what can I filter on",
      bar: 200,
      insight: true,
      prep: async (x) => () => discover(x),
    },
  ];
}

/** A plain HTTP call, counted as the SDK's are; followed while the answer says it is not whole. */
async function whole(x, path, body) {
  let cursor, pages = 0, doc;
  do {
    const sent = now();
    const res = body
      ? await fetch(`${x.base}${path}`, {
        method: "POST",
        headers: { "content-type": "application/json" },
        body: JSON.stringify({ ...body, cursor }),
      })
      : await fetch(
        `${x.base}${path}${
          cursor ? `&cursor=${encodeURIComponent(cursor)}` : ""
        }`,
      );
    const bytes = await res.arrayBuffer();
    x.wire.push({ sent, done: now(), bytes: bytes.byteLength });
    if (!res.ok) throw new Error(`${res.status} ${Buffer.from(bytes)}`);
    doc = JSON.parse(Buffer.from(bytes));
    cursor = doc.cursor;
    pages++;
  } while (doc.more && cursor && pages < 1000);
  return { note: pages > 1 ? `${pages} answers to be whole` : undefined };
}

function chart(x) {
  const end = new Date(Date.now() + 60_000), start = new Date(end - 3600_000);
  return whole(x, "/v1/logs/aggregations?scope=default", {
    start: start.toISOString(),
    end: end.toISOString(),
    granularity: 60,
    query: "level:error",
    calculations: [{ op: "count" }],
  });
}
const discover = (x) => whole(x, "/v1/logs/fields?scope=default");

// ----------------------------------------------------------------------------------------------- memory

const field = (file, name) =>
  Number(
    new RegExp(`^${name}:\\s+(\\d+)`, "m").exec(readFileSync(file, "utf8"))?.[1]
      ?? NaN,
  ) / 1024;
/** Every process of this server's binary: execd and, where a job has one, its keeper. */
const processes = (x) =>
  readdirSync("/proc").filter((d) => {
    try {
      return /^\d+$/.test(d) && readlinkSync(`/proc/${d}/exe`) === x.own;
    } catch {
      return false;
    }
  });
const pss = (x) =>
  processes(x).reduce(
    (a, p) => a + (field(`/proc/${p}/smaps_rollup`, "Pss") || 0),
    0,
  );
/** Start a peak: the kernel's high-water mark of execd's resident set from here on. */
function watchPeak(x) {
  writeFileSync(`/proc/${x.pid}/clear_refs`, "5");
  const status = `/proc/${x.pid}/status`;
  const from = field(status, "VmRSS"), at = pss(x);
  return () => at + Math.max(0, field(status, "VmHWM") - from);
}

/** Each workflow on a server of its own: what it holds before, at most during, and a minute after. */
async function memory(flows, shape, batch, bins, done) {
  for (let at = 0; at < flows.length; at += batch) {
    const loaded = [];
    for (const f of flows.slice(at, at + batch)) {
      const bin = f.insight ? bins.insight : bins.main;
      if (!bin) continue;
      const x = await start(bin);
      try {
        await load(x, shape);
        loaded.push({ f, x, go: await f.prep(x) });
      } catch (e) {
        console.log(
          `memory ${f.flow}: FAILED ${String(e.message ?? e).slice(0, 160)}`,
        );
        await x.stop();
      }
    }
    // What a load holds goes with the threads it used (ten idle seconds): measure from rest.
    await sleep(15_000);
    const waiting = [];
    for (const { f, x, go } of loaded) {
      try {
        const before = pss(x);
        const peak = watchPeak(x);
        for (let i = 0; i < 5; i++) await go();
        waiting.push({ f, x, before, peak: peak(), at: now() });
      } catch (e) {
        console.log(
          `memory ${f.flow}: FAILED ${String(e.message ?? e).slice(0, 160)}`,
        );
        await x.stop();
      }
    }
    for (const w of waiting) {
      await sleep(Math.max(0, w.at + Number(A.after) * 1000 - now()));
      done(w.f.flow, {
        mem_before: w.before,
        mem_peak: w.peak,
        mem_after: pss(w.x),
      });
      await w.x.stop();
    }
  }
}

/** The logs view left open on an ordinary server, nobody searching; beside it the same server unwatched. */
async function view(bin, add) {
  const dir = mkdtempSync(join(tmpdir(), "jtbd-data-"));
  const history = join(dir, "history");
  writeFileSync(history, json.make(Number(A.seed), 4 * MIB));
  const server = `cat ${
    q(history)
  }; i=0; while :; do i=$((i+1)); echo "{\\"level\\":\\"info\\",\\"msg\\":\\"request served\\",\\"status\\":200,\\"req\\":$i}"; sleep 0.1; done`;
  const [watched, alone] = [await start(bin), await start(bin)];
  for (const x of [watched, alone]) {
    await x.rpc("bash", ["-c", server], {
      op: "start",
      scope: "default",
      id: "web",
      name: "web",
      hold: false,
    });
  }
  await sleep(15_000);
  const before = [pss(watched), pss(alone)], cpu = [watched.cpu(), alone.cpu()];
  const high = [watchPeak(watched), watchPeak(alone)];
  const stop = new AbortController();
  let shown = 0;
  const follower = (async () => {
    for await (
      const e of watched.sb.logs({
        tail: 100,
        follow: true,
        signal: stop.signal,
      })
    ) (show(e), shown++);
  })();
  await sleep(Number(A["view-minutes"]) * 60_000);
  const peak = [high[0](), high[1]()],
    spent = [watched.cpu() - cpu[0], alone.cpu() - cpu[1]];
  stop.abort();
  await follower.catch(() => {});
  await sleep(Number(A.after) * 1000);
  const after = [pss(watched), pss(alone)];
  for (const [i, label] of ["open", "not open"].entries()) {
    add.row({
      flow: `k logs view ${label}, ${
        A["view-minutes"]
      } min, a server printing 10 lines a second`,
      n: 1,
      cpu_ms: spent[i] / (Number(A["view-minutes"]) * 60),
      mem_before: before[i],
      mem_peak: peak[i],
      mem_after: after[i],
      note: `${i === 0 ? `${shown} entries shown; ` : ""}cpu ms is a second's`,
    });
  }
  await watched.stop();
  await alone.stop();
  rmSync(dir, { recursive: true, force: true });
}

// a. Start a program and watch it live.
async function watch(x, add, row) {
  let k = 0;
  await add("a start and watch: first line on screen", undefined, async () => {
    const id = `w${process.pid}-${k++}`;
    await x.sb.jobs.start("sh", ["-c", "echo ready; sleep 0.05"], { id });
    const r = await collect(
      x.sb.logs({ job: id, follow: true }),
      (g) => g.some((e) => e.type === "line"),
    );
    return r;
  });
  // Print to screen: each line says when it was printed.
  const printer =
    "i=0; sleep 0.3; while [ $i -lt 100 ]; do echo \"at ${EPOCHREALTIME}\"; i=$((i+1)); sleep 0.02; done; echo \"at ${EPOCHREALTIME}\"; exit 3";
  const delays = [], exits = [];
  for (let run = 0; run < 3; run++) {
    const id = `p${process.pid}-${run}`;
    await x.sb.jobs.start("bash", ["-c", printer], { id });
    let last;
    for await (const e of x.sb.logs({ job: id, follow: true })) {
      show(e);
      const at = epoch();
      if (e.type === "line") {
        delays.push(at - (last = Number(e.line.slice(3)) * 1000));
      }
      if (e.type === "exited") {
        exits.push(at - last);
        break;
      }
    }
  }
  row({
    flow: "a watch: print to screen",
    bar: 50,
    n: delays.length,
    p50: pct(delays, 0.5),
    p95: pct(delays, 0.95),
    requests: 1,
  });
  // c, live. Too few runs for a p95 of its own: the worst is given.
  row({
    flow: "c crash while watching: last line to `exited` on screen",
    bar: 50,
    n: exits.length,
    p50: pct(exits, 0.5),
    p95: Math.max(...exits),
  });

  // What watching costs a program that prints 1000 lines a second.
  const chatty =
    "while :; do for i in 1 2 3 4 5 6 7 8 9 10; do echo \"{\\\"level\\\":\\\"info\\\",\\\"msg\\\":\\\"tick $i\\\",\\\"pad\\\":\\\"xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx\\\"}\"; done; sleep 0.01; done";
  const id = `c${process.pid}`;
  const h = await x.sb.jobs.start("bash", ["-c", chatty], { id });
  await sleep(500);
  const span = async () => {
    const c = x.cpu(), t = now();
    await sleep(5000);
    return (x.cpu() - c) / ((now() - t) / 1000);
  };
  const alone = await span();
  const stop = new AbortController();
  const follower = (async () => {
    for await (
      const e of x.sb.logs({ job: id, follow: true, signal: stop.signal })
    ) show(e);
  })();
  await sleep(500);
  const watched = await span();
  stop.abort();
  await follower.catch(() => {});
  await h.kill();
  row({
    flow: "a watch: execd CPU, ms a second, unwatched -> watched",
    n: 1,
    p50: alone,
    p95: watched,
  });
}

// ------------------------------------------------------------------------------- the customer's own work

/** A fixed piece of CPU work on execd's CPU: its time alone, and with the job asked once a second beside it. */
async function beside(x, go) {
  const code =
    "import hashlib,sys\nb=b'x'*(1<<20)\nfor line in sys.stdin:\n  h=hashlib.sha256()\n  for _ in range(400): h.update(b)\n  print(1,flush=True)\n";
  const w = spawn("sh", [
    "-c",
    `${
      cgroup()
        ? `echo $$ | sudo -n tee ${CGROUP}/cgroup.procs >/dev/null; `
        : ""
    }exec taskset -c 0 python3 -u -c ${q(code)}`,
  ], {
    stdio: ["pipe", "pipe", "inherit"],
  });
  let wake;
  w.stdout.on("data", () => wake?.());
  const unit = () =>
    new Promise((done) => {
      const t = now();
      wake = () => done(now() - t);
      w.stdin.write("go\n");
    });
  await unit();
  const alone = [], loaded = [];
  for (let i = 0; i < N; i++) {
    alone.push(await unit());
    // One go of the job in every unit of work, at a place in it that moves.
    const span = alone.at(-1);
    const asked = sleep((span * (i % 7)) / 14).then(go);
    loaded.push(await unit());
    await asked;
  }
  w.stdin.end();
  w.kill();
  return {
    unit_ms: mean(alone),
    slower_pct: (100 * (mean(loaded) - mean(alone))) / mean(alone),
  };
}

// ----------------------------------------------------------------------------------------------------- main

const rows = [];
/** A workflow that leaves more than half a MiB behind a minute later misses, however fast it is. */
const verdict = (r) => {
  const slow = r.bar !== undefined && r.p95 > r.bar
    ? `misses by ${round(r.p95 - r.bar)} ms`
    : undefined;
  const held = r.shape !== "view" && r.mem_after - r.mem_before > 0.5
    ? `misses: leaves ${round(r.mem_after - r.mem_before)} MiB`
    : undefined;
  return [slow, held].filter(Boolean).join("; ")
    || (r.bar === undefined || r.p95 === undefined ? "" : "meets");
};
function table(rs) {
  const head =
    "| shape | workflow | n | p50 ms | p95 ms | bar | verdict | first p95 | on the wire p95 | op p95 | requests | KiB | cpu ms | work slower % | Pss before MiB | peak MiB | 60 s after MiB | left MiB | lines / note |";
  const f = (
    v,
  ) => (v === undefined || Number.isNaN(v)
    ? ""
    : typeof v === "number"
    ? String(round(v))
    : v);
  return [
    head,
    head.replace(/[^|]+/g, "---"),
    ...rs.map((r) =>
      `| ${
        [
          r.shape,
          r.flow,
          r.n,
          r.p50,
          r.p95,
          r.bar,
          verdict(r),
          r.first95,
          r.wire95,
          r.op95,
          r.requests,
          r.kib,
          r.cpu_ms,
          r.slower,
          r.mem_before,
          r.mem_peak,
          r.mem_after,
          r.mem_after - r.mem_before,
          [r.lines, r.note].filter((v) => v !== undefined).join(" "),
        ].map(f).join(" | ")
      } |`
    ),
  ].join("\n");
}
const save = () =>
  A.out
  && writeFileSync(
    A.out,
    JSON.stringify({ cpus: A.cpus, cgroup: CGROUP ?? null, rows }, null, 1),
  );

const bins = { main: A.bin, insight: A["insight-bin"] };
const adder = (shape) => {
  const add = async (flow, bar, go, more = {}) => {
    let r;
    try {
      r = await measure(more.x, go);
      if (more.op) {
        r.op95 = await measureOp(
          more.x,
          typeof more.op === "function" ? await more.op(more.x) : more.op,
        );
      }
      if (
        ONE && A["cost-of-work"].split(",").includes(shape)
        && /^(b open: newest|d jump: since=T limit|f hunt .*first|f hunt level:error: all|g |h |i |j )/
          .test(flow)
      ) {
        r.slower = (await beside(more.x, go)).slower_pct;
      }
    } catch (e) {
      r = { n: 0, note: `FAILED: ${String(e.message ?? e).slice(0, 160)}` };
    }
    add.row({ flow, bar, ...r });
  };
  add.row = (r) => {
    rows.push({ shape, ...r });
    console.log(table([rows.at(-1)]).split("\n")[2]);
    save();
  };
  return add;
};

for (const name of A.shapes.split(",")) {
  const add = adder(name);
  if (name === "view") {
    await view(A.bin, add);
    continue;
  }
  const dir = mkdtempSync(join(tmpdir(), "jtbd-data-"));
  const shape = SHAPES[name](dir, Number(A.seed));
  const flows = workflows(shape).filter((f) => new RegExp(A.only).test(f.flow));
  if (A.passes.includes("time")) {
    for (const [which, bin] of Object.entries(bins)) {
      if (!bin) continue;
      const x = await start(bin);
      try {
        await load(x, shape);
        for (
          const f of flows.filter((f) => !!f.insight === (which === "insight"))
        ) {
          let go;
          try {
            go = await f.prep(x);
          } catch (e) {
            add.row({
              flow: f.flow,
              bar: f.bar,
              n: 0,
              note: `FAILED: ${String(e.message ?? e).slice(0, 160)}`,
            });
            continue;
          }
          await add(f.flow, f.bar, go, { x, op: f.op });
        }
        if (name === "web" && which === "main") {
          await watch(x, (flow, bar, go) => add(flow, bar, go, { x }), add.row);
        }
      } finally {
        await x.stop();
      }
    }
  }
  if (A.passes.includes("memory")) {
    if (name === "web") {
      // a. Watching, as a workflow of its own for what it holds.
      let k = 0;
      flows.unshift({
        flow: "a start and watch: first line on screen",
        prep: async (x) => async () => {
          const id = `m${k++}`;
          await x.sb.jobs.start("sh", ["-c", "echo ready; sleep 0.05"], { id });
          await collect(
            x.sb.logs({ job: id, follow: true }),
            (g) => g.some((e) => e.type === "line"),
          );
        },
      });
    }
    await memory(flows, shape, name === "full" ? 4 : 8, bins, (flow, m) => {
      const row = rows.find((r) => r.shape === name && r.flow === flow);
      if (row) Object.assign(row, m);
      else rows.push({ shape: name, flow, ...m });
      console.log(
        table([rows.find((r) => r.shape === name && r.flow === flow)]).split(
          "\n",
        )[2],
      );
      save();
    });
  }
  rmSync(dir, { recursive: true, force: true });
}
console.log(
  `\ncpus=${A.cpus} memory=${
    ONE ? (CGROUP ? "512 MiB" : "NOT LIMITED") : "the machine's"
  }\n`,
);
console.log(table(rows));
process.exit(0);
