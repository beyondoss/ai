import { createHash } from "node:crypto";
import { existsSync, readdirSync, readFileSync } from "node:fs";
import { join } from "node:path";
import { describe, expect, it } from "vitest";
import { Kernel } from "../src/kernel/kernel.js";
import { KERNEL_WASM_BASE64 } from "../src/kernel/wasm.js";

const crates = join(__dirname, "../../../../crates");

describe("the inlined kernel is the one the sources build", () => {
  it("kernel.src.sha256 is the hash of the sources: a source changed without crates/job-client-ffi/build.sh", () => {
    // Skipped from a published package, which has no crates beside it; CI runs it in the repo.
    expect(existsSync(crates)).toBe(true);
    const rs = (dir: string) =>
      readdirSync(join(crates, dir, "src")).filter((f) => f.endsWith(".rs"))
        .map((f) => `${dir}/src/${f}`);
    const files = [
      "job-client-ffi/toolchain",
      "job-client-ffi/Cargo.toml",
      "job-client/Cargo.toml",
      ...[...rs("job-client-ffi"), ...rs("job-client")].sort(),
    ];
    const h = createHash("sha256");
    for (const f of files) h.update(readFileSync(join(crates, f)));
    const pinned = readFileSync(
      join(__dirname, "../src/kernel/kernel.src.sha256"),
      "utf8",
    ).trim();
    expect(h.digest("hex")).toBe(pinned);
  });

  it("is a module with no imports, in the size the package carries", () => {
    const bytes = Buffer.from(KERNEL_WASM_BASE64, "base64");
    const m = new WebAssembly.Module(bytes);
    expect(WebAssembly.Module.imports(m)).toEqual([]);
    expect(bytes.length).toBeLessThan(64 * 1024);
  });
});

describe("the kernel's ABI from TypeScript", () => {
  it("classifies one table for every status", async () => {
    const k = await Kernel.load();
    expect(k.classify("attach", 200)).toEqual({ t: "ok" });
    expect(k.classify("attach", 429)).toEqual({ t: "retry" });
    expect(k.classify("attach", 404)).toEqual({
      t: "terminal",
      fault: "job_gone",
    });
    expect(k.classify("start", 409)).toEqual({
      t: "terminal",
      fault: "job_exists",
    });
    expect(k.classify("start", 507)).toEqual({
      t: "terminal",
      fault: "disk_full",
    });
    expect(k.classify("attach", 401)).toEqual({ t: "terminal", fault: "auth" });
    expect(k.classify("remove", 404)).toEqual({ t: "ok" });
    // Any other op on one job: its 404 is the same JobGone.
    expect(k.classify("other", 404)).toEqual({
      t: "terminal",
      fault: "job_gone",
    });
    expect(k.classify("other", 200)).toEqual({ t: "ok" });
  });

  it("the silence limit follows the heartbeat", async () => {
    const k = await Kernel.load();
    expect([0, 1, 10, 11, 60, 240].map((b) => k.silenceMs(b))).toEqual([
      30_000,
      30_000,
      30_000,
      32_000,
      130_000,
      490_000,
    ]);
  });

  it("a state resumed from a cursor reopens at its offset and mark; a bad cursor is refused", async () => {
    const k = await Kernel.load();
    const s = k.stateForAttach("00ff1a", 4096);
    const cursor = k.cursorOf(s, "sess-1", "a1b2c3");
    expect(cursor).toMatch(
      /^j1\.sess-1\.a1b2c3\.00ff1a\.0000000000001000\.[0-9a-f]{4}$/,
    );
    const r = k.step(k.stateForCursor(cursor), { t: "go" }, 0, 0);
    expect(r.actions).toEqual([{
      t: "openAttach",
      offset: 4096,
      mark: "00ff1a",
      silenceMs: 30_000,
    }]);
    expect(() => k.stateForCursor(cursor.slice(0, -1))).toThrow(/refused/);
    expect(() => k.stateForAttach("not hex", 0)).toThrow(/refused/);
  });

  it("an input longer than the module's block is a typed refusal, and the module is unharmed", async () => {
    const k = await Kernel.load();
    for (const n of [1024 - 5, 1024 - 4, 5000, 70_000]) {
      const long = "j1." + "a".repeat(n);
      // Past the block it is the shell's refusal (nothing was copied); within it, the kernel's (not a cursor).
      expect(() => k.stateForCursor(long)).toThrow(
        n + 3 + 6 > 1024 ? /past the 1024/ : /refused/,
      );
    }
    // Whatever was refused, the next call is right.
    const s = k.stateForAttach("00ff1a", 7);
    expect(k.step(s, { t: "go" }, 0, 0).actions).toEqual([
      { t: "openAttach", offset: 7, mark: "00ff1a", silenceMs: 30_000 },
    ]);
  });

  it("leaks nothing across 20 000 calls", async () => {
    const k = await Kernel.load();
    const s = k.stateForAttach("00ff1a", 0);
    const before =
      (k as unknown as { x: { memory: WebAssembly.Memory } }).x.memory.buffer
        .byteLength;
    for (let i = 0; i < 20_000; i++) {
      k.step(s, { t: "frame", frame: { t: "heartbeat" } }, i, i);
      k.classify("attach", 429);
    }
    const after =
      (k as unknown as { x: { memory: WebAssembly.Memory } }).x.memory.buffer
        .byteLength;
    expect(after).toBe(before);
  });
});

describe("the kernel reads a cursor", () => {
  it("returns the scope, id, mark and offset it names", async () => {
    const k = await Kernel.load();
    const cursor = k.cursorOf(k.stateForAttach("00ff1a", 4096), "sc", "id1");
    expect(k.decodeCursor(cursor)).toEqual({
      scope: "sc",
      id: "id1",
      mark: "00ff1a",
      offset: 4096,
    });
  });

  it("refuses a cut, extended or changed cursor", async () => {
    const k = await Kernel.load();
    const cursor = k.cursorOf(k.stateForAttach("00ff1a", 4096), "sc", "id1");
    for (
      const bad of [
        cursor.slice(0, -1),
        `${cursor}0`,
        "",
        "j1.x",
        cursor.replace("id1", "id2"),
      ]
    ) {
      expect(() => k.decodeCursor(bad), bad).toThrow();
    }
  });
});

describe("the terminal's size from TypeScript (ResizeOnOpen)", () => {
  const MARK = "00ff1a";
  const opened = async (term: boolean, cols = 0, rows = 0) => {
    const k = await Kernel.load();
    let r = k.step(
      k.stateForAttach(MARK, 0, { term, cols, rows }),
      { t: "go" },
      0,
      0,
    );
    r = k.step(r.state, { t: "answered", status: 200, retryAfterS: 0 }, 0, 0);
    return { k, state: r.state };
  };
  const attached = {
    t: "frame",
    frame: { t: "attached", mark: MARK, from: 0 },
  } as const;

  it("a reattach sends the held size first, before the consumer is told of the attach", async () => {
    const { k, state } = await opened(true, 80, 24);
    const r = k.step(state, attached, 0, 0);
    expect(r.actions).toEqual([
      { t: "resize", cols: 80, rows: 24 },
      { t: "attached", mark: MARK, from: 0 },
    ]);
  });

  it("a size set while the stream is down is held and sent at the reattach; the last wins", async () => {
    const { k, state } = await opened(true, 80, 24);
    let r = k.step(state, { t: "broke" }, 0, 0);
    for (const [cols, rows] of [[100, 30], [120, 40]] as const) {
      r = k.step(r.state, { t: "resize", cols, rows }, 0, 0);
      expect(r.actions).toEqual([]);
    }
    r = k.step(r.state, { t: "tick" }, 1_000_000, 0);
    expect(r.actions.map((a) => a.t)).toEqual(["openAttach"]);
    r = k.step(r.state, { t: "answered", status: 200, retryAfterS: 0 }, 0, 0);
    r = k.step(r.state, attached, 0, 0);
    expect(r.actions[0]).toEqual({ t: "resize", cols: 120, rows: 40 });
  });

  it("a size set while the stream is up is sent at once", async () => {
    const { k, state } = await opened(true, 80, 24);
    let r = k.step(state, attached, 0, 0);
    r = k.step(r.state, { t: "resize", cols: 100, rows: 30 }, 0, 0);
    expect(r.actions).toEqual([{ t: "resize", cols: 100, rows: 30 }]);
  });

  it("a job that is not on a terminal sends no size, and a size outside 1 to 1024 changes nothing", async () => {
    const plain = await opened(false);
    let r = plain.k.step(plain.state, attached, 0, 0);
    expect(r.actions.map((a) => a.t)).toEqual(["attached"]);
    r = plain.k.step(r.state, { t: "resize", cols: 100, rows: 30 }, 0, 0);
    expect(r.actions).toEqual([]);
    const term = await opened(true, 80, 24);
    r = term.k.step(term.state, attached, 0, 0);
    r = term.k.step(r.state, { t: "resize", cols: 0, rows: 30 }, 0, 0);
    expect(r.actions).toEqual([]);
    r = term.k.step(r.state, { t: "resize", cols: 80, rows: 1025 }, 0, 0);
    expect(r.actions).toEqual([]);
  });
});
