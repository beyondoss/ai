import { afterEach, describe, expect, it, vi } from "vitest";
import { HttpTransport } from "../src/http.js";
import { after, duration, LONGEST_TIMER_MS } from "../src/time.js";
import { fakeEndpoint, json, ok } from "./fake-endpoint.js";

afterEach(() => {
  vi.useRealTimers();
});

describe("time limits", () => {
  it("waits longer than a timer holds, and never for Infinity", () => {
    vi.useFakeTimers();
    let fired = 0;
    after(LONGEST_TIMER_MS + 5, () => fired++);
    after(Infinity, () => fired++);
    vi.advanceTimersByTime(LONGEST_TIMER_MS);
    expect(fired).toBe(0);
    vi.advanceTimersByTime(5);
    expect(fired).toBe(1);
    expect(vi.getTimerCount()).toBe(0);
  });

  it("refuses NaN and negative", () => {
    for (const ms of [NaN, -1, -Infinity]) {
      expect(() => duration("timeoutMs", ms)).toThrow("timeoutMs");
    }
    expect(duration("timeoutMs", 0)).toBe(0);
  });

  it("sends no limit for Infinity, a huge one as it is, and nothing for NaN", async () => {
    const e = await fakeEndpoint((_, res) => json(res, 200, ok()));
    const t = new HttpTransport({ url: e.url });
    await t.run("x", [], { timeoutMs: Infinity });
    await t.run("x", [], { timeoutMs: LONGEST_TIMER_MS * 4 });
    await expect(t.run("x", [], { timeoutMs: NaN })).rejects.toMatchObject({
      kind: "invalid_request",
    });
    expect(e.requests.map((r) => r.body.timeout_ms)).toEqual([
      undefined,
      LONGEST_TIMER_MS * 4,
    ]);
    await e.close();
  });
});
