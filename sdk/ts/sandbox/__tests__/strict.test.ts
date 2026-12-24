import { describe, expect, it } from "vitest";
import { utf8 } from "../src/bytes.js";
import { HttpTransport } from "../src/http.js";
import { Jobs } from "../src/jobs.js";
import { Logs } from "../src/logs.js";
import type { StreamOptions, Transport } from "../src/transport.js";
import { fakeEndpoint, json } from "./fake-endpoint.js";

type StreamStdin = NonNullable<Parameters<Transport["stream"]>[2]>["stdin"];
/** `tsc` fails here if a stream could be given stdin. */
const noStdin: [Exclude<StreamStdin, undefined>] extends [never] ? true
  : false = true;

describe("a stream takes no stdin", () => {
  it("refuses it before anything is sent", async () => {
    const e = await fakeEndpoint((_, res) => json(res, 200, {}));
    const t = new HttpTransport({ url: e.url });
    // What a JavaScript caller can still pass.
    const options: StreamOptions = {};
    Object.assign(options, { stdin: utf8("x") });
    await expect((async () => {
      for await (const _ of t.stream("cat", [], options));
    })()).rejects.toMatchObject({ kind: "invalid_request" });
    expect(e.requests).toHaveLength(0);
    expect(noStdin).toBe(true);
    await e.close();
  });
});

describe("a terminal job's stdin is always open", () => {
  it("refuses `stdin: false` with a pty before anything is sent", async () => {
    const e = await fakeEndpoint((_, res) => json(res, 200, {}));
    const jobs = new Jobs(new HttpTransport({ url: e.url }), "s");
    const options = { pty: { cols: 80, rows: 24 } };
    Object.assign(options, { stdin: false });
    await expect(jobs.start("sh", [], options)).rejects.toMatchObject({
      kind: "invalid_request",
    });
    expect(e.requests).toHaveLength(0);
    await e.close();
  });
});

describe("a log entry is decoded field by field", () => {
  const line = {
    type: "line",
    t: "2026-01-01T00:00:00Z",
    job: "a",
    run: 0,
    stream: "stdout",
    offset: 0,
    line: "hi",
  };
  async function read(entry: unknown) {
    const e = await fakeEndpoint((_, res) =>
      json(res, 200, { entries: [entry], cursor: null, more: false })
    );
    const logs = new Logs(new HttpTransport({ url: e.url }), "s", {});
    const out = [];
    try {
      for await (const x of logs) out.push(x);
    } finally {
      await e.close();
    }
    return out;
  }

  it("refuses a member of the wrong type", async () => {
    for (
      const bad of [{ level: 5 }, { partial: "yes" }, { scope: 1 }]
    ) {
      await expect(read({ ...line, ...bad })).rejects.toMatchObject({
        kind: "protocol",
      });
    }
  });

  it("gives the members the document names, and no others", async () => {
    expect(await read({ ...line, level: "warn", context_cut: true, new: 1 }))
      .toEqual([{ ...line, level: "warn", context_cut: true }]);
  });

  it("refuses an entry of a type it does not know, as it always has", async () => {
    await expect(read({ ...line, type: "new" })).rejects.toMatchObject({
      kind: "protocol",
    });
  });
});
