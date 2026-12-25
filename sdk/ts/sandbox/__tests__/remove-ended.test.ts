import { describe, expect, it } from "vitest";
import { HttpTransport } from "../src/http.js";
import { Jobs } from "../src/jobs.js";
import { fakeEndpoint, json } from "./fake-endpoint.js";

describe("removeEnded", () => {
  it("removes only the incarnations it listed", async () => {
    const row = (id: string, mark: string) => ({
      id,
      mark,
      state: "ended",
      code: 0,
      command: "true",
      args: [],
      seen: 0,
      started: 1,
      ended: 2,
      outputStart: 0,
      outputEnd: 0,
      kept: true,
    });
    const e = await fakeEndpoint((seen, res) => {
      const job = seen.body.job as { op: string; id?: string };
      if (job.op === "list") {
        return json(res, 200, { jobs: [row("aa", "m1"), row("bb", "m1")] });
      }
      // `aa` was removed, started again and ended since the list.
      if (job.op === "get") {
        return json(res, 200, row(job.id!, job.id === "aa" ? "m2" : "m1"));
      }
      res.writeHead(204).end();
    });
    const jobs = new Jobs(new HttpTransport({ url: e.url }));
    expect(await jobs.removeEnded()).toEqual(["bb"]);
    expect(
      e.requests.filter((r) => r.method === "DELETE").map((r) => r.path),
    ).toEqual(["/v1/jobs/bb"]);
    await e.close();
  });
});
