import { createServer as createHttpServer } from "node:http";
import { createServer } from "node:net";
import type { AddressInfo, Socket } from "node:net";
import { describe, expect, it } from "vitest";
import { TransportError } from "../src/errors.js";
import { Files } from "../src/files.js";
import { HttpTransport } from "../src/http.js";
import { fakeEndpoint, refused } from "./fake-endpoint.js";

const CHUNK = 64 * 1024;

/** `count` chunks, made as they are asked for. */
function chunks(count: number, seen: { pulled: number; cancelled: boolean }) {
  return new ReadableStream<Uint8Array>({
    pull(c) {
      if (seen.pulled === count) return c.close();
      seen.pulled++;
      c.enqueue(new Uint8Array(CHUNK));
    },
    cancel() {
      seen.cancelled = true;
    },
  });
}

/** A server that does `drop` to a connection once a request starts to arrive. */
async function dropping(
  drop: (s: Socket) => void,
): Promise<{ url: string; close(): void }> {
  const sockets = new Set<Socket>();
  const server = createServer((s) => {
    sockets.add(s);
    s.on("error", () => {});
    s.once("data", () => drop(s));
  });
  await new Promise<void>((r) => server.listen(0, "127.0.0.1", r));
  const { port } = server.address() as AddressInfo;
  return {
    url: `http://127.0.0.1:${port}/exec`,
    close: () => {
      for (const s of sockets) s.destroy();
      server.close();
    },
  };
}

const RUNS = 200;

describe("a connection that drops while a body is being sent", () => {
  // Two ways it drops. `fetch` cancels the body on a close, while a chunk may still be on its way (a race, so
  // many runs); on a reset it leaves the body alone, and only the client can close the source.
  it.each<[string, (s: Socket) => void]>([
    ["closed", (s) => s.end()],
    ["reset", (s) => s.resetAndDestroy()],
  ])(
    "%s: is a transport error every time, and the source is closed",
    async (_, drop) => {
      const server = await dropping(drop);
      const t = new HttpTransport({ url: server.url });
      const wrong: string[] = [];
      let open = 0;
      for (let i = 0; i < RUNS; i++) {
        const e: unknown = await t.files.uploadArchive(
          "/d",
          async function*() {
            open++;
            try {
              // As the tar builder does: a wait on the disk now and then, and
              // chunks from memory, a few microtasks each, in between.
              for (let n = 0;; n++) {
                if (n % 2 === 0) await new Promise((r) => setImmediate(r));
                else for (let k = 0; k < i % 16; k++) await null;
                yield new Uint8Array(64 * 1024);
              }
            } finally {
              open--;
            }
          },
        ).then(() => "no error", (e: unknown) => e);
        if (!(e instanceof TransportError)) wrong.push(String(e));
      }
      server.close();
      await new Promise((r) => setTimeout(r, 200));
      expect({ wrong: wrong.length, stillOpen: open, first: wrong[0] })
        .toEqual({ wrong: 0, stillOpen: 0, first: undefined });
    },
    120_000,
  );
});

describe("a streamed write", () => {
  it("holds a few chunks of the source, not the file", async () => {
    const count = 2048; // 128 MiB
    const seen = { pulled: 0, cancelled: false };
    let read = () => {};
    let received = 0;
    const server = createHttpServer((req, res) => {
      // Reads nothing until the test says so.
      read = () => {
        req.on("data", (c: Buffer) => (received += c.length));
        req.on("end", () => res.writeHead(500).end());
      };
    });
    await new Promise<void>((r) => server.listen(0, "127.0.0.1", r));
    const { port } = server.address() as AddressInfo;
    const files = new Files(
      new HttpTransport({ url: `http://127.0.0.1:${port}/exec` }),
    );
    const done = files.write("/f", chunks(count, seen)).catch((e: unknown) =>
      e
    );
    let before = -1;
    while (seen.pulled !== before || seen.pulled === 0) {
      before = seen.pulled;
      await new Promise((r) => setTimeout(r, 200));
    }
    expect(seen.pulled * CHUNK).toBeLessThan(32 * 1024 * 1024);
    read();
    // The whole body was sent, so the client cannot say what became of it.
    expect(await done).toMatchObject({ nothingWritten: false, status: 500 });
    // Each chunk after its 4-byte length, then the closing one.
    expect(received).toBe(count * (4 + CHUNK) + 4);
    server.closeAllConnections();
    server.close();
  });

  it("says nothing was written when the connection drops part-way", async () => {
    const server = await dropping((s) => s.end());
    const files = new Files(new HttpTransport({ url: server.url }));
    const seen = { pulled: 0, cancelled: false };
    const e: unknown = await files.write("/f", chunks(Infinity, seen))
      .catch((e: unknown) => e);
    server.close();
    expect(e).toBeInstanceOf(TransportError);
    expect(e).toMatchObject({
      nothingWritten: true,
      hint: expect.stringMatching(/^Nothing was written/),
    });
    expect(seen.cancelled).toBe(true);
  });

  it("is sent once: a 401 is not retried, and the stream cannot be sent again", async () => {
    const e = await fakeEndpoint((_, res) => refused(res, 401, "unauthorized"));
    let minted = 0;
    const files = new Files(
      new HttpTransport({ url: e.url, token: async () => `t${++minted}` }),
    );
    const stream = chunks(1, { pulled: 0, cancelled: false });
    await expect(files.write("/f", stream)).rejects.toMatchObject({
      status: 401,
    });
    expect(e.requests).toHaveLength(1);
    // What is left of the stream is nothing: sent again it would empty the file.
    await expect(files.write("/f", stream)).rejects.toMatchObject({
      kind: "invalid_request",
    });
    expect(e.requests).toHaveLength(1);
    // The token is asked for before each such send, so an expired one is not kept.
    await expect(
      files.write("/f", chunks(1, { pulled: 0, cancelled: false })),
    ).rejects.toMatchObject({ status: 401 });
    expect(e.requests[1]?.headers.authorization).toBe("Bearer t2");
    await e.close();
  });

  it("an upload's 401 is answered with a new token and sent again", async () => {
    let n = 0;
    const e = await fakeEndpoint((_, res) => {
      if (n++ === 0) return refused(res, 401, "unauthorized");
      res.writeHead(204).end();
    });
    let minted = 0;
    const t = new HttpTransport({
      url: e.url,
      token: async () => `t${++minted}`,
    });
    await t.files.uploadArchive("/d", async function*() {
      yield new Uint8Array(512);
    });
    expect(e.requests.map((r) => r.headers.authorization)).toEqual([
      "Bearer t1",
      "Bearer t2",
    ]);
    await e.close();
  });
});
