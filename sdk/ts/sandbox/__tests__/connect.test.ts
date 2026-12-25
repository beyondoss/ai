import { createServer } from "node:net";
import type { AddressInfo } from "node:net";
import { describe, expect, it } from "vitest";
import { ConnectError, TransportError } from "../src/errors.js";
import { Files } from "../src/files.js";
import { HttpTransport } from "../src/http.js";
import { JobCalls } from "../src/job-calls.js";

/** What `fetch` rejects with: Node wraps the cause in a `TypeError`, Bun puts the `code` on the error itself. */
const failed = (cause: unknown) => new TypeError("fetch failed", { cause });
const coded = (code: string, extra: Record<string, unknown> = {}) =>
  Object.assign(new Error(code), { code, ...extra });
const connect = (code: string) => coded(code, { syscall: "connect" });

const NEVER: [string, unknown][] = [
  ["refused", failed(connect("ECONNREFUSED"))],
  ["refused, as Bun says it", coded("ECONNREFUSED")],
  ["no such name", failed(coded("ENOTFOUND", { syscall: "getaddrinfo" }))],
  ["resolver busy", failed(coded("EAI_AGAIN", { syscall: "getaddrinfo" }))],
  ["connect timeout", failed(coded("UND_ERR_CONNECT_TIMEOUT"))],
  ["no route, at connect", failed(connect("EHOSTUNREACH"))],
  ["no network, at connect", failed(connect("ENETUNREACH"))],
  ["timed out, at connect", failed(connect("ETIMEDOUT"))],
  ["self-signed", failed(coded("DEPTH_ZERO_SELF_SIGNED_CERT"))],
  ["unknown issuer", failed(coded("UNABLE_TO_VERIFY_LEAF_SIGNATURE"))],
  ["expired", failed(coded("CERT_HAS_EXPIRED"))],
  ["another name", failed(coded("ERR_TLS_CERT_ALTNAME_INVALID"))],
  ["TLS version", failed(coded("ERR_SSL_TLSV1_ALERT_PROTOCOL_VERSION"))],
  ["TLS handshake", failed(coded("ERR_SSL_SSL/TLS_ALERT_HANDSHAKE_FAILURE"))],
  ["a port fetch refuses", failed(new Error("bad port"))],
  [
    "every address refused",
    failed(
      Object.assign(
        new AggregateError([
          connect("ECONNREFUSED"),
          connect("ENETUNREACH"),
        ]),
        { code: "ECONNREFUSED" },
      ),
    ),
  ],
];

const UNKNOWN: [string, unknown][] = [
  ["reset", failed(coded("ECONNRESET", { syscall: "read" }))],
  ["reset, during the handshake or not", failed(coded("ECONNRESET"))],
  ["closed by the other side", failed(coded("UND_ERR_SOCKET"))],
  ["broken pipe", failed(coded("EPIPE", { syscall: "write" }))],
  ["protocol error", failed(coded("EPROTO"))],
  ["a bad record", failed(coded("ERR_SSL_WRONG_VERSION_NUMBER"))],
  ["no route, later", failed(coded("EHOSTUNREACH", { syscall: "write" }))],
  ["timed out, later", failed(coded("ETIMEDOUT", { syscall: "read" }))],
  ["a code only in words", failed(new Error("saw ECONNREFUSED upstream"))],
  ["no cause", new TypeError("fetch failed")],
  [
    "one address got further",
    failed(
      Object.assign(
        new AggregateError([connect("ECONNREFUSED"), coded("ECONNRESET")]),
        { code: "ECONNREFUSED" },
      ),
    ),
  ],
  [
    "a known code under an unknown one",
    failed(coded("ECONNRESET", { cause: connect("ECONNREFUSED") })),
  ],
];

const transport = (error: unknown) =>
  new HttpTransport({
    url: "http://sandbox.test/exec",
    fetch: () => Promise.reject(error),
  });

/** What each call that reports `nothingWritten` rejects with. */
async function rejections(t: HttpTransport): Promise<unknown[]> {
  const files = new Files(t);
  const stream = new ReadableStream<Uint8Array>({
    start: (c) => c.close(),
  });
  return Promise.all(
    [
      t.run("true", []),
      files.write("/f", "x"),
      files.write("/g", stream),
      files.delete("/f"),
      new JobCalls(t).kill("s", ["aa"]),
    ].map((p) => p.then(() => "no error", (e: unknown) => e)),
  );
}

describe("a connection that was never made", () => {
  it.each(NEVER)("%s: nothing was written", async (_, error) => {
    for (const e of await rejections(transport(error))) {
      expect(e).toBeInstanceOf(ConnectError);
      expect(e).toMatchObject({ nothingWritten: true, retryable: true });
      expect((e as ConnectError).hint).toContain("safe to send again");
    }
  });

  it.each(UNKNOWN)("%s: the outcome is unknown", async (_, error) => {
    for (const e of await rejections(transport(error))) {
      expect(e).toBeInstanceOf(TransportError);
      expect(e).not.toBeInstanceOf(ConnectError);
      expect(e).toMatchObject({ retryable: false });
    }
    const t = transport(error);
    await expect(t.run("true", [])).rejects.toMatchObject({
      nothingWritten: false,
    });
  });

  it("this runtime's own fetch, against a port nothing listens on", async () => {
    const port = await new Promise<number>((resolve) => {
      const s = createServer().listen(0, "127.0.0.1", () => {
        const { port } = s.address() as AddressInfo;
        s.close(() => resolve(port));
      });
    });
    const t = new HttpTransport({ url: `http://127.0.0.1:${port}/exec` });
    for (const e of await rejections(t)) {
      expect(e).toBeInstanceOf(ConnectError);
      expect(e).toMatchObject({ nothingWritten: true });
    }
  });
});
