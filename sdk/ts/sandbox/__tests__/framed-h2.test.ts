import { execFileSync } from "node:child_process";
import { mkdtempSync, readFileSync, rmSync } from "node:fs";
import { connect } from "node:net";
import type { AddressInfo } from "node:net";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { createServer } from "node:tls";
import type { Server } from "node:tls";
import { afterAll, beforeAll, describe, expect, inject, it, vi } from "vitest";
import { Sandbox } from "../src/index.js";

// A streamed write against a real execd over HTTP/2, where a `fetch` body that breaks arrives as a whole one. The
// TLS end here forwards the client's bytes to execd unchanged. Before Node 26, `fetch` speaks only HTTP/1.1.
const protocol = Number(process.versions.node.split(".")[0]) >= 26
  ? "h2"
  : "http/1.1";
const execd = inject("execd");
const d = execd ? describe : describe.skip;

d(`a streamed write over ${protocol}`, () => {
  const negotiated = new Set<string | false | null>();
  let tls: Server;
  let url = "";

  beforeAll(async () => {
    const dir = mkdtempSync(join(tmpdir(), "sandbox-h2-"));
    const key = join(dir, "key.pem");
    const cert = join(dir, "cert.pem");
    execFileSync("openssl", [
      ...["req", "-x509", "-newkey", "rsa:2048", "-nodes", "-days", "2"],
      ...["-keyout", key, "-out", cert, "-subj", "/CN=localhost"],
    ], { stdio: "ignore" });
    const port = Number(new URL(execd!.url).port);
    tls = createServer({
      key: readFileSync(key),
      cert: readFileSync(cert),
      ALPNProtocols: ["h2", "http/1.1"],
    }, (client) => {
      negotiated.add(client.alpnProtocol);
      const server = connect(port, "127.0.0.1");
      client.on("error", () => server.destroy());
      server.on("error", () => client.destroy());
      client.pipe(server).pipe(client);
    });
    rmSync(dir, { recursive: true });
    await new Promise<void>((r) => tls.listen(0, "127.0.0.1", r));
    url = `https://127.0.0.1:${(tls.address() as AddressInfo).port}/exec`;
    vi.stubEnv("NODE_TLS_REJECT_UNAUTHORIZED", "0");
  });

  afterAll(() => {
    vi.unstubAllEnvs();
    tls.close();
  });

  it("lands whole, and one that breaks half way keeps the old file", async () => {
    const sb = await Sandbox.connect({ url, token: execd!.token });
    const f = `${execd!.root}/framed-${process.pid}`;
    const piece = new Uint8Array(512 * 1024).fill(0x6e);
    // An empty chunk is not the end of the file.
    const chunks = [piece, new Uint8Array(0), piece];
    await sb.files.write(
      f,
      new ReadableStream<Uint8Array>({
        pull(c) {
          const next = chunks.shift();
          if (next) c.enqueue(next);
          else c.close();
        },
      }),
    );
    expect(negotiated).toEqual(new Set([protocol]));
    expect((await sb.files.stat(f))?.size).toBe(2 * piece.length);

    await sb.files.write(f, "old");
    const broke = new Error("broke");
    let sent = false;
    const failed = sb.files.write(
      f,
      new ReadableStream<Uint8Array>({
        async pull(c) {
          if (!sent) {
            sent = true;
            return c.enqueue(piece);
          }
          await new Promise((r) => setTimeout(r, 300));
          c.error(broke);
        },
      }),
    );
    await expect(failed).rejects.toBe(broke);
    // Writes to one path are served in order: this one is answered once execd is done with the broken one.
    await expect(sb.files.write(f, "x", { createOnly: true })).rejects
      .toMatchObject({ status: 412 });
    expect(await sb.files.readText(f)).toBe("old");
  });
});
