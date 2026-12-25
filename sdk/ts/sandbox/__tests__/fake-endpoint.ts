import { createServer } from "node:http";
import type { IncomingMessage, Server, ServerResponse } from "node:http";
import type { AddressInfo } from "node:net";

export interface Seen {
  headers: IncomingMessage["headers"];
  method: string;
  /** The path, without the query. */
  path: string;
  query: Record<string, string>;
  /**
   * The JSON body as sent. On a `/v1/jobs` route it is the request read back as one job op, so a test can say what
   * was asked without spelling the route: `{ job: { op, scope, id, ... } }`, with a start's command beside it.
   */
  body: Record<string, unknown>;
}

/** A `/v1/jobs` request as the job op it asks for; any other request is its JSON body. */
function read(
  method: string,
  path: string,
  query: Record<string, string>,
  raw: Buffer,
  key: string | string[] | undefined,
): Record<string, unknown> {
  let body: Record<string, unknown> = {};
  try {
    body = JSON.parse(raw.toString("utf8")) as Record<string, unknown>;
  } catch {
    // not JSON
  }
  const route = /^\/v1\/jobs(?:\/([^/]+)(?:\/(output|stdin|signal|stop))?)?$/
    .exec(
      path,
    );
  if (!route) return body;
  const [, id, leaf] = route;
  const numbers: Record<string, number> = {};
  for (const k of ["offset", "max", "at", "grace_ms"]) {
    const v = query[k];
    if (v !== undefined) numbers[k] = Number(v);
  }
  const at = {
    ...(query.scope === undefined ? {} : { scope: query.scope }),
    ...(id === undefined ? {} : { id }),
    ...(query.mark === undefined ? {} : { mark: query.mark }),
    ...(query.output === undefined ? {} : { output: query.output === "true" }),
    ...numbers,
  };
  if (leaf === "stdin") {
    const eof = query.eof === "true";
    const data = raw.toString("base64");
    const fence = {
      ...(query.take === "true" ? { take: true } : {}),
      ...(query.fence === undefined ? {} : { fence: Number(query.fence) }),
    };
    return { job: { op: "write", ...at, eof, data, ...fence } };
  }
  if (leaf === "signal") return { job: { op: "signal", ...at, ...body } };
  if (leaf === "stop") return { job: { op: "kill", ...at, ...body } };
  if (leaf === "output") {
    const op = query.follow === "true" ? "attach" : "read";
    return { job: { op, ...at }, ...(op === "attach" ? { stream: true } : {}) };
  }
  if (id !== undefined) {
    if (method === "PATCH") {
      const { pty, ...rest } = body;
      const op = pty !== undefined
        ? "resize"
        : rest.kept === true
        ? "keep"
        : "seen";
      return { job: { op, ...at, ...(pty as object), ...rest } };
    }
    return { job: { op: method === "DELETE" ? "delete" : "get", ...at } };
  }
  if (method === "POST") {
    const { command, args, cwd, env, ...spec } = body;
    return {
      command,
      args,
      ...(cwd === undefined ? {} : { cwd }),
      ...(env === undefined ? {} : { env }),
      ...(spec.hold === true ? { stream: true } : {}),
      job: {
        op: "start",
        ...at,
        ...spec,
        ...(key === undefined ? {} : { idempotency_key: key }),
      },
    };
  }
  return { job: { op: method === "DELETE" ? "wipe" : "list", ...at } };
}

export type Handler = (
  seen: Seen,
  res: ServerResponse,
  req: IncomingMessage,
) => void;

/** A loopback HTTP server whose answers a test scripts. */
export async function fakeEndpoint(
  handler: Handler,
  /** `false`: an execd from before `/v1`, whose handler is asked the probe too. */
  { v1 = true }: { v1?: boolean } = {},
): Promise<{
  url: string;
  requests: Seen[];
  close(): Promise<void>;
}> {
  const requests: Seen[] = [];
  const server: Server = createServer((req, res) => {
    const chunks: Buffer[] = [];
    req.on("data", (c: Buffer) => chunks.push(c));
    req.on("end", () => {
      const url = new URL(req.url ?? "/", "http://fake");
      const method = req.method ?? "GET";
      const query = Object.fromEntries(url.searchParams);
      // The client's question of whether this endpoint serves `/v1` (`proveV1`): yes, and no test's concern.
      if (
        v1 && method === "GET" && url.pathname === "/v1/jobs"
        && query.scope === ""
      ) return json(res, 200, { jobs: [] });
      const seen = {
        headers: req.headers,
        method,
        path: url.pathname,
        query,
        body: read(
          method,
          url.pathname,
          query,
          Buffer.concat(chunks),
          req.headers["idempotency-key"],
        ),
      };
      requests.push(seen);
      handler(seen, res, req);
    });
  });
  await new Promise<void>((r) => server.listen(0, "127.0.0.1", r));
  const { port } = server.address() as AddressInfo;
  return {
    url: `http://127.0.0.1:${port}/exec`,
    requests,
    close: () =>
      new Promise<void>((r) => {
        server.closeAllConnections();
        server.close(() => r());
      }),
  };
}

export const json = (res: ServerResponse, status: number, v: unknown): void => {
  res.writeHead(status, { "content-type": "application/json" });
  res.end(JSON.stringify(v));
};

/** A `/v1` refusal. */
export const refused = (
  res: ServerResponse,
  status: number,
  code: string,
  message = code,
  extra: Record<string, unknown> = {},
): void => json(res, status, { error: { code, message, ...extra } });

const b64 = (s: string | Uint8Array) => Buffer.from(s).toString("base64");

/** A one-shot answer: the text given is what the command wrote; the envelope carries it as base64. */
export const ok = (
  stdout: string | Uint8Array = "",
  exit_code = 0,
  stderr: string | Uint8Array = "",
): unknown => ({
  exit_code,
  stdout: b64(stdout),
  stderr: b64(stderr),
});
