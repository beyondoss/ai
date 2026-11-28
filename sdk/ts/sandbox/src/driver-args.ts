import { fromBase64, toBase64 } from "./bytes.js";
import type { ErrorKind } from "./errors.js";

export type Json = Record<string, unknown>;
export type DriverError = {
  kind: ErrorKind | "unsupported";
  detail: string;
  /** The job condition, when the error is a finer type of its kind (DRIVER.md, `job_errors`). */
  code?: string;
  /** A refused stdin write's stream length applied so far, when the endpoint said (DRIVER.md, `job_pty`). */
  written?: number;
};

/** Thrown inside an op to answer with an error. */
export class Reject extends Error {
  readonly err: DriverError;

  constructor(err: DriverError) {
    super(err.detail);
    this.err = err;
  }
}

/** `env`: an object of strings, or nothing. */
export function optEnv(req: Json): Record<string, string> | undefined {
  const v = req.env;
  if (v === undefined || v === null) return undefined;
  if (typeof v !== "object" || Array.isArray(v)) {
    throw invalid("`env` must be an object");
  }
  const out: Record<string, string> = {};
  for (const [k, x] of Object.entries(v)) {
    if (typeof x !== "string") throw invalid("`env` must hold strings");
    out[k] = x;
  }
  return out;
}

export const invalid = (detail: string): Reject =>
  new Reject({ kind: "invalid_request", detail });

export function str(req: Json, key: string): string {
  const v = req[key];
  if (typeof v !== "string") throw invalid(`\`${key}\` must be a string`);
  return v;
}

export function optStr(req: Json, key: string): string | undefined {
  const v = req[key];
  if (v === undefined || v === null) return undefined;
  if (typeof v !== "string") throw invalid(`\`${key}\` must be a string`);
  return v;
}

export function optCount(req: Json, key: string): number | undefined {
  const v = req[key];
  if (v === undefined || v === null) return undefined;
  if (typeof v !== "number" || !Number.isInteger(v) || v < 0) {
    throw invalid(`\`${key}\` must be a count`);
  }
  return v;
}

export function optNumber(req: Json, key: string): number | undefined {
  const v = req[key];
  if (v === undefined || v === null) return undefined;
  if (typeof v !== "number" || !Number.isFinite(v) || v < 0) {
    throw invalid(`\`${key}\` must be a non-negative number`);
  }
  return v;
}

export function flag(req: Json, key: string): boolean {
  const v = req[key];
  if (v === undefined || v === null) return false;
  if (typeof v !== "boolean") throw invalid(`\`${key}\` must be true or false`);
  return v;
}

/** `pty`: `{cols, rows}`, or nothing. The client checks the range. */
export function optPty(req: Json): { cols: number; rows: number } | undefined {
  const v = req.pty;
  if (v === undefined || v === null) return undefined;
  if (typeof v !== "object" || Array.isArray(v)) {
    throw invalid("`pty` must be an object");
  }
  const { cols, rows } = v as Json;
  if (typeof cols !== "number" || typeof rows !== "number") {
    throw invalid("`pty` needs numeric `cols` and `rows`");
  }
  return { cols, rows };
}

/** A number the client range-checks (a non-integer is `invalid_request` there). */
export function wireInt(req: Json, key: string): number {
  const v = req[key];
  if (typeof v !== "number") throw invalid(`\`${key}\` must be a number`);
  return v;
}

export function strings(req: Json, key: string): string[] {
  const v = req[key];
  if (v === undefined || v === null) return [];
  if (!Array.isArray(v)) throw invalid(`\`${key}\` must be a list`);
  return v.map((x) => {
    if (typeof x !== "string") throw invalid(`\`${key}\` must hold strings`);
    return x;
  });
}

export function bytes(req: Json, key: string): Uint8Array {
  const b = fromBase64(str(req, key));
  if (!b) throw invalid(`\`${key}\` is not base64`);
  return b;
}

export const b64 = toBase64;
