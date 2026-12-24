/**
 * What the `/v1` routes are called and say, typed from execd's own OpenAPI document (`generated/execd.ts`).
 * A field or parameter renamed or removed there, or a required one added to a request, fails the typecheck here.
 */
import {
  ArchiveConflictError,
  AuthError,
  ConflictError,
  DiskFullError,
  EndpointError,
  InvalidQueryError,
  InvalidRequestError,
  IoError,
  IsDirectoryError,
  NotADirectoryError,
  NotFoundError,
  NotOfferedError,
  PartialUploadError,
  PermissionDeniedError,
  PreconditionFailedError,
  type SandboxError,
  TimeoutError,
  withAnswer,
  withStatus,
} from "./errors.js";
import type { components, operations, paths } from "./generated/execd.js";

export type Schemas = components["schemas"];
export type Operations = operations;

/**
 * A server object before its values are checked: the fields the document names, each `unknown`. A name the document
 * does not have is a compile error.
 */
export type Unchecked<T> = { readonly [K in keyof T]?: unknown };

/** Is `v` a JSON object? Its fields stay `unknown`, so nothing is taken on the server's word. */
export function isObject<T = Record<string, unknown>>(
  v: unknown,
): v is Unchecked<T> {
  return typeof v === "object" && v !== null && !Array.isArray(v);
}

function component(s: string): string {
  try {
    return encodeURIComponent(s);
  } catch (e) {
    throw new InvalidRequestError(
      `${
        JSON.stringify(s)
      } has a lone surrogate: it is not text that can be sent`,
      { cause: e },
    );
  }
}

/** A route of the document, `{id}` filled in, with its query. */
export function target<Q extends object>(
  route: keyof paths,
  query?: Q,
  id?: string,
): string {
  let path: string = route.slice(1);
  if (id !== undefined) path = path.replace("{id}", component(id));
  const pairs: string[] = [];
  const entries: [string, unknown][] = query === undefined
    ? []
    : Object.entries(query);
  for (const [k, v] of entries) {
    // `encodeURIComponent`, not `URLSearchParams`: execd reads a `+` as a plus, not a space.
    if (v !== undefined) {
      pairs.push(`${component(k)}=${component(String(v))}`);
    }
  }
  return pairs.length === 0 ? path : `${path}?${pairs.join("&")}`;
}

/** The `error` member of a refusal's body, or nothing for a body that is not one. */
export function errorOf(
  body: string,
): Unchecked<Schemas["Error"]["error"]> {
  try {
    const v: unknown = JSON.parse(body);
    if (isObject<Schemas["Error"]>(v)) {
      const e = v.error;
      if (isObject<Schemas["Error"]["error"]>(e)) return e;
    }
  } catch {
    // Not JSON: a proxy's own page.
  }
  return {};
}

/** What an error says for a refusal: execd's own `message` when `body` is its error shape, else `body` as it is. */
export function said(body: string): string {
  const { message } = errorOf(body);
  return typeof message === "string" && message !== ""
    ? message.slice(0, 400)
    : body;
}

/** A `/v1/files*` refusal as the error class of its code. `prefix` says what was being done. */
export function fileError(
  prefix: string,
  status: number,
  body: string,
  retryAfterS: number,
): SandboxError {
  const said = errorOf(body);
  const code = typeof said.code === "string" ? said.code : "";
  const message = typeof said.message === "string"
    ? said.message
    : body.trim().slice(0, 400);
  const detail = `${prefix}: ${message || `status ${status}`}`;
  const { applied, not_applied: notApplied } = said;
  const error = isStrings(applied) && isStrings(notApplied)
    ? new PartialUploadError(detail, applied, notApplied)
    : classOf(code, status, detail);
  return withStatus(withAnswer(error, status, body, retryAfterS), status);
}

const isStrings = (v: unknown): v is string[] =>
  Array.isArray(v) && v.every((x) => typeof x === "string");

function classOf(code: string, status: number, detail: string): SandboxError {
  switch (code) {
    case "not_found":
    case "missing_path":
      return new NotFoundError(detail);
    case "is_directory":
      return new IsDirectoryError(detail);
    case "not_a_directory":
      return new NotADirectoryError(detail);
    case "permission_denied":
      return new PermissionDeniedError(detail);
    case "directory_not_empty":
      return new ConflictError(detail);
    case "disk_full":
      return new DiskFullError(detail);
    case "precondition_failed":
      return new PreconditionFailedError(detail);
    case "archive_conflict":
      return new ArchiveConflictError(detail);
    case "invalid_query":
      return new InvalidQueryError(detail);
    case "invalid_request":
    case "invalid_archive":
      return new InvalidRequestError(detail);
    case "request_timeout":
      return new TimeoutError(detail);
    case "internal_error":
      return new IoError(detail);
  }
  if (status === 405) return predates();
  if (status === 401 || status === 403) return new AuthError(detail);
  return new EndpointError(detail, status);
}

/** An execd from before the `/v1` routes answers a method they use with `405`. */
export function predates(): NotOfferedError {
  return new NotOfferedError(
    "the sandbox's execd predates the `/v1` routes this client uses",
  );
}
