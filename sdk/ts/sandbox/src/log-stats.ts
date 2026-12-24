/**
 * `sandbox.logFields()` and `sandbox.logCounts()`: what is in the logs, from `GET /v1/logs/fields` and
 * `POST /v1/logs/aggregations` beside the exec URL. Both answer about the lines `sandbox.logs()` gives for the same
 * filters.
 */

import { text } from "./bytes.js";
import { NotOfferedError, ProtocolError } from "./errors.js";
import { bodyOf, Busy, filtersOf, isSearchBusy, refused } from "./logs.js";
import type { LogsOptions } from "./logs.js";
import type { Transport } from "./transport.js";

export interface LogFieldsOptions extends
  Pick<
    LogsOptions,
    | "query"
    | "job"
    | "run"
    | "stream"
    | "since"
    | "until"
    | "allScopes"
    | "busyTimeoutMs"
    | "signal"
  >
{
  /** From an answer that said `more`: count the rest. */
  cursor?: string;
}

/** One calculation over the lines: `count` needs no field, the others name one. */
export interface LogCalculation {
  op:
    | "count"
    | "count_distinct"
    | "sum"
    | "avg"
    | "max"
    | "min"
    | "p50"
    | "p75"
    | "p90"
    | "p95"
    | "p99"
    | "p999";
  field?: string;
}

export interface LogCountsOptions
  extends Pick<LogsOptions, "allScopes" | "busyTimeoutMs" | "signal">
{
  /** The range: an RFC 3339 time or a `Date`. */
  start: string | Date;
  end: string | Date;
  /** The width of a bucket, at least 60. Default: chosen by the sandbox. */
  granularitySeconds?: number;
  /** Count only the lines this query takes. */
  query?: string;
  /** Up to 8. */
  calculations?: LogCalculation[];
  /** Up to 4 fields to group by. */
  breakdowns?: string[];
  /** From an answer that said `more`: count the rest, with the same options, and add counts and sums. */
  cursor?: string;
}

/** What both answers say about what they could not read. */
export interface LogReach {
  /** Where the kept output begins when older output was dropped, else null. */
  reachesFrom: string | null;
  /** Not every line was counted: send `cursor` for the rest. */
  more: boolean;
  cursor: string | null;
  /** With `more`: the time of the newest line counted. */
  countedUntil: string | null;
  /** Lines over 1 MiB a `query` left out without searching them. */
  skippedLongLines: number;
  /** Lines over 64 KiB whose fields were not read. */
  unreadLongLines: number;
}

export interface LogField {
  name: string;
  type: "string" | "number" | "boolean" | "mixed";
  count: number;
  values: { value: string; count: number }[];
  /** Not every value was counted. */
  capped: boolean;
}

export interface LogFields extends LogReach {
  fields: LogField[];
  /** Some field names were left out. */
  capped: boolean;
}

export interface LogSeries {
  calculation: LogCalculation;
  group: Record<string, string>;
  /** One per timestamp. */
  values: number[];
  total: number | null;
}

export interface LogCounts extends LogReach {
  periodStart: string;
  periodEnd: string;
  granularitySeconds: number;
  timestamps: string[];
  series: LogSeries[];
  /** Present only when a cap was reached. */
  capped: { linesDropped: number; entries: boolean; values: boolean } | null;
}

export async function logFields(
  transport: Transport,
  scope: string,
  options: LogFieldsOptions = {},
): Promise<LogFields> {
  const q = filtersOf(scope, options);
  if (options.cursor !== undefined) q.set("cursor", options.cursor);
  const v = await ask(transport, "fields", q, undefined, options);
  return {
    ...reach(v),
    fields: list(v["fields"], "fields").map(field),
    capped: bool(v["capped"], "capped"),
  };
}

export async function logCounts(
  transport: Transport,
  scope: string,
  options: LogCountsOptions,
): Promise<LogCounts> {
  const q = new URLSearchParams();
  if (options.allScopes) q.set("all_scopes", "true");
  else q.set("scope", scope);
  const iso = (t: string | Date): string =>
    t instanceof Date ? t.toISOString() : t;
  // `undefined` members are not sent.
  const body = JSON.stringify({
    start: iso(options.start),
    end: iso(options.end),
    granularity: options.granularitySeconds,
    query: options.query,
    calculations: options.calculations,
    breakdowns: options.breakdowns,
    cursor: options.cursor,
  });
  const v = await ask(transport, "aggregations", q, body, options);
  const capped = v["capped"];
  return {
    ...reach(v),
    periodStart: str(v["period_start"], "period_start"),
    periodEnd: str(v["period_end"], "period_end"),
    granularitySeconds: num(v["granularity"], "granularity"),
    timestamps: list(v["timestamps"], "timestamps").map((t) =>
      str(t, "timestamps")
    ),
    series: list(v["series"], "series").map(series),
    capped: capped === undefined ? null : {
      linesDropped: num(obj(capped, "capped")["lines_dropped"], "capped"),
      entries: bool(obj(capped, "capped")["entries"], "capped"),
      values: bool(obj(capped, "capped")["values"], "capped"),
    },
  };
}

/** One request, waiting out the sandbox's one search turn as `logs()` does. */
async function ask(
  transport: Transport,
  route: "fields" | "aggregations",
  q: URLSearchParams,
  body: string | undefined,
  o: Pick<LogsOptions, "busyTimeoutMs" | "signal"> & { query?: string },
): Promise<Record<string, unknown>> {
  if (!transport.queryLogs) {
    throw new NotOfferedError("this transport does not read logs");
  }
  const busy = new Busy(o);
  for (;;) {
    const opened = await transport.queryLogs(route, q, {
      ...(body === undefined ? {} : { body }),
      ...(o.signal === undefined ? {} : { signal: o.signal }),
    });
    const answer = await bodyOf(opened);
    opened.close();
    if (isSearchBusy(opened.status, answer)) {
      await busy.wait({
        retryAfterS: opened.retryAfterS,
        why: text(answer),
      });
      continue;
    }
    if (opened.status >= 300) {
      throw refused(opened, answer, false, o.query);
    }
    let v: unknown;
    try {
      v = JSON.parse(text(answer));
    } catch (e) {
      throw unreadable(route, { cause: e });
    }
    return obj(v, route);
  }
}

const unreadable = (
  what: string,
  options?: { cause?: unknown },
): ProtocolError =>
  new ProtocolError(`unreadable logs answer: \`${what}\``, options);

const isObject = (v: unknown): v is Record<string, unknown> =>
  typeof v === "object" && v !== null && !Array.isArray(v);

function obj(v: unknown, what: string): Record<string, unknown> {
  if (!isObject(v)) throw unreadable(what);
  return v;
}

function list(v: unknown, what: string): unknown[] {
  if (!Array.isArray(v)) throw unreadable(what);
  return v;
}

function str(v: unknown, what: string): string {
  if (typeof v !== "string") throw unreadable(what);
  return v;
}

function num(v: unknown, what: string): number {
  if (typeof v !== "number") throw unreadable(what);
  return v;
}

function bool(v: unknown, what: string): boolean {
  if (typeof v !== "boolean") throw unreadable(what);
  return v;
}

/** A string, or null for one that is absent. */
const maybe = (v: unknown, what: string): string | null =>
  v === undefined || v === null ? null : str(v, what);

const counted = (v: unknown, what: string): number =>
  v === undefined ? 0 : num(v, what);

function reach(v: Record<string, unknown>): LogReach {
  return {
    reachesFrom: maybe(v["reaches_from"], "reaches_from"),
    more: v["more"] === true,
    cursor: maybe(v["cursor"], "cursor"),
    countedUntil: maybe(v["counted_until"], "counted_until"),
    skippedLongLines: counted(v["skipped_long_lines"], "skipped_long_lines"),
    unreadLongLines: counted(v["unread_long_lines"], "unread_long_lines"),
  };
}

const FIELD_TYPES = ["string", "number", "boolean", "mixed"] as const;

function field(v: unknown): LogField {
  const f = obj(v, "fields");
  const type = FIELD_TYPES.find((t) => t === f["type"]);
  if (type === undefined) throw unreadable("fields.type");
  return {
    name: str(f["name"], "fields.name"),
    type,
    count: num(f["count"], "fields.count"),
    values: list(f["values"], "fields.values").map((x) => {
      const o = obj(x, "fields.values");
      return {
        value: str(o["value"], "fields.values"),
        count: num(o["count"], "fields.values"),
      };
    }),
    capped: bool(f["capped"], "fields.capped"),
  };
}

const OPS: readonly LogCalculation["op"][] = [
  "count",
  "count_distinct",
  "sum",
  "avg",
  "max",
  "min",
  "p50",
  "p75",
  "p90",
  "p95",
  "p99",
  "p999",
];

function series(v: unknown): LogSeries {
  const s = obj(v, "series");
  const calculation = obj(s["calculation"], "series.calculation");
  const op = OPS.find((o) => o === calculation["op"]);
  if (op === undefined) throw unreadable("series.calculation");
  const name = calculation["field"];
  const group: Record<string, string> = {};
  for (const [k, x] of Object.entries(obj(s["group"], "series.group"))) {
    group[k] = str(x, "series.group");
  }
  return {
    calculation: name === undefined
      ? { op }
      : { op, field: str(name, "series.calculation") },
    group,
    values: list(s["values"], "series.values").map((x) =>
      num(x, "series.values")
    ),
    total: s["total"] === undefined ? null : num(s["total"], "series.total"),
  };
}
