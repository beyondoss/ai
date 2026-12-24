/**
 * `sandbox.logFields()` and `sandbox.logCounts()`: what is in the logs, from `POST /v1/logs/fields` and
 * `POST /v1/logs/aggregations` beside the exec URL. Both answer about the lines `sandbox.logs()` gives for the same
 * filters.
 */

import { text } from "./bytes.js";
import { NotOfferedError, ProtocolError } from "./errors.js";
import { bodyOf, Busy, filtersOf, isSearchBusy, refused } from "./logs.js";
import type { LogsOptions } from "./logs.js";
import type { Transport } from "./transport.js";
import { isObject, type Operations, said, type Schemas } from "./v1.js";
import type { Unchecked } from "./v1.js";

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
export type LogCalculation = Schemas["LogCalculation"];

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

type Fields = Schemas["LogFields"];
type Counts = Schemas["LogAggregation"];
type Series = Counts["series"][number];
type Capped = NonNullable<Counts["capped"]>;

/** The members both answers have: one renamed in either fails here. */
type ReachName =
  | "reaches_from"
  | "more"
  | "cursor"
  | "counted_until"
  | "skipped_long_lines"
  | "unread_long_lines";
type Reach = Pick<Fields, ReachName> & Pick<Counts, ReachName>;

/** What both answers say about what they could not read. */
export interface LogReach {
  /** Where the kept output begins when older output was dropped, else null. */
  reachesFrom: Reach["reaches_from"];
  /** Not every line was counted: send `cursor` for the rest. */
  more: NonNullable<Reach["more"]>;
  cursor: NonNullable<Reach["cursor"]> | null;
  /** With `more`: the time of the newest line counted. */
  countedUntil: NonNullable<Reach["counted_until"]> | null;
  /** Lines over 1 MiB a `query` left out without searching them. */
  skippedLongLines: NonNullable<Reach["skipped_long_lines"]>;
  /** Lines over 64 KiB whose fields were not read. */
  unreadLongLines: NonNullable<Reach["unread_long_lines"]>;
}

export type LogField = Fields["fields"][number];

/** `capped`: some field names were left out. */
export interface LogFields
  extends LogReach, Pick<Fields, "fields" | "capped">
{}

export interface LogSeries {
  calculation: Series["calculation"];
  group: Series["group"];
  /** One per timestamp. */
  values: Series["values"];
  total: NonNullable<Series["total"]> | null;
}

export interface LogCounts extends LogReach, Pick<Counts, "timestamps"> {
  periodStart: Counts["period_start"];
  periodEnd: Counts["period_end"];
  granularitySeconds: Counts["granularity"];
  series: LogSeries[];
  /** Present only when a cap was reached. */
  capped: {
    linesDropped: Capped["lines_dropped"];
    entries: Capped["entries"];
    values: Capped["values"];
  } | null;
}

export async function logFields(
  transport: Transport,
  scope: string,
  options: LogFieldsOptions = {},
): Promise<LogFields> {
  const q = filtersOf(scope, options);
  const cursor: keyof NonNullable<
    Operations["readLogFields"]["parameters"]["query"]
  > = "cursor";
  if (options.cursor !== undefined) q.set(cursor, options.cursor);
  const v: Unchecked<Fields> = await ask(
    transport,
    "fields",
    q,
    undefined,
    options,
  );
  return {
    ...reach(v, v),
    fields: list(v.fields, "fields").map(field),
    capped: bool(v.capped, "capped"),
  };
}

export async function logCounts(
  transport: Transport,
  scope: string,
  options: LogCountsOptions,
): Promise<LogCounts> {
  type Query = NonNullable<
    Operations["aggregateLogs"]["parameters"]["query"]
  >;
  const q = new URLSearchParams();
  const name: keyof Query = options.allScopes ? "all_scopes" : "scope";
  q.set(name, options.allScopes ? "true" : scope);
  const iso = (t: string | Date): string =>
    t instanceof Date ? t.toISOString() : t;
  const body: Schemas["LogAggregationRequest"] = {
    start: iso(options.start),
    end: iso(options.end),
  };
  if (options.granularitySeconds !== undefined) {
    body.granularity = options.granularitySeconds;
  }
  if (options.query !== undefined) body.query = options.query;
  if (options.calculations !== undefined) {
    body.calculations = options.calculations;
  }
  if (options.breakdowns !== undefined) body.breakdowns = options.breakdowns;
  if (options.cursor !== undefined) body.cursor = options.cursor;
  const v: Unchecked<Counts> = await ask(
    transport,
    "aggregations",
    q,
    JSON.stringify(body),
    options,
  );
  let capped: LogCounts["capped"] = null;
  if (v.capped !== undefined) {
    const c: Unchecked<Capped> = obj(v.capped, "capped");
    capped = {
      linesDropped: num(c.lines_dropped, "capped"),
      entries: bool(c.entries, "capped"),
      values: bool(c.values, "capped"),
    };
  }
  return {
    ...reach(v, v),
    periodStart: str(v.period_start, "period_start"),
    periodEnd: str(v.period_end, "period_end"),
    granularitySeconds: num(v.granularity, "granularity"),
    timestamps: list(v.timestamps, "timestamps").map((t) =>
      str(t, "timestamps")
    ),
    series: list(v.series, "series").map(series),
    capped,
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
        why: said(text(answer)),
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

function reach(
  v: Unchecked<Reach>,
  also: Unchecked<Pick<Reach, "more">>,
): LogReach {
  return {
    reachesFrom: maybe(v.reaches_from, "reaches_from"),
    more: also.more === true,
    cursor: maybe(v.cursor, "cursor"),
    countedUntil: maybe(v.counted_until, "counted_until"),
    skippedLongLines: counted(v.skipped_long_lines, "skipped_long_lines"),
    unreadLongLines: counted(v.unread_long_lines, "unread_long_lines"),
  };
}

/** Every type and calculation of the document: one added or removed there fails the typecheck here. */
const FIELD_TYPES: Record<LogField["type"], true> = {
  string: true,
  number: true,
  boolean: true,
  mixed: true,
};
const OPS: Record<LogCalculation["op"], true> = {
  count: true,
  count_distinct: true,
  sum: true,
  avg: true,
  max: true,
  min: true,
  p50: true,
  p75: true,
  p90: true,
  p95: true,
  p99: true,
  p999: true,
};

const isFieldType = (v: unknown): v is LogField["type"] =>
  typeof v === "string" && Object.hasOwn(FIELD_TYPES, v);
const isOp = (v: unknown): v is LogCalculation["op"] =>
  typeof v === "string" && Object.hasOwn(OPS, v);

function field(v: unknown): LogField {
  const f: Unchecked<LogField> = obj(v, "fields");
  if (!isFieldType(f.type)) throw unreadable("fields.type");
  return {
    name: str(f.name, "fields.name"),
    type: f.type,
    count: num(f.count, "fields.count"),
    values: list(f.values, "fields.values").map((x) => {
      const o: Unchecked<LogField["values"][number]> = obj(x, "fields.values");
      return {
        value: str(o.value, "fields.values"),
        count: num(o.count, "fields.values"),
      };
    }),
    capped: bool(f.capped, "fields.capped"),
  };
}

function series(v: unknown): LogSeries {
  const s: Unchecked<Series> = obj(v, "series");
  const c: Unchecked<LogCalculation> = obj(s.calculation, "series.calculation");
  if (!isOp(c.op)) throw unreadable("series.calculation");
  const calculation: LogCalculation = { op: c.op };
  if (c.field !== undefined) {
    calculation.field = str(c.field, "series.calculation");
  }
  const group: Series["group"] = {};
  for (const [k, x] of Object.entries(obj(s.group, "series.group"))) {
    group[k] = str(x, "series.group");
  }
  return {
    calculation,
    group,
    values: list(s.values, "series.values").map((x) => num(x, "series.values")),
    total: s.total === undefined ? null : num(s.total, "series.total"),
  };
}
