/**
 * The conformance driver's handle ops (sdk/conformance/DRIVER.md, "Job handles"): each one is a call of the public
 * `Job` surface. The driver keeps the handles a scenario names (`h`) for the life of its process.
 */
import { concat } from "./bytes.js";
import {
  b64,
  bytes,
  flag,
  invalid,
  optCount,
  optEnv,
  optPty,
  optStr,
  str,
  wireInt,
} from "./driver-args.js";
import type { Json } from "./driver-args.js";
import { InvalidRequestError } from "./errors.js";
import type { Job, JobEnd, JobInfo, SignalName } from "./job.js";
import { PtyJob } from "./job.js";
import type { Sandbox } from "./sandbox.js";
import type { Notify } from "./transport.js";

export const HANDLE_OPS = [
  "handle_start",
  "handle_get",
  "handle_resume",
  "handle_output",
  "handle_collect",
  "handle_wait",
  "handle_info",
  "handle_kill",
  "handle_signal",
  "handle_remove",
  "handle_keep",
  "handle_mark_seen",
  "handle_stdin_write",
  "handle_stdin_end",
  "handle_stdin_position",
  "handle_resize",
  "handles_list",
  "handles_remove_ended",
  "handles_wipe",
] as const;

// The protocol's end (DRIVER.md) is the wire's: a lost job's status is -1.
const endJson = (e: JobEnd): Json => ({
  exit_code: e.type === "lost" ? -1 : e.exitCode,
  signal: e.signal,
  status: e.status ?? -1,
  ended_at: e.endedAt === null ? null : e.endedAt.getTime() / 1000,
});

const infoJson = (j: JobInfo): Json => ({
  id: j.id,
  state: j.state,
  mark: j.mark,
  command: j.command,
  args: j.args,
  label: j.label,
  pty: j.pty,
  end: j.end === null ? null : endJson(j.end),
  kept: j.kept,
  num: j.num,
  kind: j.kind,
  seen: j.seen,
  output_start: j.outputStart,
  output_end: j.outputEnd,
  started_at: j.startedAt.getTime() / 1000,
  ended_at: j.endedAt === null ? null : j.endedAt.getTime() / 1000,
});

const optInt = (req: Json, key: string): number | undefined => {
  const v = req[key];
  return v === undefined || v === null ? undefined : wireInt(req, key);
};

/** `notify: {url, token}` of a `handle_keep`. */
function optNotify(req: Json): Notify | undefined {
  const v = req.notify;
  if (v === undefined || v === null) return undefined;
  if (typeof v !== "object" || Array.isArray(v)) {
    throw invalid("`notify` must be an object");
  }
  const { url, token } = v as Json;
  if (typeof url !== "string" || typeof token !== "string") {
    throw invalid("`notify` needs a string `url` and `token`");
  }
  return { url, token };
}

export class Handles {
  readonly #open = new Map<string, Job>();

  #job(req: Json): Job {
    const h = str(req, "h");
    const j = this.#open.get(h);
    if (j === undefined) throw invalid(`no handle named ${JSON.stringify(h)}`);
    return j;
  }

  #keep(req: Json, j: Job): Job {
    this.#open.set(str(req, "h"), j);
    return j;
  }

  async run(op: string, req: Json, sb: Sandbox): Promise<Json> {
    const view = (): Sandbox["jobs"] => sb.jobs.scope(str(req, "scope"));
    switch (op) {
      case "handle_start": {
        const cwd = optStr(req, "cwd");
        const label = optStr(req, "label");
        const env = optEnv(req);
        const id = optStr(req, "job");
        const key = optStr(req, "idempotency_key");
        const pty = optPty(req);
        const o = {
          ...(id !== undefined ? { id } : {}),
          ...(cwd !== undefined ? { cwd } : {}),
          ...(label !== undefined ? { label } : {}),
          ...(env !== undefined ? { env } : {}),
          ...(flag(req, "hold") ? { hold: true } : {}),
          ...(key !== undefined ? { idempotencyKey: key } : {}),
        };
        const args = Array.isArray(req.args) ? (req.args as string[]) : [];
        const j = pty !== undefined
          ? await view().start(str(req, "command"), args, { ...o, pty })
          : await view().start(str(req, "command"), args, {
            ...o,
            ...(flag(req, "stdin") ? { stdin: true } : {}),
          });
        this.#keep(req, j);
        return {
          id: j.id,
          pid: j.pid,
          mark: j.mark,
          cursor: j.cursor,
          ...(j instanceof PtyJob ? { pty } : {}),
        };
      }
      case "handle_get": {
        const j = this.#keep(req, await view().get(str(req, "job")));
        return { id: j.id, mark: j.mark, cursor: j.cursor };
      }
      case "handle_resume": {
        const j = this.#keep(req, await view().resume(str(req, "cursor")));
        return { id: j.id, mark: j.mark, cursor: j.cursor };
      }
      case "handle_output": {
        const j = this.#job(req);
        const from = req.from === "seen"
          ? "seen" as const
          : optInt(req, "from");
        const stopAfter = optCount(req, "stop_after_bytes");
        const text = flag(req, "text");
        const gapsRaw = optStr(req, "gaps");
        if (
          gapsRaw !== undefined && gapsRaw !== "report" && gapsRaw !== "error"
        ) {
          throw invalid("`gaps` must be report or error");
        }
        const gaps: "report" | "error" | undefined = gapsRaw;
        const o = {
          ...(from !== undefined ? { from } : {}),
          ...(gaps !== undefined ? { gaps } : {}),
        };
        const out: Uint8Array[] = [];
        const err: Uint8Array[] = [];
        const texts: string[] = [];
        let total = 0;
        let chunks = 0;
        let dropped = 0;
        let firstOffset: number | undefined;
        let lastEnd = 0;
        const streams = new Set<string>();
        const it = text
          ? j.output({ ...o, encoding: "utf8" })
          : j.output(o);
        for await (const c of it) {
          chunks++;
          streams.add(c.stream);
          dropped += c.dropped;
          firstOffset ??= c.offset;
          lastEnd = c.end;
          if (typeof c.data === "string") texts.push(c.data);
          else {
            (c.stream === "stderr" ? err : out).push(c.data);
          }
          total += c.end - c.offset;
          if (stopAfter !== undefined && total >= stopAfter) break;
        }
        const ended = stopAfter === undefined || total < stopAfter;
        const end = ended ? await j.wait() : undefined;
        return {
          ...(text
            ? { text: texts.join("") }
            : {
              output_b64: b64(concat([...out])),
              stderr_b64: b64(concat(err)),
            }),
          chunks,
          streams: [...streams].sort(),
          dropped,
          first_offset: firstOffset ?? null,
          end_offset: lastEnd,
          cursor: j.cursor,
          ...(end ? { end: endJson(end) } : {}),
        };
      }
      case "handle_collect": {
        const j = this.#job(req);
        const from = optInt(req, "from");
        const c = await j.collect({
          ...(from !== undefined ? { from } : {}),
          remove: flag(req, "remove"),
        });
        return {
          end: endJson(c.end),
          output_b64: b64(c.output),
          stdout_b64: b64(c.stdout),
          stderr_b64: b64(c.stderr),
          dropped: c.dropped,
          cursor: j.cursor,
        };
      }
      case "handle_wait": {
        const j = this.#job(req);
        const t = optCount(req, "timeout_ms");
        return endJson(
          await j.wait({
            ...(t !== undefined ? { timeoutMs: t } : {}),
            remove: flag(req, "remove"),
          }),
        );
      }
      case "handle_info":
        return infoJson(await this.#job(req).info());
      case "handle_kill": {
        const g = optCount(req, "grace_ms");
        const s = await this.#job(req).kill({
          ...(g !== undefined ? { graceMs: g } : {}),
          remove: flag(req, "remove"),
        });
        return { survivors: s.map((x) => ({ id: x.id, detail: x.detail })) };
      }
      case "handle_signal":
        return {
          sent: await this.#job(req).signal(str(req, "name") as SignalName),
        };
      case "handle_remove":
        await this.#job(req).remove();
        return {};
      case "handle_keep": {
        const num = optInt(req, "num");
        const kind = optStr(req, "kind");
        const seen = optInt(req, "seen");
        const notify = optNotify(req);
        await this.#job(req).keep({
          ...(num !== undefined ? { num } : {}),
          ...(kind !== undefined ? { kind } : {}),
          ...(seen !== undefined ? { seen } : {}),
          ...(notify !== undefined ? { notify } : {}),
        });
        return {};
      }
      case "handle_mark_seen":
        await this.#job(req).markSeen(wireInt(req, "offset"));
        return {};
      case "handle_stdin_write": {
        const j = this.#job(req);
        const at = optInt(req, "at");
        if (at !== undefined) {
          const w = await j.stdin.writeAt(at, bytes(req, "data_b64"), {
            eof: flag(req, "eof"),
          });
          return { written: w.written, closed: w.closed };
        }
        await j.stdin.write(bytes(req, "data_b64"));
        return { written: await j.stdin.position() };
      }
      case "handle_stdin_end":
        await this.#job(req).stdin.end();
        return {};
      case "handle_stdin_position":
        return { written: await this.#job(req).stdin.position() };
      case "handle_resize": {
        const j = this.#job(req);
        if (!(j instanceof PtyJob)) {
          throw new InvalidRequestError("the handle is not a terminal job");
        }
        await j.resize(wireInt(req, "cols"), wireInt(req, "rows"));
        return {};
      }
      case "handles_list":
        return { jobs: (await view().list()).map(infoJson) };
      case "handles_remove_ended":
        return { removed: await view().removeEnded() };
      case "handles_wipe": {
        const g = optCount(req, "grace_ms");
        const s = await view().wipe(g === undefined ? {} : { graceMs: g });
        return { survivors: s.map((x) => x.detail) };
      }
    }
    throw invalid(`no such op ${op}`);
  }
}
