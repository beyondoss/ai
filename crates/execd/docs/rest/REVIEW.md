# Review: the earlier execd OpenAPI design, against `jtbd` + `dx`

Inputs: Beyond `api/cmd/api/guest/openapi.json` + `guide.md` @ d95e396e5094 (the published design), the handoff prompt,
and the inventories beside it (`INVENTORY-RPC.md`, `INVENTORY-FILES.md`), ai @ 5945ede850a0.

## What the earlier design is

Not a REST API. It is the existing RPC described in OpenAPI 3.0.3:

- `POST /` (`operationId: execute`): foreground exec, stream exec, and all 12 job ops, chosen by `job.op`. The body is
  one `Request` whose `job` is a 12-way `oneOf`. The response is a union of JSON documents or NDJSON, depending on the op and flags.
- Beyond-only routes: `GET /capabilities`, `GET|PUT /files`, `GET /files/{stat,list,search}`, `GET /openapi.json`.
- 40 schemas, 13 documented status codes on one operation, and a 49 KB guide to explain it.

The handoff's actual goal was to generate that same document from Rust types in the `ai` repo. Most of its risk (section 8,
"a cleaner Rust representation changes the permissive decoder") comes from retyping the RPC decoder. It never proposes resource routes.

## Jobs to be done (executor = a coding agent or a developer with plain HTTP)

Exec

1. When I need a fact from the sandbox, I want to run a command and get exit code + output, so I can decide my next step. (highest frequency)
2. When a command is long, I want to see output as it happens and stop it by hanging up, so I'm never stuck on a hung command.
3. When something must outlive my connection (dev server, build, test watch), I want to start it in the background and come back later.
4. When I come back (new turn, new replica, restart), I want to find my jobs and read output from where I left off, knowing if I missed bytes.
5. When a process is interactive, I want to send stdin / drive a terminal and resize it.
6. When work is done or stuck, I want to signal, stop and clean up processes, including stray descendants.
7. When a job ends while I'm away, I want to be called back, so I don't have to poll.
8. When a response is lost, I want to retry a start without launching it twice.

Files
9. When I need code or data, I want to read a file (or part of a large one) as exact bytes.
10. When I produce code, I want to create/replace a file (making parent dirs, keeping its mode) atomically, and not clobber a concurrent change.
11. When I explore, I want to stat, list a directory, and glob a tree.
12. When I look for something, I want to search content (regex, glob filter, context) with results I can act on.
13. When I reorganize, I want to delete and move files and make directories.

Discovery
14. When all I have is a URL and a token, I want to learn everything this endpoint can do from the endpoint itself (OpenAPI), so I need no SDK, MCP or prior knowledge.

## JTBD analysis (earlier design)

| Job                     | Served? | Quality                                                                                                                        |
| ----------------------- | ------- | ------------------------------------------------------------------------------------------------------------------------------ |
| 1 run command           | Yes     | Friction: base64 output, `200` even when the output cap fails late (`200 {"error"}`), one op for everything                    |
| 2 stream + hang-up kill | Yes     | Clean semantics; discoverable only via a `stream:true` body flag on the same op                                                |
| 3 background job        | Yes     | Friction: `job:{op:"start"}` inside an exec body; `hold` vs `stream` are decoupled and confusing                               |
| 4 find + resume         | Yes     | Semantics excellent (marks, offsets, gaps, kernel-proven); surface poor: `read` of missing = `200 gone` while `attach` = `404` |
| 5 stdin / terminal      | Yes     | Friction: `command:"true"` filler; base64 stdin in JSON                                                                        |
| 6 signal / stop / clean | Yes     | `kill`/`wipe`/`remove` overlap; unknown ids silently ignored                                                                   |
| 7 callbacks             | Yes     | Good (retry table, redaction); documented as a field of `keep`                                                                 |
| 8 safe retry            | Yes     | Idempotency key in the body, not the `Idempotency-Key` header everyone knows                                                   |
| 9 read file             | Partial | Whole file only, 32 MiB cap, no range                                                                                          |
| 10 write file           | Partial | No mkdir, no CAS, mode reset to 0600 root-owned, symlink target refused                                                        |
| 11 stat/list/glob       | Partial | No glob/recursive list; no mtime/mode                                                                                          |
| 12 search               | Partial | Literal only, no text returned, no ignore rules, unordered                                                                     |
| 13 delete/move/mkdir    | **No**  | Not in either implementation; raw `rm`/`mv` over exec                                                                          |
| 14 discovery            | Partial | `GET /openapi.json` exists, but its paths don't reveal jobs: one `execute` op hides 12 capabilities in a union                 |

## Jakob's Law (vs Stripe/GitHub/E2B/Daytona conventions)

| Convention  | Ecosystem                              | Earlier design                                                         | Gap                                          |
| ----------- | -------------------------------------- | ---------------------------------------------------------------------- | -------------------------------------------- |
| Resources   | nouns + verbs (`GET /jobs/{id}`)       | one `POST /` with `job.op`                                             | Major                                        |
| Errors      | `{"error":{"code","message"}}`         | `{"error":"<sentence>"}` in execd, `{"error":"<code>"}` in file routes | Major: two incompatible shapes on one origin |
| Idempotency | `Idempotency-Key` header               | `job.idempotency_key` body field                                       | Minor                                        |
| Not found   | `404`                                  | `200 state:"gone"` for read, `404` for attach/write                    | Minor, inconsistent                          |
| Binary      | raw bytes for files, JSON for metadata | base64 everywhere in exec; raw bytes on file routes                    | Fine for exec output; files should be raw    |
| Filler      | none                                   | `command:"true"` required on `list`                                    | Major signifier smell                        |

## DOET

- **Signifiers:** weak. `execute` + `job.op` means a generated client exposes a single method that returns a union. An agent
  reading the spec's paths sees no "jobs" resource.
- **Affordances vs signals:** `hold:true` streams without `stream:true`; `stream:true` on `start` doesn't stream; a non-object `job` runs the command in the foreground.
- **Feedback:** the HTTP status is not the outcome (documented, unavoidable for late failures). But it's also inconsistent where it
  could be consistent: spawn failure is `200`+127 for exec and `500` for a job start.
- **Conceptual model:** the job model itself (scope, id, mark, offsets, gap, held vs kept) is right and proven. The problem is that it's exposed as a tagged-union RPC.
- **Constraints:** unknown fields are silently ignored (typos change behaviour); file routes refuse `..`/symlinks/absolute paths, but
  in Beyond "the execution grant already confers root" (`files.rs:2`), so those checks guard nothing exec can't already do.
  In generic execd, commands can run as `EXECD_RUN_AS`; native file routes must use that same identity, or they become a privilege escalation.

## Scores (earlier design as a REST/agent surface)

| Lens        | Score   | Rationale                                                                                     |
| ----------- | ------- | --------------------------------------------------------------------------------------------- |
| JTBD        | 5.2     | Every exec/job job served with excellent semantics; file jobs half-served; delete/move absent |
| Jakob's Law | 2.9     | RPC-in-REST-clothing, two error shapes, body idempotency, `command:"true"`                    |
| DOET        | 3.6     | One union-typed operation hides capability; flag interactions surprise                        |
| **Overall** | **3.8** | Great engine, wrong interface                                                                 |

## Keep / drop

KEEP

- The whole execution and job semantics, unchanged, by calling the same kernel/handlers (marks, offsets, gaps, held vs kept,
  idempotency digest, kill escalation, callback rules, heartbeats, disconnect kills). REST is a new front, not new behaviour.
- The RPC itself, byte-for-byte. We don't touch its decoder, so the handoff's biggest risk (section 8) disappears.
- NDJSON frames for streams (same frame vocabulary as RPC), base64 for command output inside JSON, `Keepalive-Ping-Interval`.
- "HTTP 200 is not command success": exit code in the body, documented.
- Contract generated from Rust types (utoipa or similar, behind a feature) and served at `GET /openapi.json`, with no handwritten YAML.
- Beyond file routes' good parts: atomic temp+rename write, raw-byte bodies, `Cache-Control: no-store`, size limits, capabilities discovery.
- Content: the per-op docs and examples in guide.md become operation descriptions/examples.
- From the handoff's method: inventories, a differential test against the RPC, negative controls, and perf A/B on the RPC path (to prove REST didn't slow it).

DROP

- `POST /` + `job.op` as the documented interface (it stays as the RPC, described in its own section/tag).
- `command:"true"` filler, body idempotency key (use the header), `{"error":"string"}` for REST.
- Beyond's file semantics where they fight agents: no absolute paths, no symlinks, 0600 root-owned rewrites, whole-file-only, literal-only search, 2-slot `busy`.
- Beyond-specific discovery (exec-token, traffic token, `/sandbox/openapi.json`): stays in Beyond.
- The handoff's goal of retyping the RPC decoder to derive its schema: not needed for REST, and it's the riskiest part.
- Most of its ceremony (Verus/model reruns etc.) as an acceptance gate for REST. REST adds no kernel decisions; if a kernel
  changes, its existing models run as usual.

## Decisions (accepted by the user, 2026-12-18)

1. Routing: today every POST path except health is exec (`http.rs:637`). REST lives under `/v1/`; the RPC is unchanged on every other path.
2. File path semantics: ShellFs/agent semantics (absolute paths, follow symlinks, keep mode, mkdir -p) and
   running file ops as the same identity commands run as (`EXECD_RUN_AS`). Path containment is not a boundary when exec can `cat` anything.
3. File scope: decided per route in [DESIGN.md](DESIGN.md) (rule: code evidence of the job AND exec is a bad tool for it).
   Built: read, write (conditional), delete, stat, list (+glob), search, archive in/out. Not built, with reasons there:
   mkdir, move, chmod, watch, copy, append, truncate, symlink create, edit.
4. Parity means the same capability and the same semantics, not the same status codes: REST fixes the inconsistencies (e.g. `404` for
   a missing job everywhere) while the RPC keeps its exact behaviour.
