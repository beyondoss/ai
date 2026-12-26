// Generated from crates/execd/src/rest/openapi.json by `mise run generate:ts-types`. Do not edit.

export interface paths {
    "/v1/exec": {
        parameters: {
            query?: never;
            header?: never;
            path?: never;
            cookie?: never;
        };
        get?: never;
        put?: never;
        /**
         * Run a command and get its output
         * @description Runs `command` as the leader of a new process group. One-shot: waits and answers one JSON document with exact stdout/stderr bytes; a failing command is still `200` (read `exit_code`). `stream:true`: answers NDJSON frames as output arrives. Hanging up kills the group. If the command outlasts one heartbeat the `200` is committed early and the document follows leading spaces; a result that cannot be returned then arrives as its error body under that `200`.
         */
        post: operations["exec"];
        delete?: never;
        options?: never;
        head?: never;
        patch?: never;
        trace?: never;
    };
    "/v1/jobs": {
        parameters: {
            query?: never;
            header?: never;
            path?: never;
            cookie?: never;
        };
        /**
         * List jobs
         * @description Every running job in the scope, plus the newest 512 ended ones (`more` counts the rest). Rows are in start order. Jobs live in a scope; `id` is unique within one. Default `""`.
         */
        get: operations["listJobs"];
        put?: never;
        /**
         * Start a job
         * @description Starts a long-lived command that outlives the request. Retry-safe with `Idempotency-Key`: the same key, command and id replays the first answer (`201`, same body); the same key for a different command or id is `409 key_conflict`. `hold:true` answers an NDJSON stream whose first frame is the started object, then the job's output frames; it dies with the connection unless kept. A command that cannot spawn is `500 spawn_failed` and no job is left. Jobs live in a scope; `id` is unique within one. Default `""`.
         */
        post: operations["startJob"];
        /**
         * Stop and remove every job in a scope
         * @description SIGTERM, wait `grace_ms`, SIGKILL, then remove every job in the scope. `scope` must be present, even empty.
         */
        delete: operations["wipeJobs"];
        options?: never;
        head?: never;
        patch?: never;
        trace?: never;
    };
    "/v1/jobs/{id}": {
        parameters: {
            query?: never;
            header?: never;
            path: {
                /** @description The job's id. */
                id: components["parameters"]["jobId"];
            };
            cookie?: never;
        };
        /**
         * Get one job
         * @description The job's row, even when the 512-row list cap leaves it out of the list. Poll `state` to learn whether it is done.
         */
        get: operations["getJob"];
        put?: never;
        post?: never;
        /**
         * Stop (if running) and remove a job
         * @description SIGTERM, wait `grace_ms`, SIGKILL, then remove the job and its output. Removing an ended job succeeds. With `mark`, only that incarnation is touched. A survivor keeps the job and answers `409 survivors`.
         */
        delete: operations["deleteJob"];
        options?: never;
        head?: never;
        /**
         * Change a job's attributes
         * @description Keep a held job, record how much output was seen, set or clear the end-of-job callback, or resize its terminal. Absent member = unchanged, so setting `seen` never drops `notify`. Setting `notify` triggers one proof-of-reach callback at once, then one when the job ends. The body is validated before the job is looked up.
         */
        patch: operations["patchJob"];
        trace?: never;
    };
    "/v1/jobs/{id}/output": {
        parameters: {
            query?: never;
            header?: never;
            path: {
                /** @description The job's id. */
                id: components["parameters"]["jobId"];
            };
            cookie?: never;
        };
        /**
         * Read or follow a job's output
         * @description Reads from `offset` (up to `max` bytes) as one JSON document, or with `follow=true` streams NDJSON `Frame`s from `offset` until the job ends (first frame `attached`). `follow=true&output=false` waits for the end only. Closing a follow never kills the job. A missing job is `404`, never an empty document.
         */
        get: operations["readJobOutput"];
        put?: never;
        post?: never;
        delete?: never;
        options?: never;
        head?: never;
        patch?: never;
        trace?: never;
    };
    "/v1/jobs/{id}/stdin": {
        parameters: {
            query?: never;
            header?: never;
            path: {
                /** @description The job's id. */
                id: components["parameters"]["jobId"];
            };
            cookie?: never;
        };
        get?: never;
        put?: never;
        /**
         * Write to a job's stdin
         * @description The body is the raw bytes (at most 128 KiB). Writes are positional and idempotent: `at` is the stream position of the first byte; bytes below `written` are skipped; a write ahead of `written` waits for the earlier bytes (up to `timeout_ms`, else 30 s) then `409 gap`. On `timeout_ms` expiry mid-pipe the answer is `200` with `written` short of `at+length`. At most 16 writes wait per job. The job must have been started with `stdin_open` or `pty`. To take a stream over (after a cut or a timeout, when an earlier write may still be on its way), send `take=true` alone, with no body: execd answers `200` with the next `fence` and an exact `written`, and only writes naming that `fence` move the stream. A write naming another one, or none once one was given, is `409 stale_writer`, and a waiting or half-done older write ends the same way; so does a take that a later take overtook. On a terminal the keeper still types what it was already handed: a refused write's `written` may rise after it, the take's answer counts all of it, and while the program has not taken it that answer is `503 terminal_stalled` (ask again). The fence lasts as long as the stdin does: a terminal keeps it over a restart once its take was answered `200`; a pipe's stdin does not survive a restart.
         */
        post: operations["writeJobStdin"];
        delete?: never;
        options?: never;
        head?: never;
        patch?: never;
        trace?: never;
    };
    "/v1/jobs/{id}/signal": {
        parameters: {
            query?: never;
            header?: never;
            path: {
                /** @description The job's id. */
                id: components["parameters"]["jobId"];
            };
            cookie?: never;
        };
        get?: never;
        put?: never;
        /**
         * Send a signal to a job
         * @description Signals the job's group and every process marked as its member. No grace, no wait: use it to interrupt (`SIGINT`) or reload (`SIGHUP`).
         */
        post: operations["signalJob"];
        delete?: never;
        options?: never;
        head?: never;
        patch?: never;
        trace?: never;
    };
    "/v1/jobs/{id}/stop": {
        parameters: {
            query?: never;
            header?: never;
            path: {
                /** @description The job's id. */
                id: components["parameters"]["jobId"];
            };
            cookie?: never;
        };
        get?: never;
        put?: never;
        /**
         * Stop a job but keep its output
         * @description SIGTERM, wait up to `grace_ms`, then SIGKILL. The job stays so you can read its last output; use `DELETE` to remove it. Stopping an ended job succeeds.
         */
        post: operations["stopJob"];
        delete?: never;
        options?: never;
        head?: never;
        patch?: never;
        trace?: never;
    };
    "/v1/logs": {
        parameters: {
            query?: never;
            header?: never;
            path?: never;
            cookie?: never;
        };
        /**
         * Read a scope's job logs
         * @description The output of the scope's jobs (with `all_scopes`, of every scope's) as one list of `entries` in time order: `line`, `started`, `exited` and `gap`, each with `t`. A job started without a `name` is listed under its id; a one-shot command's output is not kept. `started` and `exited` are in the list whether or not the job printed. `cursor` is opaque and goes with the query that gave it; send the last answer's `cursor` to read on: every entry is given once, none twice, none skipped. A line that ends after later lines were read comes then, out of time order; each job's stdout lines keep their order, and so do its stderr lines. A line the ring evicted before it was read is one `gap` entry with the bytes lost, never a silent hole. `follow_ms` waits up to that long for the first entry, and answers at once with it (empty, with the cursor it was given, if none came). `more` is true when the answer stopped at `limit` or at its size cap: read again from `cursor`. With no parameters the answer is the newest 100 lines (`tail=100`) and the entries among them. A read with no `cursor` says `before`: give it back as `before` for the page before, down to `null` when nothing older is kept; output dropped at the oldest end is one `gap` entry in the last page. A run removed while its reader was not done with it is one `gap` with no `bytes`, its size not being known. `tail=N` answers the newest N lines that pass the filters and every entry from the oldest of them on (with fewer than N lines, everything kept), and a cursor after them; a tail whose entries would pass about 1 MiB as written is cut to the newest that fit, with `more: true`. Also `POST`, with these in a JSON body: use it when the `cursor` is long.
         */
        get: operations["readLogs"];
        put?: never;
        /**
         * Read a scope's job logs, with the parameters in the body
         * @description `GET /v1/logs` with its parameters as the members of a JSON body and no query string: for a `cursor` or `before` too long for a request head (it names every running program). The answer is the same, and a cursor from either is read by the other. It changes nothing: it is safe to send again.
         */
        post: operations["readLogsByBody"];
        delete?: never;
        options?: never;
        head?: never;
        patch?: never;
        trace?: never;
    };
    "/v1/logs/fields": {
        parameters: {
            query?: never;
            header?: never;
            path?: never;
            cookie?: never;
        };
        /**
         * Which fields a scope's logs have
         * @description The fields of the lines that are JSON objects, their type and commonest values, of the lines `GET /v1/logs` would give for the same filters. At most 200 fields, and 100 values of 128 bytes counted per field; `capped` says one was reached. An answer that ran out of time says `more`, `cursor` and `counted_until`: its counts are of what was read. Also `POST`, with these in a JSON body: use it when the `cursor` is long.
         */
        get: operations["readLogFields"];
        put?: never;
        /**
         * Which fields a scope's logs have, with the parameters in the body
         * @description `GET /v1/logs/fields` with its parameters as the members of a JSON body and no query string: for a `cursor` too long for a request head (it names every running program). The answer is the same, and a cursor from either is read by the other. It changes nothing: it is safe to send again.
         */
        post: operations["readLogFieldsByBody"];
        delete?: never;
        options?: never;
        head?: never;
        patch?: never;
        trace?: never;
    };
    "/v1/logs/aggregations": {
        parameters: {
            query?: never;
            header?: never;
            path?: never;
            cookie?: never;
        };
        get?: never;
        put?: never;
        /**
         * Counts and statistics of a scope's logs over time
         * @description The request and answer of the history API's `POST /v1/logs/aggregations`: the address names the sandbox, so there is no `sandbox_id`. A count equals the lines the same `query` returns. `reaches_from` says how far back the kept output goes. An answer that ran out of time says `more`, `cursor` and `counted_until`; send the same body with `cursor` for the rest, and add counts and sums. At most 50 groups (more are left out and counted in `capped.lines_dropped`), 8 calculations, 4 breakdowns and 1500 buckets.
         */
        post: operations["aggregateLogs"];
        delete?: never;
        options?: never;
        head?: never;
        patch?: never;
        trace?: never;
    };
    "/v1/files": {
        parameters: {
            query?: never;
            header?: never;
            path?: never;
            cookie?: never;
        };
        /**
         * Read a file
         * @description The file's exact bytes, streamed, with an `ETag` (none with `etag=false`). `Range: bytes=a-b` reads part of it (`206`), and with `If-Range: <etag>` only while the file still has that ETag: anything else answers the whole file (`200`). A file that states no size, as under `/proc`, is read to its end first, up to 16 MiB (`400 invalid_request` beyond). Only a regular file is read. A client that takes none of the body for 60 seconds is cut off: the body ends short of its `Content-Length` (an HTTP/1.1 connection is closed); a slow one that keeps taking is not.
         */
        get: operations["readFile"];
        /**
         * Write a file atomically
         * @description Writes the body to a temp file and renames it into place, making missing parent directories. A replaced file keeps its owner, group, mode, extended attributes and POSIX ACL; `setuid`, `setgid` and `security.*` attributes (file capabilities) are not carried to the new content. When they cannot be kept the file is not replaced (`403`). Only a regular file is replaced. Writes through a symlink. `If-None-Match: *` creates only; `If-Match: <etag>` writes only if unchanged (`412` otherwise, also when the file is missing). There is no size limit: the body streams to disk, bounded only by the disk (`507 disk_full`). An upload whose body makes no progress for 60 seconds is cut off (`408`), leaving the target unchanged; a slow one that keeps moving is not. Writes to conflicting paths are served in the order they arrived. A body sent without a `Content-Length` has no end a server can trust (over HTTP/2 some clients end a body that broke as if it were whole): send it with `framed=true`.
         */
        put: operations["writeFile"];
        post?: never;
        /**
         * Delete a file or directory
         * @description Removes the path itself (a symlink is removed, never its target). A non-empty directory needs `recursive=true`.
         */
        delete: operations["deleteFile"];
        options?: never;
        head?: never;
        patch?: never;
        trace?: never;
    };
    "/v1/files/stat": {
        parameters: {
            query?: never;
            header?: never;
            path?: never;
            cookie?: never;
        };
        /**
         * Describe a path
         * @description Kind, size, mtime, mode, whether it is writable, and an etag for `If-Match`. A dangling symlink is `404`. The `etag` reads the whole file (`etag=false` leaves it out); a client that disconnects stops it.
         */
        get: operations["statFile"];
        put?: never;
        post?: never;
        delete?: never;
        options?: never;
        head?: never;
        patch?: never;
        trace?: never;
    };
    "/v1/files/list": {
        parameters: {
            query?: never;
            header?: never;
            path?: never;
            cookie?: never;
        };
        /**
         * List a directory
         * @description Structured entries, sorted, hidden files included, `.git` skipped, `.gitignore` honoured (`ignore=false`: neither). Depth 1 unless `glob` is given (then unlimited unless `depth`). A glob without `/` matches the base name at any depth. A list reads at most 200000 directory entries, counting every entry the walk reads whether or not it is ignored or listed (fixed, not a parameter): when that ends the walk the answer is `truncated: true`, `truncated_by: "scan"`, with the entries gathered so far. A directory the budget ends inside gives the entries that were read, in name order: a sample of it, not its first names (they are read in the file system's order), still under its `.gitignore` and `.ignore`. A folder or entry below `path` that cannot be read is counted in `skipped_unreadable`; `path` itself is the error. A client that disconnects stops the list.
         */
        get: operations["listFiles"];
        put?: never;
        post?: never;
        delete?: never;
        options?: never;
        head?: never;
        patch?: never;
        trace?: never;
    };
    "/v1/files/search": {
        parameters: {
            query?: never;
            header?: never;
            path?: never;
            cookie?: never;
        };
        /**
         * Search file contents
         * @description Regex (default) or literal search under `path`, honouring `.gitignore`, skipping binary files and `.git` (`ignore=false` searches ignored files and `.git` too). Matches carry optional context lines. A search reads at most 256 MiB of file content and at most 200000 directory entries, counting every entry the walk reads whether or not it is ignored or searched (the search root, each entry of each directory it lists, and each directory it cannot list) (fixed, not a parameter): when that ends the walk the answer is `truncated: true`, `truncated_by: "scan"`, and keeps the matches found so far. Of a directory the budget ends inside, the entries that were read are searched, in name order (a sample: they are read in the file system's order), still under its ignore files. A client that disconnects stops the search.
         */
        get: operations["searchFiles"];
        put?: never;
        post?: never;
        delete?: never;
        options?: never;
        head?: never;
        patch?: never;
        trace?: never;
    };
    "/v1/files/archive": {
        parameters: {
            query?: never;
            header?: never;
            path?: never;
            cookie?: never;
        };
        /**
         * Download a tree as a tar
         * @description Streams `path` as `application/x-tar`, chunked, keeping modes and mtimes.
         */
        get: operations["readArchive"];
        /**
         * Upload a tar into a directory
         * @description The tar is staged, checked against the target, then applied by renames. A dropped connection or a failure before the apply leaves the target untouched. A tar without its end-of-archive blocks is cut short: `400 invalid_archive`. An apply that fails part-way answers with `applied` and `not_applied` and is over: nothing applies the rest later. Only an execd that dies during an apply finishes it when it next starts. A member name longer than `PATH_MAX`, or with a component longer than `NAME_MAX`, is `400 invalid_archive`. It merges into an existing directory, keeping other files, and keeps modes and mtimes. There is no size limit: the body streams to disk, bounded only by the disk (`507 disk_full`).
         */
        put: operations["writeArchive"];
        post?: never;
        delete?: never;
        options?: never;
        head?: never;
        patch?: never;
        trace?: never;
    };
    "/": {
        parameters: {
            query?: never;
            header?: never;
            path?: never;
            cookie?: never;
        };
        get?: never;
        put?: never;
        /**
         * The RPC: exec and every job operation in one JSON envelope
         * @description The original protocol, unchanged: any `POST` to a path outside `/v1/` is this. Without `job` it is `POST /v1/exec`'s one-shot or stream. With a `job` object, `job.op` picks the operation: `start` (starts a job), `attach` (follow output), `read`, `write` (stdin), `signal`, `resize`, `keep` (hand a held job over; sets `notify`), `seen`, `kill`, `wipe`, `remove`, `list`. The `/v1` routes cover the same jobs with one resource per job and one error shape; prefer them. Differences you will meet here: errors are `{"error":"<sentence>"}`; `read` of a missing job is `200` with `state:"gone"`; unknown members are ignored; `kill`, `signal` and `remove` take `ids` and skip unknown ones silently. Hold-open answers are NDJSON (`Frame`).
         */
        post: operations["rpc"];
        delete?: never;
        options?: never;
        head?: never;
        patch?: never;
        trace?: never;
    };
    "/openapi.json": {
        parameters: {
            query?: never;
            header?: never;
            path?: never;
            cookie?: never;
        };
        /**
         * This document
         * @description The contract for every route: `/v1`, the RPC and the probes. Same bearer as every other route.
         */
        get: operations["openapi"];
        put?: never;
        post?: never;
        delete?: never;
        options?: never;
        head?: never;
        patch?: never;
        trace?: never;
    };
    "/livez": {
        parameters: {
            query?: never;
            header?: never;
            path?: never;
            cookie?: never;
        };
        /**
         * Liveness probe
         * @description `GET` or `HEAD`. No bearer; served even while retiring or overloaded.
         */
        get: operations["livez"];
        put?: never;
        post?: never;
        delete?: never;
        options?: never;
        head?: never;
        patch?: never;
        trace?: never;
    };
    "/healthz": {
        parameters: {
            query?: never;
            header?: never;
            path?: never;
            cookie?: never;
        };
        /**
         * Health probe
         * @description `GET` or `HEAD`. No bearer; served even while retiring or overloaded.
         */
        get: operations["healthz"];
        put?: never;
        post?: never;
        delete?: never;
        options?: never;
        head?: never;
        patch?: never;
        trace?: never;
    };
}
export type webhooks = Record<string, never>;
export interface components {
    schemas: {
        /** @description Every `/v1` error. Code-specific members sit inside `error`. */
        Error: {
            error: {
                /** @description Stable machine-readable code; branch on this. */
                code: string;
                /** @description For humans. Never quotes a value from the request. */
                message: string;
                /** @description `gap`, `stdin_closed`, `terminal_hung_up`, `terminal_stalled`, `stale_writer`: bytes of stdin accepted so far. */
                written?: number;
                /** @description `survivors`: the processes that outlived the stop. */
                survivors?: components["schemas"]["Survivor"][];
                /** @description `PUT /v1/files/archive`, a failed apply: the paths already written, in the order they were applied. */
                applied?: string[];
                /** @description `PUT /v1/files/archive`, a failed apply: the paths not written and never to be; the first is the one that failed (if it is on another filesystem it may be partly written). A directory here stands for everything under it. */
                not_applied?: string[];
            };
        };
        /** @description The RPC's error body (not the `/v1` shape). */
        RpcError: {
            /** @description The sentence. */
            error: string;
            /** @description Present on `key_conflict`. */
            code?: string;
            /** @description Present on a 409 from `write`. */
            written?: number;
            closed?: boolean;
        };
        Survivor: {
            id: string;
            pids: number[];
        };
        Survivors: {
            /** @description Jobs with a process still alive after the grace and the kill. Empty when everything died. */
            survivors: components["schemas"]["Survivor"][];
        };
        ExecRequest: {
            /** @description The program to run (no shell unless you name one). */
            command: string;
            /**
             * @description Arguments.
             * @default []
             */
            args?: string[];
            /** @description Working directory. Default: execd's root. */
            cwd?: string;
            /** @description Environment. At most 128 variables, 32768 bytes in all; names match `[A-Za-z_][A-Za-z0-9_]*`, at most 256 bytes, not starting `EXECD_`; values hold no NUL. */
            env?: {
                [key: string]: string;
            };
            /** @description Kills the whole process group at the deadline. Default: none. */
            timeout_ms?: number;
            /** @description Standard base64 (padded). One-shot only: with `stream:true` it is `400 invalid_request` and nothing runs. */
            stdin?: string;
            /**
             * @description `true` answers with NDJSON frames (`application/x-ndjson`) instead of one JSON document.
             * @default false
             */
            stream?: boolean;
        };
        ExecResult: {
            /** @description The shell's code, or 128+S when signal S killed it. 124 on `timeout_ms`; 127 or 126 when it could not start (stderr says why). */
            exit_code: number;
            /**
             * Format: byte
             * @description Standard base64, exact bytes.
             */
            stdout: string;
            /**
             * Format: byte
             * @description Standard base64, exact bytes.
             */
            stderr: string;
            /** @description `true` when `timeout_ms` ended the command. Absent otherwise: a program can exit 124 by itself. */
            timed_out?: boolean;
            /** @description `true`: the kernel killed at least one of its processes because memory ran out, whatever the exit code says. `false`: it killed none for that. Absent when it could not be counted. */
            oom_killed?: boolean;
            /** @description Present only when the command left processes running. A one-shot is one-shot: every process it started that was still alive when it ended, in its group or gone from it by `setsid`, was killed before this answer. Run a server as a job (`POST /jobs`) instead. */
            background?: {
                pid: number;
                argv0: string;
            }[];
        };
        /** @description One NDJSON line. A frame with no known member is a heartbeat (`{}`); ignore unknown members. Exactly one final frame (`exit_code`, `signal` or `timed_out` for exec; `exit_code` or `signal` with `ended`, or `error`, for a job), then the body ends. Closing an exec or held-start connection kills the group; closing a follow never does. */
        Frame: {
            /**
             * Format: byte
             * @description Output bytes, base64. Never empty.
             */
            stdout?: string;
            /**
             * Format: byte
             * @description Output bytes, base64. Never empty.
             */
            stderr?: string;
            /** @description The shell exited but its process group still has a live member. */
            shell_exit?: number;
            /** @description On a streamed command's final frame, present only when it left processes outside its group running: they were killed, as a one-shot's are. */
            background?: {
                pid: number;
                argv0: string;
            }[];
            /** @description Final frame: the command exited. */
            exit_code?: number;
            /** @description Final frame: this signal killed it. */
            signal?: number;
            /** @description Final frame: `timeout_ms` hit; the group is already killed. */
            timed_out?: boolean;
            /** @description Final frame. `true`: the kernel killed at least one of its processes because memory ran out, whatever the exit code says. `false`: it killed none for that. Absent when it could not be counted. */
            oom_killed?: boolean;
            /** @description Final job frame: epoch second the job ended. */
            ended?: number;
            /** @description Final job frame: `the job is gone` (removed while followed). */
            error?: string;
            /** @description First frame of a held start: the process group id. */
            started?: number;
            /** @description First frame of a held start: the name it was started under, if any. */
            name?: string;
            /** @description First frame of a held start: which start under its name this is. Present with `name`. */
            run?: number;
            /** @description Held start: the incarnation id. */
            mark?: string;
            fenced?: boolean;
            stdin?: boolean;
            pty?: components["schemas"]["Pty"];
            key?: string;
            /** @description First frame of a held start: false when the jobs ledger does not yet hold the job (see `JobStarted.saved`). */
            saved?: boolean;
            /** @description First frame of a follow. */
            attached?: {
                mark: string;
                /** @description The offset the stream starts at. */
                from: number;
            };
            /** @description This many bytes before the next frame were already dropped; the stream goes on after them. */
            gap?: number;
        };
        /** @description Terminal size, 1 to 1024 each. */
        Pty: {
            cols: number;
            rows: number;
        };
        /** @description A terminal job's size and state. */
        PtyState: {
            cols?: number;
            rows?: number;
            /** @description False once the terminal hung up. */
            open?: boolean;
        };
        /** @description On job end (and once when set, to prove reach) execd POSTs `{"type":"job_ended","scope":"..","id":".."}` here, retrying for about 12 minutes. */
        Notify: {
            /** @description `https`, or `http` to localhost / 127.0.0.0/8 / [::1]. At most 2048 bytes; no fragment or userinfo. */
            url: string;
            /** @description Sent as `Authorization: Bearer <token>`. token68 characters, 1 to 512 bytes. Never echoed. */
            token: string;
        };
        JobStartRequest: {
            /** @description 1 to 64 characters of `[0-9a-z_-]`. Callers name jobs. */
            id: string;
            /** @description The program to run. */
            command: string;
            /** @default [] */
            args?: string[];
            cwd?: string;
            /** @description As in `ExecRequest`. */
            env?: {
                [key: string]: string;
            };
            /** @description The name the job's output goes by in `GET /v1/logs`, where each start under it is a new `run`. One running job of the scope at a time: `409 name_taken`. */
            name?: string;
            /**
             * @description Free text, echoed in the job row.
             * @default
             */
            label?: string;
            /** @description The bytes of output the job keeps, from 8 MiB (the default) to the ended jobs' budget. Accepted when it fits beside the running jobs at that moment, else `409 retain_over_budget` naming the most that would. It is not a reservation: if many programs run later the job can keep less, and what is dropped shows as a `gap`. */
            retain_bytes?: number;
            /**
             * @description Keep stdin open for `POST /v1/jobs/{id}/stdin`. Default: `/dev/null`. Ignored with `pty`.
             * @default false
             */
            stdin_open?: boolean;
            pty?: components["schemas"]["Pty"];
            /**
             * @description `true`: answer as an NDJSON stream whose first frame is the started object, and the job dies with the connection unless kept (`PATCH {"kept":true}`). `false`: the job is kept from the start.
             * @default false
             */
            hold?: boolean;
        };
        JobStarted: {
            /** @description The job's process group id. */
            started: number;
            /** @description This incarnation's id; pass it as `mark` to guard against id reuse. */
            mark: string;
            /** @description The name it was started under. Absent for a job with none. */
            name?: string;
            /** @description Which start under its name this is, as in `GET /v1/logs`. Present with `name`. */
            run?: number;
            /** @description The job runs in its own cgroup, so no child escapes it. */
            fenced: boolean;
            /** @description Present and true when the job takes input (`stdin_open` or `pty`). */
            stdin?: boolean;
            pty?: components["schemas"]["Pty"];
            /** @description The `Idempotency-Key`, echoed. */
            key?: string;
            /** @description Present and false when the server keeps a jobs ledger and it does not yet hold this job: the write is retried, and a restart before it succeeds ends the job as lost. Absent otherwise. */
            saved?: boolean;
        };
        /** @description A job's row. */
        Job: {
            id: string;
            /** @description The name it was started under. Absent for a job with none. */
            name?: string;
            /** @description Which start under its name this is, as in `GET /v1/logs`. Present with `name`. */
            run?: number;
            command: string;
            args: string[];
            label: string;
            mark: string;
            /**
             * @description `exited`: the shell is gone but its group is not empty. `ended`: nothing left.
             * @enum {string}
             */
            state: "running" | "exited" | "ended";
            /** @description Exit code (128+S when signalled); null while running. */
            code: number | null;
            /** @description Present when a signal killed the shell. */
            signal?: number;
            /** @description Once the job has ended. `true`: the kernel killed at least one of its processes because memory ran out, whatever the exit code says. `false`: it killed none for that. Absent when it could not be counted. */
            oom_killed?: boolean;
            /** @description Epoch seconds. */
            started: number;
            /** @description Epoch seconds; 0 until ended. */
            ended: number;
            fenced: boolean;
            /** @description One-way: a kept job outlives a held connection. */
            kept: boolean;
            kind: string | null;
            num: number | null;
            /** @description First retained output byte. */
            outputStart: number;
            /** @description Next output byte. */
            outputEnd: number;
            /** @description Present and false only in the answer to a change of the job, when the server keeps a jobs ledger and it does not yet hold the change: the write is retried, and a restart before it succeeds loses the change, a callback with it. Absent otherwise. */
            saved?: boolean;
            /** @description Present and true when a restart of the server dropped the job's callback target: no call-back will be made until a `notify` is set again. The target is never saved. */
            notify_lost?: boolean;
            /** @description Offset the caller marked as read. */
            seen: number;
            pty?: components["schemas"]["PtyState"];
            /** @description The callback set (the URL; the token is never returned), or null. */
            notify: {
                url: string;
            } | null;
        };
        JobList: {
            jobs: components["schemas"]["Job"][];
            /** @description Ended rows left out (only the newest 512 ended jobs are listed). Absent when 0. `GET /v1/jobs/{id}` still answers for them. */
            more?: number;
        };
        /** @description Absent member = unchanged. Validated before the job is looked up. */
        JobPatch: {
            /**
             * @description Keep the job when a held connection closes. One-way: `false` is `400 invalid_request`.
             * @enum {boolean}
             */
            kept?: true;
            /** @description How much output the caller has been shown. */
            seen?: number;
            num?: number;
            kind?: string;
            /** @description Set the callback, or `null` to remove it. Absent: unchanged. On job end (and once when set, to prove reach) execd POSTs `{"type":"job_ended","scope":"..","id":".."}` here, retrying for about 12 minutes. */
            notify?: {
                /** @description `https`, or `http` to localhost / 127.0.0.0/8 / [::1]. At most 2048 bytes; no fragment or userinfo. */
                url: string;
                /** @description Sent as `Authorization: Bearer <token>`. token68 characters, 1 to 512 bytes. Never echoed. */
                token: string;
            } | null;
            pty?: components["schemas"]["Pty"];
            /** @description The incarnation the request means (the `mark` a start answered). Another incarnation's mark is `409 mark_mismatch`; nothing is changed or stopped. */
            mark?: string;
        };
        /** @description A window of the job's output. */
        JobOutput: {
            /** @enum {string} */
            state: "running" | "exited" | "ended";
            code: number | null;
            signal?: number;
            /** @description Once the job has ended. `true`: the kernel killed at least one of its processes because memory ran out, whatever the exit code says. `false`: it killed none for that. Absent when it could not be counted. */
            oom_killed?: boolean;
            /** @description Where `data` starts: the requested offset, clamped up to the oldest retained byte. */
            offset: number;
            /** @description The end of the job's output so far (its total length in bytes), not the end of this window: a read bounded by `max` continues from `offset` plus the length of `data`. */
            end: number;
            /**
             * Format: byte
             * @description Standard base64, exact bytes.
             */
            data: string;
            /** @description `[start,len]` absolute ranges of `data`'s window that came from stderr. At most 1024; absent when none. */
            stderr_ranges?: number[][];
            pty?: components["schemas"]["PtyState"];
        };
        Signal: {
            /** @enum {string} */
            signal: "SIGHUP" | "SIGINT" | "SIGQUIT" | "SIGUSR1" | "SIGUSR2" | "SIGTERM" | "SIGKILL";
            /** @description The incarnation the request means (the `mark` a start answered). Another incarnation's mark is `409 mark_mismatch`; nothing is signalled. */
            mark?: string;
        };
        Stop: {
            /**
             * @description SIGTERM, wait this long for the group to empty, then SIGKILL.
             * @default 300
             */
            grace_ms?: number;
            /** @description The incarnation the request means (the `mark` a start answered). Another incarnation's mark is `409 mark_mismatch`; nothing is changed or stopped. */
            mark?: string;
        };
        StdinResult: {
            /** @description Bytes of stdin accepted so far (a stream position). */
            written: number;
            /** @description True once stdin is closed. */
            closed?: boolean;
            /** @description Only on a `take`: the fence to name on every write after it. */
            fence?: number;
        };
        Stat: {
            /** @description The request's `path`, as written. */
            path: string;
            /**
             * @description Describes the target; symlinks are followed.
             * @enum {string}
             */
            kind: "file" | "directory" | "other";
            /** @description Bytes. */
            size: number;
            /**
             * Format: date-time
             * @description RFC 3339 UTC, nanoseconds.
             */
            mtime: string;
            /** @description Four octal digits, e.g. `0755`. */
            mode: string;
            /** @description By the identity commands run as. */
            writable: boolean;
            /** @description Quoted strong ETag; also the `ETag` header. Send it as `If-Match`. Absent only with `etag=false`. */
            etag?: string;
            /** @description The link text, when the path itself is a symlink. */
            symlink?: string;
        };
        FileList: {
            entries: {
                /** @description Relative to the requested directory, sorted by byte order. */
                path: string;
                /** @enum {string} */
                kind: "file" | "directory" | "other";
                size: number;
                symlink?: string;
            }[];
            /** @description The answer is not the whole list: `truncated_by` says why. */
            truncated: boolean;
            /**
             * @description Present only when `truncated` is true. `limit`: `limit` entries were listed and more exist. `scan`: the scan budget (see the operation) ended the walk first, and the entries are what was read, not the first names; narrow `path` or `depth`. `scan` wins when both would apply.
             * @enum {string}
             */
            truncated_by?: "limit" | "scan";
            /** @description Files and folders below `path` that could not be read and so may be missing from `entries` (no permission, or an I/O error); absent when none. One that vanished during the list is not counted, nor is what `depth` does not enter. */
            skipped_unreadable?: number;
        };
        FileSearch: {
            /** @description Sorted by (path, line). Whatever was found before a cut is kept. */
            matches: {
                /** @description Relative to the requested directory (as requested when it is a file). */
                path: string;
                /** @description 1-based. */
                line: number;
                /** @description A line over 500 characters is cut to 500 of them. The first 500 are followed by `… [truncated]`; a match line whose first match starts past character 250 of them gives the characters around that match instead, as `… TEXT … [truncated; columns A-B of N]` (no `…` after TEXT when it ends the line). */
                text: string;
                /** @description False for a context line. */
                is_match: boolean;
            }[];
            /** @description The answer is not the whole answer: `truncated_by` says why. */
            truncated: boolean;
            /**
             * @description Present only when `truncated` is true. `limit`: `limit` matches were found and more exist. `scan`: the search's scan budget (see the operation) ended the walk first; narrow `path` or `glob`. `limit` wins when both would apply.
             * @enum {string}
             */
            truncated_by?: "limit" | "scan";
            /** @description Files and folders below `path` that could not be read and so were not searched (no permission, or an I/O error); absent when none. One that vanished during the search is not counted. */
            skipped_unreadable?: number;
        };
        /** @description The RPC envelope. Unknown members are ignored (unlike `/v1`). */
        RpcRequest: {
            /** @description Required on every request, job ops included (any value; job ops other than `start` ignore it). */
            command: string;
            args?: string[];
            cwd?: string;
            env?: {
                [key: string]: string;
            };
            /** @description Exec and stream: kills the group. Job `write`: bounds the wait. Ignored elsewhere. */
            timeout_ms?: number;
            /** @description One-shot only, base64. */
            stdin?: string;
            /** @description Only the literal `true` streams. */
            stream?: boolean;
            /** @description Makes this a job op. A non-object falls through to a plain exec. */
            job?: {
                /** @enum {string} */
                op?: "start" | "attach" | "read" | "write" | "signal" | "resize" | "keep" | "seen" | "kill" | "wipe" | "remove" | "list";
                /** @default  */
                scope?: string;
                id?: string;
                ids?: string[];
                hold?: boolean;
                /** @description `start`: the job's name in the logs, as in `JobStartRequest`. */
                name?: string;
                /** @description `start`: the bytes of output the job keeps, as in `JobStartRequest`. */
                retain_bytes?: number;
                label?: string;
                stdin_open?: boolean;
                pty?: components["schemas"]["Pty"];
                /** @description 1 to 128 bytes of `[0-9A-Za-z._:-]`. */
                idempotency_key?: string;
                offset?: number;
                max?: number;
                mark?: string;
                marks?: {
                    [key: string]: string;
                };
                output?: boolean;
                at?: number;
                /** @description base64 */
                data?: string;
                eof?: boolean;
                signal?: string;
                cols?: number;
                rows?: number;
                num?: number;
                kind?: string;
                seen?: number;
                notify?: components["schemas"]["Notify"];
                remove?: boolean;
                grace_ms?: number;
            };
        };
        LogsPage: {
            /** @description In time order. */
            entries: components["schemas"]["LogEntry"][];
            /** @description Where the next read resumes. `null` on a page read with `before` (go on from the first answer's `cursor`) unless it was too big for one answer, when it reads the rest of the page; and `null` when nothing was read and none was given. */
            cursor: string | null;
            /** @description The answer stopped at `limit`, its size cap, or a search's time budget (which may be before any line): read again from `cursor`. */
            more: boolean;
            /** @description Lines over 1 MiB that the search (`query`) left out without searching them; absent when none. Each is counted once over all the answers of one read, so their sum is the whole count. A read with no `query` gives such lines and has no count. */
            skipped_long_lines?: number;
            /** @description On a read with no `cursor`: where the page before this answer ends, or `null` when nothing older is kept. */
            before?: string | null;
        };
        /** @description One entry of the logs, told apart by `type`. */
        LogEntry: components["schemas"]["LogLine"] | components["schemas"]["LogStarted"] | components["schemas"]["LogExited"] | components["schemas"]["LogGap"];
        /** @description A line a job wrote, or a part of one. */
        LogLine: {
            /**
             * @description discriminator enum property added by openapi-typescript
             * @enum {string}
             */
            type: "line";
            /** @description RFC 3339: the read that delivered its first byte. */
            t: string;
            /** @description The job's name, or its id when it has none. */
            job: string;
            /** @description Which run of the name; 0 for an unnamed job. */
            run: number;
            /**
             * @description `line`.
             * @enum {string}
             */
            stream: "stdout" | "stderr";
            /** @description The offset of its first byte in the job's output, of a part's own for a part. With `job`, `run` and `stream` it identifies the line. */
            offset: number;
            /** @description The text, exactly as written. */
            line: string;
            /** @description A part of a line longer than 64 KiB; the next part continues it. */
            partial?: boolean;
            /** @description A JSON line's level, under the names common loggers use. */
            level?: string;
            /** @description A JSON line's message. */
            message?: string;
            /** @description With `context`, this line matches `query`. */
            match?: boolean;
            /** @description Fewer lines than `context` asked come before this match, for their size (256 KiB). */
            context_cut?: boolean;
            /** @description With `all_scopes`: the job's scope. */
            scope?: string;
        };
        /** @description A run started. */
        LogStarted: {
            /**
             * @description discriminator enum property added by openapi-typescript
             * @enum {string}
             */
            type: "started";
            /** @description RFC 3339: the run's start. */
            t: string;
            /** @description The job's name, or its id when it has none. */
            job: string;
            /** @description Which run of the name; 0 for an unnamed job. */
            run: number;
            /** @description With `all_scopes`: the job's scope. */
            scope?: string;
        };
        /** @description A run ended. */
        LogExited: {
            /**
             * @description discriminator enum property added by openapi-typescript
             * @enum {string}
             */
            type: "exited";
            /** @description RFC 3339: the run's end. */
            t: string;
            /** @description The job's name, or its id when it has none. */
            job: string;
            /** @description Which run of the name; 0 for an unnamed job. */
            run: number;
            /** @description The exit code; -1 when none is known. */
            code: number;
            /** @description The signal that killed the job. */
            signal?: number;
            /** @description `true`: the kernel killed at least one of its processes because memory ran out, whatever the exit code says. `false`: it killed none for that. Absent when it could not be counted. */
            oom_killed?: boolean;
            /** @description With `all_scopes`: the job's scope. */
            scope?: string;
        };
        /** @description Output that was lost before it could be read. */
        LogGap: {
            /**
             * @description discriminator enum property added by openapi-typescript
             * @enum {string}
             */
            type: "gap";
            /** @description RFC 3339: the next line it gives, or where the reader was when none is left. */
            t: string;
            /** @description The job's name, or its id when it has none. */
            job: string;
            /** @description Which run of the name; 0 for an unnamed job. */
            run: number;
            /** @description The bytes lost, exact. Absent only when the run was deleted or removed from the job table while you were partway through it. */
            bytes?: number;
            /** @description With `all_scopes`: the job's scope. */
            scope?: string;
        };
        /** @description One NDJSON line of a followed read: an entry, a cursor frame, a heartbeat or an error. */
        LogsFrame: components["schemas"]["LogEntry"] | components["schemas"]["LogsCursorFrame"] | components["schemas"]["LogsHeartbeat"] | components["schemas"]["LogsErrorFrame"];
        /** @description Commits the entries before it. */
        LogsCursorFrame: {
            /** @description On the first cursor frame of a read with no `cursor`. */
            before?: string | null;
            /** @description Covers every entry before this frame. */
            cursor: string;
            /** @description On the last cursor frame of a followed range: everything before `until` was given. */
            end?: boolean;
            /** @description The answer ends short of what there is to give. */
            more?: boolean;
            /** @description On a `cursor` frame: the lines over 1 MiB that the search left out since the frame before; absent when none. */
            skipped_long_lines?: number;
        };
        /** @description `{}`: the stream is alive and has nothing to say. */
        LogsHeartbeat: Record<string, never>;
        /** @description The stream stops here. */
        LogsErrorFrame: {
            /** @description The stream must stop; the body ends. */
            error: string;
            /**
             * @description Absent when the `cursor` is not a position of these jobs.
             * @enum {string}
             */
            code?: "search_busy" | "read_failed";
        };
        LogFields: {
            fields: {
                name: string;
                /** @enum {string} */
                type: "string" | "number" | "boolean" | "mixed";
                count: number;
                values: {
                    value: string;
                    count: number;
                }[];
                /** @description Not every value was counted. */
                capped: boolean;
            }[];
            /** @description Some field names were left out. */
            capped: boolean;
            /** @description Lines over 1 MiB that the `query` left out without searching them: they are not counted. Absent when none, and on an answer with no `query`. */
            skipped_long_lines?: number;
            /** @description Lines over 64 KiB whose fields this answer wanted and did not read: each is counted once, with its `level` and the facts of its program, and no other field. Absent when none. */
            unread_long_lines?: number;
            /**
             * Format: date-time
             * @description Where the kept output begins when older output was dropped, else null.
             */
            reaches_from: string | null;
            /** @description Present, and true, only when not every line was counted. */
            more?: boolean;
            /** @description With `more`: send it to count the rest. */
            cursor?: string;
            /**
             * Format: date-time
             * @description With `more`: the time of the newest line counted.
             */
            counted_until?: string | null;
        };
        LogCalculation: {
            /** @enum {string} */
            op: "count" | "count_distinct" | "sum" | "avg" | "max" | "min" | "p50" | "p75" | "p90" | "p95" | "p99" | "p999";
            field?: string;
        };
        LogAggregationRequest: {
            /** Format: date-time */
            start: string;
            /** Format: date-time */
            end: string;
            granularity?: number;
            query?: string;
            calculations?: components["schemas"]["LogCalculation"][];
            breakdowns?: string[];
            cursor?: string;
        };
        LogAggregation: {
            /** Format: date-time */
            period_start: string;
            /** Format: date-time */
            period_end: string;
            granularity: number;
            timestamps: string[];
            series: {
                calculation: components["schemas"]["LogCalculation"];
                group: {
                    [key: string]: string;
                };
                values: number[];
                total?: number;
            }[];
            /** @description Lines over 1 MiB that the `query` left out without searching them: they are not counted. Absent when none, and on an answer with no `query`. */
            skipped_long_lines?: number;
            /** @description Lines over 64 KiB whose fields this answer wanted and did not read: each is counted once, with its `level` and the facts of its program, and no other field. Absent when none. */
            unread_long_lines?: number;
            /**
             * Format: date-time
             * @description Where the kept output begins when older output was dropped, else null.
             */
            reaches_from: string | null;
            /** @description Present only when a cap was reached. */
            capped?: {
                lines_dropped: number;
                entries: boolean;
                values: boolean;
            };
            /** @description Present, and true, only when not every line was counted. */
            more?: boolean;
            /** @description With `more`: send it to count the rest. */
            cursor?: string;
            /**
             * Format: date-time
             * @description With `more`: the time of the newest line counted.
             */
            counted_until?: string | null;
        };
        /** @description The parameters of `GET /v1/logs` as members, each meaning the same. */
        LogsRequest: {
            /**
             * @description The job namespace; `id` is unique within one. Default `""`.
             * @default
             */
            scope?: string;
            /**
             * @description Read every scope's jobs, each entry carrying its `scope`. `403` unless the server's embedder grants it to this request; `400` with `scope`.
             * @default false
             */
            all_scopes?: boolean;
            /** @description Only these jobs: each its name, or its id when it has none (default: every job of the scope). */
            job?: string[];
            /** @description Only this run of the name. */
            run?: number;
            /**
             * @description `stdout`, `stderr` or `both`.
             * @default both
             * @enum {string}
             */
            stream?: "stdout" | "stderr" | "both";
            /** @description Only lines this query takes: words and "phrases" (any case), `/regex/`, `field:value` on JSON lines (`level:>=warn`, `status:>=500`), `AND`, `OR`, `-x`. A space means AND. `started`, `exited` and `gap` are always given. */
            query?: string;
            /**
             * @description With each match, up to this many lines before and after it, of the same run and stream. Matching lines then say `match`.
             * @default 0
             */
            context?: number;
            /** @description Only entries from this time on, the time included: how long ago (`30s`, `10m`, `2h`, `7d`) or an RFC 3339 time with its zone. A relative time is fixed when the first request arrives and carried in the `cursor` and `before`; sent again with them it is accepted and the carried time wins. Read oldest first; with `tail`, the newest inside the range. */
            since?: string;
            /** @description Only entries before this time, the time excluded. Written as `since` is. With `follow`, the stream ends once this time has passed and everything before it was given. `400` when it is not after `since`. */
            until?: string;
            /** @description The page of the newest `tail` (default 100) matching lines older than an earlier answer: that answer's `before`, with the same `job`, `run`, `stream`, `query`, `context`, `since`, `until` and scope. Not with `cursor`, `limit` or `follow`. */
            before?: string;
            /**
             * @description Answer `application/x-ndjson` and keep the connection open: entries as they come, a `{"cursor":..}` frame after each batch covering everything before it, `{}` heartbeats, and `{"error":..}` if it must stop. Starts from `cursor`, `since` or `tail` (default 100); with a `cursor`, `tail` and `since` are accepted and the cursor wins. With `until`, ends with a cursor frame saying `end` once it has passed. Not with `follow_ms` or `before`.
             * @default false
             */
            follow?: boolean;
            /** @description Where to resume: the `cursor` of an earlier answer to the same query (`limit` and `follow_ms` may differ). */
            cursor?: string;
            /** @description The newest this many lines (1 to 10000) and the entries among them, then a `cursor` after them. With none of `cursor`, `limit`, `since`, `before` or `tail`, the read is `tail=100`. Not with `cursor` (but with `follow`, where the cursor wins) or `limit`. The whole tail is one document. A part of a long line counts as a line. */
            tail?: number;
            /** @description With `since` or `cursor` (or alone, from the oldest kept): at most this many lines (1 to 10000; 1000 when absent), oldest first. */
            limit?: number;
            /**
             * @description The same read, and only when that has nothing to give, wait up to this many milliseconds (at most 60000) for an entry to come.
             * @default 0
             */
            follow_ms?: number;
        };
        /** @description The parameters of `GET /v1/logs/fields` as members, each meaning the same. */
        LogFieldsRequest: {
            /**
             * @description The job namespace; `id` is unique within one. Default `""`.
             * @default
             */
            scope?: string;
            /**
             * @description Read every scope's jobs, each entry carrying its `scope`. `403` unless the server's embedder grants it to this request; `400` with `scope`.
             * @default false
             */
            all_scopes?: boolean;
            /** @description Only these jobs: each its name, or its id when it has none (default: every job of the scope). */
            job?: string[];
            /** @description Only this run of the name. */
            run?: number;
            /**
             * @description `stdout`, `stderr` or `both`.
             * @default both
             * @enum {string}
             */
            stream?: "stdout" | "stderr" | "both";
            /** @description Lines at or after this time: `10m`, `2h` or RFC 3339. */
            since?: string;
            /** @description Lines before this time. */
            until?: string;
            /** @description Only the fields of the lines this query takes. */
            query?: string;
            /** @description From an answer that said `more`: read the rest. */
            cursor?: string;
        };
    };
    responses: never;
    parameters: {
        /** @description The job namespace; `id` is unique within one. Default `""`. */
        scope: string;
        /** @description The scope to act on. Must be present, even empty: a bare `DELETE /v1/jobs` is `400 missing_scope`. */
        scopeRequired: string;
        /** @description The job's id. */
        jobId: string;
        /** @description Seconds between heartbeats on a stream (or leading spaces on a long one-shot). Out of range or absent: 5. */
        keepalive: number;
        /** @description Wait this long after SIGTERM before SIGKILL. */
        graceMs: number;
        /** @description The incarnation (`mark`) the caller means; another incarnation under the same id is left alone. */
        mark: string;
        /** @description Absolute, or relative to execd's root. Symlinks are followed. Runs as the identity commands run as. */
        path: string;
    };
    requestBodies: never;
    headers: never;
    pathItems: never;
}
export type $defs = Record<string, never>;
export interface operations {
    exec: {
        parameters: {
            query?: never;
            header?: {
                /** @description Seconds between heartbeats on a stream (or leading spaces on a long one-shot). Out of range or absent: 5. */
                "Keepalive-Ping-Interval"?: components["parameters"]["keepalive"];
            };
            path?: never;
            cookie?: never;
        };
        requestBody: {
            content: {
                "application/json": components["schemas"]["ExecRequest"];
            };
        };
        responses: {
            /** @description The command ran. One-shot: `ExecResult`. `stream:true`: NDJSON frames (`Frame`). */
            200: {
                headers: {
                    [name: string]: unknown;
                };
                content: {
                    "application/json": components["schemas"]["ExecResult"];
                    "application/x-ndjson": components["schemas"]["Frame"];
                };
            };
            /** @description The body is not valid: bad base64 `stdin`, `stdin` with `stream:true`, an `env` rule broken, a wrong type, an unknown member. Error codes: `invalid_request`, `unknown_field`. */
            400: {
                headers: {
                    [name: string]: unknown;
                };
                content: {
                    "application/json": components["schemas"]["Error"];
                };
            };
            /** @description Missing or wrong bearer token. Error codes: `unauthorized`. */
            401: {
                headers: {
                    [name: string]: unknown;
                };
                content: {
                    "application/json": components["schemas"]["Error"];
                };
            };
            /** @description The request body is over the server's limit. Error codes: `too_large`. */
            413: {
                headers: {
                    [name: string]: unknown;
                };
                content: {
                    "application/json": components["schemas"]["Error"];
                };
            };
            /** @description The command ran but its output was over the 16 MiB cap and was discarded; narrow the output. Error codes: `output_too_large`. */
            422: {
                headers: {
                    [name: string]: unknown;
                };
                content: {
                    "application/json": components["schemas"]["Error"];
                };
            };
            /** @description Try again: the server is full or retiring. Error codes: `overloaded`, `retiring`. */
            503: {
                headers: {
                    /** @description Seconds to wait before retrying. */
                    "Retry-After": number;
                    [name: string]: unknown;
                };
                content: {
                    "application/json": components["schemas"]["Error"];
                };
            };
        };
    };
    listJobs: {
        parameters: {
            query?: {
                /** @description The job namespace; `id` is unique within one. Default `""`. */
                scope?: components["parameters"]["scope"];
            };
            header?: never;
            path?: never;
            cookie?: never;
        };
        requestBody?: never;
        responses: {
            /** @description The jobs. */
            200: {
                headers: {
                    [name: string]: unknown;
                };
                content: {
                    "application/json": components["schemas"]["JobList"];
                };
            };
            /** @description Invalid query. Error codes: `invalid_request`. */
            400: {
                headers: {
                    [name: string]: unknown;
                };
                content: {
                    "application/json": components["schemas"]["Error"];
                };
            };
            /** @description Missing or wrong bearer token. Error codes: `unauthorized`. */
            401: {
                headers: {
                    [name: string]: unknown;
                };
                content: {
                    "application/json": components["schemas"]["Error"];
                };
            };
            /** @description Try again: the server is full or retiring. Error codes: `overloaded`, `retiring`. */
            503: {
                headers: {
                    /** @description Seconds to wait before retrying. */
                    "Retry-After": number;
                    [name: string]: unknown;
                };
                content: {
                    "application/json": components["schemas"]["Error"];
                };
            };
        };
    };
    startJob: {
        parameters: {
            query?: {
                /** @description The job namespace; `id` is unique within one. Default `""`. */
                scope?: components["parameters"]["scope"];
            };
            header?: {
                /** @description Makes the start safe to retry. */
                "Idempotency-Key"?: string;
                /** @description Seconds between heartbeats on a stream (or leading spaces on a long one-shot). Out of range or absent: 5. */
                "Keepalive-Ping-Interval"?: components["parameters"]["keepalive"];
            };
            path?: never;
            cookie?: never;
        };
        requestBody: {
            content: {
                "application/json": components["schemas"]["JobStartRequest"];
            };
        };
        responses: {
            /** @description Started (or replayed). `JobStarted`; with `hold:true`, NDJSON whose first frame is that object and the rest are `Frame`s. */
            201: {
                headers: {
                    [name: string]: unknown;
                };
                content: {
                    "application/json": components["schemas"]["JobStarted"];
                    "application/x-ndjson": components["schemas"]["Frame"];
                };
            };
            /** @description The request is not valid. Error codes: `invalid_job_id`, `invalid_idempotency_key`, `invalid_pty`, `invalid_retain_bytes`, `invalid_request`, `unknown_field`. */
            400: {
                headers: {
                    [name: string]: unknown;
                };
                content: {
                    "application/json": components["schemas"]["Error"];
                };
            };
            /** @description Missing or wrong bearer token. Error codes: `unauthorized`. */
            401: {
                headers: {
                    [name: string]: unknown;
                };
                content: {
                    "application/json": components["schemas"]["Error"];
                };
            };
            /** @description The id or key conflicts, or `retain_bytes` does not fit beside the running jobs. Error codes: `job_exists`, `key_conflict`, `retain_over_budget`. */
            409: {
                headers: {
                    [name: string]: unknown;
                };
                content: {
                    "application/json": components["schemas"]["Error"];
                };
            };
            /** @description The request body is over the server's limit. Error codes: `too_large`. */
            413: {
                headers: {
                    [name: string]: unknown;
                };
                content: {
                    "application/json": components["schemas"]["Error"];
                };
            };
            /** @description The command could not be spawned; the message says why. Error codes: `spawn_failed`. */
            500: {
                headers: {
                    [name: string]: unknown;
                };
                content: {
                    "application/json": components["schemas"]["Error"];
                };
            };
            /** @description No terminal is free, or the server is full or retiring. Error codes: `no_terminal_free`, `overloaded`, `retiring`. */
            503: {
                headers: {
                    /** @description Seconds to wait before retrying. */
                    "Retry-After": number;
                    [name: string]: unknown;
                };
                content: {
                    "application/json": components["schemas"]["Error"];
                };
            };
            /** @description No disk to record the job. Error codes: `disk_full`. */
            507: {
                headers: {
                    [name: string]: unknown;
                };
                content: {
                    "application/json": components["schemas"]["Error"];
                };
            };
        };
    };
    wipeJobs: {
        parameters: {
            query: {
                /** @description The scope to act on. Must be present, even empty: a bare `DELETE /v1/jobs` is `400 missing_scope`. */
                scope: components["parameters"]["scopeRequired"];
                /** @description Wait this long after SIGTERM before SIGKILL. */
                grace_ms?: components["parameters"]["graceMs"];
            };
            header?: never;
            path?: never;
            cookie?: never;
        };
        requestBody?: never;
        responses: {
            /** @description Done. Jobs that outlived the kill are listed. */
            200: {
                headers: {
                    [name: string]: unknown;
                };
                content: {
                    "application/json": components["schemas"]["Survivors"];
                };
            };
            /** @description `scope` is missing. Error codes: `missing_scope`. */
            400: {
                headers: {
                    [name: string]: unknown;
                };
                content: {
                    "application/json": components["schemas"]["Error"];
                };
            };
            /** @description Missing or wrong bearer token. Error codes: `unauthorized`. */
            401: {
                headers: {
                    [name: string]: unknown;
                };
                content: {
                    "application/json": components["schemas"]["Error"];
                };
            };
            /** @description Try again: the server is full or retiring. Error codes: `overloaded`, `retiring`. */
            503: {
                headers: {
                    /** @description Seconds to wait before retrying. */
                    "Retry-After": number;
                    [name: string]: unknown;
                };
                content: {
                    "application/json": components["schemas"]["Error"];
                };
            };
        };
    };
    getJob: {
        parameters: {
            query?: {
                /** @description The job namespace; `id` is unique within one. Default `""`. */
                scope?: components["parameters"]["scope"];
            };
            header?: never;
            path: {
                /** @description The job's id. */
                id: components["parameters"]["jobId"];
            };
            cookie?: never;
        };
        requestBody?: never;
        responses: {
            /** @description The row. */
            200: {
                headers: {
                    [name: string]: unknown;
                };
                content: {
                    "application/json": components["schemas"]["Job"];
                };
            };
            /** @description Missing or wrong bearer token. Error codes: `unauthorized`. */
            401: {
                headers: {
                    [name: string]: unknown;
                };
                content: {
                    "application/json": components["schemas"]["Error"];
                };
            };
            /** @description No such job. Error codes: `job_not_found`. */
            404: {
                headers: {
                    [name: string]: unknown;
                };
                content: {
                    "application/json": components["schemas"]["Error"];
                };
            };
            /** @description Try again: the server is full or retiring. Error codes: `overloaded`, `retiring`. */
            503: {
                headers: {
                    /** @description Seconds to wait before retrying. */
                    "Retry-After": number;
                    [name: string]: unknown;
                };
                content: {
                    "application/json": components["schemas"]["Error"];
                };
            };
        };
    };
    deleteJob: {
        parameters: {
            query?: {
                /** @description The job namespace; `id` is unique within one. Default `""`. */
                scope?: components["parameters"]["scope"];
                /** @description Wait this long after SIGTERM before SIGKILL. */
                grace_ms?: components["parameters"]["graceMs"];
                /** @description The incarnation (`mark`) the caller means; another incarnation under the same id is left alone. */
                mark?: components["parameters"]["mark"];
            };
            header?: never;
            path: {
                /** @description The job's id. */
                id: components["parameters"]["jobId"];
            };
            cookie?: never;
        };
        requestBody?: never;
        responses: {
            /** @description The job is gone. */
            204: {
                headers: {
                    [name: string]: unknown;
                };
                content?: never;
            };
            /** @description Missing or wrong bearer token. Error codes: `unauthorized`. */
            401: {
                headers: {
                    [name: string]: unknown;
                };
                content: {
                    "application/json": components["schemas"]["Error"];
                };
            };
            /** @description No such job. Error codes: `job_not_found`. */
            404: {
                headers: {
                    [name: string]: unknown;
                };
                content: {
                    "application/json": components["schemas"]["Error"];
                };
            };
            /** @description The job was left alone. Error codes: `survivors`, `mark_mismatch`. */
            409: {
                headers: {
                    [name: string]: unknown;
                };
                content: {
                    "application/json": components["schemas"]["Error"];
                };
            };
            /** @description Try again: the server is full or retiring. Error codes: `overloaded`, `retiring`. */
            503: {
                headers: {
                    /** @description Seconds to wait before retrying. */
                    "Retry-After": number;
                    [name: string]: unknown;
                };
                content: {
                    "application/json": components["schemas"]["Error"];
                };
            };
        };
    };
    patchJob: {
        parameters: {
            query?: {
                /** @description The job namespace; `id` is unique within one. Default `""`. */
                scope?: components["parameters"]["scope"];
            };
            header?: never;
            path: {
                /** @description The job's id. */
                id: components["parameters"]["jobId"];
            };
            cookie?: never;
        };
        requestBody: {
            content: {
                "application/json": components["schemas"]["JobPatch"];
            };
        };
        responses: {
            /** @description The updated row. */
            200: {
                headers: {
                    [name: string]: unknown;
                };
                content: {
                    "application/json": components["schemas"]["Job"];
                };
            };
            /** @description Invalid value; `kept:false` is refused (keeping is one-way). Error codes: `invalid_pty`, `invalid_notify`, `invalid_request`, `unknown_field`. */
            400: {
                headers: {
                    [name: string]: unknown;
                };
                content: {
                    "application/json": components["schemas"]["Error"];
                };
            };
            /** @description Missing or wrong bearer token. Error codes: `unauthorized`. */
            401: {
                headers: {
                    [name: string]: unknown;
                };
                content: {
                    "application/json": components["schemas"]["Error"];
                };
            };
            /** @description No such job. Error codes: `job_not_found`. */
            404: {
                headers: {
                    [name: string]: unknown;
                };
                content: {
                    "application/json": components["schemas"]["Error"];
                };
            };
            /** @description The job has ended (a resize), it has no terminal, or `mark` names another incarnation. Error codes: `job_ended`, `no_terminal`, `mark_mismatch`, `terminal_hung_up`. */
            409: {
                headers: {
                    [name: string]: unknown;
                };
                content: {
                    "application/json": components["schemas"]["Error"];
                };
            };
            /** @description The request body is over the server's limit. Error codes: `too_large`. */
            413: {
                headers: {
                    [name: string]: unknown;
                };
                content: {
                    "application/json": components["schemas"]["Error"];
                };
            };
            /** @description Try again: the server is full or retiring, or the terminal's keeper is not reading (a resize). Error codes: `overloaded`, `retiring`, `terminal_stalled`. */
            503: {
                headers: {
                    /** @description Seconds to wait before retrying. */
                    "Retry-After": number;
                    [name: string]: unknown;
                };
                content: {
                    "application/json": components["schemas"]["Error"];
                };
            };
        };
    };
    readJobOutput: {
        parameters: {
            query?: {
                /** @description The job namespace; `id` is unique within one. Default `""`. */
                scope?: components["parameters"]["scope"];
                /** @description First byte to read (clamped up to the oldest retained byte). */
                offset?: number;
                /** @description At most this many bytes (default 128 KiB). */
                max?: number;
                /** @description Stream NDJSON until the job ends. */
                follow?: boolean;
                /** @description With `follow`: `false` sends no output, only the end. */
                output?: boolean;
                /** @description The incarnation (`mark`) the caller means; another incarnation under the same id is left alone. */
                mark?: components["parameters"]["mark"];
            };
            header?: {
                /** @description Seconds between heartbeats on a stream (or leading spaces on a long one-shot). Out of range or absent: 5. */
                "Keepalive-Ping-Interval"?: components["parameters"]["keepalive"];
            };
            path: {
                /** @description The job's id. */
                id: components["parameters"]["jobId"];
            };
            cookie?: never;
        };
        requestBody?: never;
        responses: {
            /** @description `JobOutput`; with `follow=true`, NDJSON frames. */
            200: {
                headers: {
                    [name: string]: unknown;
                };
                content: {
                    "application/json": components["schemas"]["JobOutput"];
                    "application/x-ndjson": components["schemas"]["Frame"];
                };
            };
            /** @description A malformed number or boolean. Error codes: `invalid_request`. */
            400: {
                headers: {
                    [name: string]: unknown;
                };
                content: {
                    "application/json": components["schemas"]["Error"];
                };
            };
            /** @description Missing or wrong bearer token. Error codes: `unauthorized`. */
            401: {
                headers: {
                    [name: string]: unknown;
                };
                content: {
                    "application/json": components["schemas"]["Error"];
                };
            };
            /** @description No such job, or `mark` names another incarnation. Error codes: `job_not_found`. */
            404: {
                headers: {
                    [name: string]: unknown;
                };
                content: {
                    "application/json": components["schemas"]["Error"];
                };
            };
            /** @description The output is held and the disk would not give it back at `offset`; ask again from there. Error codes: `internal_error`. */
            500: {
                headers: {
                    [name: string]: unknown;
                };
                content: {
                    "application/json": components["schemas"]["Error"];
                };
            };
            /** @description Try again: the server is full or retiring, or the answers being sent hold all the memory they may. Error codes: `overloaded`, `retiring`, `search_busy`. */
            503: {
                headers: {
                    /** @description Seconds to wait before retrying. */
                    "Retry-After": number;
                    [name: string]: unknown;
                };
                content: {
                    "application/json": components["schemas"]["Error"];
                };
            };
        };
    };
    writeJobStdin: {
        parameters: {
            query?: {
                /** @description The job namespace; `id` is unique within one. Default `""`. */
                scope?: components["parameters"]["scope"];
                /** @description Stream position of the first byte. */
                at?: number;
                /** @description Close stdin after this write. */
                eof?: boolean;
                /** @description Bounds the wait, in milliseconds. Without it a write ahead of `written` waits 30 s for the earlier bytes (the RPC's default, `GAP_WAIT`), then `409 gap`. */
                timeout_ms?: number;
                /** @description The incarnation (`mark`) the caller means; another incarnation under the same id is left alone. */
                mark?: components["parameters"]["mark"];
                /** @description The fence this writer's take was given. Without a take, leave it out. */
                fence?: number;
                /** @description Take the stream instead of writing: no `at`, `eof`, `fence` or body. */
                take?: boolean;
            };
            header?: never;
            path: {
                /** @description The job's id. */
                id: components["parameters"]["jobId"];
            };
            cookie?: never;
        };
        requestBody?: {
            content: {
                "application/octet-stream": string;
            };
        };
        responses: {
            /** @description Accepted. `written` is the stream position now. */
            200: {
                headers: {
                    [name: string]: unknown;
                };
                content: {
                    "application/json": components["schemas"]["StdinResult"];
                };
            };
            /** @description A terminal has no end of input (`eof=true`): write 0x04. Error codes: `terminal_has_no_eof`, `invalid_request`, `unknown_field`. */
            400: {
                headers: {
                    [name: string]: unknown;
                };
                content: {
                    "application/json": components["schemas"]["Error"];
                };
            };
            /** @description Missing or wrong bearer token. Error codes: `unauthorized`. */
            401: {
                headers: {
                    [name: string]: unknown;
                };
                content: {
                    "application/json": components["schemas"]["Error"];
                };
            };
            /** @description No such job. Error codes: `job_not_found`. */
            404: {
                headers: {
                    [name: string]: unknown;
                };
                content: {
                    "application/json": components["schemas"]["Error"];
                };
            };
            /** @description The write cannot land. Error codes: `no_stdin`, `stdin_closed`, `gap`, `terminal_hung_up`, `mark_mismatch`, `stale_writer`. */
            409: {
                headers: {
                    [name: string]: unknown;
                };
                content: {
                    "application/json": components["schemas"]["Error"];
                };
            };
            /** @description The request body is over the server's limit. Error codes: `too_large`. */
            413: {
                headers: {
                    [name: string]: unknown;
                };
                content: {
                    "application/json": components["schemas"]["Error"];
                };
            };
            /** @description Too many writes already wait on this job. Error codes: `too_many_writes`. */
            429: {
                headers: {
                    /** @description Seconds to wait before retrying. */
                    "Retry-After": number;
                    [name: string]: unknown;
                };
                content: {
                    "application/json": components["schemas"]["Error"];
                };
            };
            /** @description Try again: the server is full or retiring, or the terminal's keeper is not reading (the bytes may still land; retry at the same `at`). Error codes: `overloaded`, `retiring`, `terminal_stalled`. */
            503: {
                headers: {
                    /** @description Seconds to wait before retrying. */
                    "Retry-After": number;
                    [name: string]: unknown;
                };
                content: {
                    "application/json": components["schemas"]["Error"];
                };
            };
        };
    };
    signalJob: {
        parameters: {
            query?: {
                /** @description The job namespace; `id` is unique within one. Default `""`. */
                scope?: components["parameters"]["scope"];
            };
            header?: never;
            path: {
                /** @description The job's id. */
                id: components["parameters"]["jobId"];
            };
            cookie?: never;
        };
        requestBody: {
            content: {
                "application/json": components["schemas"]["Signal"];
            };
        };
        responses: {
            /** @description The signal was delivered. */
            204: {
                headers: {
                    [name: string]: unknown;
                };
                content?: never;
            };
            /** @description Not one of the seven signals. Error codes: `unsupported_signal`, `invalid_request`, `unknown_field`. */
            400: {
                headers: {
                    [name: string]: unknown;
                };
                content: {
                    "application/json": components["schemas"]["Error"];
                };
            };
            /** @description Missing or wrong bearer token. Error codes: `unauthorized`. */
            401: {
                headers: {
                    [name: string]: unknown;
                };
                content: {
                    "application/json": components["schemas"]["Error"];
                };
            };
            /** @description No such job. Error codes: `job_not_found`. */
            404: {
                headers: {
                    [name: string]: unknown;
                };
                content: {
                    "application/json": components["schemas"]["Error"];
                };
            };
            /** @description Nothing was signalled: the job has ended, or its process is not spawned yet (a start in flight; retry after `Retry-After`), or `mark` names another incarnation. Error codes: `job_ended`, `job_starting`, `mark_mismatch`. */
            409: {
                headers: {
                    /** @description With `job_starting` only (the process is about to exist): seconds to wait before retrying. `job_ended` has none: a retry cannot succeed. */
                    "Retry-After"?: number;
                    [name: string]: unknown;
                };
                content: {
                    "application/json": components["schemas"]["Error"];
                };
            };
            /** @description The request body is over the server's limit. Error codes: `too_large`. */
            413: {
                headers: {
                    [name: string]: unknown;
                };
                content: {
                    "application/json": components["schemas"]["Error"];
                };
            };
            /** @description Try again: the server is full or retiring. Error codes: `overloaded`, `retiring`. */
            503: {
                headers: {
                    /** @description Seconds to wait before retrying. */
                    "Retry-After": number;
                    [name: string]: unknown;
                };
                content: {
                    "application/json": components["schemas"]["Error"];
                };
            };
        };
    };
    stopJob: {
        parameters: {
            query?: {
                /** @description The job namespace; `id` is unique within one. Default `""`. */
                scope?: components["parameters"]["scope"];
            };
            header?: never;
            path: {
                /** @description The job's id. */
                id: components["parameters"]["jobId"];
            };
            cookie?: never;
        };
        requestBody?: {
            content: {
                "application/json": components["schemas"]["Stop"];
            };
        };
        responses: {
            /** @description Stopped. Survivors, if any. */
            200: {
                headers: {
                    [name: string]: unknown;
                };
                content: {
                    "application/json": components["schemas"]["Survivors"];
                };
            };
            /** @description The request is not valid. Error codes: `invalid_request`, `unknown_field`. */
            400: {
                headers: {
                    [name: string]: unknown;
                };
                content: {
                    "application/json": components["schemas"]["Error"];
                };
            };
            /** @description Missing or wrong bearer token. Error codes: `unauthorized`. */
            401: {
                headers: {
                    [name: string]: unknown;
                };
                content: {
                    "application/json": components["schemas"]["Error"];
                };
            };
            /** @description No such job. Error codes: `job_not_found`. */
            404: {
                headers: {
                    [name: string]: unknown;
                };
                content: {
                    "application/json": components["schemas"]["Error"];
                };
            };
            /** @description `mark` names another incarnation: nothing was stopped. Error codes: `mark_mismatch`. */
            409: {
                headers: {
                    [name: string]: unknown;
                };
                content: {
                    "application/json": components["schemas"]["Error"];
                };
            };
            /** @description The request body is over the server's limit. Error codes: `too_large`. */
            413: {
                headers: {
                    [name: string]: unknown;
                };
                content: {
                    "application/json": components["schemas"]["Error"];
                };
            };
            /** @description Try again: the server is full or retiring. Error codes: `overloaded`, `retiring`. */
            503: {
                headers: {
                    /** @description Seconds to wait before retrying. */
                    "Retry-After": number;
                    [name: string]: unknown;
                };
                content: {
                    "application/json": components["schemas"]["Error"];
                };
            };
        };
    };
    readLogs: {
        parameters: {
            query?: {
                /** @description The job namespace; `id` is unique within one. Default `""`. */
                scope?: components["parameters"]["scope"];
                /** @description Read every scope's jobs, each entry carrying its `scope`. `403` unless the server's embedder grants it to this request; `400` with `scope`. */
                all_scopes?: boolean;
                /** @description Only this job: its name, or its id when it has none. Repeat for several (default: every job of the scope). */
                job?: string[];
                /** @description Only this run of the name. */
                run?: number;
                /** @description `stdout`, `stderr` or `both`. */
                stream?: "stdout" | "stderr" | "both";
                /** @description Only lines this query takes: words and "phrases" (any case), `/regex/`, `field:value` on JSON lines (`level:>=warn`, `status:>=500`), `AND`, `OR`, `-x`. A space means AND. A `+` here is a space. `started`, `exited` and `gap` are always given. */
                query?: string;
                /** @description With each match, up to this many lines before and after it, of the same run and stream. Matching lines then say `match`. */
                context?: number;
                /** @description Only entries from this time on, the time included: how long ago (`30s`, `10m`, `2h`, `7d`) or an RFC 3339 time with its zone. A relative time is fixed when the first request arrives and carried in the `cursor` and `before`; sent again with them it is accepted and the carried time wins. Read oldest first; with `tail`, the newest inside the range. */
                since?: string;
                /** @description Only entries before this time, the time excluded. Written as `since` is. With `follow`, the stream ends once this time has passed and everything before it was given. `400` when it is not after `since`. */
                until?: string;
                /** @description The page of the newest `tail` (default 100) matching lines older than an earlier answer: that answer's `before`, with the same `job`, `run`, `stream`, `query`, `context`, `since`, `until` and scope. Not with `cursor`, `limit` or `follow`. */
                before?: string;
                /** @description Answer `application/x-ndjson` and keep the connection open: entries as they come, a `{"cursor":..}` frame after each batch covering everything before it, `{}` heartbeats, and `{"error":..}` if it must stop. Starts from `cursor`, `since` or `tail` (default 100); with a `cursor`, `tail` and `since` are accepted and the cursor wins. With `until`, ends with a cursor frame saying `end` once it has passed. Not with `follow_ms` or `before`. */
                follow?: boolean;
                /** @description Where to resume: the `cursor` of an earlier answer to the same query (`limit` and `follow_ms` may differ). */
                cursor?: string;
                /** @description The newest this many lines (1 to 10000) and the entries among them, then a `cursor` after them. With none of `cursor`, `limit`, `since`, `before` or `tail`, the read is `tail=100`. Not with `cursor` (but with `follow`, where the cursor wins) or `limit`. The whole tail is one document. A part of a long line counts as a line. */
                tail?: number;
                /** @description With `since` or `cursor` (or alone, from the oldest kept): at most this many lines (1 to 10000; 1000 when absent), oldest first. */
                limit?: number;
                /** @description The same read, and only when that has nothing to give, wait up to this many milliseconds (at most 60000) for an entry to come. */
                follow_ms?: number;
            };
            header?: {
                /** @description Seconds between heartbeats on a stream (or leading spaces on a long one-shot). Out of range or absent: 5. */
                "Keepalive-Ping-Interval"?: components["parameters"]["keepalive"];
            };
            path?: never;
            cookie?: never;
        };
        requestBody?: never;
        responses: {
            /** @description `LogsPage`, or with `follow=true` a stream of `LogsFrame` lines. */
            200: {
                headers: {
                    [name: string]: unknown;
                };
                content: {
                    "application/json": components["schemas"]["LogsPage"];
                    "application/x-ndjson": components["schemas"]["LogsFrame"];
                };
            };
            /** @description A malformed number, an unknown query parameter, or a `cursor`, `stream`, `query` or `context` that is not valid; a `cursor` made with other `scope`, `all_scopes`, `job`, `run`, `stream`, `query` or `context` (`cursor_query_mismatch`: start again without it). A `query` that is not one, or is over 512 bytes, is `invalid_query`: the message says what was expected, and `error.at` is the mistake's place in the query as sent, counted in characters from 0, when that is certain. Error codes: `invalid_request`, `invalid_query`, `cursor_query_mismatch`. */
            400: {
                headers: {
                    [name: string]: unknown;
                };
                content: {
                    "application/json": components["schemas"]["Error"];
                };
            };
            /** @description Missing or wrong bearer token. Error codes: `unauthorized`. */
            401: {
                headers: {
                    [name: string]: unknown;
                };
                content: {
                    "application/json": components["schemas"]["Error"];
                };
            };
            /** @description The token may not read logs. Error codes: `forbidden`. */
            403: {
                headers: {
                    [name: string]: unknown;
                };
                content: {
                    "application/json": components["schemas"]["Error"];
                };
            };
            /** @description The `cursor` is not a position of these jobs (past a job's end). Error codes: `conflict`. */
            409: {
                headers: {
                    [name: string]: unknown;
                };
                content: {
                    "application/json": components["schemas"]["Error"];
                };
            };
            /** @description Kept output could not be read. Nothing past it was given: the same cursor reads it once the disk answers. Error codes: `internal_error`. */
            500: {
                headers: {
                    [name: string]: unknown;
                };
                content: {
                    "application/json": components["schemas"]["Error"];
                };
            };
            /** @description Try again: the server is full or retiring, or other searches held the turn too long (searches run one at a time), or the answers being sent hold all the memory they may (`search_busy` too). Error codes: `overloaded`, `retiring`, `search_busy`. */
            503: {
                headers: {
                    /** @description Seconds to wait before retrying. */
                    "Retry-After": number;
                    [name: string]: unknown;
                };
                content: {
                    "application/json": components["schemas"]["Error"];
                };
            };
        };
    };
    readLogsByBody: {
        parameters: {
            query?: never;
            header?: {
                /** @description Seconds between heartbeats on a stream (or leading spaces on a long one-shot). Out of range or absent: 5. */
                "Keepalive-Ping-Interval"?: components["parameters"]["keepalive"];
            };
            path?: never;
            cookie?: never;
        };
        requestBody: {
            content: {
                "application/json": components["schemas"]["LogsRequest"];
            };
        };
        responses: {
            /** @description `LogsPage`, or with `follow=true` a stream of `LogsFrame` lines. */
            200: {
                headers: {
                    [name: string]: unknown;
                };
                content: {
                    "application/json": components["schemas"]["LogsPage"];
                    "application/x-ndjson": components["schemas"]["LogsFrame"];
                };
            };
            /** @description A malformed number, any query parameter, or a `cursor`, `stream`, `query` or `context` that is not valid; a `cursor` made with other `scope`, `all_scopes`, `job`, `run`, `stream`, `query` or `context` (`cursor_query_mismatch`: start again without it). A `query` that is not one, or is over 512 bytes, is `invalid_query`: the message says what was expected, and `error.at` is the mistake's place in the query as sent, counted in characters from 0, when that is certain. A member the route does not have is `unknown_field`. Error codes: `invalid_request`, `unknown_field`, `invalid_query`, `cursor_query_mismatch`. */
            400: {
                headers: {
                    [name: string]: unknown;
                };
                content: {
                    "application/json": components["schemas"]["Error"];
                };
            };
            /** @description Missing or wrong bearer token. Error codes: `unauthorized`. */
            401: {
                headers: {
                    [name: string]: unknown;
                };
                content: {
                    "application/json": components["schemas"]["Error"];
                };
            };
            /** @description The token may not read logs. Error codes: `forbidden`. */
            403: {
                headers: {
                    [name: string]: unknown;
                };
                content: {
                    "application/json": components["schemas"]["Error"];
                };
            };
            /** @description The `cursor` is not a position of these jobs (past a job's end). Error codes: `conflict`. */
            409: {
                headers: {
                    [name: string]: unknown;
                };
                content: {
                    "application/json": components["schemas"]["Error"];
                };
            };
            /** @description The body is over 1 MiB or the server's limit. Error codes: `too_large`. */
            413: {
                headers: {
                    [name: string]: unknown;
                };
                content: {
                    "application/json": components["schemas"]["Error"];
                };
            };
            /** @description Kept output could not be read. Nothing past it was given: the same cursor reads it once the disk answers. Error codes: `internal_error`. */
            500: {
                headers: {
                    [name: string]: unknown;
                };
                content: {
                    "application/json": components["schemas"]["Error"];
                };
            };
            /** @description Try again: the server is full or retiring, or other searches held the turn too long (searches run one at a time), or the answers being sent hold all the memory they may (`search_busy` too). Error codes: `overloaded`, `retiring`, `search_busy`. */
            503: {
                headers: {
                    /** @description Seconds to wait before retrying. */
                    "Retry-After": number;
                    [name: string]: unknown;
                };
                content: {
                    "application/json": components["schemas"]["Error"];
                };
            };
        };
    };
    readLogFields: {
        parameters: {
            query?: {
                /** @description The job namespace; `id` is unique within one. Default `""`. */
                scope?: components["parameters"]["scope"];
                /** @description Read every scope's jobs, each entry carrying its `scope`. `403` unless the server's embedder grants it to this request; `400` with `scope`. */
                all_scopes?: boolean;
                /** @description Only this job: its name, or its id when it has none. Repeat for several (default: every job of the scope). */
                job?: string[];
                /** @description Only this run of the name. */
                run?: number;
                /** @description `stdout`, `stderr` or `both`. */
                stream?: "stdout" | "stderr" | "both";
                /** @description Lines at or after this time: `10m`, `2h` or RFC 3339. */
                since?: string;
                /** @description Lines before this time. */
                until?: string;
                /** @description Only the fields of the lines this query takes. */
                query?: string;
                /** @description From an answer that said `more`: read the rest. */
                cursor?: string;
            };
            header?: never;
            path?: never;
            cookie?: never;
        };
        requestBody?: never;
        responses: {
            /** @description `LogFields`. */
            200: {
                headers: {
                    [name: string]: unknown;
                };
                content: {
                    "application/json": components["schemas"]["LogFields"];
                };
            };
            /** @description A malformed or unknown parameter or member, a calculation that is refused, a `query` that is not one (`invalid_query`: `error.at` is the mistake's place in it, counted in characters from 0, when that is certain), or a `cursor` made by other filters or another window (`cursor_query_mismatch`: start again without it). Error codes: `invalid_request`, `invalid_query`, `unknown_field`, `cursor_query_mismatch`. */
            400: {
                headers: {
                    [name: string]: unknown;
                };
                content: {
                    "application/json": components["schemas"]["Error"];
                };
            };
            /** @description Missing or wrong bearer token. Error codes: `unauthorized`. */
            401: {
                headers: {
                    [name: string]: unknown;
                };
                content: {
                    "application/json": components["schemas"]["Error"];
                };
            };
            /** @description The token may not read logs. Error codes: `forbidden`. */
            403: {
                headers: {
                    [name: string]: unknown;
                };
                content: {
                    "application/json": components["schemas"]["Error"];
                };
            };
            /** @description The `cursor` is not a position of these jobs (past a job's end). Error codes: `conflict`. */
            409: {
                headers: {
                    [name: string]: unknown;
                };
                content: {
                    "application/json": components["schemas"]["Error"];
                };
            };
            /** @description Kept output could not be read: nothing is counted. Error codes: `internal_error`. */
            500: {
                headers: {
                    [name: string]: unknown;
                };
                content: {
                    "application/json": components["schemas"]["Error"];
                };
            };
            /** @description Try again: another search is running, the answers being sent hold all the memory they may, or the server is full or retiring. Error codes: `search_busy`, `overloaded`, `retiring`. */
            503: {
                headers: {
                    /** @description Seconds to wait before retrying. */
                    "Retry-After": number;
                    [name: string]: unknown;
                };
                content: {
                    "application/json": components["schemas"]["Error"];
                };
            };
        };
    };
    readLogFieldsByBody: {
        parameters: {
            query?: never;
            header?: never;
            path?: never;
            cookie?: never;
        };
        requestBody: {
            content: {
                "application/json": components["schemas"]["LogFieldsRequest"];
            };
        };
        responses: {
            /** @description `LogFields`. */
            200: {
                headers: {
                    [name: string]: unknown;
                };
                content: {
                    "application/json": components["schemas"]["LogFields"];
                };
            };
            /** @description A malformed or unknown parameter or member, a calculation that is refused, a `query` that is not one (`invalid_query`: `error.at` is the mistake's place in it, counted in characters from 0, when that is certain), or a `cursor` made by other filters or another window (`cursor_query_mismatch`: start again without it). A member the route does not have is `unknown_field`. Error codes: `invalid_request`, `unknown_field`, `invalid_query`, `cursor_query_mismatch`. */
            400: {
                headers: {
                    [name: string]: unknown;
                };
                content: {
                    "application/json": components["schemas"]["Error"];
                };
            };
            /** @description Missing or wrong bearer token. Error codes: `unauthorized`. */
            401: {
                headers: {
                    [name: string]: unknown;
                };
                content: {
                    "application/json": components["schemas"]["Error"];
                };
            };
            /** @description The token may not read logs. Error codes: `forbidden`. */
            403: {
                headers: {
                    [name: string]: unknown;
                };
                content: {
                    "application/json": components["schemas"]["Error"];
                };
            };
            /** @description The `cursor` is not a position of these jobs (past a job's end). Error codes: `conflict`. */
            409: {
                headers: {
                    [name: string]: unknown;
                };
                content: {
                    "application/json": components["schemas"]["Error"];
                };
            };
            /** @description The body is over 1 MiB or the server's limit. Error codes: `too_large`. */
            413: {
                headers: {
                    [name: string]: unknown;
                };
                content: {
                    "application/json": components["schemas"]["Error"];
                };
            };
            /** @description Kept output could not be read: nothing is counted. Error codes: `internal_error`. */
            500: {
                headers: {
                    [name: string]: unknown;
                };
                content: {
                    "application/json": components["schemas"]["Error"];
                };
            };
            /** @description Try again: another search is running, the answers being sent hold all the memory they may, or the server is full or retiring. Error codes: `search_busy`, `overloaded`, `retiring`. */
            503: {
                headers: {
                    /** @description Seconds to wait before retrying. */
                    "Retry-After": number;
                    [name: string]: unknown;
                };
                content: {
                    "application/json": components["schemas"]["Error"];
                };
            };
        };
    };
    aggregateLogs: {
        parameters: {
            query?: {
                /** @description The job namespace; `id` is unique within one. Default `""`. */
                scope?: components["parameters"]["scope"];
                /** @description Read every scope's jobs, each entry carrying its `scope`. `403` unless the server's embedder grants it to this request; `400` with `scope`. */
                all_scopes?: boolean;
            };
            header?: never;
            path?: never;
            cookie?: never;
        };
        requestBody: {
            content: {
                "application/json": components["schemas"]["LogAggregationRequest"];
            };
        };
        responses: {
            /** @description `LogAggregation`. */
            200: {
                headers: {
                    [name: string]: unknown;
                };
                content: {
                    "application/json": components["schemas"]["LogAggregation"];
                };
            };
            /** @description A malformed or unknown parameter or member, a calculation that is refused, a `query` that is not one (`invalid_query`: `error.at` is the mistake's place in it, counted in characters from 0, when that is certain), or a `cursor` made by other filters or another window (`cursor_query_mismatch`: start again without it). Error codes: `invalid_request`, `invalid_query`, `unknown_field`, `cursor_query_mismatch`. */
            400: {
                headers: {
                    [name: string]: unknown;
                };
                content: {
                    "application/json": components["schemas"]["Error"];
                };
            };
            /** @description Missing or wrong bearer token. Error codes: `unauthorized`. */
            401: {
                headers: {
                    [name: string]: unknown;
                };
                content: {
                    "application/json": components["schemas"]["Error"];
                };
            };
            /** @description The token may not read logs. Error codes: `forbidden`. */
            403: {
                headers: {
                    [name: string]: unknown;
                };
                content: {
                    "application/json": components["schemas"]["Error"];
                };
            };
            /** @description The `cursor` is not a position of these jobs (past a job's end). Error codes: `conflict`. */
            409: {
                headers: {
                    [name: string]: unknown;
                };
                content: {
                    "application/json": components["schemas"]["Error"];
                };
            };
            /** @description Kept output could not be read: nothing is counted. Error codes: `internal_error`. */
            500: {
                headers: {
                    [name: string]: unknown;
                };
                content: {
                    "application/json": components["schemas"]["Error"];
                };
            };
            /** @description Try again: another search is running, the answers being sent hold all the memory they may, or the server is full or retiring. Error codes: `search_busy`, `overloaded`, `retiring`. */
            503: {
                headers: {
                    /** @description Seconds to wait before retrying. */
                    "Retry-After": number;
                    [name: string]: unknown;
                };
                content: {
                    "application/json": components["schemas"]["Error"];
                };
            };
        };
    };
    readFile: {
        parameters: {
            query: {
                /** @description Absolute, or relative to execd's root. Symlinks are followed. Runs as the identity commands run as. */
                path: components["parameters"]["path"];
                /** @description `false`: nothing is hashed, so the answer does not wait for the whole file to be read, and no `ETag` is sent. Not with `If-Match`, `If-None-Match` or `If-Range` (`400`). */
                etag?: boolean;
            };
            header?: {
                /** @description A single byte range. */
                Range?: string;
                /** @description The ETag the client has: `Range` is served only if it is the file's now (a strong match; a weak tag or a date never is), else the whole file. */
                "If-Range"?: string;
            };
            path?: never;
            cookie?: never;
        };
        requestBody?: never;
        responses: {
            /** @description The bytes. */
            200: {
                headers: {
                    /** @description Strong validator; send it as `If-Match`. */
                    ETag?: string;
                    /** @description Always `bytes`. */
                    "Accept-Ranges": string;
                    /** @description The file's size. */
                    "Content-Length": number;
                    [name: string]: unknown;
                };
                content: {
                    "application/octet-stream": string;
                };
            };
            /** @description The requested range. */
            206: {
                headers: {
                    /** @description Strong validator; send it as `If-Match`. */
                    ETag?: string;
                    /** @description The range and the file's size. */
                    "Content-Range": string;
                    [name: string]: unknown;
                };
                content: {
                    "application/octet-stream": string;
                };
            };
            /** @description `If-None-Match` names the file's current `ETag`: nothing is sent. */
            304: {
                headers: {
                    /** @description Strong validator; send it as `If-Match`. */
                    ETag: string;
                    [name: string]: unknown;
                };
                content?: never;
            };
            /** @description No `path`, the path is a directory or another thing that is not a regular file, it goes through a file, or it states no size and holds more than 16 MiB. Error codes: `missing_path`, `is_directory`, `not_a_directory`, `invalid_request`. Also a bad `etag`, or `etag=false` with a condition header. */
            400: {
                headers: {
                    [name: string]: unknown;
                };
                content: {
                    "application/json": components["schemas"]["Error"];
                };
            };
            /** @description Missing or wrong bearer token. Error codes: `unauthorized`. */
            401: {
                headers: {
                    [name: string]: unknown;
                };
                content: {
                    "application/json": components["schemas"]["Error"];
                };
            };
            /** @description Not permitted as the run-as user. Error codes: `permission_denied`. */
            403: {
                headers: {
                    [name: string]: unknown;
                };
                content: {
                    "application/json": components["schemas"]["Error"];
                };
            };
            /** @description No such file. Error codes: `not_found`. */
            404: {
                headers: {
                    [name: string]: unknown;
                };
                content: {
                    "application/json": components["schemas"]["Error"];
                };
            };
            /** @description The range is outside the file; `Content-Range: bytes *\/<size>`. Error codes: `range_not_satisfiable`. */
            416: {
                headers: {
                    [name: string]: unknown;
                };
                content: {
                    "application/json": components["schemas"]["Error"];
                };
            };
            /** @description Try again: the server is full or retiring. Error codes: `overloaded`, `retiring`. */
            503: {
                headers: {
                    /** @description Seconds to wait before retrying. */
                    "Retry-After": number;
                    [name: string]: unknown;
                };
                content: {
                    "application/json": components["schemas"]["Error"];
                };
            };
        };
    };
    writeFile: {
        parameters: {
            query: {
                /** @description Absolute, or relative to execd's root. Symlinks are followed. Runs as the identity commands run as. */
                path: components["parameters"]["path"];
                /** @description `true`: the body is frames, each a `u32` big-endian length and that many bytes of the file, a zero length last. The file is written only if the closing frame arrived, nothing follows it, and the body then ended (`400 invalid_framing`, target unchanged). An execd that does not know this parameter refuses the request (`400 invalid_request`). */
                framed?: boolean;
            };
            header?: {
                /** @description Write only if the file's ETag is this. */
                "If-Match"?: string;
                /** @description `*`: create only. */
                "If-None-Match"?: "*";
            };
            path?: never;
            cookie?: never;
        };
        requestBody?: {
            content: {
                "application/octet-stream": string;
            };
        };
        responses: {
            /** @description Replaced an existing file. The new stat. */
            200: {
                headers: {
                    /** @description Strong validator; send it as `If-Match`. */
                    ETag: string;
                    [name: string]: unknown;
                };
                content: {
                    "application/json": components["schemas"]["Stat"];
                };
            };
            /** @description Created. The new stat. */
            201: {
                headers: {
                    /** @description Strong validator; send it as `If-Match`. */
                    ETag: string;
                    [name: string]: unknown;
                };
                content: {
                    "application/json": components["schemas"]["Stat"];
                };
            };
            /** @description No `path`, or the path is a directory or another thing that is not a regular file, or runs through a file; or a framed body that ends before its closing frame or goes on after it. Error codes: `missing_path`, `is_directory`, `not_a_directory`, `invalid_framing`, `invalid_request`, `unknown_field`. */
            400: {
                headers: {
                    [name: string]: unknown;
                };
                content: {
                    "application/json": components["schemas"]["Error"];
                };
            };
            /** @description Missing or wrong bearer token. Error codes: `unauthorized`. */
            401: {
                headers: {
                    [name: string]: unknown;
                };
                content: {
                    "application/json": components["schemas"]["Error"];
                };
            };
            /** @description Not permitted as the run-as user, or the replaced file's owner, group or attributes cannot be kept. Error codes: `permission_denied`. */
            403: {
                headers: {
                    [name: string]: unknown;
                };
                content: {
                    "application/json": components["schemas"]["Error"];
                };
            };
            /** @description No part of the body arrived for 60 seconds. Nothing was changed. Error codes: `request_timeout`. */
            408: {
                headers: {
                    [name: string]: unknown;
                };
                content: {
                    "application/json": components["schemas"]["Error"];
                };
            };
            /** @description `If-Match` or `If-None-Match` did not hold. Error codes: `precondition_failed`. */
            412: {
                headers: {
                    [name: string]: unknown;
                };
                content: {
                    "application/json": components["schemas"]["Error"];
                };
            };
            /** @description Try again: the server is full or retiring, or a failed archive upload over this path cannot yet be retired (execd keeps trying). Error codes: `overloaded`, `retiring`, `path_stuck`. */
            503: {
                headers: {
                    /** @description Seconds to wait before retrying. */
                    "Retry-After": number;
                    [name: string]: unknown;
                };
                content: {
                    "application/json": components["schemas"]["Error"];
                };
            };
            /** @description The sandbox's disk (or the user's quota) is full: no room for the bytes or the directory entries. The target is unchanged and no temporary file is left. Error codes: `disk_full`. */
            507: {
                headers: {
                    [name: string]: unknown;
                };
                content: {
                    "application/json": components["schemas"]["Error"];
                };
            };
        };
    };
    deleteFile: {
        parameters: {
            query: {
                /** @description Absolute, or relative to execd's root. Symlinks are followed. Runs as the identity commands run as. */
                path: components["parameters"]["path"];
                /** @description Required for a non-empty directory. */
                recursive?: boolean;
            };
            header?: never;
            path?: never;
            cookie?: never;
        };
        requestBody?: never;
        responses: {
            /** @description Removed. */
            204: {
                headers: {
                    [name: string]: unknown;
                };
                content?: never;
            };
            /** @description No `path`. Error codes: `missing_path`. */
            400: {
                headers: {
                    [name: string]: unknown;
                };
                content: {
                    "application/json": components["schemas"]["Error"];
                };
            };
            /** @description Missing or wrong bearer token. Error codes: `unauthorized`. */
            401: {
                headers: {
                    [name: string]: unknown;
                };
                content: {
                    "application/json": components["schemas"]["Error"];
                };
            };
            /** @description Not permitted as the run-as user. Error codes: `permission_denied`. */
            403: {
                headers: {
                    [name: string]: unknown;
                };
                content: {
                    "application/json": components["schemas"]["Error"];
                };
            };
            /** @description No such path. Error codes: `not_found`. */
            404: {
                headers: {
                    [name: string]: unknown;
                };
                content: {
                    "application/json": components["schemas"]["Error"];
                };
            };
            /** @description A non-empty directory without `recursive=true`. Error codes: `directory_not_empty`. */
            409: {
                headers: {
                    [name: string]: unknown;
                };
                content: {
                    "application/json": components["schemas"]["Error"];
                };
            };
            /** @description Try again: the server is full or retiring, or a failed archive upload over this path cannot yet be retired (execd keeps trying). Error codes: `overloaded`, `retiring`, `path_stuck`. */
            503: {
                headers: {
                    /** @description Seconds to wait before retrying. */
                    "Retry-After": number;
                    [name: string]: unknown;
                };
                content: {
                    "application/json": components["schemas"]["Error"];
                };
            };
        };
    };
    statFile: {
        parameters: {
            query: {
                /** @description Absolute, or relative to execd's root. Symlinks are followed. Runs as the identity commands run as. */
                path: components["parameters"]["path"];
                /** @description `false`: nothing is hashed, so the answer does not wait for the whole file to be read, and no `ETag` is sent. Not with `If-Match`, `If-None-Match` or `If-Range` (`400`). */
                etag?: boolean;
            };
            header?: never;
            path?: never;
            cookie?: never;
        };
        requestBody?: never;
        responses: {
            /** @description The path's stat. */
            200: {
                headers: {
                    /** @description Strong validator; send it as `If-Match`. */
                    ETag?: string;
                    [name: string]: unknown;
                };
                content: {
                    "application/json": components["schemas"]["Stat"];
                };
            };
            /** @description No `path`, or the path runs through a file. Error codes: `invalid_request`, `missing_path`, `not_a_directory`. Also a bad `etag`, or `etag=false` with a condition header. */
            400: {
                headers: {
                    [name: string]: unknown;
                };
                content: {
                    "application/json": components["schemas"]["Error"];
                };
            };
            /** @description Missing or wrong bearer token. Error codes: `unauthorized`. */
            401: {
                headers: {
                    [name: string]: unknown;
                };
                content: {
                    "application/json": components["schemas"]["Error"];
                };
            };
            /** @description Not permitted as the run-as user. Error codes: `permission_denied`. */
            403: {
                headers: {
                    [name: string]: unknown;
                };
                content: {
                    "application/json": components["schemas"]["Error"];
                };
            };
            /** @description No such path. Error codes: `not_found`. */
            404: {
                headers: {
                    [name: string]: unknown;
                };
                content: {
                    "application/json": components["schemas"]["Error"];
                };
            };
            /** @description Try again: the server is full or retiring. Error codes: `overloaded`, `retiring`. */
            503: {
                headers: {
                    /** @description Seconds to wait before retrying. */
                    "Retry-After": number;
                    [name: string]: unknown;
                };
                content: {
                    "application/json": components["schemas"]["Error"];
                };
            };
        };
    };
    listFiles: {
        parameters: {
            query: {
                /** @description Absolute, or relative to execd's root. Symlinks are followed. Runs as the identity commands run as. */
                path: components["parameters"]["path"];
                /** @description Filter entries; `!x` excludes. */
                glob?: string;
                /** @description How deep to descend. */
                depth?: number;
                /** @description At most this many entries. */
                limit?: number;
                /** @description `false`: entries the ignore files (`.gitignore`, `.ignore`, `.git/info/exclude`) name are listed too, and `.git`. */
                ignore?: boolean;
            };
            header?: never;
            path?: never;
            cookie?: never;
        };
        requestBody?: never;
        responses: {
            /** @description The entries. */
            200: {
                headers: {
                    [name: string]: unknown;
                };
                content: {
                    "application/json": components["schemas"]["FileList"];
                };
            };
            /** @description No `path`, a bad glob, a malformed number, a `limit` outside 1 to 10000 (never clamped), or the path runs through a file. Error codes: `missing_path`, `invalid_query`, `invalid_request`, `not_a_directory`. */
            400: {
                headers: {
                    [name: string]: unknown;
                };
                content: {
                    "application/json": components["schemas"]["Error"];
                };
            };
            /** @description Missing or wrong bearer token. Error codes: `unauthorized`. */
            401: {
                headers: {
                    [name: string]: unknown;
                };
                content: {
                    "application/json": components["schemas"]["Error"];
                };
            };
            /** @description Not permitted as the run-as user. Error codes: `permission_denied`. */
            403: {
                headers: {
                    [name: string]: unknown;
                };
                content: {
                    "application/json": components["schemas"]["Error"];
                };
            };
            /** @description No such path. Error codes: `not_found`. */
            404: {
                headers: {
                    [name: string]: unknown;
                };
                content: {
                    "application/json": components["schemas"]["Error"];
                };
            };
            /** @description Try again: the server is full or retiring. Error codes: `overloaded`, `retiring`. */
            503: {
                headers: {
                    /** @description Seconds to wait before retrying. */
                    "Retry-After": number;
                    [name: string]: unknown;
                };
                content: {
                    "application/json": components["schemas"]["Error"];
                };
            };
        };
    };
    searchFiles: {
        parameters: {
            query: {
                /** @description Absolute, or relative to execd's root. Symlinks are followed. Runs as the identity commands run as. */
                path: components["parameters"]["path"];
                /** @description The pattern. */
                q: string;
                /** @description Treat `q` as plain text. */
                literal?: boolean;
                /** @description Case-insensitive. */
                ignore_case?: boolean;
                /** @description Only matching files; `!x` excludes. */
                glob?: string;
                /** @description Context lines before a match. */
                before?: number;
                /** @description Context lines after a match. */
                after?: number;
                /** @description At most this many lines. */
                limit?: number;
                /** @description `false`: files the ignore files (`.gitignore`, `.ignore`, `.git/info/exclude`) name are searched too, and `.git`. */
                ignore?: boolean;
            };
            header?: never;
            path?: never;
            cookie?: never;
        };
        requestBody?: never;
        responses: {
            /** @description The matches. */
            200: {
                headers: {
                    [name: string]: unknown;
                };
                content: {
                    "application/json": components["schemas"]["FileSearch"];
                };
            };
            /** @description No `path` or `q`, a `path` that is neither a directory nor a regular file, a bad regex or glob, or a malformed number or out-of-range `limit`. Error codes: `missing_path`, `invalid_query`, `invalid_request`, `not_a_directory`. */
            400: {
                headers: {
                    [name: string]: unknown;
                };
                content: {
                    "application/json": components["schemas"]["Error"];
                };
            };
            /** @description Missing or wrong bearer token. Error codes: `unauthorized`. */
            401: {
                headers: {
                    [name: string]: unknown;
                };
                content: {
                    "application/json": components["schemas"]["Error"];
                };
            };
            /** @description Not permitted as the run-as user. Error codes: `permission_denied`. */
            403: {
                headers: {
                    [name: string]: unknown;
                };
                content: {
                    "application/json": components["schemas"]["Error"];
                };
            };
            /** @description No such path. Error codes: `not_found`. */
            404: {
                headers: {
                    [name: string]: unknown;
                };
                content: {
                    "application/json": components["schemas"]["Error"];
                };
            };
            /** @description Try again: the server is full or retiring. Error codes: `overloaded`, `retiring`. */
            503: {
                headers: {
                    /** @description Seconds to wait before retrying. */
                    "Retry-After": number;
                    [name: string]: unknown;
                };
                content: {
                    "application/json": components["schemas"]["Error"];
                };
            };
        };
    };
    readArchive: {
        parameters: {
            query: {
                /** @description Absolute, or relative to execd's root. Symlinks are followed. Runs as the identity commands run as. */
                path: components["parameters"]["path"];
            };
            header?: never;
            path?: never;
            cookie?: never;
        };
        requestBody?: never;
        responses: {
            /** @description The tar stream. */
            200: {
                headers: {
                    [name: string]: unknown;
                };
                content: {
                    "application/x-tar": string;
                };
            };
            /** @description No `path`, or the path runs through a file. Error codes: `missing_path`, `not_a_directory`. */
            400: {
                headers: {
                    [name: string]: unknown;
                };
                content: {
                    "application/json": components["schemas"]["Error"];
                };
            };
            /** @description Missing or wrong bearer token. Error codes: `unauthorized`. */
            401: {
                headers: {
                    [name: string]: unknown;
                };
                content: {
                    "application/json": components["schemas"]["Error"];
                };
            };
            /** @description Not permitted as the run-as user. Error codes: `permission_denied`. */
            403: {
                headers: {
                    [name: string]: unknown;
                };
                content: {
                    "application/json": components["schemas"]["Error"];
                };
            };
            /** @description No such path. Error codes: `not_found`. */
            404: {
                headers: {
                    [name: string]: unknown;
                };
                content: {
                    "application/json": components["schemas"]["Error"];
                };
            };
            /** @description Try again: the server is full or retiring. Error codes: `overloaded`, `retiring`. */
            503: {
                headers: {
                    /** @description Seconds to wait before retrying. */
                    "Retry-After": number;
                    [name: string]: unknown;
                };
                content: {
                    "application/json": components["schemas"]["Error"];
                };
            };
        };
    };
    writeArchive: {
        parameters: {
            query: {
                /** @description Absolute, or relative to execd's root. Symlinks are followed. Runs as the identity commands run as. */
                path: components["parameters"]["path"];
            };
            header?: never;
            path?: never;
            cookie?: never;
        };
        requestBody: {
            content: {
                "application/x-tar": string;
            };
        };
        responses: {
            /** @description Applied. */
            204: {
                headers: {
                    [name: string]: unknown;
                };
                content?: never;
            };
            /** @description No `path`, the tar is unreadable or unsafe (`..`, absolute path, through a symlink), or the path runs through a file. Error codes: `missing_path`, `invalid_archive`, `not_a_directory`, `invalid_request`, `unknown_field`. */
            400: {
                headers: {
                    [name: string]: unknown;
                };
                content: {
                    "application/json": components["schemas"]["Error"];
                };
            };
            /** @description Missing or wrong bearer token. Error codes: `unauthorized`. */
            401: {
                headers: {
                    [name: string]: unknown;
                };
                content: {
                    "application/json": components["schemas"]["Error"];
                };
            };
            /** @description Not permitted as the run-as user. Error codes: `permission_denied`. */
            403: {
                headers: {
                    [name: string]: unknown;
                };
                content: {
                    "application/json": components["schemas"]["Error"];
                };
            };
            /** @description No such path. Error codes: `not_found`. */
            404: {
                headers: {
                    [name: string]: unknown;
                };
                content: {
                    "application/json": components["schemas"]["Error"];
                };
            };
            /** @description No part of the body arrived for 60 seconds: the stage is removed, the target unchanged and its lock given up. Error codes: `request_timeout`. */
            408: {
                headers: {
                    [name: string]: unknown;
                };
                content: {
                    "application/json": components["schemas"]["Error"];
                };
            };
            /** @description The tar puts a file over a directory or the reverse. Error codes: `archive_conflict`. */
            409: {
                headers: {
                    [name: string]: unknown;
                };
                content: {
                    "application/json": components["schemas"]["Error"];
                };
            };
            /** @description The upload could not be journaled (nothing changed), or the apply failed part-way (`applied`, `not_applied`). Error codes: `internal_error`. */
            500: {
                headers: {
                    [name: string]: unknown;
                };
                content: {
                    "application/json": components["schemas"]["Error"];
                };
            };
            /** @description Try again: the server is full or retiring, or a failed archive upload over this path cannot yet be retired (execd keeps trying). Error codes: `overloaded`, `retiring`, `path_stuck`. */
            503: {
                headers: {
                    /** @description Seconds to wait before retrying. */
                    "Retry-After": number;
                    [name: string]: unknown;
                };
                content: {
                    "application/json": components["schemas"]["Error"];
                };
            };
            /** @description The sandbox's disk (or the user's quota) is full: no room for the bytes or the directory entries. Before the apply the target is unchanged and no stage is left. A disk that fills during the apply ends the upload: `applied` lists what is in place and `not_applied` the rest, which will not be applied; upload it again. Error codes: `disk_full`. */
            507: {
                headers: {
                    [name: string]: unknown;
                };
                content: {
                    "application/json": components["schemas"]["Error"];
                };
            };
        };
    };
    rpc: {
        parameters: {
            query?: never;
            header?: never;
            path?: never;
            cookie?: never;
        };
        requestBody: {
            content: {
                "application/json": components["schemas"]["RpcRequest"];
            };
        };
        responses: {
            /** @description The answer: `ExecResult` (exec), the op's JSON document, or NDJSON frames (`stream:true`, a held `start`, `attach`). */
            200: {
                headers: {
                    [name: string]: unknown;
                };
                content: {
                    "application/json": Record<string, never>;
                    "application/x-ndjson": components["schemas"]["Frame"];
                };
            };
            /** @description Bad request: malformed body, bad job member, bad id, pty, key, base64, env or notify. */
            400: {
                headers: {
                    [name: string]: unknown;
                };
                content: {
                    "application/json": components["schemas"]["RpcError"];
                };
            };
            /** @description Missing or wrong bearer token. */
            401: {
                headers: {
                    [name: string]: unknown;
                };
                content: {
                    "application/json": components["schemas"]["RpcError"];
                };
            };
            /** @description `no such job`. */
            404: {
                headers: {
                    [name: string]: unknown;
                };
                content: {
                    "application/json": components["schemas"]["RpcError"];
                };
            };
            /** @description `the job exists`, `key_conflict`, a stdin conflict (`gap`, `stdin is closed`) with `written`. */
            409: {
                headers: {
                    [name: string]: unknown;
                };
                content: {
                    "application/json": components["schemas"]["RpcError"];
                };
            };
            /** @description Request or write too large. */
            413: {
                headers: {
                    [name: string]: unknown;
                };
                content: {
                    "application/json": components["schemas"]["RpcError"];
                };
            };
            /** @description The command ran but its output exceeded the response cap. */
            422: {
                headers: {
                    [name: string]: unknown;
                };
                content: {
                    "application/json": components["schemas"]["RpcError"];
                };
            };
            /** @description Too many writes waiting on this job. */
            429: {
                headers: {
                    [name: string]: unknown;
                };
                content: {
                    "application/json": components["schemas"]["RpcError"];
                };
            };
            /** @description A job could not spawn or be recorded. */
            500: {
                headers: {
                    [name: string]: unknown;
                };
                content: {
                    "application/json": components["schemas"]["RpcError"];
                };
            };
            /** @description The server is full or retiring. */
            503: {
                headers: {
                    /** @description Seconds to wait before retrying. */
                    "Retry-After": number;
                    [name: string]: unknown;
                };
                content: {
                    "application/json": components["schemas"]["RpcError"];
                };
            };
            /** @description Disk full. */
            507: {
                headers: {
                    [name: string]: unknown;
                };
                content: {
                    "application/json": components["schemas"]["RpcError"];
                };
            };
        };
    };
    openapi: {
        parameters: {
            query?: never;
            header?: never;
            path?: never;
            cookie?: never;
        };
        requestBody?: never;
        responses: {
            /** @description This OpenAPI document. */
            200: {
                headers: {
                    [name: string]: unknown;
                };
                content: {
                    "application/json": Record<string, never>;
                };
            };
            /** @description Missing or wrong bearer token. Error codes: `unauthorized`. */
            401: {
                headers: {
                    [name: string]: unknown;
                };
                content: {
                    "application/json": components["schemas"]["Error"];
                };
            };
        };
    };
    livez: {
        parameters: {
            query?: never;
            header?: never;
            path?: never;
            cookie?: never;
        };
        requestBody?: never;
        responses: {
            /** @description Alive. */
            200: {
                headers: {
                    [name: string]: unknown;
                };
                content: {
                    "application/json": {
                        /** @enum {boolean} */
                        ok: true;
                    };
                };
            };
        };
    };
    healthz: {
        parameters: {
            query?: never;
            header?: never;
            path?: never;
            cookie?: never;
        };
        requestBody?: never;
        responses: {
            /** @description Alive. */
            200: {
                headers: {
                    [name: string]: unknown;
                };
                content: {
                    "application/json": {
                        /** @enum {boolean} */
                        ok: true;
                    };
                };
            };
        };
    };
}
