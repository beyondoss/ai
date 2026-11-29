# beyond-sandbox

**Connect to any sandbox that speaks the exec protocol, from Rust.** This crate does **not** create,
pause, or destroy VMs — lifecycle stays with the platform that gave you the URL. One client for the
exec protocol, with the file and job helpers an agent needs built on top of it. It is the code the
Beyond agent itself runs in a sandbox, extracted so anything else can use it.

```rust,no_run
use beyond_sandbox::exec_endpoint::jobs::JobScope;
use beyond_sandbox::{FsBackend, Sandbox, TokenSource};

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    // The token source is asked again, once, if the endpoint answers 401 (Beyond's expire within 24 h).
    // connect probes once; a bad URL or token fails here.
    let sb = Sandbox::connect(
        "https://exec.example/run",
        TokenSource::command(["mint-exec-token"]),
    )
    .await?;
    // argv, not a shell string: each argument is inert (a path like `; rm -rf /` stays one arg).
    let uname = sb.exec("uname", ["-a"]).run().await?; // stdout and stderr are the bytes the command wrote
    println!("{}", uname.stdout_text());
    sb.files()
        .write_bytes("/work/hello.txt".as_ref(), b"hi\n".to_vec())
        .await?;
    let hit = beyond_sandbox::fs::query("hi", "/work".into(), 10);
    println!("{} matches", sb.files().search(&hit).await?.hits.len());
    let scope = JobScope::named("demo")?;
    let dev = sb
        .jobs()?
        .start(&scope, "npm", ["run", "dev"])
        .cwd("/work")
        .label("dev server")
        .run()
        .await?; // keeps running after this process exits
    println!("{}", dev.cursor()); // keep this: `jobs.resume(&cursor)` continues from it
    Ok(())
}
```

## Jobs

A job is a command the sandbox keeps: it runs until it exits or is killed, whatever happens to your process or your
connection. [`Jobs::start`](Jobs::start) returns a [`Job`], a value (scope, id, mark, position) that holds no connection, so
you can drop it and rebuild it from its cursor.

```rust,no_run
use beyond_sandbox::exec_endpoint::jobs::JobScope;
use beyond_sandbox::{Chunk, Sandbox};

async fn demo(sb: &Sandbox) -> std::io::Result<()> {
    let jobs = sb.jobs()?;
    let scope = JobScope::named("demo").map_err(std::io::Error::from)?;
    let job = jobs.start(&scope, "make", ["-j8"]).run().await?;
    // The output, to the job's end; a cut stream is reopened where it stopped, with no code from you.
    // Dropping the future detaches and never kills: the job belongs to the sandbox.
    let print = |c: Chunk<'_>| print!("{}", String::from_utf8_lossy(c.data));
    let end = job.output(None, &print).await?;
    println!("exit {}", end.code());
    job.remove().await?; // this incarnation only
    Ok(())
}
```

| call                                                                                                                     | what it does                                                                                                                                     |
| ------------------------------------------------------------------------------------------------------------------------ | ------------------------------------------------------------------------------------------------------------------------------------------------ |
| `jobs.start(&scope, program, args)` `.id() .cwd() .label() .env() .stdin() .pty(size) .hold() .idempotency_key() .run()` | start; a start carries an idempotency key, one per `run` unless you pass one; `.hold()` ties the job to this handle until `keep` (see Held jobs) |
| `job.output(from, &on_chunk)`                                                                                            | the output from `from` (default: the handle's position) to the end; each `Chunk` is `{ stream, data, offset, end, dropped }`                     |
| `job.collect(from, remove)`                                                                                              | `output` to the end, collected: `Collected { end, output, stdout, stderr, dropped }`                                                             |
| `job.wait(remove)`                                                                                                       | the end (`JobEnd::Exit(code)` or `Signal(n)`); memoized; never consumes output. Wrap in `tokio::time::timeout`: dropping detaches, never kills   |
| `job.info()`, `job.read(offset, max)`                                                                                    | the job as `list` reports it (`started`, `ended`: epoch seconds, `ended` 0 while it runs); the wire's `read`                                     |
| `job.kill(remove)`, `job.signal("SIGINT")`                                                                               | TERM, grace, KILL over the group, and what survived; one signal, no grace                                                                        |
| `job.remove()`                                                                                                           | this incarnation, ended only: `JobError::Running` for a running job, `JobError::Gone` once it is gone or the id was reused                       |
| `job.stdin_write(..)`, `stdin_end()`, `stdin_position()`, `stdin_write_at(at, ..)`                                       | positional stdin                                                                                                                                 |
| `job.keep(num, kind, seen)`, `job.keep_notify(num, kind, seen, &notify)`, `job.mark_seen(offset)`                        | hand the job to the sandbox, and say where it reports its state changes; record what a person was shown                                          |
| `PtyJob::resize(cols, rows)`                                                                                             | set a terminal's size; the handle keeps it and sends it again after every reattach (see Terminals)                                               |
| `job.cursor()`, `jobs.resume(&cursor)`, `jobs.get(&scope, &id)`, `jobs.remove_ended(&scope)`                             | where the handle is, as a string to keep; continue exactly there; the current incarnation of an id                                               |

A cursor (`j1.scope.id.mark.offset.check`) names one incarnation at one offset, so `resume` never re-reads or skips a byte and
never reads a later job that reused the id (`JobError::Gone`); a cursor that was cut or changed is
`ErrorKind::InvalidInput`. A terminal job (`.pty(PtySize)`) has one stream (`Stdout`; [`Job::is_terminal`]). The SIGTERM grace
of `kill` is the wire's default of 300 ms; `NativeJobs::kill_grace` takes one. The client kernel
(`crates/job-client`, proven in Verus) decides every reconnect, so a `JobEvent::At` tells the handle where the next byte
is; the Rust surface keeps the wire's `SandboxJobs` below `Job` (`run_held`, `follow`, ...), which the agent uses.

### Held jobs

A job is the sandbox's from the start. `.hold()` makes it yours until you say otherwise: the sandbox kills the job's group if the
connection that started it drops (the process ends, the network is cut, the handle is dropped) before `keep`. That is the tool for a
command that must not outlive its caller. The handle owns the connection, held open by a background task, so `output`, `wait` and
the cursor work as for any job. `keep` and `keep_notify` hand the job over for good and release it; `keep_notify` also says where the
sandbox reports the job's state changes (a [`JobNotify`](exec_endpoint::jobs::JobNotify): the sandbox checks it and refuses the whole
keep as `ErrorKind::InvalidInput`, naming the rule and never the token, and the `Debug` of a notify never shows it).

```rust,no_run
use beyond_sandbox::Sandbox;
use beyond_sandbox::exec_endpoint::jobs::{JobNotify, JobScope};

async fn demo(sb: &Sandbox) -> std::io::Result<()> {
    let jobs = sb.jobs()?;
    let scope = JobScope::named("demo").map_err(std::io::Error::from)?;
    let job = jobs
        .start(&scope, "sh", ["-c", "echo up; sleep 600"])
        .hold()
        .run()
        .await?;
    // ... the job dies with this handle, unless:
    let notify = JobNotify {
        url: "https://hooks.example.test/jobs".into(),
        token: std::env::var("HOOK_TOKEN").unwrap_or_default(),
    };
    job.keep_notify(3, "dev", 0, &notify).await?;
    let info = job.info().await?; // info.started; info.ended is 0 while it runs
    println!("{}", info.started);
    Ok(())
}
```

A handle that ends because the sandbox is gone does so only on the backend's own word: `JobError::SandboxGone` (the backend says the
sandbox no longer exists) or `JobError::SessionEnded` (the front says the session has ended). An unreachable or refusing endpoint never
ends a handle. Times are the sandbox's records: `JobInfo` has `started` and `ended`; the end's own time is `Job::ended_at()` (and `Collected::ended_at`), the same epoch second, read from the final frame:
`None` from an endpoint that sends none, never this client's clock.

### Terminals

`.pty(size)` turns the start into a terminal's: `run()` then returns a `PtyJob`, a `Job` (it derefs to one) that is the only handle
with `resize`, so a plain job has no resize to call. The terminal belongs to the sandbox, so it outlives the viewer: `jobs.resume(&cursor)`
brings a viewer back to the same terminal at the same offset, and `Job::into_pty` turns the handle into a `PtyJob`. A `PtyJob` keeps the
latest size it was given and the client kernel sends it again after every reattach, before any output (`ResizeOnOpen`), so a window
that changed while the stream was down is the size the program sees. `resize` is absolute: a retry changes nothing. A handle from `get`
or `resume` sets no size until it resizes, so it never sends an older one over another viewer's.

```rust,no_run
# async fn demo(jobs: &beyond_sandbox::Jobs) -> std::io::Result<()> {
use beyond_sandbox::exec_endpoint::jobs::{JobScope, PtySize};
let scope = JobScope::named("demo").map_err(std::io::Error::from)?;
let size = PtySize::new(80, 24).ok_or(std::io::ErrorKind::InvalidInput)?;
// An interactive shell on a terminal.
let term = jobs.start(&scope, "sh", Vec::<String>::new()).pty(size).run().await?;
term.stdin_write(b"stty size\n").await?;
// The viewer shows the screen until the program has answered. Dropping `output` detaches; the terminal runs on.
let shown = std::sync::Mutex::new(Vec::new());
let answered = tokio::sync::Notify::new();
let show = |c: beyond_sandbox::Chunk<'_>| {
    let mut s = shown.lock().unwrap();
    s.extend_from_slice(c.data);
    if s.windows(5).any(|w| w == b"24 80") {
        answered.notify_one();
    }
};
tokio::select! {
    ended = term.output(None, &show) => { ended?; }
    () = answered.notified() => {}
}
// The viewer goes away (a closed tab, a dropped connection); the terminal runs on. It keeps its cursor.
let cursor = term.cursor();
// It comes back from the cursor, as the same terminal, and sizes it to its new window.
let view = jobs.resume(&cursor).await?.into_pty().map_err(|_| std::io::ErrorKind::InvalidInput)?;
view.resize(120, 40).await?;
view.stdin_write(b"stty size; exit\n").await?;
let mut screen = Vec::new();
let screen_sink = std::sync::Mutex::new(&mut screen);
view.output(None, &|c| screen_sink.lock().unwrap().extend_from_slice(c.data)).await?;
// `shown` has "24 80" (the program before the viewer left), and `screen`, read on from the cursor, has "40 120".
# Ok(())
# }
```

## What is proven

- **One shared conformance matrix passes: 2,164 checks, 0 failures,** across four backend profiles (a conforming `execd` with
  and without bearer, `rg` / GNU `grep` / busybox `grep`) plus a transport that is nothing but `sh`. The scenarios are the
  ones in [`sdk/conformance`](../../sdk/conformance), which the TypeScript, Python and MCP clients are held to as well.
- **The layers compose.** The same files, helpers and bulk scenarios run over a transport that is nothing but
  `sh` on this host (written inside the test, no HTTP anywhere, and no jobs): 263 checks pass, 22 skipped
  ([`tests/sdk_conformance.rs`](tests/sdk_conformance.rs)).
- **Whole trees move as tar over exec.** `upload` and `download` keep modes, symlinks and empty directories, round-trip a
  50 MiB file in four chunks, refuse a hostile archive (`..`, absolute names, writes through links, hard links out), and
  report ENOSPC and read-only destinations; 0 failures in every client's driver on every backend (busybox and GNU `tar`).
- **A user-written helper needs only `run`.** A `git status` helper written on raw `Exec` runs unchanged over any
  transport ([`tests/sandbox_surface.rs`](tests/sandbox_surface.rs)).
- **Token renewal is exactly one retry:** a `401` asks the source once for a new token and repeats that request once;
  eight concurrent requests that all hit the `401` share one renewal; a second `401` is final
  ([`tests/token_refresh.rs`](tests/token_refresh.rs)).
- **Parsers are fuzzed:** search records, `stat`, listings, base64, streaming frames and jobs job answers
  ([`fuzz/`](fuzz), four minutes per target in CI).

## Three layers, each usable alone

| layer      | what                                          | you use                                                                               |
| ---------- | --------------------------------------------- | ------------------------------------------------------------------------------------- |
| 1. exec    | run a command: one-shot, streamed, with stdin | `Exec` (the trait), `HttpExec`, or your own                                           |
| 2. helpers | files and search, jobs: built only on layer 1 | `Files::over(exec)`, `Jobs::over(exec)`                                               |
| 3. surface | one object that owns all three                | `Sandbox::connect(url, token)` (probes), `.exec(..)`, `.files()`, `.jobs()`, `.raw()` |

**Public names vs rustdoc types.** The crate root re-exports the names you write in examples; the defining types keep
the names the agent extracted them under:

| you write  | defining type                   |
| ---------- | ------------------------------- |
| `Exec`     | `exec::CommandRunner`           |
| `HttpExec` | `exec_endpoint::HttpExecRunner` |
| `Files`    | `fs::shell::ShellFs`            |

Write a transport for anything that can speak the exec protocol (a vendor SDK, a test double) by implementing `Exec`:
`run`, `run_streaming`, `run_streaming_tracked` and `run_attached`, plus `sandbox_jobs` for the target's jobs. A transport
with no jobs of its own leaves `sandbox_jobs` at `None`, and `Sandbox::jobs()` answers `Unsupported`.

**Raw output is bytes.** `sb.exec(..).run()` returns the exit code and stdout and stderr as `Vec<u8>`: exactly what the
command wrote. The endpoint carries them as base64, so a `tar`, a `gzip` or a `cat` of a binary comes back intact, and
there is no flag to ask for it. A transport of your own returns its bytes in `ExecResult`; `stdout_text()` is the one
place they become text.

**Errors.** Layer-1 calls return `std::io::Error`. For the FILES-OVER-EXEC kind vocabulary (`not_found`, `auth`,
`protocol`, …), convert with `SandboxError::from(err)` or `SandboxError::classify` — the same kinds the TypeScript and
Python clients report.

## Protocol and conformance

The wire protocol is specified once, in the module doc of [`src/exec_endpoint.rs`](src/exec_endpoint.rs). The exact
commands and parsing of the file helpers are [`sdk/conformance/FILES-OVER-EXEC.md`](../../sdk/conformance/FILES-OVER-EXEC.md).
To check an endpoint of your own, the verifier is `exec_endpoint::conformance` in `beyond-agent`.

See [ARCHITECTURE.md](ARCHITECTURE.md) for how it works.
