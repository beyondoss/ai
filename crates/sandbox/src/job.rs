//! The public job handle: [`Job`], a value (scope, id, mark, position) that holds no connection.
//!
//! [`Jobs::start`](crate::Jobs::start) returns one; [`Jobs::get`](crate::Jobs::get) and
//! [`Jobs::resume`](crate::Jobs::resume) rebuild one. [`Job::output`] opens a stream the client kernel keeps
//! alive across cuts (`crates/job-client`, proven in Verus); dropping the future detaches and never kills the
//! job, which the sandbox owns. This file is the shell around that kernel and around the wire's own ops: it
//! reshapes a stream's events into [`Chunk`]s and maps a wire answer to a [`JobError`]; it decides nothing
//! about reaching the job.
//!
//! ```no_run
//! # async fn demo(sandbox: &beyond_sandbox::Sandbox) -> std::io::Result<()> {
//! use beyond_sandbox::exec_endpoint::jobs::JobScope;
//! let jobs = sandbox.jobs()?;
//! let scope = JobScope::named("demo").map_err(std::io::Error::from)?;
//! let job = jobs.start(&scope, "make", ["-j8"]).run().await?;
//! let out = job.collect(None, true).await?; // output to the end, then the job is removed
//! println!("{}: {} bytes", out.end.code(), out.output.len());
//! # Ok(())
//! # }
//! ```

use std::sync::Mutex;

use crate::exec_endpoint::jobs::{
    EventSink, JOB_SIGNALS, JobEnd, JobError, JobEvent, JobId, JobInfo, JobScope, PtySize,
    ReadChunk, Removal, StdinWritten, Stream, WRITE_MAX,
};
use crate::sandbox::Jobs;

/// The Linux name of signal `n` (the sandbox is Linux whatever the client is): `SIGKILL`, `SIGSEGV`, ...
pub fn signal_name(n: i32) -> String {
    const NAMES: [&str; 32] = [
        "",
        "SIGHUP",
        "SIGINT",
        "SIGQUIT",
        "SIGILL",
        "SIGTRAP",
        "SIGABRT",
        "SIGBUS",
        "SIGFPE",
        "SIGKILL",
        "SIGUSR1",
        "SIGSEGV",
        "SIGUSR2",
        "SIGPIPE",
        "SIGALRM",
        "SIGTERM",
        "SIGSTKFLT",
        "SIGCHLD",
        "SIGCONT",
        "SIGSTOP",
        "SIGTSTP",
        "SIGTTIN",
        "SIGTTOU",
        "SIGURG",
        "SIGXCPU",
        "SIGXFSZ",
        "SIGVTALRM",
        "SIGPROF",
        "SIGWINCH",
        "SIGIO",
        "SIGPWR",
        "SIGSYS",
    ];
    usize::try_from(n)
        .ok()
        .filter(|&i| i > 0)
        .and_then(|i| NAMES.get(i))
        .map_or_else(|| format!("SIG{n}"), |s| (*s).to_string())
}

/// A piece of a job's output.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Chunk<'a> {
    /// The pipe it came from; a terminal job's output is all `Stdout`.
    pub stream: Stream,
    pub data: &'a [u8],
    /// The absolute offset of `data`'s first byte.
    pub offset: u64,
    /// The offset of the next byte.
    pub end: u64,
    /// Bytes lost immediately before this chunk (almost always 0), the attach's own `from` gap included.
    pub dropped: u64,
}

/// What a job wrote, and how it ended.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Collected {
    pub end: JobEnd,
    /// Both streams, in order.
    pub output: Vec<u8>,
    pub stdout: Vec<u8>,
    pub stderr: Vec<u8>,
    /// Bytes lost before they could be read.
    pub dropped: u64,
}

/// Where a handle is: how far it has delivered, the end it saw, and how much stdin it has written.
#[derive(Default)]
struct Pos {
    position: u64,
    end: Option<JobEnd>,
    written: Option<u64>,
}

/// What a handle is made from, beyond the job's scope and id.
pub(crate) struct Made {
    pub mark: String,
    pub pid: u32,
    pub position: u64,
    pub stdin: bool,
    pub pty: bool,
}

/// One job of the sandbox. See the module documentation.
pub struct Job {
    jobs: Jobs,
    scope: JobScope,
    id: JobId,
    mark: String,
    pid: u32,
    pty: bool,
    state: Mutex<Pos>,
}

impl std::fmt::Debug for Job {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Job")
            .field("scope", &self.scope.name())
            .field("id", &self.id)
            .field("mark", &self.mark)
            .finish()
    }
}

impl Job {
    pub(crate) fn new(jobs: Jobs, scope: JobScope, id: JobId, at: Made) -> Self {
        Self {
            jobs,
            scope,
            id,
            mark: at.mark,
            pid: at.pid,
            pty: at.pty,
            state: Mutex::new(Pos {
                position: at.position,
                end: None,
                written: at.stdin.then_some(0),
            }),
        }
    }

    pub fn id(&self) -> &JobId {
        &self.id
    }

    pub fn scope(&self) -> &JobScope {
        &self.scope
    }

    /// The incarnation of the id this handle names.
    pub fn mark(&self) -> &str {
        &self.mark
    }

    /// The job's leading process group; 0 for a handle from `get` or `resume`.
    pub fn pid(&self) -> u32 {
        self.pid
    }

    /// Whether the job runs on a terminal: its output is one stream (reported as `Stdout`), and
    /// [`Self::resize`] applies.
    pub fn is_terminal(&self) -> bool {
        self.pty
    }

    fn pos(&self) -> std::sync::MutexGuard<'_, Pos> {
        self.state.lock().unwrap_or_else(|p| p.into_inner())
    }

    /// Where this handle has delivered output up to, as a string to keep (`j1.scope.id.mark.offset.check`):
    /// [`Jobs::resume`] rebuilds the handle from it, after your own restart.
    pub fn cursor(&self) -> String {
        let c = job_client::Cursor::from_parts(
            self.scope.name(),
            self.id.as_str(),
            &self.mark,
            self.pos().position,
        );
        // The scope, id and mark were each checked against the cursor's own alphabets when the handle was made.
        c.map(|c| job_client::encode(&c)).unwrap_or_default()
    }

    /// The furthest offset this handle delivered.
    pub fn position(&self) -> u64 {
        self.pos().position
    }

    /// The job's output from `from` (default: this handle's position) to its end, each piece handed to
    /// `on_chunk`; returns how it ended. A cut stream is reopened where it stopped, with no code from you.
    /// Dropping the future detaches; the job runs on. Wrap it in `tokio::time::timeout` for a deadline.
    pub async fn output(
        &self,
        from: Option<u64>,
        on_chunk: &(dyn Fn(Chunk<'_>) + Send + Sync),
    ) -> std::io::Result<JobEnd> {
        self.output_removing(from, false, on_chunk).await
    }

    async fn output_removing(
        &self,
        from: Option<u64>,
        remove: bool,
        on_chunk: &(dyn Fn(Chunk<'_>) + Send + Sync),
    ) -> std::io::Result<JobEnd> {
        let start = from.unwrap_or_else(|| self.position());
        // The kernel's count of where the next output starts, and the loss waiting for the next chunk.
        let at = Mutex::new((start, 0u64));
        let sink = |e: JobEvent<'_>| match e {
            JobEvent::At(a) => at.lock().unwrap_or_else(|p| p.into_inner()).0 = a,
            JobEvent::Gap(n) => at.lock().unwrap_or_else(|p| p.into_inner()).1 = n,
            JobEvent::Output(data, stream) => {
                let (offset, dropped) = {
                    let mut a = at.lock().unwrap_or_else(|p| p.into_inner());
                    let o = (a.0, a.1);
                    a.1 = 0;
                    o
                };
                let end = offset.saturating_add(data.len() as u64);
                {
                    let mut p = self.pos();
                    p.position = p.position.max(end);
                }
                on_chunk(Chunk {
                    stream,
                    data,
                    offset,
                    end,
                    dropped,
                });
            }
            JobEvent::Started(..) | JobEvent::Attached { .. } | JobEvent::ShellExit(_) => {}
        };
        let end = self
            .jobs
            .follow_marked(
                &self.scope,
                &self.id,
                start,
                Some(&self.mark),
                true,
                remove,
                &sink,
            )
            .await?;
        self.pos().end = Some(end);
        // A loss no byte followed.
        let (offset, dropped) = *at.lock().unwrap_or_else(|p| p.into_inner());
        if dropped > 0 {
            on_chunk(Chunk {
                stream: Stream::Stdout,
                data: &[],
                offset,
                end: offset,
                dropped,
            });
        }
        Ok(end)
    }

    /// [`Self::output`] to the end, collected. `remove` deletes this incarnation once the end was taken.
    pub async fn collect(&self, from: Option<u64>, remove: bool) -> std::io::Result<Collected> {
        #[derive(Default)]
        struct Acc {
            output: Vec<u8>,
            stdout: Vec<u8>,
            stderr: Vec<u8>,
            dropped: u64,
        }
        let acc = Mutex::new(Acc::default());
        let end = self
            .output_removing(from, remove, &|c| {
                let mut a = acc.lock().unwrap_or_else(|p| p.into_inner());
                a.output.extend_from_slice(c.data);
                match c.stream {
                    Stream::Stdout => a.stdout.extend_from_slice(c.data),
                    Stream::Stderr => a.stderr.extend_from_slice(c.data),
                }
                a.dropped += c.dropped;
            })
            .await?;
        let a = acc.into_inner().unwrap_or_else(|p| p.into_inner());
        Ok(Collected {
            end,
            output: a.output,
            stdout: a.stdout,
            stderr: a.stderr,
            dropped: a.dropped,
        })
    }

    /// The job's end. Memoized and side-effect free: it never consumes output and never kills. `remove`
    /// deletes this incarnation once the end was handed to you. Wrap it in `tokio::time::timeout` for a
    /// deadline: dropping the future detaches, the job runs on.
    pub async fn wait(&self, remove: bool) -> std::io::Result<JobEnd> {
        if !remove && let Some(end) = self.pos().end {
            return Ok(end);
        }
        let none: EventSink<'_> = &|_| {};
        let end = self
            .jobs
            .follow_marked(
                &self.scope,
                &self.id,
                0,
                Some(&self.mark),
                false,
                remove,
                none,
            )
            .await?;
        self.pos().end = Some(end);
        Ok(end)
    }

    /// The job as the sandbox lists it now; [`JobError::Gone`] when it is gone or the id names another
    /// incarnation.
    pub async fn info(&self) -> std::io::Result<JobInfo> {
        self.jobs
            .list(&self.scope)
            .await?
            .into_iter()
            .find(|j| j.id == self.id && j.mark == self.mark)
            .ok_or_else(|| self.gone("it was removed, or the id names another job now"))
    }

    fn gone(&self, why: &str) -> std::io::Error {
        JobError::gone(format!("job {} is gone: {why}", self.id)).into_io()
    }

    /// Up to `max` bytes of the job's output from `offset`, and its status: the wire's `read`.
    pub async fn read(&self, offset: u64, max: usize) -> std::io::Result<ReadChunk> {
        self.jobs.read(&self.scope, &self.id, offset, max).await
    }

    /// Stop the job and every process it spawned: SIGTERM to the group, a grace, SIGKILL. What survived.
    /// `remove` also deletes the job once its group is gone.
    pub async fn kill(&self, remove: bool) -> std::io::Result<Vec<(JobId, String)>> {
        self.jobs
            .kill(&self.scope, std::slice::from_ref(&self.id), remove)
            .await
    }

    /// Send one of [`JOB_SIGNALS`] to the group, with no grace. `true` if the job was running and was signalled.
    pub async fn signal(&self, name: &str) -> std::io::Result<bool> {
        if !JOB_SIGNALS.contains(&name) {
            return Err(std::io::Error::new(
                std::io::ErrorKind::InvalidInput,
                format!("unknown signal {name:?}: one of {JOB_SIGNALS:?}"),
            ));
        }
        let sent = self
            .jobs
            .signal(&self.scope, std::slice::from_ref(&self.id), name)
            .await?;
        Ok(sent.contains(&self.id))
    }

    /// Delete this incarnation and its output. A running job is [`JobError::Running`]; an id that names
    /// another job now is [`JobError::Gone`]; an id with no job is a no-op.
    pub async fn remove(&self) -> std::io::Result<()> {
        let Removal { running, mismatch } = self
            .jobs
            .remove(
                &self.scope,
                std::slice::from_ref(&self.id),
                &[(self.id.clone(), self.mark.clone())],
            )
            .await?;
        if running.contains(&self.id) {
            return Err(JobError::Running {
                text: format!("job {} is running: kill it first", self.id),
            }
            .into_io());
        }
        if mismatch.contains(&self.id) {
            return Err(self.gone("the id names another job now"));
        }
        Ok(())
    }

    /// Hand the job to the sandbox for good (wire `keep`), recording `num`, `kind` and `seen`.
    pub async fn keep(&self, num: Option<u64>, kind: &str, seen: u64) -> std::io::Result<()> {
        self.jobs.keep(&self.scope, &self.id, num, kind, seen).await
    }

    /// Record the offset of the output a person has been shown (wire `seen`).
    pub async fn mark_seen(&self, offset: u64) -> std::io::Result<()> {
        self.jobs.seen(&self.scope, &self.id, offset).await
    }

    /// Set a terminal job's size (wire `resize`). Absolute, so a retry changes nothing.
    pub async fn resize(&self, cols: u64, rows: u64) -> std::io::Result<PtySize> {
        let size = PtySize::new(cols, rows).ok_or_else(|| {
            std::io::Error::new(
                std::io::ErrorKind::InvalidInput,
                "pty: cols and rows are integers from 1 to 1024",
            )
        })?;
        self.jobs.resize(&self.scope, &self.id, size).await
    }

    /// Append `data` to the job's stdin at the handle's position. Its decisions (a retry, `429`, a gap) stay
    /// as the wire answers them.
    pub async fn stdin_write(&self, data: &[u8]) -> std::io::Result<()> {
        let at = self.stdin_position().await?;
        self.stdin_write_at(at, data, false).await.map(drop)
    }

    /// Close the job's stdin (wire `eof`).
    pub async fn stdin_end(&self) -> std::io::Result<()> {
        let at = self.stdin_position().await?;
        self.stdin_write_at(at, &[], true).await.map(drop)
    }

    /// The bytes applied so far (asks the sandbox once, for a handle from `get` or `resume`).
    pub async fn stdin_position(&self) -> std::io::Result<u64> {
        let known = self.pos().written;
        match known {
            Some(w) => Ok(w),
            None => Ok(self.stdin_write_at(0, &[], false).await?.written),
        }
    }

    /// An explicit position, for a writer that tracks its own (wire `at`).
    pub async fn stdin_write_at(
        &self,
        at: u64,
        data: &[u8],
        eof: bool,
    ) -> std::io::Result<StdinWritten> {
        if data.len() > WRITE_MAX {
            return Err(std::io::Error::new(
                std::io::ErrorKind::InvalidInput,
                format!("a stdin write is at most {WRITE_MAX} bytes"),
            ));
        }
        let w = self
            .jobs
            .write_stdin(&self.scope, &self.id, at, data, eof)
            .await?;
        self.pos().written = Some(w.written);
        Ok(w)
    }
}
