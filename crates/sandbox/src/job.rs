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
    JOB_SIGNALS, JobEnd, JobError, JobEvent, JobId, JobInfo, JobNotify, JobScope, PtySize,
    ReadChunk, Removal, StdinWrite, StdinWritten, Stream, TermSize,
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
    /// When it ended: epoch seconds, as the sandbox's final frame says it (the time `info` reports);
    /// `None` from an endpoint whose final frame carries none.
    pub ended_at: Option<u64>,
    /// Both streams, in order.
    pub output: Vec<u8>,
    pub stdout: Vec<u8>,
    pub stderr: Vec<u8>,
    /// Bytes lost before they could be read.
    pub dropped: u64,
}

/// Where a handle is: how far it has delivered, and the end it saw.
#[derive(Default)]
struct Pos {
    position: u64,
    end: Option<JobEnd>,
    ended_at: Option<u64>,
}

/// What a handle knows of its job's stdin.
struct Stdin {
    /// The stream position after its last write; `None`: not known, so the next write takes the stream.
    written: Option<u64>,
    /// What its last take was given; every write names it.
    fence: Option<u64>,
}

/// What a handle is made from, beyond the job's scope and id.
pub(crate) struct Made {
    pub mark: String,
    pub pid: u32,
    pub position: u64,
    pub stdin: bool,
    /// The job is on a terminal.
    pub pty: bool,
    /// The size this handle has set on it: the start's, or none (a handle from `get` or `resume` sets none
    /// until it resizes, so it never sends an older size over another viewer's).
    pub size: Option<PtySize>,
    /// The connection a `hold` start keeps open until [`Job::keep`].
    pub hold: Option<Hold>,
}

/// The connection that holds a job started with [`StartJob::hold`](crate::StartJob::hold): the held stream, driven
/// by a task that this owns. Dropping it (a [`Job::keep`], or the handle) ends the task and closes the stream, which
/// makes the sandbox kill the job's group unless it was kept.
pub struct Hold(tokio::task::JoinHandle<()>);

impl Hold {
    pub(crate) fn new(task: tokio::task::JoinHandle<()>) -> Self {
        Self(task)
    }
}

impl Drop for Hold {
    fn drop(&mut self) {
        self.0.abort();
    }
}

/// One job of the sandbox. See the module documentation.
pub struct Job {
    jobs: Jobs,
    scope: JobScope,
    id: JobId,
    mark: String,
    pid: u32,
    /// The latest size set on the job's terminal, for a job on one. Shared with every stream the handle follows.
    term: Option<TermSize>,
    state: Mutex<Pos>,
    /// Held for the length of a write: they go out one at a time.
    stdin: tokio::sync::Mutex<Stdin>,
    /// The held start's connection, until [`Self::keep`] releases it.
    hold: Mutex<Option<Hold>>,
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
            term: at.pty.then(|| TermSize::new(at.size)),
            state: Mutex::new(Pos {
                position: at.position,
                end: None,
                ended_at: None,
            }),
            stdin: tokio::sync::Mutex::new(Stdin {
                written: at.stdin.then_some(0),
                fence: None,
            }),
            hold: Mutex::new(at.hold),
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

    /// Whether the job runs on a terminal: its output is one stream (reported as `Stdout`). A handle of one is
    /// a [`PtyJob`] ([`Self::into_pty`]).
    pub fn is_terminal(&self) -> bool {
        self.term.is_some()
    }

    /// This handle as a terminal's: `Err` of the handle itself when the job is not on one.
    pub fn into_pty(self) -> Result<PtyJob, Box<Job>> {
        if self.term.is_some() {
            Ok(PtyJob(self))
        } else {
            Err(Box::new(self))
        }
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

    /// When the job ended, as the end this handle saw said it: epoch seconds, the `ended` of [`Self::info`].
    /// `None` until this handle has seen the end, and from an endpoint whose final frame carries no time.
    pub fn ended_at(&self) -> Option<u64> {
        self.pos().ended_at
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
        let ended = Mutex::new(None);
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
            JobEvent::Ended(t) => *ended.lock().unwrap_or_else(|p| p.into_inner()) = Some(t),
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
                self.term.as_ref(),
                &sink,
            )
            .await?;
        {
            let mut p = self.pos();
            p.end = Some(end);
            p.ended_at = ended.into_inner().unwrap_or_else(|p| p.into_inner());
        }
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
            ended_at: self.ended_at(),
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
        let ended = Mutex::new(None);
        let sink = |e: JobEvent<'_>| {
            if let JobEvent::Ended(t) = e {
                *ended.lock().unwrap_or_else(|p| p.into_inner()) = Some(t);
            }
        };
        let end = self
            .jobs
            .follow_marked(
                &self.scope,
                &self.id,
                0,
                Some(&self.mark),
                false,
                remove,
                self.term.as_ref(),
                &sink,
            )
            .await?;
        {
            let mut p = self.pos();
            p.end = Some(end);
            p.ended_at = ended.into_inner().unwrap_or_else(|p| p.into_inner());
        }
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

    /// Hand the job to the sandbox for good (wire `keep`), recording `num`, `kind` and `seen`. A job started with
    /// [`StartJob::hold`](crate::StartJob::hold) lives until this returns: it then outlives this handle's
    /// connection, which is released.
    pub async fn keep(&self, num: Option<u64>, kind: &str, seen: u64) -> std::io::Result<()> {
        self.jobs
            .keep(&self.scope, &self.id, num, kind, seen)
            .await?;
        self.release();
        Ok(())
    }

    /// [`Self::keep`] carrying `notify`: where the sandbox reports the job's state changes. A `notify` that fails the
    /// sandbox's grammar refuses the whole `keep` ([`std::io::ErrorKind::InvalidInput`], the rule named and never the
    /// token) and a held job stays held. A later [`Self::keep`] without it removes the notify.
    pub async fn keep_notify(
        &self,
        num: u64,
        kind: &str,
        seen: u64,
        notify: &JobNotify,
    ) -> std::io::Result<()> {
        self.jobs
            .keep_notify(&self.scope, &self.id, num, kind, seen, notify)
            .await?;
        self.release();
        Ok(())
    }

    /// Let go of the held start's connection, after the sandbox has recorded the keep: a stream closed first would
    /// kill the job.
    fn release(&self) {
        let held = self.hold.lock().unwrap_or_else(|e| e.into_inner()).take();
        drop(held);
    }

    /// Record the offset of the output a person has been shown (wire `seen`).
    pub async fn mark_seen(&self, offset: u64) -> std::io::Result<()> {
        self.jobs.seen(&self.scope, &self.id, offset).await
    }

    /// Append `data` to the job's stdin at the handle's position. Its decisions (a retry, a busy answer, a
    /// gap, the 128 KiB limit) are the client kernel's (`job_client::write`).
    ///
    /// The writes of one handle go out one at a time. A handle from `get` or `resume`, or one whose last write
    /// failed or was dropped, takes the stream before it writes: it goes on from where the stream then stands, and
    /// nothing of an earlier write can land later. The handle it was taken from gets [`JobError::StdinTaken`].
    pub async fn stdin_write(&self, data: &[u8]) -> std::io::Result<()> {
        self.stdin_send(None, data, false).await.map(drop)
    }

    /// Close the job's stdin (wire `eof`).
    pub async fn stdin_end(&self) -> std::io::Result<()> {
        self.stdin_send(None, &[], true).await.map(drop)
    }

    /// The bytes applied so far. A handle that does not know asks the sandbox, which only reads: a write still
    /// on its way may raise the answer.
    pub async fn stdin_position(&self) -> std::io::Result<u64> {
        let stdin = self.stdin.lock().await;
        if let Some(known) = stdin.written {
            return Ok(known);
        }
        let ask = StdinWrite {
            fence: stdin.fence,
            ..StdinWrite::at(0, &[])
        };
        match self.jobs.write_stdin(&self.scope, &self.id, ask).await {
            Ok(w) => Ok(w.written),
            // Another writer has the stream: where it stands is in the refusal.
            Err(e) => match JobError::of(&e) {
                Some(JobError::StdinTaken {
                    position: Some(at), ..
                }) => Ok(*at),
                _ => Err(e),
            },
        }
    }

    /// An explicit position, for a writer that tracks its own (wire `at`).
    pub async fn stdin_write_at(
        &self,
        at: u64,
        data: &[u8],
        eof: bool,
    ) -> std::io::Result<StdinWritten> {
        self.stdin_send(Some(at), data, eof).await
    }

    /// Write at `at`, or where the stream stands.
    async fn stdin_send(
        &self,
        at: Option<u64>,
        data: &[u8],
        eof: bool,
    ) -> std::io::Result<StdinWritten> {
        let mut stdin = self.stdin.lock().await;
        // A failure, or a drop of this future, leaves it unknown: the next write takes the stream.
        let known = stdin.written.take();
        let write = StdinWrite {
            at: at.or(known),
            data,
            eof,
            take: known.is_none(),
            fence: stdin.fence,
        };
        let w = self.jobs.write_stdin(&self.scope, &self.id, write).await?;
        *stdin = Stdin {
            written: Some(w.written),
            fence: w.fence,
        };
        Ok(w)
    }
}

/// A job on a terminal: a [`Job`] whose output is one stream and whose stdin is the terminal's input, and the
/// only handle with [`Self::resize`]. It keeps the latest size it set and sends it again after every
/// reattach, before any output (the client kernel's `ResizeOnOpen`), so a terminal that was resized while its
/// stream was down is the size its viewer left it at.
///
/// ```no_run
/// # async fn demo(jobs: &beyond_sandbox::Jobs) -> std::io::Result<()> {
/// use beyond_sandbox::exec_endpoint::jobs::{JobScope, PtySize};
/// let scope = JobScope::named("demo").map_err(std::io::Error::from)?;
/// let size = PtySize::new(80, 24).ok_or(std::io::ErrorKind::InvalidInput)?;
/// let term = jobs.start(&scope, "bash", ["-l"]).pty(size).run().await?;
/// // The viewer goes away; the terminal keeps running. Its window grows meanwhile.
/// let cursor = term.cursor();
/// term.resize(120, 40).await?;
/// // The viewer comes back, from the cursor it kept: the stream sends 120x40 before any output.
/// let term = jobs.resume(&cursor).await?.into_pty().map_err(|_| std::io::ErrorKind::InvalidInput)?;
/// term.output(None, &|c| print!("{}", String::from_utf8_lossy(c.data))).await?;
/// # Ok(())
/// # }
/// ```
pub struct PtyJob(Job);

impl std::ops::Deref for PtyJob {
    type Target = Job;
    fn deref(&self) -> &Job {
        &self.0
    }
}

impl std::fmt::Debug for PtyJob {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        self.0.fmt(f)
    }
}

impl PtyJob {
    /// The plain handle.
    pub fn into_job(self) -> Job {
        self.0
    }

    /// Set the terminal's size (wire `resize`), absolute, so a retry changes nothing; it is also the size every
    /// later attach of this handle sends first. `cols` and `rows` are from 1 to 1024, else `InvalidInput` and
    /// nothing is sent. Whether and when the size goes out now is the client kernel's: a stream that is
    /// reopening sends it at its reattach instead.
    pub async fn resize(&self, cols: u64, rows: u64) -> std::io::Result<PtySize> {
        use job_client::step::{Action, Event, Mark, Mode, State, step};
        let size = PtySize::new(cols, rows).ok_or_else(|| {
            std::io::Error::new(
                std::io::ErrorKind::InvalidInput,
                "pty: cols and rows are integers from 1 to 1024",
            )
        })?;
        let Some(term) = self.0.term.as_ref() else {
            return Err(std::io::Error::other("a terminal handle holds its size"));
        };
        term.set(size);
        // One handle, no stream: asked of the kernel as the one that holds the job and is not reopening.
        let at = State::for_attach(
            Mark::none(),
            0,
            Mode::Follow,
            false,
            0,
            true,
            size.cols,
            size.rows,
        );
        let (_, actions) = step(
            at,
            Event::Resize {
                cols: size.cols,
                rows: size.rows,
            },
            0,
            0,
        );
        let mut set = None;
        for a in actions {
            if let Action::Resize { cols, rows } = a
                && let Some(z) = PtySize::new(u64::from(cols), u64::from(rows))
            {
                set = Some(self.0.jobs.resize(&self.0.scope, &self.0.id, z).await?);
            }
        }
        set.ok_or_else(|| std::io::Error::other("the client kernel sent no resize"))
    }
}
