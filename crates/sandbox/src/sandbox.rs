//! Layers 2 and 3: [`Jobs`], and [`Sandbox`], the object that owns all three layers.

use std::sync::Arc;
use std::time::Duration;

use crate::exec::{ChunkSink, CommandRunner, ExecOutput, ExecResult};
use crate::exec_endpoint::HttpExecRunner;
use crate::exec_endpoint::jobs::{
    JobError, JobEvent, JobId, JobScope, JobSpec, JobStatus, PtySize, SandboxJobs, Started,
};
use crate::fs::shell::ShellFs;
use crate::job::{Hold, Job, Made, PtyJob};
use crate::token::TokenSource;

/// How long [`Command`] lets a command run unless told otherwise.
pub const DEFAULT_COMMAND_TIMEOUT: Duration = Duration::from_secs(120);

/// Jobs on the target an [`Exec`](crate::Exec) reaches: commands that outlive the call that started
/// them, are listed, read, followed and killed by id. The exec endpoint owns them (the target's
/// `execd`). Derefs to [`SandboxJobs`], whose methods are the operations.
#[derive(Clone)]
pub struct Jobs(Arc<dyn SandboxJobs>);

impl Jobs {
    /// Jobs on the target `exec` reaches, or `None` when it has none of its own (an exec that runs
    /// commands on this host).
    pub fn over(exec: Arc<dyn CommandRunner>) -> Option<Self> {
        exec.sandbox_jobs().map(Self)
    }

    /// Start a job the sandbox keeps from the start: it outlives this process and this connection. Same
    /// shape as the TypeScript/Python `jobs.start`: program + args, then optional
    /// [`id`](StartJob::id) / [`cwd`](StartJob::cwd) / [`label`](StartJob::label) /
    /// [`env`](StartJob::env) / [`stdin`](StartJob::stdin) / [`pty`](StartJob::pty), then
    /// [`.run()`](StartJob::run), which returns the [`Job`] handle.
    ///
    /// ```no_run
    /// # async fn demo(jobs: &beyond_sandbox::Jobs) -> std::io::Result<()> {
    /// use beyond_sandbox::exec_endpoint::jobs::JobScope;
    /// let scope = JobScope::named("demo").map_err(std::io::Error::from)?;
    /// let job = jobs
    ///     .start(&scope, "npm", ["run", "dev"])
    ///     .cwd("/work")
    ///     .label("dev server")
    ///     .run()
    ///     .await?;
    /// println!("{}", job.cursor());
    /// # Ok(())
    /// # }
    /// ```
    pub fn start<'a, I, S>(
        &'a self,
        scope: &'a JobScope,
        program: impl Into<String>,
        args: I,
    ) -> StartJob<'a>
    where
        I: IntoIterator<Item = S>,
        S: Into<String>,
    {
        StartJob {
            kind: std::marker::PhantomData,
            jobs: self,
            scope,
            id: None,
            spec: JobSpec {
                program: program.into(),
                args: args.into_iter().map(Into::into).collect(),
                cwd: None,
                label: String::new(),
                env: Vec::new(),
                stdin_open: false,
                pty: None,
                idempotency_key: None,
            },
            hold: false,
        }
    }

    /// The current incarnation of `id`, from offset 0. [`JobError::Gone`] when there is none.
    pub async fn get(&self, scope: &JobScope, id: &JobId) -> std::io::Result<Job> {
        let found = self
            .list(scope)
            .await?
            .into_iter()
            .find(|j| &j.id == id)
            .ok_or_else(|| {
                JobError::gone(format!("job {id} does not exist in {}", scope.name())).into_io()
            })?;
        Ok(Job::new(
            self.clone(),
            scope.clone(),
            id.clone(),
            Made {
                mark: found.mark,
                pid: 0,
                position: 0,
                stdin: false,
                pty: found.pty.is_some(),
                size: None,
                hold: None,
            },
        ))
    }

    /// Exactly the incarnation and offset a [`Job::cursor`] named (it carries its own scope), after your own
    /// restart. An id reused since is [`JobError::Gone`]; a cut or changed cursor is
    /// [`std::io::ErrorKind::InvalidInput`].
    pub async fn resume(&self, cursor: &str) -> std::io::Result<Job> {
        let c = job_client::decode(cursor).map_err(|e| {
            std::io::Error::new(
                std::io::ErrorKind::InvalidInput,
                format!("not a job cursor: {e:?}"),
            )
        })?;
        let scope = JobScope::named(c.scope_str()).map_err(std::io::Error::from)?;
        let id = JobId::parse(c.id_str())
            .ok_or_else(|| std::io::Error::new(std::io::ErrorKind::InvalidInput, "bad job id"))?;
        let mark = c.mark_str();
        let live = self
            .list(&scope)
            .await?
            .into_iter()
            .find(|j| j.id == id && j.mark == mark);
        let Some(live) = live else {
            return Err(JobError::gone(format!(
                "job {id} is gone: it was removed, or the id names another job now"
            ))
            .into_io());
        };
        Ok(Job::new(
            self.clone(),
            scope,
            id,
            Made {
                mark: mark.to_string(),
                pid: 0,
                position: c.offset(),
                stdin: false,
                pty: live.pty.is_some(),
                size: None,
                hold: None,
            },
        ))
    }

    /// Delete every ended job of the scope. The ids removed.
    pub async fn remove_ended(&self, scope: &JobScope) -> std::io::Result<Vec<JobId>> {
        let ended: Vec<JobId> = self
            .list(scope)
            .await?
            .into_iter()
            .filter(|j| matches!(j.status, JobStatus::Ended(_) | JobStatus::Lost))
            .map(|j| j.id)
            .collect();
        if ended.is_empty() {
            return Ok(ended);
        }
        let r = self.remove(scope, &ended, &[]).await?;
        Ok(ended
            .into_iter()
            .filter(|i| !r.running.contains(i) && !r.mismatch.contains(i))
            .collect())
    }
}

impl std::ops::Deref for Jobs {
    type Target = dyn SandboxJobs;
    fn deref(&self) -> &Self::Target {
        &*self.0
    }
}

/// A kept job as [`Jobs::start`] builds it. Configure it, then [`run`](Self::run): a [`Job`], or a [`PtyJob`]
/// once [`pty`](Self::pty) was asked for.
pub struct StartJob<'a, K = Plain> {
    kind: std::marker::PhantomData<K>,
    jobs: &'a Jobs,
    scope: &'a JobScope,
    id: Option<JobId>,
    spec: JobSpec,
    hold: bool,
}

/// A job that is not on a terminal ([`StartJob`]'s kind).
#[derive(Clone, Copy, Debug)]
pub struct Plain;

/// A job on a terminal ([`StartJob`]'s kind once [`StartJob::pty`] was asked for).
#[derive(Clone, Copy, Debug)]
pub struct OnTerminal;

impl<'a, K> StartJob<'a, K> {
    /// The job's name in its scope (omitted: a fresh one). An id that exists is [`JobError::Exists`].
    pub fn id(mut self, id: JobId) -> Self {
        self.id = Some(id);
        self
    }

    /// Run in this directory.
    pub fn cwd(mut self, cwd: impl Into<String>) -> Self {
        self.spec.cwd = Some(cwd.into());
        self
    }

    /// One-line label; newlines are replaced before it is written.
    pub fn label(mut self, label: impl Into<String>) -> Self {
        self.spec.label = label.into();
        self
    }

    /// Run with this variable set, over the sandbox's own environment.
    pub fn env(mut self, name: impl Into<String>, value: impl Into<String>) -> Self {
        self.spec.env.push((name.into(), value.into()));
        self
    }

    /// Keep the job's stdin open for [`Job::stdin_write`]. Default: it reads EOF at once.
    pub fn stdin(mut self) -> Self {
        self.spec.stdin_open = true;
        self
    }

    /// Run on a terminal of this size; its output is one stream and stdin is the terminal's input. What
    /// [`run`](StartJob::run) returns is then a [`PtyJob`], the one handle that can [`resize`](PtyJob::resize).
    pub fn pty(self, size: PtySize) -> StartJob<'a, OnTerminal> {
        let mut spec = self.spec;
        spec.pty = Some(size);
        StartJob {
            kind: std::marker::PhantomData,
            jobs: self.jobs,
            scope: self.scope,
            id: self.id,
            spec,
            hold: self.hold,
        }
    }

    /// The start's idempotency key (see [`JobSpec::idempotency_key`]); omitted, one is generated for each `run`.
    pub fn idempotency_key(mut self, key: impl Into<String>) -> Self {
        self.spec.idempotency_key = Some(key.into());
        self
    }

    /// Tie the job to this handle's connection until [`Job::keep`]: if the connection drops first (the process ends,
    /// the network is cut), the sandbox kills the job's group (wire `hold: true`). Default: the sandbox keeps it from
    /// the start. The connection is held open by a background task until `keep` or the handle is dropped; a held job's
    /// output is read with [`Job::output`], never from the held stream.
    pub fn hold(mut self) -> Self {
        self.hold = true;
        self
    }

    async fn start(self) -> std::io::Result<Job> {
        let id = self.id.clone().unwrap_or_else(JobId::fresh);
        let (started, hold) = if self.hold {
            let (started, hold) = self.start_held(&id).await?;
            (started, Some(hold))
        } else {
            (
                self.jobs.start_kept(self.scope, &id, &self.spec).await?,
                None,
            )
        };
        Ok(Job::new(
            self.jobs.clone(),
            self.scope.clone(),
            id,
            Made {
                mark: started.mark,
                pid: started.pgid,
                position: 0,
                stdin: self.spec.stdin_open || self.spec.pty.is_some(),
                pty: self.spec.pty.is_some(),
                size: self.spec.pty,
                hold,
            },
        ))
    }

    /// A held start: the stream's first event names the job, and a task keeps the stream open from then on.
    async fn start_held(&self, id: &JobId) -> std::io::Result<(Started, Hold)> {
        let (tx, rx) = tokio::sync::oneshot::channel();
        let tx = std::sync::Mutex::new(Some(tx));
        let (jobs, scope, id, spec) = (
            self.jobs.clone(),
            self.scope.clone(),
            id.clone(),
            self.spec.clone(),
        );
        let task = tokio::spawn(async move {
            let said = |r: std::io::Result<Started>| {
                if let Some(tx) = tx.lock().unwrap_or_else(|e| e.into_inner()).take() {
                    let _ = tx.send(r);
                }
            };
            let events = |ev: JobEvent<'_>| {
                if let JobEvent::Started(pgid, mark) = ev {
                    said(Ok(Started {
                        pgid,
                        mark: mark.to_string(),
                    }));
                }
            };
            // A stream that ends or breaks after the start is the sandbox's to decide (it killed the job, or the job
            // ended): the handle reports it on its next call. Before the start it is the start's error.
            let r = jobs.run_held(&scope, &id, &spec, &events).await;
            if let Err(e) = r {
                said(Err(e));
            }
        });
        let hold = Hold::new(task);
        let started = rx
            .await
            .map_err(|_| std::io::Error::other("the endpoint did not report the job's start"))??;
        Ok((started, hold))
    }
}

impl StartJob<'_, Plain> {
    /// Start the kept job; returns its handle once it runs.
    pub async fn run(self) -> std::io::Result<Job> {
        self.start().await
    }
}

impl StartJob<'_, OnTerminal> {
    /// Start the kept job on its terminal; returns its handle once it runs.
    pub async fn run(self) -> std::io::Result<PtyJob> {
        self.start().await?.into_pty().map_err(|_| {
            std::io::Error::other("job start: a terminal was asked for and the handle holds none")
        })
    }
}

/// A connected sandbox: the raw [`Exec`](crate::Exec), plus [`Files`](crate::Files) and [`Jobs`]
/// built on it.
#[derive(Clone)]
pub struct Sandbox {
    exec: Arc<dyn CommandRunner>,
    files: Arc<ShellFs>,
    jobs: Option<Jobs>,
}

impl Sandbox {
    /// Connect to the exec endpoint at `url`, authenticating with `token`, and probe once.
    /// A bad URL or token fails here. For an [`Exec`](crate::Exec) you already hold with no probe,
    /// use [`Self::over`] or [`Self::with_capabilities`].
    pub async fn connect(
        url: impl Into<String>,
        token: impl Into<TokenSource>,
    ) -> std::io::Result<Self> {
        let exec = HttpExecRunner::new(url)
            .map_err(|e| std::io::Error::new(std::io::ErrorKind::InvalidInput, e))?
            .bearer(token);
        let sb = Self::over(Arc::new(exec)).await?;
        sb.files.capabilities().await?;
        Ok(sb)
    }

    /// A sandbox over any [`Exec`](crate::Exec): a vendor SDK, a test double. Does not probe;
    /// the file helpers look at the target once when the first one needs to know.
    pub async fn over(exec: Arc<dyn CommandRunner>) -> std::io::Result<Self> {
        let files = Arc::new(ShellFs::connect(exec.clone()).await?);
        let jobs = Jobs::over(exec.clone());
        Ok(Self { exec, files, jobs })
    }

    /// A sandbox over `exec` whose tools are already known, so nothing is probed: to pin the
    /// fallback rung the file helpers use (a test of a sandbox without `rg`, `grep -Z` or `find
    /// -printf`).
    pub fn with_capabilities(
        exec: Arc<dyn CommandRunner>,
        caps: crate::fs::shell::Capabilities,
    ) -> Self {
        let files = Arc::new(ShellFs::with_capabilities(exec.clone(), caps));
        let jobs = Jobs::over(exec.clone());
        Self { exec, files, jobs }
    }

    /// Run `program` with `args`.
    pub fn exec<I, S>(&self, program: impl Into<String>, args: I) -> Command<'_>
    where
        I: IntoIterator<Item = S>,
        S: Into<String>,
    {
        Command {
            exec: &*self.exec,
            program: program.into(),
            args: args.into_iter().map(Into::into).collect(),
            cwd: None,
            timeout: DEFAULT_COMMAND_TIMEOUT,
            stdin: None,
            env: Vec::new(),
        }
    }

    /// Read, write, edit, list, search and glob files.
    pub fn files(&self) -> &ShellFs {
        &self.files
    }

    /// Long-running commands, when the target owns jobs: [`std::io::ErrorKind::Unsupported`] for an
    /// exec that has none.
    pub fn jobs(&self) -> std::io::Result<&Jobs> {
        self.jobs.as_ref().ok_or_else(|| {
            std::io::Error::new(
                std::io::ErrorKind::Unsupported,
                "this exec does not own jobs",
            )
        })
    }

    /// Copy local files and directories into the sandbox directory `remote_dir` as a tar stream
    /// ([`crate::bulk`]).
    pub async fn upload(
        &self,
        sources: crate::bulk::Sources,
        remote_dir: &str,
    ) -> Result<crate::bulk::Transfer, crate::bulk::BulkError> {
        crate::bulk::upload(&*self.exec, sources, remote_dir).await
    }

    /// Copy a sandbox directory's contents (or one file) into the local directory `local_dir`
    /// ([`crate::bulk`]).
    pub async fn download(
        &self,
        remote_path: &str,
        local_dir: &std::path::Path,
    ) -> Result<crate::bulk::Transfer, crate::bulk::BulkError> {
        crate::bulk::download(&*self.exec, remote_path, local_dir).await
    }

    /// The exec this sandbox runs on, for anything the helpers do not cover.
    pub fn raw(&self) -> &Arc<dyn CommandRunner> {
        &self.exec
    }
}

/// One command, as [`Sandbox::exec`] builds it. Run it with [`run`](Self::run), or
/// [`stream`](Self::stream) its output as it is produced.
pub struct Command<'a> {
    exec: &'a dyn CommandRunner,
    program: String,
    args: Vec<String>,
    cwd: Option<String>,
    timeout: Duration,
    stdin: Option<Vec<u8>>,
    env: Vec<(String, String)>,
}

impl Command<'_> {
    /// Run with this variable set, over the sandbox's own environment (the endpoint's rules apply:
    /// a name is `[A-Za-z_][A-Za-z0-9_]*` and not `EXECD_*`, at most 128 variables and 32 KiB in
    /// all). An exec that cannot set one, or an endpoint that predates it, is
    /// [`std::io::ErrorKind::Unsupported`]: the command is never run without it. Not combinable
    /// with [`stdin`](Self::stdin) or [`stream`](Self::stream).
    pub fn env(mut self, name: impl Into<String>, value: impl Into<String>) -> Self {
        self.env.push((name.into(), value.into()));
        self
    }

    /// Run in this directory.
    pub fn cwd(mut self, cwd: impl Into<String>) -> Self {
        self.cwd = Some(cwd.into());
        self
    }

    /// Kill the command after this long ([`DEFAULT_COMMAND_TIMEOUT`] otherwise).
    pub fn timeout(mut self, timeout: Duration) -> Self {
        self.timeout = timeout;
        self
    }

    /// Feed these bytes to the command's standard input, then close it. Not every exec can; one
    /// that cannot answers [`std::io::ErrorKind::Unsupported`].
    pub fn stdin(mut self, bytes: impl Into<Vec<u8>>) -> Self {
        self.stdin = Some(bytes.into());
        self
    }

    /// Run to completion and return the exit code and the output as **bytes**: what the command wrote,
    /// unaltered.
    pub async fn run(self) -> std::io::Result<ExecOutput> {
        Ok(self.run_result().await?.into())
    }

    async fn run_result(self) -> std::io::Result<ExecResult> {
        if !self.env.is_empty() {
            if self.stdin.is_some() {
                return Err(std::io::Error::new(
                    std::io::ErrorKind::Unsupported,
                    "a command with an environment and stdin is not offered",
                ));
            }
            return self
                .exec
                .run_with_env(
                    &self.program,
                    &self.args,
                    self.cwd.as_deref(),
                    self.timeout,
                    &self.env,
                )
                .await;
        }
        match self.stdin.as_deref() {
            Some(stdin) => {
                self.exec
                    .run_with_stdin(
                        &self.program,
                        &self.args,
                        self.cwd.as_deref(),
                        self.timeout,
                        stdin,
                    )
                    .await
            }
            None => {
                self.exec
                    .run(&self.program, &self.args, self.cwd.as_deref(), self.timeout)
                    .await
            }
        }
    }

    /// Run to completion, handing `on_chunk` each chunk of output as it arrives.
    ///
    /// A command given [`stdin`](Self::stdin) cannot be streamed: the one-shot path is the only
    /// way to feed stdin today. Calling this with stdin set is
    /// [`std::io::ErrorKind::Unsupported`] — use [`run`](Self::run) instead, so silence on the
    /// sink is never mistaken for a live empty stream.
    pub async fn stream(self, on_chunk: ChunkSink<'_>) -> std::io::Result<ExecResult> {
        if self.stdin.is_some() || !self.env.is_empty() {
            return Err(std::io::Error::new(
                std::io::ErrorKind::Unsupported,
                "streaming a command with stdin or env is not offered; call run() instead",
            ));
        }
        self.exec
            .run_streaming(
                &self.program,
                &self.args,
                self.cwd.as_deref(),
                self.timeout,
                on_chunk,
            )
            .await
    }
}
