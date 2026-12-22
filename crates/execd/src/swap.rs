//! Replacing a running execd with a new binary under a `beyond-handoff` supervisor: whoever runs execd,
//! holding its listener. See `ARCHITECTURE.md`, "Replacing the binary".
//!
//! The running execd answers the supervisor on a control socket. It seals only when nothing would be lost
//! with it (`Intake::seal`, `execd-jobs`), and otherwise the handoff aborts and it serves on. Its successor
//! only reads until the old process has exited: it adopts the jobs as a restart does.

use std::io;
use std::os::unix::fs::DirBuilderExt as _;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use handoff::{
    DataDirLock, DrainReport, Drainable, Incumbent, ReadinessSnapshot, Role, SealReport,
    StateSnapshot,
};
use tokio::sync::{oneshot, watch};

use crate::fault::{self, At, Who};
use crate::{Ctx, Handle, Options};

/// The name a supervisor gives the listener it passes (`Supervisor::with_listener`).
pub const LISTENER: &str = "execd";
/// The longest a drain waits for requests a swap would cut. Every new connection waits this long for a swap
/// that is refused, so it is no more than a short request needs to end (a swap that commits is 36 ms at
/// most), and more than [`FRESH_GRACE`].
const DRAIN: Duration = Duration::from_millis(250);
/// How long a connection that has sent no request yet is waited for before a drain closes it.
pub(crate) const FRESH_GRACE: Duration = Duration::from_millis(100);
/// How long a successor waits for the execd it replaces to exit.
const EXIT_WAIT: Duration = Duration::from_secs(30);
/// In the state directory: locked by the serving execd until its process exits.
const LIVE: &str = ".execd.live";

/// What the accept loop and the connections of a supervised server watch.
#[derive(Default)]
pub(crate) struct Drain {
    pub on: watch::Sender<bool>,
    /// The accept loop has seen `on`, and takes no more connections.
    pub paused: AtomicBool,
    /// Connections that have sent no request yet.
    fresh: AtomicUsize,
}

/// One connection's share of [`Drain::fresh`], dropped at its first request or its end.
pub(crate) struct Fresh(Arc<Ctx>);

impl Fresh {
    pub fn new(ctx: &Arc<Ctx>) -> Option<Self> {
        ctx.drain.as_ref().map(|d| {
            d.fresh.fetch_add(1, Ordering::AcqRel);
            Self(ctx.clone())
        })
    }
}

impl Drop for Fresh {
    fn drop(&mut self) {
        if let Some(d) = &self.0.drain {
            d.fresh.fetch_sub(1, Ordering::AcqRel);
        }
    }
}

/// An execd that a supervisor runs.
pub struct Supervised {
    socket: PathBuf,
    role: Role,
}

impl Supervised {
    /// Read how the supervisor started this process. `socket` is the control socket the serving execd
    /// answers it on. Call before any other thread exists: the handoff's variables are removed from the
    /// environment.
    pub fn detect(socket: impl Into<PathBuf>) -> io::Result<Self> {
        Ok(Self {
            socket: socket.into(),
            role: handoff::detect_role().map_err(io::Error::other)?,
        })
    }

    /// [`crate::serve`], swappable. `bind` makes the listener when the supervisor passed none. In a
    /// successor this blocks until the execd it replaces has exited. Must be called inside a tokio
    /// runtime, with `Options::state_dir` set. Once [`Handle::superseded`] resolves, call
    /// [`Handle::restart`] and end the process: the successor waits for that.
    pub fn serve(
        self,
        opts: Options,
        bind: impl FnOnce() -> io::Result<std::net::TcpListener>,
    ) -> io::Result<Handle> {
        let Some(state) = opts.state_dir.clone() else {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "a supervised execd needs a state directory: without a jobs ledger a swap ends every job",
            ));
        };
        fault::io(At::SwapDir, Who::Path(&state), || {
            std::fs::DirBuilder::new()
                .recursive(true)
                .mode(0o700)
                .create(&state)
        })?;
        let build = env!("CARGO_PKG_VERSION").as_bytes().to_vec();
        match self.role {
            Role::ColdStart { mut inherited } => {
                let lock = DataDirLock::acquire_or_break_stale(&state).map_err(io::Error::other)?;
                lock_live(&state, Duration::ZERO)?;
                let listener = match inherited.take(LISTENER) {
                    Some(l) => l,
                    None => bind()?,
                };
                let handle = start(listener, opts)?;
                let incumbent = Incumbent::bind_cold_start(&self.socket, lock)
                    .map_err(io::Error::other)?
                    .with_build_id(build);
                answer(handle, incumbent)
            }
            Role::Successor(s) => {
                fault::point_blocking(At::SwapStarted, Who::Execd);
                let s = s.handshake(build.clone()).map_err(io::Error::other)?;
                // The old execd drains and seals while this waits.
                let mut s = s.wait_for_begin().map_err(io::Error::other)?;
                fault::point_blocking(At::SwapBegun, Who::Execd);
                // Said here, while the control socket is open: once the supervisor reads its end it kills this process.
                let (listener, lock) = (|| {
                    check(&opts, &state)?;
                    let listener = s.take_listener(LISTENER).ok_or_else(|| {
                        io::Error::other("the supervisor passed no `execd` listener")
                    })?;
                    crate::refuse_open(&listener.local_addr()?, &opts)?;
                    let lock = DataDirLock::acquire(&state).map_err(io::Error::other)?;
                    Ok::<_, io::Error>((listener, lock))
                })()
                .inspect_err(|e| crate::log_error!("this execd cannot take over: {e}"))?;
                fault::point_blocking(At::SwapReady, Who::Execd);
                let ready = ReadinessSnapshot {
                    listening_on: vec![listener.local_addr()?.to_string()],
                    healthz_ok: true,
                    advertised_revision_per_shard: Vec::new(),
                };
                // The old execd exits once this has bound the control socket, and resumes if this dies first.
                let incumbent = s
                    .announce_and_bind(ready, &self.socket, lock)
                    .map_err(io::Error::other)?
                    .with_build_id(build);
                lock_live(&state, EXIT_WAIT)?;
                answer(start(listener, opts)?, incumbent)
            }
        }
    }
}

fn start(listener: std::net::TcpListener, opts: Options) -> io::Result<Handle> {
    listener.set_nonblocking(true)?;
    let listener = tokio::net::TcpListener::from_std(listener)?;
    crate::serve_with(listener, opts, Some(Drain::default()))
}

/// Answer the supervisor on a thread of its own, for as long as this process serves.
fn answer(mut handle: Handle, incumbent: Incumbent) -> io::Result<Handle> {
    let (tx, rx) = oneshot::channel();
    let swap = Swap {
        ctx: handle.ctx.clone(),
        sealed: Mutex::new(None),
    };
    fault::io(At::SwapThread, Who::Execd, || {
        std::thread::Builder::new()
            .name("execd-swap".into())
            .spawn(move || {
                let served = incumbent.serve(swap).map_err(io::Error::other);
                let _ = tx.send(served);
            })
    })?;
    handle.superseded = Some(rx);
    Ok(handle)
}

/// Lock [`LIVE`] for the life of this process, waiting `wait` for its holder to exit.
fn lock_live(state: &Path, wait: Duration) -> io::Result<()> {
    let path = state.join(LIVE);
    let file = fault::io(At::SwapLock, Who::Path(&path), || {
        std::fs::OpenOptions::new()
            .write(true)
            .create(true)
            .truncate(false)
            .open(&path)
    })?;
    let until = Instant::now() + wait;
    loop {
        match rustix::fs::flock(&file, rustix::fs::FlockOperation::NonBlockingLockExclusive) {
            // Held until the process ends, when the kernel lets it go.
            Ok(()) => {
                std::mem::forget(file);
                return Ok(());
            }
            Err(rustix::io::Errno::WOULDBLOCK) if Instant::now() < until => {
                std::thread::sleep(Duration::from_millis(1));
            }
            Err(rustix::io::Errno::WOULDBLOCK) => {
                return Err(io::Error::other(
                    "another execd still serves this state directory",
                ));
            }
            Err(e) => return Err(e.into()),
        }
    }
}

/// Whether this binary can take over: what [`crate::serve`] would refuse or lose, found by reading alone.
fn check(opts: &Options, state: &Path) -> io::Result<()> {
    crate::fence::Base::open(opts.cgroup_parent.as_deref())?;
    let spools = crate::spool::stable_dir(opts.jobs_dir.as_deref(), state);
    for row in fault::io(At::SwapLedger, Who::Path(state), || {
        crate::ledger::read_strict(state)
    })? {
        let Some(spool) = row.spool.as_deref().map(Path::new) else {
            continue;
        };
        if spool.parent() != Some(spools.as_path()) {
            return Err(io::Error::other(format!(
                "a job's output is at {}, not under {}: the jobs directory differs",
                spool.display(),
                spools.display()
            )));
        }
        match std::fs::read_dir(spool) {
            Err(e) if e.kind() != io::ErrorKind::NotFound => return Err(e),
            _ => {}
        }
    }
    Ok(())
}

/// The serving execd's side of a handoff.
struct Swap {
    ctx: Arc<Ctx>,
    /// The token intake is shut under, from the drain that sealed it.
    sealed: Mutex<Option<u64>>,
}

impl Swap {
    fn token(&self) -> std::sync::MutexGuard<'_, Option<u64>> {
        crate::proc::locked(&self.sealed)
    }

    fn resume(&self) {
        if let Some(token) = self.token().take() {
            self.ctx.in_flight.reopen(token);
        }
        if let Some(d) = &self.ctx.drain {
            d.on.send_replace(false);
        }
    }
}

impl Drainable for Swap {
    /// Stop accepting, close connections as their requests end, and shut intake once nothing would be
    /// lost with this process. A server that stays busy is left unsealed, and [`Self::seal`] refuses.
    /// One with an open piped stdin or an owed callback is left alone: neither ends in the time a drain
    /// waits, so no client pays for that refusal.
    fn drain(&self, deadline: Instant) -> handoff::Result<DrainReport> {
        let until = deadline.min(Instant::now() + DRAIN);
        let Some(d) = &self.ctx.drain else {
            return Err(handoff::Error::Protocol("not supervised".into()));
        };
        if self.ctx.jobs.held_in_memory() > 0 {
            return Ok(DrainReport {
                open_conns_remaining: 0,
                accept_closed: false,
            });
        }
        d.paused.store(false, Ordering::Release);
        d.on.send_replace(true);
        while Instant::now() < until {
            if d.paused.load(Ordering::Acquire) && d.fresh.load(Ordering::Acquire) == 0 {
                let held = self.ctx.jobs.held_in_memory();
                if let execd_jobs::retire::Seal::Sealed { token } =
                    self.ctx.in_flight.seal(self.ctx.now_ms(), held)
                {
                    *self.token() = Some(token);
                    break;
                }
            }
            std::thread::sleep(Duration::from_millis(1));
        }
        Ok(DrainReport {
            open_conns_remaining: 0,
            accept_closed: true,
        })
    }

    fn seal(&self) -> handoff::Result<SealReport> {
        if self.token().is_none() {
            // The supervisor's `abort_reason`: what it is waiting out.
            return Err(handoff::Error::Protocol(format!(
                "busy: {} requests a swap would cut, {} open stdins or owed callbacks",
                self.ctx.in_flight.uncuttable(),
                self.ctx.jobs.held_in_memory()
            )));
        }
        // The successor reads the table from this file.
        if !self.ctx.jobs.save_whole() {
            return Err(handoff::Error::Protocol(
                "the jobs ledger could not be saved".into(),
            ));
        }
        fault::point_blocking(At::SwapSealed, Who::Execd);
        Ok(SealReport::default())
    }

    fn resume_after_abort(&self) -> handoff::Result<()> {
        crate::log_info!("handoff aborted: serving on");
        self.resume();
        Ok(())
    }

    fn snapshot_state(&self) -> StateSnapshot {
        StateSnapshot::default()
    }
}
