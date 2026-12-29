//! execd: an exec endpoint that runs inside a sandbox and speaks the agent's exec protocol.
//!
//! The normative spec is the module doc of `crates/sandbox/src/exec_endpoint.rs`. execd implements
//! all of it: one request and one JSON answer (stdin in, base64 bytes out), streaming (frames, heartbeats,
//! disconnect kills, leftover processes), sandbox jobs and job-end notify. See this
//! crate's `ARCHITECTURE.md` for the request flow, the process model and every bound.
//!
//! This is the library the `execd` binary is a thin wrapper around, so a test harness can embed the
//! very code that ships:
//!
//! ```no_run
//! # async fn demo() -> std::io::Result<()> {
//! let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
//! let server = execd::serve(listener, execd::Options::new("/work"))?;
//! println!("exec endpoint at http://{}/", server.local_addr());
//! server.shutdown(std::time::Instant::now() + execd::STOP_DEADLINE).await;
//! # Ok(())
//! # }
//! ```

use std::net::SocketAddr;
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant};

use serde_json::Value;
use tokio_util::sync::CancellationToken;

mod admit;
mod answer;
mod cors;
mod decided;
mod durable;
mod exec;
mod fault;
mod fence;
/// The decision a conditional file write commits on (K4); `tests/file_commit_model.rs` runs the function
/// `rest/fsops.rs` calls.
#[doc(hidden)]
pub mod file_kernel;
mod frame;
mod http;
/// The job table's decisions, proven in Verus (`crates/execd-jobs`); the model checks the function
/// production calls.
#[doc(hidden)]
pub use execd_jobs as job_kernel;
/// The heartbeat, the one-shot's first answer and a job's signal scope, proven in Verus
/// (`crates/execd-wire`); `exec.rs` and `proc.rs` call it for each.
#[doc(hidden)]
pub use execd_wire as wire_kernel;
mod jobs;
mod kept;
mod ledger;
pub mod log;
mod notify;
mod pipes;
mod proc;
mod reads;
mod refused;
mod rest;
mod rmtree;
mod runas;
mod spool;
mod stamp;
mod term;
mod wall;
mod watch;

pub use notify::{
    ATTEMPT_TIMEOUT, CallbackAttempt, CallbackKind, NOTIFY_VERSION, NotifyTarget, parse_notify,
};
/// The version of the jobs ledger this execd reads, for a test that writes one.
#[doc(hidden)]
pub mod __ledger {
    pub const VERSION: u32 = crate::ledger::VERSION;
}

/// The table of test points (`fault/table.rs`), for the tests and the simulation that direct them.
#[doc(hidden)]
pub mod __points {
    pub use crate::fault::{DIE, ENV, FAIL, Form, PANIC, Row, SET, SHORT, TABLE};
}

/// Entry points for the fuzz targets and the parser tests; not part of the API.
#[doc(hidden)]
pub mod __fuzz {
    /// Parse a request body as the server does after the bearer: `true` if it is accepted, `false`
    /// if the server would answer `400`. Never panics.
    pub fn request(bytes: &[u8]) -> bool {
        crate::http::fuzz_request(bytes)
    }
}

/// The search walk beside `ignore::Walk`, for `tests/search_walk.rs`; not part of the API.
#[doc(hidden)]
pub mod __walk {
    /// `(files walk_paid visits, files ignore::Walk yields)` under `root`, each in order.
    pub fn files(root: &std::path::Path) -> (Vec<std::path::PathBuf>, Vec<std::path::PathBuf>) {
        crate::rest::fsops::walk_both(root, None, false)
    }

    /// The same for a list: every entry, to `depth`.
    pub fn entries(
        root: &std::path::Path,
        depth: Option<usize>,
    ) -> (Vec<std::path::PathBuf>, Vec<std::path::PathBuf>) {
        crate::rest::fsops::walk_both(root, depth, true)
    }
}

pub use hyper::HeaderMap;
pub use proc::become_subreaper;
pub use runas::{HELPER_FLAG, Resolved, RunAs, helper_main};
pub use spool::remove_stale_jobs_dirs;

/// How long a stop (`SIGTERM`) gives a job's processes to leave after their own `SIGTERM` before
/// `SIGKILL` (the `grace_ms` default of a job `kill`).
pub const JOB_STOP_GRACE: Duration = Duration::from_millis(300);

/// The longest of [`STOP_DEADLINE`] a shutdown gives the spawns under way: a stuck one must leave
/// the rest of the stop its time.
const BIRTHS_GRACE: Duration = Duration::from_secs(1);

/// The whole of a stop, from its start: ending the jobs, recording their ends, syncing their output and the
/// ledger. Under the 5 s a sandbox's supervisor gives before `SIGKILL`; what is not saved by then is as after a
/// crash.
pub const STOP_DEADLINE: Duration = Duration::from_millis(3500);

/// The spec's heartbeat: a stream silent for this long gets `{}` (streaming).
pub const HEARTBEAT_INTERVAL: Duration = Duration::from_millis(execd_wire::HEARTBEAT_MS);

/// How much of a job's output is kept: the spec's floor (jobs), 8 MiB. Older bytes read back as a
/// gap.
pub const JOB_OUTPUT_RETENTION: usize = 8 * 1024 * 1024;

/// How long an ended job keeps its output before it is dropped and only its status is kept
/// ([`Retention::output_ms`]).
pub const ENDED_OUTPUT_MS: u64 = 15 * 60 * 1000;

/// The most output kept over all running jobs ([`Options::running_bytes`]).
pub const RUNNING_BYTES: u64 = 256 * 1024 * 1024;

/// The most output retained over ended jobs ([`Retention::bytes`]).
pub const ENDED_BYTES: u64 = 256 * 1024 * 1024;

/// The most ended entries a server holds ([`Retention::max`]): 4096, one job every 21 seconds for a
/// day, which is what makes [`ENDED_ENTRY_MS`] a clock a busy sandbox can rely on rather than one the
/// ceiling undercuts. Measured cost of a full table (this host, release binary): 12-15 MiB of RSS
/// against 7 MiB at 256, a 1.5 MB ledger, and 12-22 ms for the change that asked, the ledger being
/// rewritten whole off the runtime (`benches/retention_scale.py`).
pub const ENDED_MAX: usize = 4096;

/// How long an ended job's entry is kept ([`Retention::entry_ms`]): 24 hours, so an unread result has
/// a predictable lifetime ([`ENDED_MAX`] is then the backstop, not the deadline).
pub const ENDED_ENTRY_MS: u64 = 24 * 60 * 60 * 1000;

/// The blocking disk jobs (the jobs ledger, a retention sweep's unlinks) that
/// run off the runtime at once ([`Ctx::disk_turn`]). A constant, not a knob: it bounds disk queue
/// depth — how many writes are in the queue to the disk at once — not CPU. Eight is the depth every
/// measurement and every shipped default in this crate was taken at, and the number is about the
/// disk, not the cores: each writer is a blocking thread that spends its time in `write`, so a
/// deeper pool only lengthens the queue on a slow disk, and a shallower one makes a job's life change
/// wait behind unrelated writes. Anything past the pool waits its turn, so the bound can delay a write
/// but never drop one. A job's output takes no turn: its keeper writes it.
pub const DISK_WRITERS: usize = 8;

/// Ended jobs whose output is synced at once. A bound of its own, never a [`DISK_WRITERS`] turn: a disk that
/// hangs an `fsync` must not stop a start, whose claim and save take those turns.
const OUTPUT_SYNCS: usize = 8;

/// Descriptors one request in flight holds at most (measured on the binary: a stream or a one-shot
/// 3, a job start 4: the connection's socket and two pipes).
const FDS_PER_REQUEST: u64 = 4;

/// [`Options::max_in_flight`] for a soft `RLIMIT_NOFILE` of `soft` (`None`: unlimited, so no cap):
/// what is left after an eighth of the limit (at least 64: the listener, the inotify instance, the
/// ledger, the spare, idle connections) is shared out at [`FDS_PER_REQUEST`] each, and never less
/// than 1, so a stingy limit still serves.
pub fn stream_limit(soft: Option<u64>) -> Option<usize> {
    let soft = soft?;
    let reserve = (soft / 8).max(64);
    let n = (soft.saturating_sub(reserve) / FDS_PER_REQUEST).max(1);
    Some(usize::try_from(n).unwrap_or(usize::MAX))
}

/// The largest answer the agent accepts (`DEFAULT_MAX_RESPONSE_BYTES`, 16 MiB). A one-shot answer is
/// one JSON object; the agent refuses a bigger one, so output past this would be thrown away at the
/// far end anyway.
pub const MAX_RESPONSE_BYTES: usize = 16 * 1024 * 1024;

/// The largest request the agent sends, in bytes. Derived, not chosen: the biggest thing the agent
/// ever puts in a request is a file's content as `stdin` (`ShellFs::write_slice`), and the
/// biggest file it writes is an edit's, capped at `MAX_EDIT_BYTES` = 64 MiB. Base64 turns 64 MiB
/// into `ceil(64 MiB / 3) * 4` = 89,478,488 bytes. The rest of the envelope is the command and its
/// arguments, which the kernel itself refuses past `ARG_MAX` (2 MiB on a default 8 MiB stack), so
/// the JSON that carries them, even at its worst, fits in that much again.
pub const MAX_REQUEST_BYTES: usize = (64 * 1024 * 1024usize).div_ceil(3) * 4 + 2 * 1024 * 1024;

/// Decides whether a request may run, from its headers alone: see [`Options::authorizer`]. Called
/// inline on the connection's task, so it must be quick and must not block.
pub type Authorizer = Arc<dyn Fn(&HeaderMap) -> bool + Send + Sync>;

/// Decides whether a request may read every scope's logs, from its headers alone: see
/// [`Options::log_grant`]. Called inline on the connection's task, so it must be quick and must not block.
pub type LogGrant = Arc<dyn Fn(&HeaderMap) -> bool + Send + Sync>;

/// Answers a `job` op this server does not implement: `Some((status, body))`, or `None` for the
/// usual 400. See [`Options::job_op_hook`].
/// [`Options::foreign_work`].
pub type ForeignWork = Arc<dyn Fn() -> Result<usize, String> + Send + Sync>;

pub type JobOpHook = Arc<dyn Fn(&str, &Value) -> Option<(u16, Value)> + Send + Sync>;

/// The request a [`RouteHook`] is shown: method, path, headers and a body that has not been read.
pub type HttpRequest = hyper::Request<hyper::body::Incoming>;

/// A response body an embedder streams: any frames, sent as they are produced.
pub type RouteBody = http_body_util::combinators::BoxBody<bytes::Bytes, std::io::Error>;

/// What a claimed request is answered with: the head is sent as soon as this resolves, then the body
/// streams for as long as it produces frames.
pub type RouteAnswer =
    std::pin::Pin<Box<dyn std::future::Future<Output = hyper::Response<RouteBody>> + Send>>;

/// A [`RouteHook`]'s verdict on a request.
#[allow(
    clippy::large_enum_variant,
    reason = "boxing the request would add an allocation to every request whenever a hook is set"
)]
pub enum Route {
    /// The hook handles it: execd sends this answer and does nothing else with the request.
    Claimed(RouteAnswer),
    /// Not the hook's: execd handles the request, handed back untouched, as it would without a hook.
    Declined(HttpRequest),
}

/// Lets an embedder claim requests by method and path before execd reads them as exec requests: see
/// [`Options::route_hook`]. Called inline on the connection's task, so it must decide quickly and
/// must not block; the work belongs in the returned future.
pub type RouteHook = Arc<dyn Fn(HttpRequest) -> Route + Send + Sync>;

/// How long an ended job keeps what it holds, and what the server does about it. Two tiers, one
/// sweeper (`jobs::sweep`): the **output** is dropped first (a *tombstone*: the entry keeps its
/// offsets, `state`, code and end, the log goes to `base == end`, and a late reader gets the status
/// plus a gap), and the **entry** is taken later, and only through the gate `remove` takes.
///
/// Every number is a knob, and every off value (`0`) is exactly what execd always did: nothing is
/// dropped and nothing is reaped, so a deployment that wants no retention sets all four to `0` and
/// keeps today's behaviour.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Retention {
    /// `EXECD_JOB_OUTPUT_MS`: drop an ended job's output this long after its end, keeping its entry.
    /// `0`: never. Default [`ENDED_OUTPUT_MS`] (15 min).
    pub output_ms: u64,
    /// `EXECD_JOBS_ENDED_BYTES`: the most output retained over ended jobs. Past it the oldest is
    /// tombstoned first, so a late reader gets the same answer it would past the retention: a gap.
    /// `0`: unbounded. Default [`ENDED_BYTES`] (256 MiB).
    pub bytes: u64,
    /// `EXECD_JOBS_ENDED_MAX`: the most ended entries the table holds. Past it the oldest ended
    /// entry is reaped, with no clock involved: a flood of tiny jobs grows only entries. `0`:
    /// unbounded. Default [`ENDED_MAX`] (4096).
    pub max: usize,
    /// `EXECD_JOB_ENTRY_MS`: reap an ended job's entry, status included, this long after its end.
    /// `0`: never. Default [`ENDED_ENTRY_MS`] (24 h): an ended result's lifetime is then predictable,
    /// and a client that reconnects later than that gets the defined `404`/`gone`, never a stream.
    pub entry_ms: u64,
}

impl Default for Retention {
    fn default() -> Self {
        Self {
            output_ms: ENDED_OUTPUT_MS,
            bytes: ENDED_BYTES,
            max: ENDED_MAX,
            entry_ms: ENDED_ENTRY_MS,
        }
    }
}

impl Retention {
    /// Whether any of the four is on. With all four at `0` the sweeper is never started and no
    /// ended job is touched.
    pub fn enabled(&self) -> bool {
        self.output_ms > 0 || self.bytes > 0 || self.max > 0 || self.entry_ms > 0
    }
}

/// What the deployment tells execd. [`Options::new`] is a conforming notify endpoint with the spec's
/// numbers and notify off, as an operator's deployment setting starts out.
#[derive(Clone)]
pub struct Options {
    /// Where a command runs when its request names no `cwd`.
    pub root: PathBuf,
    /// `HOME` for every command; `None` inherits execd's own.
    pub home: Option<PathBuf>,
    /// Answer `401` to any request without `Authorization: Bearer <this>` (`/livez` excepted).
    /// `None` accepts everything, which [`serve`] allows only on a loopback listener unless
    /// [`Self::insecure_no_auth`] says otherwise.
    pub bearer: Option<String>,
    /// The embedder's own authentication, instead of [`Self::bearer`]: every exec request and
    /// every request selected for the route hook must pass this check. A refusal is
    /// answered `401` (exactly as for a bad bearer) otherwise. Called once per request, before its
    /// body is read. It counts as authentication for [`serve`]'s fail-closed rule, so a non-loopback
    /// listener needs no bearer with it. Setting both this and [`Self::bearer`] is a configuration
    /// error: [`serve`] returns `InvalidInput`. The binary has no way to set it.
    pub authorizer: Option<Authorizer>,
    /// The one exception to "an operation sees only the jobs of its own scope" (ADR 0005, L4): a `logs` request
    /// that sets `all_scopes` reads the output of every scope's named jobs when this returns `true` for its
    /// headers (the embedder's own judgement, as for [`Self::authorizer`]: a sandbox's token, say). A request
    /// that asks for `all_scopes` and is not granted is refused `403`, never narrowed to its own scope. `None`
    /// (the default, and the binary's only choice): nothing is granted and every `logs` request sees its own
    /// scope. Only the `logs` op consults it; no other op can read another scope.
    pub log_grant: Option<LogGrant>,
    /// The web origins whose pages may call this server from a browser (CORS). Empty (the default): execd does
    /// nothing about CORS. Each entry is an exact origin, `scheme://host[:port]` as a browser sends it, or the list
    /// is `*` alone. A listed origin's preflight is answered `204` before authentication and before anything runs,
    /// and every other answer to it, a refusal or a stream included, can be read by the page. Requests are still
    /// authenticated, and `Access-Control-Allow-Credentials` is never sent. [`serve`] returns `InvalidInput` for a
    /// malformed entry, for `*` beside others, and for `*` with no [`Self::bearer`] or [`Self::authorizer`].
    pub allow_origins: Vec<String>,
    /// Allow [`serve`] with no bearer on a listener that is not loopback: anyone who can reach it
    /// runs commands. Off by default, so an embedding host cannot do it by forgetting the bearer.
    pub insecure_no_auth: bool,
    /// A stream silent this long gets a heartbeat. The spec's is [`HEARTBEAT_INTERVAL`]; a test
    /// that wants to see one quickly shortens it.
    pub heartbeat: Duration,
    /// Run every command as this uid, gid and groups instead of execd's own. The host must call
    /// [`helper_main`] first thing, and should prove the switch works with [`RunAs::check`].
    /// `None`: commands share execd's uid, and can read its memory and its environment.
    pub run_as: Option<RunAs>,
    /// How much of each job's output is kept; see [`JOB_OUTPUT_RETENTION`].
    pub job_output_retention: usize,
    /// `EXECD_JOBS_RUNNING_BYTES`: the one total for the output kept of all running jobs, apart from the ended
    /// jobs' budget. A start asking for more than [`Self::job_output_retention`] is refused when it does not
    /// fit; past the total, the largest keep less, down to an even share. `0`: no total. Default
    /// [`RUNNING_BYTES`].
    pub running_bytes: u64,
    /// How long an ended job keeps its output and its entry, and what the ceilings are; see
    /// [`Retention`]. All four off is what execd always did.
    pub retention: Retention,
    /// Where the retained output of kept jobs is spooled, as logs under a directory of
    /// execd's own (mode 0700); `None` is `$TMPDIR`, else `/tmp`. Use a disk-backed directory:
    /// on tmpfs the output is RAM.
    pub jobs_dir: Option<PathBuf>,
    /// Where the jobs ledger is kept (a directory of execd's own, mode 0700), so a restart of execd
    /// (a crash, a kill, a new binary) finds the jobs it started: the ones whose process groups run
    /// on are adopted into the table (listable, signalled, removed, and counted by
    /// [`Handle::activity`]); the ones that ended keep the status they ended with; one whose group
    /// is gone ends with its shell's saved status, else `-1`. Each entry names the job's spool
    /// directory (`ledger.rs`): its output is in files (`spool.rs`), so it writes through the
    /// restart, and the new execd rebuilds its log and answers `read` at the same offsets. A
    /// shutdown of this server leaves a job's group running when this is set, and kills it when not.
    /// `None`: nothing is kept, as before. Use a directory that dies with the machine the jobs run
    /// on (tmpfs): a ledger that outlives its processes only names groups that are gone.
    pub state_dir: Option<PathBuf>,
    /// The cgroup (a `cgroup2` directory, absolute) that everything execd starts for a caller is born
    /// under: each job's and command's own cgroup is made inside it, and what has none (file and
    /// archive helpers, an unfenced job) one that they share there. Its limits then cover all of it and none of execd.
    /// [`serve`] fails if it cannot be used, and a start whose child cannot move into its own fails: nothing
    /// runs outside it, and execd puts no process in it directly, so its children may have controllers. `None` (the default): execd's own cgroup, and jobs where it can make
    /// none run unfenced.
    pub cgroup_parent: Option<PathBuf>,
    /// Turn the kernel's memory controller on for the cgroups made under [`Options::cgroup_parent`], so that a
    /// command and a job say whether they ran out of memory (`oom_killed`). It sets no limit. Only for a parent that
    /// nobody else puts a process in: the kernel lets none join it from then on. Where it cannot be turned on, one
    /// line says so and `oom_killed` is absent. `false` by default; nothing without a named parent.
    pub cgroup_memory: bool,
    /// The most output a one-shot answer carries; see [`MAX_RESPONSE_BYTES`].
    pub max_response_bytes: usize,
    /// The most a request may carry; see [`MAX_REQUEST_BYTES`].
    pub max_request_bytes: usize,
    /// Told of every request, stream and callback attempt. `None` costs one branch per event.
    pub observer: Option<Arc<dyn Observer>>,
    /// Close a connection that has had no request in flight for this long: HTTP/1.1 is closed, HTTP/2
    /// is sent a GOAWAY. A request in flight (a stream or a held job, however long, even while it
    /// only sends heartbeats) is never cut, and the clock starts again when its answer ends. `None`
    /// (the default) starts no timer at all. For a sandbox that sleeps when it has no network
    /// traffic behind a proxy that pools connections.
    pub idle_timeout: Option<Duration>,
    /// Asked about a `job` op execd does not implement, with the op's name and the whole `job`
    /// object: `Some((status, body))` is sent as a JSON response, `None` gets the usual 400. Called
    /// only for an unknown op, after authentication and request parsing, never for one execd handles.
    /// It is synchronous and runs on the server's own thread, so it must be quick and must not block.
    pub job_op_hook: Option<JobOpHook>,
    /// The embedder's own count of live work execd's table does not hold (a process that outlived a
    /// hard kill of the server), read by `retire` after intake is shut: `Err` answers `500` and
    /// reopens. `None` counts none.
    pub foreign_work: Option<ForeignWork>,
    /// The binary the keepers are started from (a terminal's, and the jobs' output keeper): execd's own,
    /// run in keeper mode. A host with neither this nor [`helper_main`] keeps its jobs' pipes on a thread,
    /// unless it has a `state_dir`, where a job's start then fails. Default
    /// `/proc/self/exe`; a host that embeds execd in a process that does not call [`helper_main`]
    /// first (a test binary) names the `execd` binary here.
    pub helper_exe: Option<PathBuf>,
    /// At most this many open terminals; a start beyond it is `503 no pseudo-terminal is free`, as
    /// when the kernel's table is full. `None` (the default) is the kernel's own limit. Set only by
    /// `EXECD_TERMINALS_MAX`, so a test can reach the refusal without filling the machine's ptys.
    pub terminals_max: Option<usize>,
    /// At most this many requests in flight (a stream, a one-shot, a job start: everything but the
    /// health paths and a request the route hook claims); one more is answered `503` with
    /// `retry-after: 1` and holds nothing. Each holds descriptors (3 or 4 measured: its socket and its
    /// pipes), so a limit sized from `RLIMIT_NOFILE` ([`stream_limit`]) keeps the
    /// descriptors from running out under the requests execd already took. `None` (the default here,
    /// and `EXECD_MAX_STREAMS=0`) is no cap: the descriptor limit alone ends it.
    pub max_in_flight: Option<usize>,
    /// Out of descriptors, answer the connections waiting in the kernel's queue `503` with a spare
    /// descriptor ([`http::accept_loop`]). `false` (`EXECD_SHED_WHEN_OUT_OF_FDS=0`) leaves them
    /// waiting, as before this existed.
    pub shed_when_out_of_fds: bool,
    /// Optionally restrict the hook to these URI paths. A false result skips
    /// the hook entirely, including its early authentication. The ordinary
    /// execd handler still enforces its own authorization and admission.
    /// With no filter, all non-health requests enter the hook as before.
    pub route_hook_filter: Option<fn(&str) -> bool>,
    /// Shown selected requests except the health paths, after [`Self::authorizer`] or [`Self::bearer`]
    /// has accepted it (a refused one is answered `401` and the hook never sees it) and before its
    /// body is read: [`Route::Claimed`] takes the request over, [`Route::Declined`] hands it back to
    /// execd, which then treats it exactly as it would without a hook. For selected paths, a refused
    /// request of any method gets `401`. On other non-health paths a non-`POST` gets `405` unchecked.
    ///
    /// A claimed request is not execd's work. It is not counted in [`Activity::in_flight`], nor in the
    /// connection's idle timeout, so a stream a claimed handler holds open for hours does not keep a
    /// host that pauses on [`Handle::activity`] awake: if the claimed work must keep the host up, the
    /// embedder says so itself. The answer's head goes out as soon as the future resolves, so a
    /// handler can reply at once and then stream the body while it reads the request body, full
    /// duplex over HTTP/2 (HTTP/1.1 is half duplex in practice for most clients). The request body
    /// is not bounded by [`Self::max_request_bytes`], which does not apply to a claimed request: the
    /// handler owns its own body bounds. The reference endpoint claims nothing.
    pub route_hook: Option<RouteHook>,
    /// The document `GET /openapi.json` serves instead of the built-in one. The route, its
    /// authorization and its admission are unchanged; execd does not parse it. The embedder owns
    /// its truth (the checked-in document stays the upstream contract). `None`: the built-in one.
    pub openapi: Option<&'static [u8]>,
}

impl Options {
    pub fn new(root: impl Into<PathBuf>) -> Self {
        Self {
            root: root.into(),
            home: None,
            bearer: None,
            authorizer: None,
            log_grant: None,
            allow_origins: Vec::new(),
            insecure_no_auth: false,
            heartbeat: HEARTBEAT_INTERVAL,
            run_as: None,
            job_output_retention: JOB_OUTPUT_RETENTION,
            running_bytes: RUNNING_BYTES,
            retention: Retention::default(),
            jobs_dir: None,
            state_dir: None,
            cgroup_parent: None,
            cgroup_memory: false,
            max_response_bytes: MAX_RESPONSE_BYTES,
            max_request_bytes: MAX_REQUEST_BYTES,
            observer: None,
            idle_timeout: None,
            job_op_hook: None,
            foreign_work: None,
            helper_exe: None,
            terminals_max: None,
            max_in_flight: None,
            shed_when_out_of_fds: true,
            route_hook_filter: None,
            route_hook: None,
            openapi: None,
        }
    }
}

impl std::fmt::Debug for Options {
    /// Never shows the bearer.
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Options")
            .field("root", &self.root)
            .field("home", &self.home)
            .field("bearer", &self.bearer.as_ref().map(|_| "<redacted>"))
            .field("authorizer", &self.authorizer.is_some())
            .field("log_grant", &self.log_grant.is_some())
            .field("allow_origins", &self.allow_origins)
            .field("insecure_no_auth", &self.insecure_no_auth)
            .field("heartbeat", &self.heartbeat)
            .field("run_as", &self.run_as)
            .field("job_output_retention", &self.job_output_retention)
            .field("running_bytes", &self.running_bytes)
            .field("retention", &self.retention)
            .field("jobs_dir", &self.jobs_dir)
            .field("state_dir", &self.state_dir)
            .field("cgroup_parent", &self.cgroup_parent)
            .field("cgroup_memory", &self.cgroup_memory)
            .field("max_response_bytes", &self.max_response_bytes)
            .field("max_request_bytes", &self.max_request_bytes)
            .field("observer", &self.observer.is_some())
            .field("idle_timeout", &self.idle_timeout)
            .field("job_op_hook", &self.job_op_hook.is_some())
            .field("foreign_work", &self.foreign_work.is_some())
            .field("route_hook_filter", &self.route_hook_filter.is_some())
            .field("route_hook", &self.route_hook.is_some())
            .field("openapi", &self.openapi.is_some())
            .finish()
    }
}

/// How a streamed command's exchange ended, as the endpoint saw it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum StreamEnd {
    /// The command exited (or was signalled) and its final frame was sent.
    Finished,
    /// The endpoint enforced `timeout_ms`.
    TimedOut,
    /// The client went away before the final frame. `killed` is whether the endpoint then killed
    /// the process group.
    Disconnected { killed: bool },
}

/// A streamed command that has started.
#[derive(Clone, Debug)]
pub struct StreamStart {
    /// Unique per server, in the order streams start: how [`Observer::stream_ended`] names one.
    pub seq: u64,
    /// The command's process group (it leads it).
    pub pgid: u32,
    pub command: String,
    pub args: Vec<String>,
    pub at: Instant,
}

/// Told what the endpoint does. Every method has an empty default and is called inline, so an
/// implementation must be quick and must not block. Unset ([`Options::observer`]) it costs one
/// branch per event and builds none of the arguments.
pub trait Observer: Send + Sync + 'static {
    /// A request that passed authentication and parsed: its headers (names lowercased) and its
    /// JSON body.
    fn request(&self, _headers: &[(String, String)], _body: &Value) {}
    /// A streamed command (or a held job start) began.
    fn stream_started(&self, _start: &StreamStart) {}
    /// The stream `seq` ended so.
    fn stream_ended(&self, _seq: u64, _end: StreamEnd, _at: Instant) {}
    /// A notify callback attempt ended.
    fn callback(&self, _attempt: &CallbackAttempt) {}
}

/// A kept jobs job that has not ended.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct KeptJob {
    /// The job's process group.
    pub pgid: i32,
    pub scope: String,
    pub id: String,
}

/// A kept terminal that has not ended and whose keeper holds it: what a host that lets idle machines
/// sleep needs to tell a terminal waiting at its prompt from one at work.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Terminal {
    pub scope: String,
    pub id: String,
    /// The session's process group.
    pub pgid: i32,
    /// The slave's device number (`st_rdev` of its `/dev/pts/N`); 0 if it could not be read.
    pub pts_rdev: u64,
    /// The `st_dev` of the devpts the slave lives on: a nested devpts reuses `st_rdev` numbers, so
    /// the two together name the slave. 0 if it could not be read.
    pub pts_fs: u64,
    /// A stream (`attach`, a held start) is open on it now.
    pub attached: bool,
    /// The job's processes: its group plus every marked process that left it (the set `kill` signals).
    /// Empty where they could not be looked for, which does not say the job has none.
    pub members: Vec<u32>,
}

/// What the server is doing now.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Activity {
    /// Requests from handler start until the response body is dropped: an open stream, an `attach`,
    /// a held `start` and a long one-shot command all count. `/livez` and `/healthz` never do.
    pub in_flight: usize,
    /// Every job that was kept and has not ended, with its process group.
    pub running_kept: Vec<KeptJob>,
    /// Every job in the table that has not ended, in any scope, held or kept.
    pub jobs_alive: usize,
    /// Jobs whose notify notification is owed and not yet settled: an attempt in flight or a retry
    /// waiting on its backoff, from the moment a callback becomes owed until it is settled,
    /// abandoned at the attempt limit, or the job is removed. A host that pauses idle machines
    /// must stay awake while this is not zero.
    pub callbacks_owed: usize,
    /// Every kept terminal that has not ended (see [`Terminal`]).
    pub terminals: Vec<Terminal>,
}

/// One job's count in [`Ctx::in_flight`], released when the job ends.
pub(crate) struct Held(Arc<Ctx>);

impl Drop for Held {
    fn drop(&mut self) {
        self.0.in_flight.leave();
        self.0.activity_changed();
    }
}

/// Everything a request handler shares.
pub(crate) struct Ctx {
    pub opts: Options,
    /// [`Options::allow_origins`], checked.
    pub cors: cors::Cors,
    /// The environment variables no command may inherit: every `EXECD_*` execd was started with.
    pub scrub: Vec<std::ffi::OsString>,
    pub jobs: jobs::Jobs,
    /// Where kept jobs' output is held.
    pub spool: spool::JobsDir,
    /// Where everything started here is born (`Options::cgroup_parent`).
    pub cgroups: Arc<fence::Base>,
    /// Wakes a job's follower when its log changes (`watch.rs`).
    pub hub: Arc<watch::Hub>,
    /// The kernel's socket tables, for every connection that watches its peer (`http::peer_lost`).
    pub sockets: http::Sockets,
    /// Set when a shutdown begins: a held job's client leaving with it is not a client leaving.
    pub stopping: std::sync::atomic::AtomicBool,
    /// Set with `stopping` when the shutdown is a restart (`SIGHUP`): a held job nobody kept is left
    /// for the next execd instead of killed with its connection.
    pub restarting: std::sync::atomic::AtomicBool,
    pub groups: proc::Groups,
    /// The callback client, built on the first attempt: a deployment that never keeps a job with
    /// `notify` never pays for it.
    pub client: tokio::sync::OnceCell<Result<reqwest::Client, String>>,
    /// The kernel's clock starts here.
    pub epoch: Instant,
    /// [`Self::now_ms`]'s state.
    pub lease_clock: std::sync::Mutex<job_kernel::retire::Clock>,
    pub next_seq: AtomicU64,
    /// Requests in flight, server-wide: the sum of every connection's own count.
    pub in_flight: admit::InFlightCount,
    /// Permits for the [`DISK_WRITERS`] blocking disk jobs at once (see [`Ctx::disk_turn`]).
    pub disk_slots: Arc<tokio::sync::Semaphore>,
    /// Permits for the [`OUTPUT_SYNCS`] ended jobs whose output is being synced (`jobs::sync_output`).
    pub sync_slots: tokio::sync::Semaphore,
    /// The keeper of the jobs' pipes (`pipes.rs`), started with the server and again if it ends.
    pub pipes: std::sync::Mutex<Option<Arc<pipes::Keeper>>>,
    /// Held across a replacement keeper's start, so the starts that need one share it.
    pub pipes_starting: tokio::sync::Mutex<()>,
    /// Bumped whenever [`Handle::activity`] may have changed (shared with `jobs`).
    pub activity: Arc<tokio::sync::watch::Sender<u64>>,
}

impl Ctx {
    /// Count work an admitted request hands to a job that may outlive it, until the [`Held`] drops (RT5): the
    /// request's own count ends with its handler, and a retire must not read idle under an effect still to land.
    pub(crate) fn hold(self: &Arc<Self>) -> Held {
        self.in_flight.hold();
        self.activity_changed();
        Held(self.clone())
    }

    /// The retirement lease's clock in ms (`execd_jobs::retire::Clock`): it runs across a sleep the
    /// monotonic clock does not see.
    pub fn now_ms(&self) -> u64 {
        let mono = u64::try_from(self.epoch.elapsed().as_millis()).unwrap_or(u64::MAX);
        let mut clock = proc::locked(&self.lease_clock);
        *clock = clock.tick(mono, wall_ms());
        clock.now
    }

    pub fn activity_changed(&self) {
        self.activity.send_modify(|v| *v = v.wrapping_add(1));
    }

    /// A turn for one blocking disk job — a ledger write, a retention sweep's
    /// unlinks — of the [`DISK_WRITERS`] allowed at once. The one gate every off-loop disk job
    /// passes, so the threads are bounded however many jobs and sweeps want one. `None` only when
    /// the semaphore is closed, which happens only with the server and so never while a job runs;
    /// the caller then does its write without a turn rather than not at all.
    pub(crate) async fn disk_turn(&self) -> Option<tokio::sync::SemaphorePermit<'_>> {
        self.disk_slots.acquire().await.ok()
    }

    /// Run `write` on the ledger's writer thread and wait for what it returns. The write is made whether or not the
    /// caller still waits, and holds `turn` until it is done. `None`: it was not made, or it panicked.
    pub(crate) async fn on_ledger_writer<T: Send + 'static>(
        self: &Arc<Self>,
        turn: Option<tokio::sync::OwnedSemaphorePermit>,
        write: impl FnOnce(&jobs::Jobs) -> T + Send + 'static,
    ) -> Option<T> {
        let (tx, rx) = tokio::sync::oneshot::channel();
        let me = self.clone();
        let write = fault::context::carried_fn(move || {
            let wrote = write(&me.jobs);
            drop(turn);
            let _ = tx.send(wrote);
        });
        self.jobs.ledger().queue(Box::new(write));
        rx.await.ok()
    }

    /// Write the jobs ledger for a change of a job's life, on the ledger's writer thread and holding one of
    /// the [`DISK_WRITERS`] turns. The caller awaits it before it
    /// answers, so the answer still promises what it promised when the write was inline: when a
    /// `start` answers, the ledger has the job; when a `remove` answers, it does not. What it costs is
    /// one record of the change (`ledger.rs`), not the table: 1.5 MB a change at a full table was
    /// minutes of nothing for the requests this server exists to answer, on the runtime's thread
    /// before and on a disk-writer thread since.
    ///
    /// Ordering against another writer — a second life change, or a retention sweep's — is the
    /// ledger's: `Ledger::save` takes the file's writer lock and only then snapshots the table, so
    /// writes are serialized and the last file written is the last state snapshotted, whichever
    /// thread wrote it. A write that was asked for earlier can never land over a newer one.
    ///
    /// `false`: the write did not reach the files (it is retried, `jobs::start_ledger_retry`).
    pub(crate) async fn save_jobs(self: &Arc<Self>) -> bool {
        if !self.jobs.ledger().enabled() {
            return true;
        }
        if cfg!(feature = "mut_ledger_write_inline") {
            return self.jobs.save();
        }
        let turn = self.disk_slots.clone().acquire_owned().await.ok();
        self.on_ledger_writer(turn, jobs::Jobs::save)
            .await
            .unwrap_or(false)
    }

    /// [`Self::save_jobs`] for a keyed start's claim (K10): written, synced, renamed and its directory
    /// synced on the ledger's writer thread, and how that came out returned, so the start still refuses when
    /// the claim is not on disk. A claim nobody wrote is a refusal, never a spawn.
    pub(crate) async fn claim_jobs(self: &Arc<Self>) -> job_kernel::Persist {
        let turn = self.disk_slots.clone().acquire_owned().await.ok();
        self.on_ledger_writer(turn, jobs::Jobs::claim)
            .await
            .unwrap_or(job_kernel::Persist::Failed)
    }
}

/// What the `logs` op asks, for a caller in this process ([`Handle::logs`]): the op's own members, with the
/// same meaning. `scope` is the scope whose jobs are read; `None` reads every scope's, and each line then
/// carries its `scope` (the in-process caller needs no `log_grant`).
#[derive(Clone, Debug, Default)]
pub struct LogsQuery {
    pub scope: Option<String>,
    /// Only these jobs' names (empty: every named job).
    pub names: Vec<String>,
    /// Only this run of each named job (`None`: every run).
    pub run: Option<u64>,
    /// `stdout`, `stderr` or `both` (`None`).
    pub stream: Option<String>,
    /// Only lines this query takes (`crates/logs-query/RULES.md`). `started`, `exited` and `gap` are given
    /// whatever it says.
    pub query: Option<String>,
    /// With each match, up to this many lines (at most 50) before and after it of its run and stream.
    pub context: Option<u64>,
    /// Keep the stream open for new lines.
    pub follow: bool,
    /// Where to resume: the text of a `{"cursor":..}` frame an earlier read gave.
    pub cursor: Option<String>,
    /// At most this many lines.
    pub limit: Option<u64>,
    /// The newest this many lines (1 to 10000; fewer if their entries would pass about 1 MiB as written), then a cursor that continues
    /// after them. Not with `cursor` or `limit`.
    pub tail: Option<u64>,
    /// Only entries from this time, included: `30s`, `10m`, `2h`, `7d` ago, or RFC 3339.
    pub since: Option<String>,
    /// Only entries before this time.
    pub until: Option<String>,
    /// The page of `tail` (100) lines before an earlier answer: that answer's `before`. Not with `cursor`,
    /// `limit` or `follow`.
    pub before: Option<String>,
}

/// A `logs` query execd refused: `400` (a malformed `stream`, `query`, `context` or `cursor`) or `409` (a cursor past a
/// job's end), as the op would answer it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct LogsError {
    pub status: u16,
    /// The refusal's own code where it has one: `cursor_query_mismatch`, a cursor used with other filters;
    /// `invalid_query`, a `query` that is not one.
    pub code: Option<&'static str>,
    pub message: String,
    /// Where in the `query` the mistake is, as a count of characters from 0, when that is certain.
    pub at: Option<usize>,
}

impl std::fmt::Display for LogsError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "logs {}: {}", self.status, self.message)
    }
}

impl std::error::Error for LogsError {}

/// A running server.
pub struct Handle {
    addr: SocketAddr,
    stop: CancellationToken,
    accept: tokio::task::JoinHandle<()>,
    reaper: CancellationToken,
    ctx: Arc<Ctx>,
}

impl Handle {
    pub fn local_addr(&self) -> SocketAddr {
        self.addr
    }

    /// The `logs` op without HTTP: the same reader the op runs (one implementation), for a host embedding
    /// execd. The receiver yields the op's NDJSON frames in batches (each batch ends with a `{"cursor":..}`
    /// frame naming exactly what it gave): a line is
    /// `{"type":"line","t","job","run","stream","offset","line"[,"partial"],"mark"[,"scope"]}`, another entry
    /// `{"type":"started"|"gap"|"exited","t","job","run",..,"mark"[,"scope"]}` (`gap` with `bytes`, `exited` with
    /// `code` and `signal`), and a quiet follow gets `{}` heartbeats. `mark` is the job's (`EXECD_JOB_MARK`), on
    /// this read only: it names one incarnation, where an id started again has the same `job` and `run`. The receiver ends when a non-follow query is
    /// drained or its limit is met; dropping it ends a follow. A cursor past a job's end is [`LogsError`] `409`
    /// when the query starts, or an `{"error":..}` frame if a follow meets it later. Must be called inside a
    /// tokio runtime.
    pub fn logs(
        &self,
        query: LogsQuery,
    ) -> Result<tokio::sync::mpsc::Receiver<bytes::Bytes>, LogsError> {
        jobs::logs::read(&self.ctx, query)
    }

    /// What the server is doing now.
    pub fn activity(&self) -> Activity {
        let (jobs_alive, running_kept, callbacks_owed) = self.ctx.jobs.alive();
        Activity {
            in_flight: self.ctx.in_flight.get(),
            running_kept,
            jobs_alive,
            callbacks_owed,
            terminals: self.ctx.jobs.terminals(),
        }
    }

    /// Bumps whenever [`Self::activity`] may have changed: a request starts or ends, a job is kept,
    /// a kept job ends, a job is removed. Never for output. A bump with no subscriber costs a store.
    pub fn activity_changed(&self) -> tokio::sync::watch::Receiver<u64> {
        self.ctx.activity.subscribe()
    }

    /// Saves and `fsync`s of the jobs ledger and of ended jobs' output that failed: each was logged at
    /// error, and what it covered is lost by a machine crash.
    pub fn save_failures(&self) -> u64 {
        self.ctx.jobs.ledger().failures()
    }

    /// A stop (`SIGTERM`, `SIGINT`): stop accepting, drop every open connection and end every process
    /// group, a job's included, with or without a ledger (S6): jobs get `SIGTERM`, then `SIGKILL`
    /// after `JOB_STOP_GRACE`; a command's group is killed. The ledger keeps every job with its end and
    /// output, and the next execd adopts none. Returns how many groups it ended.
    ///
    /// The whole stop comes out of `by` ([`STOP_DEADLINE`] from now is what execd's own binary gives; a
    /// host that does other work before this gives what is left of its supervisor's patience). Every group
    /// is ended however near or past `by` is, and the call returns soon after it: what was not saved by
    /// then is as after a crash.
    pub async fn shutdown(self, by: std::time::Instant) -> usize {
        self.shutdown_for(job_kernel::Stop::Term, by.into()).await
    }

    /// A restart (`SIGHUP`): as a stop, except that a job's group is left running and kept in the
    /// ledger when there is one (`Options::state_dir`), for the next execd to adopt (S3, S4), and
    /// killed when there is not. Returns how many groups it killed.
    pub async fn restart(self) -> usize {
        let by = tokio::time::Instant::now() + STOP_DEADLINE;
        self.shutdown_for(job_kernel::Stop::Hup, by).await
    }

    async fn shutdown_for(self, stop: job_kernel::Stop, by: tokio::time::Instant) -> usize {
        self.ctx.stopping.store(true, Ordering::Release);
        self.ctx
            .restarting
            .store(stop == job_kernel::Stop::Hup, Ordering::Release);
        self.stop.cancel();
        let _ = self.accept.await;
        let ended = if stop == job_kernel::Stop::Term {
            jobs::stop_all(&self.ctx, JOB_STOP_GRACE, by).await
        } else {
            Vec::new()
        };
        // The groups there are end first, so a stuck spawn delays nobody's end. A child whose spawn is
        // under way is in no group yet: the set is closed, so it ends as it enters ([`proc::Groups`]),
        // and the wait is for that, and for its job's row to be saved below.
        let killed = ended.len() + self.ctx.groups.shutdown(stop);
        let born_by = by.min(tokio::time::Instant::now() + BIRTHS_GRACE);
        let _ = tokio::time::timeout_at(born_by, proc::births_over()).await;
        // Before the last save and the exit: a removal's files are not gone with its row left behind.
        let _ =
            tokio::time::timeout_at(jobs::at_least_once(by), self.ctx.jobs.seal_removals()).await;
        let record = self
            .ctx
            .groups
            .at_shutdown(job_kernel::Kind::Job, stop)
            .record;
        if record && stop == job_kernel::Stop::Term {
            jobs::record_stopped(&self.ctx, by).await;
        } else {
            let save = self.ctx.save_jobs();
            let _ = tokio::time::timeout_at(jobs::at_least_once(by), save).await;
        }
        {
            use fault::{At, Who};
            fault::point(At::StopSaved, Who::Execd).await;
        }
        // A cgroup whose removal is still queued, a finished command's too, would outlive the process. One wait for
        // all of them, so they share what a late stop still gets.
        if stop == job_kernel::Stop::Term {
            jobs::release_stopped(ended, by).await;
        } else {
            let _ = tokio::time::timeout_at(jobs::at_least_once(by), fence::removed()).await;
        }
        // Off the runtime: a disk that does not answer must not hold the caller past `by`. What is left is
        // removed by the next start.
        let ctx = self.ctx.clone();
        let cleaned = proc::off_runtime(proc::Spare::Wait, move || ctx.spool.clean());
        let _ = tokio::time::timeout_at(jobs::at_least_once(by), cleaned).await;
        self.reaper.cancel();
        killed
    }
}

/// The wall clock, in ms since the epoch.
pub(crate) fn wall_ms() -> u64 {
    let now = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |d| u64::try_from(d.as_millis()).unwrap_or(u64::MAX));
    // A director steps this execd's wall clock without the machine's.
    fault::knob(fault::At::WallClock, fault::Who::Execd)
        .and_then(|ms| ms.parse::<i64>().ok())
        .map_or(now, |ms| now.saturating_add_signed(ms))
}

/// Serve on `listener`, which the server holds until [`Handle::shutdown`]. Must be called inside a
/// tokio runtime.
pub fn serve(listener: tokio::net::TcpListener, opts: Options) -> std::io::Result<Handle> {
    let addr = listener.local_addr()?;
    if opts.bearer.is_some() && opts.authorizer.is_some() {
        return Err(std::io::Error::new(
            std::io::ErrorKind::InvalidInput,
            "Options::bearer and Options::authorizer are both set: choose one way to authenticate",
        ));
    }
    let cors = cors::Cors::new(
        &opts.allow_origins,
        opts.bearer.is_some() || opts.authorizer.is_some(),
    )?;
    // Before any command can be spawned: see `proc::release_signals`.
    proc::release_signals();
    proc::start_spares()?;
    let spool = spool::JobsDir::open(opts.jobs_dir.as_deref(), opts.state_dir.as_deref())?;
    // Fail closed: no authentication is only for a listener that only this host can reach.
    if opts.bearer.is_none()
        && opts.authorizer.is_none()
        && !opts.insecure_no_auth
        && !addr.ip().to_canonical().is_loopback()
    {
        return Err(std::io::Error::new(
            std::io::ErrorKind::PermissionDenied,
            format!(
                "refusing to serve on {addr} with no bearer: anyone who can reach it could run \
                 commands (set Options::bearer or Options::authorizer, listen on loopback, or set Options::insecure_no_auth)"
            ),
        ));
    }
    let scrub = std::env::vars_os()
        .map(|(k, _)| k)
        .filter(|k| k.as_encoded_bytes().starts_with(b"EXECD_"))
        .collect();
    let activity = Arc::new(tokio::sync::watch::Sender::new(0));
    let ledger = opts
        .state_dir
        .as_deref()
        .map_or_else(ledger::Ledger::disabled, ledger::Ledger::at);
    let ledger_on = ledger.enabled();
    // Fail closed: a named cgroup that cannot be used stops the start, before anything runs.
    let cgroups = Arc::new(fence::Base::open(
        opts.cgroup_parent.as_deref(),
        opts.cgroup_memory,
    )?);
    let disk_slots = Arc::new(tokio::sync::Semaphore::new(DISK_WRITERS));
    let jobs = jobs::Jobs::new(activity.clone(), ledger)
        .bounded(opts.running_bytes, opts.job_output_retention as u64);
    let ctx = Arc::new(Ctx {
        opts,
        cors,
        scrub,
        jobs,
        spool,
        cgroups,
        hub: watch::Hub::new()?,
        stopping: std::sync::atomic::AtomicBool::new(false),
        restarting: std::sync::atomic::AtomicBool::new(false),
        groups: proc::Groups::new(ledger_on),
        client: tokio::sync::OnceCell::new(),
        epoch: Instant::now(),
        lease_clock: std::sync::Mutex::new(job_kernel::retire::Clock {
            now: 0,
            mono: 0,
            wall: wall_ms(),
        }),
        next_seq: AtomicU64::new(0),
        // A fresh first token per start: a token from before a restart never names a gate after it.
        in_flight: admit::InFlightCount::new(
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .map_or(1, |d| d.as_nanos() as u64),
        ),
        disk_slots,
        sync_slots: tokio::sync::Semaphore::new(OUTPUT_SYNCS),
        pipes: std::sync::Mutex::new(None),
        pipes_starting: tokio::sync::Mutex::new(()),
        activity,
        sockets: http::Sockets::default(),
    });
    // The reaper collects every command's exit (see `proc`); it runs before the first can start.
    let reaper = CancellationToken::new();
    proc::start_reaper(reaper.clone())?;
    // The jobs a previous execd started, before the first request can name one.
    jobs::recover(&ctx)?;
    // The keeper of the jobs' pipes, before the first command can run: it is then nobody's child here.
    if let Err(e) = jobs::start_keeper(&ctx) {
        log_warn!("cannot start the jobs' output keeper; a job's start tries again: {e}");
    }
    // The archive uploads a crash left half applied, before the first request can name their paths.
    rest::archive::recover(&ctx);
    let stop = CancellationToken::new();
    // The retention of ended jobs (`Retention`): one task, asleep until a job ends or a deadline
    // arrives, started only when one of its four knobs is on, and stopped with the server.
    jobs::start_retention(&ctx, stop.clone());
    jobs::start_ledger_retry(&ctx, stop.clone());
    // The spare descriptor is held before `serve` returns: execd's descriptors are then the same
    // from here on while idle (the tests' baseline reads them once it has logged it is up).
    let spare = http::open_spare(&ctx);
    let accept = tokio::spawn(http::accept_loop(
        listener,
        ctx.clone(),
        stop.clone(),
        spare,
    ));
    Ok(Handle {
        addr,
        stop,
        accept,
        reaper,
        ctx,
    })
}

#[cfg(test)]
mod stream_limit_tests {
    use super::stream_limit;

    #[test]
    fn the_cap_follows_the_descriptor_limit_and_is_never_zero() {
        assert_eq!(stream_limit(None), None);
        assert_eq!(stream_limit(Some(1024)), Some(224));
        assert_eq!(stream_limit(Some(128)), Some(16));
        assert_eq!(stream_limit(Some(8)), Some(1));
        assert_eq!(stream_limit(Some(0)), Some(1));
        assert!(stream_limit(Some(u64::MAX)).is_some());
    }
}
