//! Run one plan against a real execd and write what happened.
//!
//! One loop takes every message (a point reached, a job's record, an answer, a process's end) in the
//! order it arrives, which is the history's order. No step waits for a duration: each waits for its
//! `after`s. The only waits for time are a plan's own pause, the settle bound, and a guard against a run
//! that can no longer move.

use std::collections::{BTreeMap, BTreeSet};
use std::fs::File;
use std::net::SocketAddrV4;
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::{AtomicI64, Ordering};
use std::time::{Duration, Instant};

use execd::__points::{Form, SHORT, TABLE};
use execd_sim::history::{Answer, Event, Fault, History, Leftover, Op, PointFault, Witness};
use execd_sim::plan::{Act, After, ClientFault, JobFault, Plan, Thing};
use tokio::sync::{mpsc, oneshot};
use tokio::task::{AbortHandle, JoinSet};

use crate::http::{Manner, Request, send};
use crate::job::{Go, RUN};
use crate::machine::{self, Held, Machine};
use crate::serve::{self, Arrival, Msg, Tx};
use crate::target::Target;
use crate::wire::{Book, LEASE_MS, LONG_LEASE_MS, Partial, Wire};

/// How long a request that waits on nothing may take (P7).
pub const PROBE_BOUND_MS: u64 = 2_000;
/// The settle bound: longer than the retire lease and a stop's grace.
pub const SETTLE: Duration = Duration::from_millis(1_500);
const SETTLE_UNFENCED: Duration = Duration::from_secs(6);
/// A storm is over by this: a broken point execd retries for a job's life never goes quiet.
const STORM_MOST: Duration = Duration::from_secs(20);
/// A loaded host is slow: past the bound, execd is waited for while it still reaches points, this long.
const SETTLE_MOST: Duration = Duration::from_secs(6);
/// A broken point is not lifted while execd still comes back to it: a retry's longest wait, and the
/// most that is waited.
const RETRY_GAP: Duration = Duration::from_millis(1_500);
const RETRY_MOST: Duration = Duration::from_secs(5);
/// With nothing heard for this long, a point a step waits for is not going to be reached.
const QUIET: Duration = Duration::from_millis(300);
/// With nothing heard for this long, a run that has steps left can no longer move.
const STALL: Duration = Duration::from_secs(8);
/// A request past [`STALL`] that still reaches points is not hung; this is the most it is given.
const HUNG_MOST: Duration = Duration::from_secs(40);
/// How long a client that left is given to be noticed, where the point's task cannot say.
const NOTICE: Duration = Duration::from_millis(100);
/// How long what a stopped or wiped server still holds is given to go.
/// The most answers read to bring a kept cursor to the end.
const DRAINS: usize = 100;
/// The lines a page of the director's own asks for.
const PAGE_LINES: u32 = 7;
const DRAIN: Duration = Duration::from_secs(3);
/// The most that is waited for what is still changing: then it is what is left.
const LEFT_MOST: Duration = Duration::from_secs(60);
/// What a request a plan sent may add to a wait: requests queued on one another take turns.
const PER_CALL: Duration = Duration::from_millis(20);
/// The points that are the disk's: what is held there, a stop's signals and a signal do not wait for.
const DISK: [&str; 8] = [
    "ledger.",
    "spool.",
    "files.",
    "upload.journal.",
    "upload.stage.",
    "upload.record.",
    "fsync",
    "log.",
];

fn disk(point: &str) -> bool {
    DISK.iter().any(|p| point.starts_with(p))
}

/// The points execd passes on a thread that serves requests where it has no call that can wait: its steps
/// there, and the read that takes only what the page cache holds (`log.nowait`, `RWF_NOWAIT`). Where such a
/// point also holds its thread (`Blocking`), a hold at it is the director's own block of that thread: what
/// waits in that thread's queue is answered by nobody, and no code of execd's waits there.
const NEVER_WAIT: [&str; 9] = [
    "log.nowait",
    "start.reserved",
    "start.spawned",
    "start.saved",
    "start.supervised",
    "end.group_empty",
    "end.output_finished",
    "end.output_synced",
    "end.saved",
];

fn blocks_a_server(point: &str) -> bool {
    NEVER_WAIT.contains(&point)
        && TABLE
            .iter()
            .any(|r| r.name == point && r.form == Form::Blocking)
}

/// The point at which execd is seen to have accepted a stop: nothing signalled yet.
const ACCEPTED: &str = "stop.accepted";

/// What becomes of an effect that is due.
#[derive(Debug, PartialEq, Eq)]
enum Owed {
    Wait,
    /// Judged: it happened, or it did not in time.
    Report,
    /// Nobody was owed it.
    Forgive,
}

/// `late`: the bound has passed. `left`: the request ended unanswered. `accepted`: execd was seen to
/// accept the stop, which it then carries out with or without its client. `ending`: the command has
/// already caught the signal that ends it, so no other is there to be caught.
fn owed(happened: bool, late: bool, left: bool, accepted: bool, ending: bool) -> Owed {
    if happened {
        Owed::Report
    } else if !late {
        Owed::Wait
    } else if ending || (left && !accepted) {
        Owed::Forgive
    } else {
        Owed::Report
    }
}

/// What a stop or a signal sent while the disk is held must still do, within [`PROBE_BOUND_MS`] (P2,
/// P7).
struct Due {
    call: u32,
    run: String,
    /// `None`: the command is gone (`SIGKILL`); else the command got the signal named.
    signal: Option<String>,
    since: Instant,
    /// The history's length when it became due: the effect is looked for from there.
    from: usize,
}

pub struct Config {
    pub target: Arc<dyn Target>,
    /// The program a command runs: this binary.
    pub job_bin: String,
    /// Where each run makes its directory. Short: it holds Unix sockets.
    pub work: PathBuf,
}

/// What a run gave besides its history.
#[derive(Debug, Default, serde::Serialize)]
pub struct Notes {
    /// The points each step's request was seen at, or could have been.
    pub reach: BTreeSet<(u32, String)>,
    /// Faults the plan asks for at a point that was never reached.
    pub unreached: Vec<(u32, String)>,
    /// Faults applied where the arrival could have been another request's.
    pub ambiguous: Vec<(u32, String)>,
    /// What the director could not do.
    pub not_applied: Vec<String>,
    /// Steps that never started when the run could no longer move.
    pub stalled: Vec<u32>,
    pub fenced: bool,
}

pub struct Outcome {
    pub history: History,
    pub notes: Notes,
    /// execd's log.
    pub log: String,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum State {
    Waiting,
    Running,
    Over,
}

struct Call {
    client: u32,
    scope: String,
    op: Op,
    abort: Option<AbortHandle>,
    partial: Partial,
    manner: Manner,
    open: bool,
    answer: Option<Answer>,
}

#[derive(Default)]
struct JobSeen {
    /// Its connections that are open, the daemon's among them.
    conns: BTreeMap<u64, mpsc::UnboundedSender<String>>,
    connected: bool,
    ran: bool,
    /// The Finish steps waiting for it to exit.
    finishing: Vec<u32>,
    told: bool,
    /// SIGTERM does not end it.
    ignores_term: bool,
    /// It caught a SIGTERM that ends it.
    ending: bool,
}

struct Life {
    number: u32,
    pid: u32,
    up: bool,
    /// Its end was asked for.
    expected: bool,
}

struct Hold {
    step: u32,
    point: String,
    word: oneshot::Sender<String>,
}

struct Director<'p> {
    plan: &'p Plan,
    cfg: &'p Config,
    machine: Arc<Machine>,
    wire: Arc<Wire>,
    tx: Tx,
    rx: mpsc::UnboundedReceiver<Msg>,
    events: Vec<Event>,
    notes: Notes,
    states: BTreeMap<u32, State>,
    sent: BTreeSet<u32>,
    reached: BTreeSet<(String, u32)>,
    /// The arrivals that could be one request's only.
    seen_exact: BTreeSet<(String, u32)>,
    calls: BTreeMap<u32, Call>,
    jobs: BTreeMap<String, JobSeen>,
    /// The step that starts each run.
    starts: BTreeMap<String, u32>,
    /// The run of each mark.
    marks: BTreeMap<String, String>,
    held: Vec<Hold>,
    /// Inject steps not yet applied.
    armed: BTreeMap<u32, (u32, String, PointFault)>,
    manners: BTreeMap<u32, ClientFault>,
    /// Runs a stop, a kill or a left client should have ended: the director does not end them.
    doomed: BTreeSet<String>,
    placed: Vec<(String, Thing)>,
    life: Life,
    /// execd was told to die at a point and has not yet exited.
    dying: bool,
    /// What the calls under way must do while a disk point is held.
    due: Vec<Due>,
    /// The runs execd was seen to accept a stop of (`stop.accepted`), each with the history's length then.
    accepted: Vec<(String, usize)>,
    addr: SocketAddrV4,
    idle: Held,
    idle_cgroups: BTreeSet<String>,
    power_losses: u32,
    probes: u32,
    /// Times every thread came to be held, or a serving thread was held by the director itself.
    voided: usize,
    paused: bool,
    calm: bool,
    /// The history is closed: what the commands say from here on is of the director's own teardown.
    closed: bool,
    /// What execd's wall clock is from the machine's, in ms.
    clock: Arc<AtomicI64>,
    /// The points that stay broken, and the word each arrival at them gets.
    broken: BTreeMap<String, String>,
    /// When a broken point was last reached.
    broke_at: Instant,
    /// When execd was last at a point.
    heard: Instant,
    /// When a stop of each run was lost with its client or with execd.
    lost_stops: BTreeMap<String, Instant>,
    next_id: u32,
    tasks: JoinSet<()>,
    /// Paths a step of the plan writes.
    written: BTreeSet<String>,
}

/// The runtime threads execd gets. A held `Blocking` point occupies one by design, so a plan that holds
/// gives it a second, and only then is execd asked to answer meanwhile (P7).
fn threads(plan: &Plan) -> usize {
    let holds = plan.steps.iter().any(|s| {
        matches!(
            s.act,
            Act::Inject {
                fault: PointFault::Hold,
                ..
            }
        )
    });
    if holds { 2 } else { 1 }
}

pub(crate) fn op_paths(op: &Op) -> Vec<&str> {
    match op {
        Op::Write { path, .. }
        | Op::Delete { path }
        | Op::Read { path }
        | Op::Stat { path }
        | Op::ListDir { path }
        | Op::Search { path, .. }
        | Op::ReadArchive { path } => vec![path],
        Op::Upload { files } => files.iter().map(|(p, _)| p.as_str()).collect(),
        _ => Vec::new(),
    }
}

fn writes(op: &Op) -> Vec<&str> {
    match op {
        Op::Write { .. } | Op::Delete { .. } | Op::Upload { .. } => op_paths(op),
        _ => Vec::new(),
    }
}

/// Run `plan`. An error is the director's own: nothing is judged.
pub async fn run(plan: &Plan, cfg: &Config, sim: &str) -> std::io::Result<Outcome> {
    let machine = Arc::new(Machine::new(&cfg.work, sim, cfg.target.fences())?);
    let out = drive(plan, cfg, machine.clone()).await.map(|mut o| {
        o.log = std::fs::read_to_string(machine.log()).unwrap_or_default();
        o
    });
    // Whatever happened, nothing of the run is left.
    let _ = tokio::task::spawn_blocking(move || machine.remove()).await;
    out
}

async fn drive(plan: &Plan, cfg: &Config, machine: Arc<Machine>) -> std::io::Result<Outcome> {
    let (tx, rx) = mpsc::unbounded_channel();
    let mut tasks = JoinSet::new();
    let points = machine.dir.join("points");
    let jobs = machine.dir.join("jobs.sock");
    let loses_power = plan
        .steps
        .iter()
        .any(|s| matches!(&s.act, Act::Fault(f) if f.loses_power()));
    let shadow = loses_power.then(|| machine.shadow().display().to_string());
    let clock = Arc::new(AtomicI64::new(0));
    serve::points(&mut tasks, &points, tx.clone(), shadow, clock.clone())?;
    serve::jobs(&mut tasks, &jobs, tx.clone())?;
    let callback = tokio::net::TcpListener::bind(beyond_test_support::ports::CHILD_LISTEN).await?;
    let callback_at = format!("http://{}", callback.local_addr()?);
    serve::callbacks(&mut tasks, callback, tx.clone());
    machine.record()?;

    let mut book = Book::default();
    let (mut starts, mut written, mut states) = (BTreeMap::new(), BTreeSet::new(), BTreeMap::new());
    let mut armed = BTreeMap::new();
    for step in &plan.steps {
        states.insert(step.id, State::Waiting);
        match &step.act {
            Act::Call { op, scope, .. } => {
                if let Some(run) = op.run() {
                    if op.starts() {
                        starts.entry(run.to_string()).or_insert(step.id);
                    }
                    if matches!(op, Op::Input { .. } | Op::CloseInput { .. }) {
                        book.inputs.insert(run.to_string());
                    }
                }
                if let Op::Start { job, run, .. } = op {
                    // A retry may name another id; a key replays the first try's job.
                    book.ids
                        .entry((scope.clone(), run.clone()))
                        .or_insert_with(|| job.clone());
                    book.runs.insert((scope.clone(), job.clone()), run.clone());
                }
                written.extend(writes(op).into_iter().map(str::to_string));
            }
            Act::Inject {
                step: of,
                point,
                fault,
            } => {
                armed.insert(step.id, (*of, point.clone(), *fault));
            }
            _ => {}
        }
    }
    let steps_clock = plan
        .steps
        .iter()
        .any(|s| matches!(s.act, Act::Fault(Fault::StepClock { .. })));
    let wire = Arc::new(Wire {
        lease_ms: if steps_clock { LONG_LEASE_MS } else { LEASE_MS },
        book: std::sync::Mutex::new(book),
        sim: machine.sim.clone(),
        job_bin: cfg.job_bin.clone(),
        job_sock: jobs.display().to_string(),
        callback: callback_at,
    });
    let next_id = plan.steps.iter().map(|s| s.id).max().unwrap_or(0) + 1;
    let fenced = machine.cgroup().is_some();
    let mut d = Director {
        plan,
        cfg,
        machine,
        wire,
        tx,
        rx,
        events: Vec::new(),
        notes: Notes {
            fenced,
            ..Notes::default()
        },
        states,
        sent: BTreeSet::new(),
        reached: BTreeSet::new(),
        seen_exact: BTreeSet::new(),
        calls: BTreeMap::new(),
        jobs: BTreeMap::new(),
        starts,
        marks: BTreeMap::new(),
        held: Vec::new(),
        armed,
        manners: BTreeMap::new(),
        doomed: BTreeSet::new(),
        placed: Vec::new(),
        life: Life {
            number: 0,
            pid: 0,
            up: false,
            expected: false,
        },
        dying: false,
        due: Vec::new(),
        accepted: Vec::new(),
        addr: SocketAddrV4::new(std::net::Ipv4Addr::LOCALHOST, 1),
        idle: Held::default(),
        idle_cgroups: BTreeSet::new(),
        power_losses: 0,
        probes: 0,
        voided: 0,
        paused: false,
        calm: false,
        closed: false,
        clock,
        broken: BTreeMap::new(),
        broke_at: Instant::now(),
        heard: Instant::now(),
        lost_stops: BTreeMap::new(),
        next_id,
        tasks,
        written,
    };
    d.boot().await?;
    d.existing();
    d.storm().await?;
    d.calm().await?;
    d.judged().await?;
    d.tasks.abort_all();
    let history = History::new(PROBE_BOUND_MS, d.events);
    Ok(Outcome {
        history,
        notes: d.notes,
        log: String::new(),
    })
}

fn failed(what: &str) -> std::io::Error {
    std::io::Error::other(what.to_string())
}

impl Director<'_> {
    fn saw(&mut self, w: Witness) {
        self.events.push(Event::Witness(w));
    }

    /// Start execd and wait, serving its points, until it listens.
    async fn boot(&mut self) -> std::io::Result<()> {
        let mut number = self.spawn()?;
        let mut died = false;
        let began = Instant::now();
        while !(self.life.up && self.life.number == number) {
            // A point held while execd starts holds the start: no step can release it, as the run goes
            // on only once execd listens. Quiet with one held, it is let go.
            let wait = if self.held.is_empty() { STALL } else { QUIET };
            let heard = self.turn(wait).await?;
            if !heard && !self.held.is_empty() {
                self.release_all();
                continue;
            }
            if !heard || began.elapsed() > STORM_MOST {
                let log = std::fs::read_to_string(self.machine.log()).unwrap_or_default();
                let last = log.lines().rev().take(5).collect::<Vec<_>>().join(" | ");
                return Err(failed(&format!(
                    "execd never listened in {:?}: {last}",
                    began.elapsed()
                )));
            }
            if self.life.number == number && !self.life.up && self.life.pid == 0 {
                // It refused to start on a broken disk, which is right: the disk is mended.
                if !self.broken.is_empty() {
                    self.broken.clear();
                    self.armed.retain(|_, (_, _, f)| {
                        !matches!(f, PointFault::FailStays | PointFault::FullStays)
                    });
                    number = self.spawn()?;
                    continue;
                }
                // A fault that struck as it started, or a death of its own, which the history holds:
                // it is started again.
                if self.life.expected || !died {
                    died |= !self.life.expected;
                    number = self.spawn()?;
                    continue;
                }
                let log = std::fs::read_to_string(self.machine.log()).unwrap_or_default();
                let last = log.lines().rev().take(5).collect::<Vec<_>>().join(" | ");
                return Err(failed(&format!("execd exited as it started: {last}")));
            }
        }
        Ok(())
    }

    /// Start execd; a [`Msg::Up`] says when it listens.
    fn spawn(&mut self) -> std::io::Result<u32> {
        let mut command = self.cfg.target.command(&self.machine);
        let log = File::options()
            .create(true)
            .append(true)
            .open(self.machine.log())?;
        command
            .env("EXECD_WORKER_THREADS", threads(self.plan).to_string())
            .env("EXECD_POINTS", self.machine.dir.join("points"))
            .env("EXECD_BOOT_ID", format!("boot-{}", self.power_losses))
            .env(RUN, &self.machine.sim)
            .stderr(log);
        let overflows = self.plan.steps.iter().any(|s| {
            matches!(
                &s.act,
                Act::Call {
                    op: Op::Start { overflow: true, .. },
                    ..
                }
            )
        });
        if overflows {
            // Under one segment of a log: what a job keeps is its newest one or two.
            command.env("EXECD_JOBS_RUNNING_BYTES", "65536");
        }
        let mut command = tokio::process::Command::from(command);
        command.kill_on_drop(true);
        let mut child = command.spawn()?;
        let pid = child.id().ok_or_else(|| failed("execd has no pid"))?;
        let number = self.life.number + 1;
        self.dying = false;
        self.life = Life {
            number,
            pid,
            up: false,
            expected: false,
        };
        let tx = self.tx.clone();
        let log = self.machine.log();
        self.tasks.spawn(async move {
            let listening = async {
                loop {
                    let found = beyond_test_support::ports::listening_on(pid);
                    // The line says its start-up scan is over: it is idle from then on.
                    if let Some(addr) = found.first()
                        && std::fs::read_to_string(&log)
                            .is_ok_and(|l| l.contains("stale jobs directories scanned"))
                    {
                        return *addr;
                    }
                    tokio::time::sleep(Duration::from_millis(2)).await;
                }
            };
            let serving = async {
                let addr = listening.await;
                // The port is bound before the saved jobs are back: a restart is over once execd answers.
                let request = Request::new("GET", "/livez");
                while send(addr, &request, Manner::Prompt, || {}).await.is_err() {
                    tokio::time::sleep(Duration::from_millis(2)).await;
                }
                addr
            };
            tokio::select! {
                addr = serving => {
                    let _ = tx.send(Msg::Up { life: number, pid, addr });
                    let _ = child.wait().await;
                }
                _ = child.wait() => {}
            }
            let _ = tx.send(Msg::Exited(number));
        });
        Ok(number)
    }

    fn signal(&mut self, signal: nix::sys::signal::Signal) {
        if let Ok(pid) = i32::try_from(self.life.pid)
            && pid > 0
        {
            let _ = nix::sys::signal::kill(nix::unistd::Pid::from_raw(pid), signal);
        }
    }

    /// End execd with `signal` and wait until it has gone.
    async fn end(&mut self, signal: nix::sys::signal::Signal) -> std::io::Result<()> {
        if self.life.pid == 0 {
            return Ok(());
        }
        self.life.expected = true;
        self.signal(signal);
        let began = Instant::now();
        while self.life.pid != 0 {
            // Heard from or not: a server that retries for ever is as stuck as a silent one.
            if !self.turn(STALL).await? || began.elapsed() > STALL {
                // A stop that cannot finish, behind a held point or not at all.
                self.release_all();
                self.signal(nix::sys::signal::Signal::SIGKILL);
            }
        }
        Ok(())
    }

    /// Take one message, or nothing within `wait`.
    async fn turn(&mut self, wait: Duration) -> std::io::Result<bool> {
        match tokio::time::timeout(wait, self.rx.recv()).await {
            Err(_) => Ok(false),
            Ok(None) => Err(failed("the director's channel closed")),
            Ok(Some(msg)) => {
                self.take(msg)?;
                Ok(true)
            }
        }
    }

    fn take(&mut self, msg: Msg) -> std::io::Result<()> {
        match msg {
            Msg::Arrived(a) => self.arrived(a),
            Msg::Job {
                run,
                mark,
                daemon,
                control,
                conn,
            } => self.job_connected(run, mark, daemon, control, conn),
            Msg::JobGone { run, conn } => {
                let job = self.jobs.entry(run).or_default();
                job.conns.remove(&conn);
                if job.conns.is_empty() {
                    for step in std::mem::take(&mut job.finishing) {
                        self.states.insert(step, State::Over);
                    }
                }
            }
            Msg::Record { what, ack } => {
                match &what {
                    Witness::Ran { run, .. } => {
                        self.jobs.entry(run.clone()).or_default().ran = true;
                    }
                    Witness::Signalled { run } => {
                        self.doomed.insert(run.clone());
                        let job = self.jobs.entry(run.clone()).or_default();
                        job.ending = !job.ignores_term;
                    }
                    _ => {}
                }
                if !self.closed {
                    self.saw(what);
                }
                let _ = ack.send(());
            }
            Msg::Sent(id) => {
                self.sent.insert(id);
            }
            Msg::Done(id, answer) => self.done(id, answer),
            Msg::Called(run) => {
                // A callback while the command lives is the one that proves the target.
                if !self.closed && self.machine.of_run(&run).is_empty() {
                    self.saw(Witness::Called { run });
                }
            }
            Msg::Probed {
                what,
                took_ms,
                faults,
            } => {
                self.probes -= 1;
                // A server killed, stopped or restarted meanwhile was not asked while it ran.
                if faults == self.faults() {
                    self.saw(Witness::Probe { what, took_ms });
                }
            }
            Msg::Up { life, pid, addr } => {
                if life == self.life.number {
                    self.addr = addr;
                    self.life.up = true;
                    if life == 1 {
                        self.idle = machine::held(pid);
                        self.idle_cgroups = self.machine.cgroups();
                    }
                }
            }
            Msg::Exited(life) => {
                if life == self.life.number && self.life.pid != 0 {
                    let was_up = self.life.up;
                    self.life.pid = 0;
                    self.life.up = false;
                    // Refusing to start on a disk that is broken is no death of its own.
                    if !self.life.expected && (self.broken.is_empty() || was_up) {
                        self.saw(Witness::ExecdDied);
                    }
                }
            }
            Msg::Applied(step) => {
                self.paused = false;
                self.states.insert(step, State::Over);
            }
        }
        Ok(())
    }

    fn job_connected(
        &mut self,
        run: String,
        mark: String,
        daemon: bool,
        control: mpsc::UnboundedSender<String>,
        conn: u64,
    ) {
        if !mark.is_empty() {
            self.marks.insert(mark.clone(), run.clone());
            let mut book = self.wire.book.lock().unwrap_or_else(|e| e.into_inner());
            book.marks.entry(mark).or_insert_with(|| run.clone());
        }
        let step = self.starts.get(&run).copied();
        let input = self.plan.steps.iter().any(|s| {
            matches!(&s.act, Act::Call { op: Op::Input { run: r, .. } | Op::CloseInput { run: r }, .. } if *r == run)
        }) && matches!(
            step.and_then(|s| self.plan.call(s)),
            Some((_, Op::Start { .. }))
        );
        let mut go = Go {
            input,
            overflows: matches!(
                step.and_then(|s| self.plan.call(s)),
                Some((_, Op::Start { overflow: true, .. }))
            ),
            ..Go::default()
        };
        for s in &self.plan.steps {
            if let Act::Job { step: of, does } = s.act
                && Some(of) == step
            {
                match does {
                    JobFault::RewritesOutput => go.rewrites = true,
                    JobFault::IgnoresSigterm => go.ignores_term = true,
                    JobFault::DoubleForks => go.forks = true,
                    JobFault::Floods => go.floods = true,
                    JobFault::EndsWhileExecdIsDown => {}
                }
            }
        }
        // A command that starts after calm was not there to be told to end with the others.
        let late = self.calm && !self.doomed.contains(&run) && !self.unanswered(&run);
        let job = self.jobs.entry(run).or_default();
        job.told |= late;
        job.connected = true;
        if !daemon {
            job.ignores_term = go.ignores_term;
            job.ending = false;
            let _ = control.send(serde_json::to_string(&go).unwrap_or_default());
        }
        if job.told {
            let _ = control.send("finish".into());
        }
        job.conns.insert(conn, control);
    }

    /// The calls under way that could be the one at a point, by what execd says about who is there.
    fn candidates(&mut self, a: &Arrival) -> BTreeSet<u32> {
        let open = || self.calls.iter().filter(|(_, c)| c.open);
        let of_run = |run: &str| {
            let mut all: BTreeSet<u32> = open()
                .filter(|(_, c)| c.op.run() == Some(run))
                .map(|(id, _)| *id)
                .collect();
            all.extend(self.starts.get(run));
            all
        };
        match a.kind.as_str() {
            "mark" => {
                if let Some(run) = self.marks.get(&a.who) {
                    return of_run(run);
                }
                // Not yet told to anyone: the start under way with no mark, if there is one only.
                let marked: BTreeSet<&String> = self.marks.values().collect();
                let new: BTreeSet<u32> = open()
                    .filter(|(_, c)| {
                        c.op.starts()
                            && c.op.run().is_some_and(|r| !marked.contains(&r.to_string()))
                    })
                    .map(|(id, _)| *id)
                    .collect();
                if let [only] = new.iter().copied().collect::<Vec<_>>()[..]
                    && let Some(run) = self.calls.get(&only).and_then(|c| c.op.run())
                {
                    let run = run.to_string();
                    self.marks.insert(a.who.clone(), run);
                }
                new
            }
            "path" => {
                let root = self.machine.root();
                if let Some((_, run)) = self.marks.iter().find(|(m, _)| a.who.contains(m.as_str()))
                {
                    return of_run(run);
                }
                let at = PathBuf::from(&a.who);
                let exact: BTreeSet<u32> = open()
                    .filter(|(_, c)| op_paths(&c.op).iter().any(|p| machine::on(&root, p) == at))
                    .map(|(id, _)| *id)
                    .collect();
                if !exact.is_empty() {
                    return exact;
                }
                let near: BTreeSet<u32> = open()
                    .filter(|(_, c)| {
                        op_paths(&c.op)
                            .iter()
                            .any(|p| machine::on(&root, p).parent() == at.parent())
                    })
                    .map(|(id, _)| *id)
                    .collect();
                if near.is_empty() {
                    open().map(|(id, _)| *id).collect()
                } else {
                    near
                }
            }
            "scope" => open()
                .filter(|(_, c)| c.scope == a.who)
                .map(|(id, _)| *id)
                .collect(),
            _ => open().map(|(id, _)| *id).collect(),
        }
    }

    /// The job whose work is at a point, where execd or the process there says.
    fn job_of(&self, a: &Arrival) -> Option<String> {
        a.job.clone().or_else(|| {
            // A keeper's own process: its environment names its job.
            (a.pid != self.life.pid && a.kind == "execd")
                .then(|| machine::environ(a.pid, "EXECD_JOB_MARK"))
                .flatten()
        })
    }

    /// The command whose job the point names, by its mark: as the point's `who`, in its path, or as the
    /// job execd says is at work.
    fn run_at(&self, a: &Arrival) -> Option<String> {
        let by_who = self
            .marks
            .iter()
            .find(|(mark, _)| a.who.contains(mark.as_str()))
            .map(|(_, run)| run.clone());
        by_who.or_else(|| self.job_of(a).and_then(|m| self.marks.get(&m).cloned()))
    }

    fn arrived(&mut self, a: Arrival) {
        self.heard = Instant::now();
        if a.point == ACCEPTED
            && let Some(run) = self.run_at(&a)
        {
            self.accepted.push((run, self.events.len()));
        }
        let marked = self.job_of(&a).and_then(|m| self.marks.get(&m).cloned());
        let mut candidates = match (a.call.filter(|c| self.calls.contains_key(c)), marked) {
            // The request execd says it is, and the start of the job it names.
            (Some(call), _) => {
                let mut all = BTreeSet::from([call]);
                if a.kind == "mark"
                    && let Some(start) = self.marks.get(&a.who).and_then(|r| self.starts.get(r))
                {
                    all.insert(*start);
                }
                if a.kind == "mark"
                    && !self.marks.contains_key(&a.who)
                    && let Some(run) = self.calls.get(&call).and_then(|c| c.op.run())
                {
                    let run = run.to_string();
                    self.marks.insert(a.who.clone(), run);
                }
                all
            }
            (None, Some(run)) if a.kind != "mark" => {
                let mut all: BTreeSet<u32> = self
                    .calls
                    .iter()
                    .filter(|(_, c)| c.open && c.op.run() == Some(run.as_str()))
                    .map(|(id, _)| *id)
                    .collect();
                all.extend(self.starts.get(&run));
                all
            }
            _ => self.candidates(&a),
        };
        // A change asks for its lock once and is given it once, after it asked: that rules some out.
        if a.point == "path.queued" || a.point == "path.granted" {
            let at = |p: &str, id: u32| self.reached.contains(&(p.to_string(), id));
            let exact: BTreeSet<u32> = self
                .seen_exact
                .iter()
                .filter(|(p, _)| *p == a.point)
                .map(|(_, id)| *id)
                .collect();
            candidates.retain(|id| {
                !exact.contains(id) && (a.point != "path.granted" || at("path.queued", *id))
            });
        }
        let exact = a.call.filter(|c| candidates.contains(c)).or_else(|| {
            (candidates.len() == 1)
                .then(|| candidates.first().copied())
                .flatten()
        });
        self.events.push(Event::Point {
            name: a.point.clone(),
            id: exact,
        });
        if let Some(id) = exact {
            self.seen_exact.insert((a.point.clone(), id));
        }
        for id in &candidates {
            self.reached.insert((a.point.clone(), *id));
            self.notes.reach.insert((*id, a.point.clone()));
        }
        let hit = (!self.calm)
            .then(|| {
                // The request at the point, or the command it names: its end comes after its answer.
                let whose = self.run_at(&a);
                let about = |of: &u32| {
                    candidates.contains(of)
                        || (self.sent.contains(of)
                            && whose.is_some()
                            && self.calls.get(of).and_then(|c| c.op.run()) == whose.as_deref())
                };
                self.armed
                    .iter()
                    .find(|(_, (of, point, _))| *point == a.point && about(of))
                    .map(|(k, v)| (*k, v.clone()))
            })
            .flatten();
        let Some((inject, (of, point, fault))) = hit else {
            let word = self.broken.get(&a.point).filter(|_| !self.calm);
            if word.is_some() {
                self.broke_at = Instant::now();
            }
            let _ = a.word.send(word.cloned().unwrap_or_else(|| "go".into()));
            return;
        };
        self.armed.remove(&inject);
        if exact != Some(of) {
            self.notes.ambiguous.push((of, point.clone()));
        }
        self.events.push(Event::Injected {
            id: of,
            point: point.clone(),
            fault,
        });
        let row = TABLE.iter().find(|r| r.name == point);
        let word = match fault {
            PointFault::Hold => {
                if blocks_a_server(&point) {
                    // P7 is not judged while this lasts, for what is already being measured too.
                    self.voided += 1;
                    self.saw(Witness::Unprobed {
                        point: point.clone(),
                    });
                }
                self.held.push(Hold {
                    step: of,
                    point,
                    word: a.word,
                });
                if self.held.len() >= threads(self.plan) {
                    // Every thread may be held: a stall from here on is the director's own, for what
                    // is already being measured too.
                    self.voided += 1;
                    self.due.clear();
                } else if self.held.last().is_some_and(|h| !disk(&h.point)) {
                    // What this very request still owes, it cannot do while held.
                    self.due.retain(|d| d.call != of);
                }
                // Is execd still answering with this stalled?
                self.probe();
                let open: Vec<u32> = self
                    .calls
                    .iter()
                    .filter(|(_, c)| c.open)
                    .map(|(id, _)| *id)
                    .collect();
                for id in open {
                    self.expect_effect(id);
                }
                return;
            }
            PointFault::Fail => format!("fail {}", nix::libc::EIO),
            PointFault::FailStays | PointFault::FullStays => {
                let errno = if fault == PointFault::FailStays {
                    nix::libc::EIO
                } else {
                    nix::libc::ENOSPC
                };
                let word = format!("fail {errno}");
                self.broken.insert(point, word.clone());
                self.broke_at = Instant::now();
                let _ = a.word.send(word);
                // Is execd still answering while this stays broken?
                self.probe();
                return;
            }
            PointFault::Full => format!("fail {}", nix::libc::ENOSPC),
            PointFault::Partial => {
                if row.is_some_and(|r| r.words & SHORT != 0) {
                    format!("short {}", a.len / 2)
                } else {
                    format!("fail {}", nix::libc::EIO)
                }
            }
            PointFault::Die => {
                // A helper's death is not execd's.
                if a.pid == self.life.pid {
                    self.life.expected = true;
                    self.dying = true;
                    self.due.clear();
                }
                "die".into()
            }
            PointFault::Leave => {
                if let Some(client) = self.calls.get(&of).map(|c| c.client) {
                    self.leave(client);
                }
                let (word, mut gone) = (a.word, a.gone);
                // A task that can be dropped is, and says so by hanging up. One that cannot goes on.
                self.tasks.spawn(async move {
                    if tokio::time::timeout(NOTICE, &mut gone).await.is_err() {
                        let _ = word.send("go".into());
                    }
                });
                return;
            }
        };
        let _ = a.word.send(word);
    }

    fn release_all(&mut self) {
        for held in self.held.drain(..) {
            let _ = held.word.send("go".into());
        }
    }

    /// What makes a probe in flight not count: a fault since it was asked, or the director holding every
    /// thread.
    fn faults(&self) -> usize {
        self.voided
            + self
                .events
                .iter()
                .filter(|e| matches!(e, Event::Fault(_)))
                .count()
    }

    /// `/livez`, a list and a stat of nothing, each timed.
    fn probe(&mut self) {
        // Holds may be on every thread there is: that stall would be the director's own.
        // Nor while the director itself holds a serving thread.
        if !self.life.up
            || self.paused
            || self.held.len() >= threads(self.plan)
            || self.held.iter().any(|h| blocks_a_server(&h.point))
        {
            return;
        }
        for (what, target) in [
            ("livez", "/livez"),
            ("list", "/v1/jobs?scope=probe-none"),
            ("stat", "/v1/files/stat?path=probe-none"),
        ] {
            self.probes += 1;
            let (tx, addr, faults) = (self.tx.clone(), self.addr, self.faults());
            self.tasks.spawn(async move {
                let started = Instant::now();
                let answered =
                    tokio::time::timeout(Duration::from_millis(PROBE_BOUND_MS * 2), async {
                        let request = Request::new("GET", target);
                        let mut r = send(addr, &request, Manner::Prompt, || {}).await?;
                        r.body().await
                    })
                    .await;
                let took_ms = match answered {
                    Ok(Ok(_)) => {
                        Some(u64::try_from(started.elapsed().as_millis()).unwrap_or(u64::MAX))
                    }
                    // Refused because execd is going: not a probe of a running server.
                    Ok(Err(_)) => Some(0),
                    Err(_) => None,
                };
                let _ = tx.send(Msg::Probed {
                    what: what.into(),
                    took_ms,
                    faults,
                });
            });
        }
    }

    fn send_call(&mut self, id: u32, client: u32, scope: &str, op: &Op) {
        // Where a path sent names another file, and what a write finds there.
        let root = self.machine.root();
        for path in op_paths(op) {
            if let Some(file) = machine::resolve(&root, path) {
                self.saw(Witness::Resolved {
                    id,
                    path: path.to_string(),
                    file,
                });
            }
        }
        if let Op::Write { path, .. } = op
            && let Some(meta) = machine::meta(&machine::on(&root, path))
        {
            let file = machine::resolve(&root, path).unwrap_or_else(|| path.clone());
            self.saw(Witness::Meta { file, meta });
        }
        let manner = match self.manners.get(&client) {
            Some(ClientFault::ReadsSlowly) => Manner::Slow,
            Some(ClientFault::ReadsNothing) if op.lasts() => Manner::Deaf,
            Some(ClientFault::StallsBody)
                if matches!(op, Op::Write { .. } | Op::Upload { .. } | Op::Input { .. }) =>
            {
                Manner::Stalls
            }
            _ => Manner::Prompt,
        };
        self.events.push(Event::Sent {
            id,
            scope: scope.to_string(),
            op: op.clone(),
        });
        let partial = Partial::default();
        let (wire, tx, addr) = (self.wire.clone(), self.tx.clone(), self.addr);
        let (scope_, op_, partial_) = (scope.to_string(), op.clone(), partial.clone());
        let abort = self.tasks.spawn(async move {
            let sent = tx.clone();
            let answer = wire
                .call(addr, &scope_, &op_, manner, &partial_, id, move || {
                    let _ = sent.send(Msg::Sent(id));
                })
                .await;
            let _ = tx.send(Msg::Done(id, answer.ok()));
        });
        self.calls.insert(
            id,
            Call {
                client,
                scope: scope.to_string(),
                op: op.clone(),
                abort: Some(abort),
                partial,
                manner,
                open: true,
                answer: None,
            },
        );
        self.expect_effect(id);
    }

    /// If a disk point is held and call `id` stops or signals a command that runs, note what it must
    /// still do. A call the director holds somewhere else owes nothing while it does.
    fn expect_effect(&mut self, id: u32) {
        // A dying execd owes nothing, whatever is still heard from it.
        if self.dying
            || !self.held.iter().any(|h| disk(&h.point))
            || self.held.iter().any(|h| h.step == id && !disk(&h.point))
            || self.due.iter().any(|d| d.call == id)
        {
            return;
        }
        let Some(call) = self.calls.get(&id) else {
            return;
        };
        let (run, signal) = match &call.op {
            Op::Stop { run, .. } => (run, Some("SIGTERM")),
            Op::Signal { run, signal } => (run, (signal != "SIGKILL").then_some(signal.as_str())),
            _ => return,
        };
        // A command told to end may go before anything reaches it, and one that caught the signal that
        // ends it is owed no other (`SIGKILL` is still owed: what it left behind must go).
        let there = self
            .jobs
            .get(run)
            .is_some_and(|j| j.ran && !j.told && !(signal.is_some() && j.ending));
        if !there || self.machine.of_run(run).is_empty() {
            return;
        }
        let due = Due {
            call: id,
            run: run.clone(),
            signal: signal.map(str::to_string),
            since: Instant::now(),
            from: self
                .events
                .iter()
                .position(|e| matches!(e, Event::Sent { id: sent, .. } if *sent == id))
                .unwrap_or(self.events.len()),
        };
        self.due.push(due);
    }

    /// Record what became of each effect that was due: it happened, or the bound passed.
    fn settle_due(&mut self) {
        let mut waiting = Vec::new();
        for due in std::mem::take(&mut self.due) {
            let happened = match due.signal.as_deref() {
                None => self.machine.of_run(&due.run).is_empty(),
                Some(name) => self.events[due.from..].iter().any(|e| match e {
                    Event::Witness(Witness::Signalled { run }) => {
                        name == "SIGTERM" && *run == due.run
                    }
                    Event::Witness(Witness::Caught { run, signal }) => {
                        signal == name && *run == due.run
                    }
                    _ => false,
                }),
            };
            let took = due.since.elapsed();
            // A client that left before execd took its request up is owed nothing.
            let left = self
                .calls
                .get(&due.call)
                .is_some_and(|c| !c.open && c.answer.is_none());
            let accepted = self
                .accepted
                .iter()
                .any(|(run, at)| *run == due.run && *at >= due.from);
            let ending = due.signal.is_some() && self.jobs.get(&due.run).is_some_and(|j| j.ending);
            let late = took >= Duration::from_millis(PROBE_BOUND_MS);
            match owed(happened, late, left, accepted, ending) {
                Owed::Wait => {
                    waiting.push(due);
                    continue;
                }
                Owed::Forgive => continue,
                Owed::Report => {}
            }
            let stops = self
                .calls
                .get(&due.call)
                .is_some_and(|c| matches!(c.op, Op::Stop { .. }));
            let what = if stops { "stop" } else { "signal" };
            self.saw(Witness::Probe {
                what: format!("{what} {}", due.run),
                took_ms: happened.then(|| u64::try_from(took.as_millis()).unwrap_or(u64::MAX)),
            });
        }
        self.due = waiting;
    }

    fn done(&mut self, id: u32, answer: Option<Answer>) {
        let Some(call) = self.calls.get_mut(&id) else {
            return;
        };
        // Already gone: its client left.
        if !call.open {
            return;
        }
        call.open = false;
        call.answer.clone_from(&answer);
        let op = call.op.clone();
        // A request refused owes no effect.
        if matches!(answer, Some(Answer::Error { .. })) {
            self.due.retain(|d| d.call != id);
        }
        self.sent.insert(id);
        self.states.insert(id, State::Over);
        match answer {
            // The kernel gives a file of /proc no size: a stat of one says nothing about what it holds.
            Some(_) if matches!(&op, Op::Stat { path } if path.starts_with("/proc/")) => {
                self.events.push(Event::Left { id });
            }
            Some(answer) => {
                let ok = !matches!(answer, Answer::Error { .. });
                if ok {
                    self.accepted(&op, id);
                }
                self.events.push(Event::Answered { id, answer });
                let root = self.machine.root();
                if let Op::Write { path, .. } = &op
                    && ok
                    && let Some(meta) = machine::meta(&machine::on(&root, path))
                {
                    let file = machine::resolve(&root, path).unwrap_or_else(|| path.clone());
                    self.saw(Witness::Meta { file, meta });
                }
                // A file outside the root, which nothing writes (`/proc`): under it, a path has
                // other spellings, and a sight taken as the power goes is of a disk about to be lost.
                if let Op::Read { path } = &op
                    && path.starts_with('/')
                    && !self.written.contains(path)
                {
                    self.sight(path);
                }
            }
            None => {
                self.lost(&op);
                self.events.push(Event::Left { id });
            }
        }
    }

    /// A stop or a kill that was answered should have ended the command.
    fn accepted(&mut self, op: &Op, id: u32) {
        match op {
            Op::Stop { run, .. } => {
                self.doomed.insert(run.clone());
            }
            Op::Signal { run, signal } if signal == "SIGKILL" => {
                self.doomed.insert(run.clone());
            }
            Op::Wipe => {
                let scope = self.calls.get(&id).map(|c| c.scope.clone());
                let runs: Vec<String> = self
                    .calls
                    .iter()
                    .filter(|(start, c)| {
                        **start < id
                            && Some(&c.scope) == scope.as_ref()
                            && matches!(c.answer, Some(Answer::Started { .. }))
                    })
                    .filter_map(|(_, c)| c.op.run().map(str::to_string))
                    .collect();
                self.doomed.extend(runs);
            }
            _ => {}
        }
    }

    /// A stop with no answer may still signal its command: that is waited for a moment.
    fn lost(&mut self, op: &Op) {
        if let Op::Stop { run, .. } = op {
            self.lost_stops.insert(run.clone(), Instant::now());
        }
    }

    /// What a plain read of `path` gives now.
    fn sight(&mut self, path: &str) {
        let at = machine::on(&self.machine.root(), path);
        let value = machine::read(&at);
        let path = machine::resolve(&self.machine.root(), path).unwrap_or_else(|| path.to_string());
        self.saw(Witness::File { path, value });
    }

    /// Client `client` goes away: whatever it waits for is never answered to it.
    fn leave(&mut self, client: u32) {
        let gone: Vec<u32> = self
            .calls
            .iter()
            .filter(|(_, c)| c.client == client && c.open)
            .map(|(id, _)| *id)
            .collect();
        for id in gone {
            let Some(call) = self.calls.get_mut(&id) else {
                continue;
            };
            call.open = false;
            if let Some(abort) = call.abort.take() {
                abort.abort();
            }
            let got = call
                .partial
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .take();
            let lasting = match &call.op {
                // A command that lives with its request ends with it.
                Op::Exec { run, .. } => Some(run.clone()),
                _ => None,
            };
            let streamed = matches!(call.op, Op::Attach { .. } | Op::Exec { stream: true, .. });
            self.doomed.extend(lasting);
            if streamed && let Some(answer) = got {
                self.events.push(Event::Answered { id, answer });
            }
            let op = call.op.clone();
            self.events.push(Event::Left { id });
            self.lost(&op);
            self.sent.insert(id);
            self.states.insert(id, State::Over);
        }
    }

    fn ready(&self, id: u32, after: &[After], act: &Act) -> bool {
        let waited = after.iter().all(|a| match a {
            After::Sent(s) => self.sent.contains(s),
            After::Done(s) => self.states.get(s) == Some(&State::Over),
            After::Reached { point, step } => {
                self.reached.contains(&(point.clone(), *step))
                    || self.states.get(step) == Some(&State::Over)
            }
            After::Struck { point, step } => {
                self.sent.contains(step) && !self.waiting(*step, point)
            }
        });
        if !waited {
            return false;
        }
        // What is held on the disk is let go once what must not wait for it has been seen.
        // What the disk is held for is measured before it is given back. Any other held point goes when
        // the plan says: keeping it would keep the very request or thread the measure waits for.
        if matches!(act, Act::Release { point, .. } if disk(point))
            && self.held.iter().any(|h| disk(&h.point))
            && (self.probes > 0 || !self.due.is_empty())
        {
            return false;
        }
        // An operation on a command whose start was answered waits for the command to be there.
        if let Act::Call { op, .. } = act
            && !op.starts()
            && let Some(run) = op.run()
            && let Some(start) = self.starts.get(run)
            && *start != id
            && matches!(
                self.calls.get(start).and_then(|c| c.answer.as_ref()),
                Some(Answer::Started { .. })
            )
            && self.life.up
            && !self.jobs.get(run).is_some_and(|j| j.ran)
            && !self.machine.of_run(run).is_empty()
        {
            return false;
        }
        true
    }

    /// Start every step that may start. True if any did.
    async fn advance(&mut self) -> std::io::Result<bool> {
        let mut any = false;
        let plan = self.plan;
        for step in &plan.steps {
            if self.states.get(&step.id) != Some(&State::Waiting)
                || !self.ready(step.id, &step.after, &step.act)
            {
                continue;
            }
            any = true;
            self.states.insert(step.id, State::Running);
            let over = match &step.act {
                Act::Call { client, scope, op } => {
                    self.send_call(step.id, *client, scope, op);
                    false
                }
                _ => {
                    self.sent.insert(step.id);
                    self.apply(step.id, &step.act).await?
                }
            };
            if over {
                self.states.insert(step.id, State::Over);
            }
        }
        Ok(any)
    }

    /// Carry out a step that is not a request. True if it is over.
    async fn apply(&mut self, id: u32, act: &Act) -> std::io::Result<bool> {
        use nix::sys::signal::Signal;
        match act {
            Act::Call { .. } => Ok(false),
            // Both hold from before their call is sent.
            Act::Inject { .. } | Act::Job { .. } => Ok(true),
            Act::Leave { client } => {
                self.leave(*client);
                Ok(true)
            }
            Act::Release { step, point } => {
                let (let_go, keep): (Vec<_>, Vec<_>) = std::mem::take(&mut self.held)
                    .into_iter()
                    .partition(|h| h.step == *step && h.point == *point);
                self.held = keep;
                for held in let_go {
                    let _ = held.word.send("go".into());
                }
                // Nor is one still to come held at it: no other step would let it go before calm.
                let late: Vec<u32> = self
                    .armed
                    .iter()
                    .filter(|(_, (of, p, f))| of == step && p == point && *f == PointFault::Hold)
                    .map(|(k, _)| *k)
                    .collect();
                for inject in late {
                    self.armed.remove(&inject);
                    self.notes.unreached.push((*step, point.clone()));
                }
                Ok(true)
            }
            Act::Client { client, does } => {
                self.manners.insert(*client, *does);
                Ok(true)
            }
            Act::Finish { step } => Ok(self.finish(id, *step)),
            Act::Say { step } => Ok(self.say(id, *step)),
            Act::Place { path, what } => {
                self.machine.place(path, what)?;
                self.placed.push((path.clone(), what.clone()));
                if matches!(what, Thing::Owned { .. }) {
                    // It holds nothing, and the history must say that something made it.
                    self.made(path.clone(), String::new());
                }
                Ok(true)
            }
            Act::Fault(fault) => {
                // An execd that is killed, stopped or restarted owes nothing meanwhile.
                self.due.clear();
                match fault {
                    Fault::KillExecd => {
                        self.events.push(Event::Fault(fault.clone()));
                        self.end(Signal::SIGKILL).await?;
                    }
                    Fault::DamageLedger => {
                        self.events.push(Event::Fault(fault.clone()));
                        self.end(Signal::SIGKILL).await?;
                        let before = self.machine.spools();
                        self.machine.damage_ledger()?;
                        self.boot().await?;
                        // Up: what a start deletes of spools it has deleted by now.
                        let now = self.machine.spools();
                        self.saw(Witness::Spools {
                            lost: before.difference(&now).cloned().collect(),
                        });
                    }
                    Fault::RestartExecd => {
                        self.events.push(Event::Fault(fault.clone()));
                        // What is held would keep the server from stopping.
                        self.end(Signal::SIGHUP).await?;
                        self.boot().await?;
                    }
                    Fault::PowerLoss | Fault::PowerCut { .. } => {
                        self.events.push(Event::Fault(fault.clone()));
                        self.life.expected = true;
                        let machine = self.machine.clone();
                        tokio::task::spawn_blocking(move || machine.kill_all())
                            .await
                            .map_err(std::io::Error::other)?;
                        self.end(Signal::SIGKILL).await?;
                        self.held.clear();
                        let torn = match fault {
                            Fault::PowerCut { seed, short } => Some((*seed, short.as_slice())),
                            _ => None,
                        };
                        let ended = self.machine.synced_ended();
                        let runs = {
                            let book = self.wire.book.lock().unwrap_or_else(|e| e.into_inner());
                            ended
                                .into_iter()
                                .map(|(scope, id, mark)| {
                                    let by_mark = book.marks.get(&mark);
                                    by_mark
                                        .or_else(|| book.runs.get(&(scope, id.clone())))
                                        .cloned()
                                        .unwrap_or(id)
                                })
                                .collect()
                        };
                        self.saw(Witness::DurableEnded { runs });
                        self.machine.power_loss(torn)?;
                        for (path, what) in &self.placed {
                            if std::fs::symlink_metadata(machine::on(&self.machine.root(), path))
                                .is_err()
                            {
                                self.machine.place(path, what)?;
                            }
                        }
                        self.power_losses += 1;
                    }
                    Fault::PauseExecd { ms } => {
                        self.events.push(Event::Fault(fault.clone()));
                        self.signal(Signal::SIGSTOP);
                        self.paused = true;
                        let (tx, pid, ms) = (self.tx.clone(), self.life.pid, *ms);
                        self.tasks.spawn(async move {
                            tokio::time::sleep(Duration::from_millis(ms)).await;
                            if let Ok(pid) = i32::try_from(pid)
                                && pid > 0
                            {
                                let _ = nix::sys::signal::kill(
                                    nix::unistd::Pid::from_raw(pid),
                                    Signal::SIGCONT,
                                );
                            }
                            let _ = tx.send(Msg::Applied(id));
                        });
                        return Ok(false);
                    }
                    Fault::StepClock { secs } => {
                        self.events.push(Event::Fault(fault.clone()));
                        self.clock
                            .fetch_add(secs.saturating_mul(1000), Ordering::Relaxed);
                    }
                }
                Ok(true)
            }
        }
    }

    /// Whether every start of `run` is over with no answer. The director does not end such a command:
    /// whether execd still holds it is what P1 asks.
    fn unanswered(&self, run: &str) -> bool {
        let mut starts = self
            .calls
            .values()
            .filter(|c| matches!(&c.op, Op::Start { run: r, .. } if r == run))
            .peekable();
        starts.peek().is_some() && starts.all(|c| !c.open && c.answer.is_none())
    }

    /// Tell the command `start` started to end. True if there is nothing to wait for.
    fn finish(&mut self, id: u32, start: u32) -> bool {
        let Some(run) = self
            .plan
            .call(start)
            .and_then(|(_, op)| op.run().map(str::to_string))
        else {
            return true;
        };
        // What a stop, a kill or a left client should have ended is not ended for it.
        if self.doomed.contains(&run) || self.unanswered(&run) {
            return true;
        }
        let call_over = self.calls.get(&start).is_some_and(|c| !c.open);
        let stopping = self
            .lost_stops
            .get(&run)
            .is_some_and(|at| at.elapsed() < NOTICE);
        let job = self.jobs.entry(run.clone()).or_default();
        if stopping {
            job.finishing.push(id);
            return false;
        }
        job.told = true;
        for control in job.conns.values() {
            let _ = control.send("finish".into());
        }
        if job.connected && job.conns.is_empty() {
            return true;
        }
        if !job.connected && call_over && self.machine.of_run(&run).is_empty() {
            return true;
        }
        job.finishing.push(id);
        false
    }

    /// Tell the command step `start` started to write more. True once it is told, or cannot be.
    fn say(&mut self, id: u32, start: u32) -> bool {
        let Some(run) = self
            .plan
            .call(start)
            .and_then(|(_, op)| op.run().map(str::to_string))
        else {
            return true;
        };
        if self.doomed.contains(&run) || self.unanswered(&run) {
            return true;
        }
        let call_over = self.calls.get(&start).is_some_and(|c| !c.open);
        let gone = call_over && self.machine.of_run(&run).is_empty();
        let job = self.jobs.entry(run).or_default();
        if job.told || (job.connected && job.conns.is_empty()) || (!job.connected && gone) {
            return true;
        }
        if job.connected {
            for control in job.conns.values() {
                let _ = control.send("say".into());
            }
            return true;
        }
        job.finishing.push(id);
        false
    }

    /// The longest wait for what the plan itself made: its requests may be queued on one another.
    fn patience(&self, wait: Duration) -> Duration {
        let calls = u32::try_from(self.calls.len()).unwrap_or(u32::MAX);
        wait + PER_CALL.saturating_mul(calls)
    }

    fn fresh(&mut self) -> u32 {
        self.next_id += 1;
        self.next_id
    }

    fn over(&self) -> bool {
        self.states.values().all(|s| *s == State::Over)
    }

    /// A file outside the run's root that a step writes was there before it: the history says what it held.
    fn existing(&mut self) {
        let found: Vec<(String, String)> = self
            .written
            .iter()
            .filter(|p| p.starts_with('/'))
            .filter_map(|p| Some((p.clone(), machine::read(std::path::Path::new(p))?)))
            .collect();
        for (path, value) in found {
            self.made(path, value);
        }
    }

    /// Something the director put there, or found: a write the history must hold.
    fn made(&mut self, path: String, value: String) {
        let id = self.fresh();
        self.events.push(Event::Sent {
            id,
            scope: "a".into(),
            op: Op::Write {
                path,
                value,
                over: None,
            },
        });
        self.events.push(Event::Answered {
            id,
            answer: Answer::Ok,
        });
    }

    /// The plan's steps, faults on.
    async fn storm(&mut self) -> std::io::Result<()> {
        let (began, mut quiet) = (Instant::now(), Instant::now());
        loop {
            while self.advance().await? {}
            self.settle_due();
            if (self.over() || self.only_silent_clients_left()) && self.due.is_empty() {
                break;
            }
            if began.elapsed() > STORM_MOST {
                self.notes.stalled = self.unfinished();
                break;
            }
            // Short turns: a step may wait for a process's end, which no message says.
            if self.turn(Duration::from_millis(20)).await? {
                quiet = Instant::now();
            } else {
                self.settle_finishes();
                if quiet.elapsed() > QUIET && self.give_up_points() {
                    quiet = Instant::now();
                } else if quiet.elapsed() > STALL {
                    self.notes.stalled = self.unfinished();
                    break;
                }
            }
        }
        // What a broken point provoked runs its course: retries given up, losses declared.
        let until = Instant::now() + RETRY_MOST;
        while !self.broken.is_empty()
            && self.broke_at.elapsed() < RETRY_GAP
            && Instant::now() < until
        {
            self.turn(Duration::from_millis(20)).await?;
        }
        // Everything that can happen has: is execd still answering?
        self.probe();
        self.drain_probes().await
    }

    fn unfinished(&self) -> Vec<u32> {
        self.states
            .iter()
            .filter(|(_, s)| **s != State::Over)
            .map(|(id, _)| *id)
            .collect()
    }

    /// Whether all that is left waits on a client that will never read or send.
    fn only_silent_clients_left(&self) -> bool {
        self.states
            .iter()
            .filter(|(_, s)| **s != State::Over)
            .all(|(id, _)| {
                self.calls
                    .get(id)
                    .is_some_and(|c| matches!(c.manner, Manner::Deaf | Manner::Stalls))
            })
    }

    /// Whether a fault of `step` at `point` is still to be applied.
    fn waiting(&self, step: u32, point: &str) -> bool {
        self.armed
            .values()
            .any(|(of, p, _)| *of == step && p.as_str() == point)
    }

    /// A step whose point is never reached does not wait for it: the plan goes on. True if one was
    /// waiting.
    fn give_up_points(&mut self) -> bool {
        let waited: Vec<(String, u32, bool)> = self
            .plan
            .steps
            .iter()
            .filter(|s| self.states.get(&s.id) == Some(&State::Waiting))
            .flat_map(|s| &s.after)
            .filter_map(|a| match a {
                After::Reached { point, step }
                    if self.sent.contains(step)
                        && !self.reached.contains(&(point.clone(), *step)) =>
                {
                    Some((point.clone(), *step, false))
                }
                After::Struck { point, step }
                    if self.sent.contains(step) && self.waiting(*step, point) =>
                {
                    Some((point.clone(), *step, true))
                }
                _ => None,
            })
            .collect();
        let any = !waited.is_empty();
        for (point, step, struck) in waited {
            self.notes.unreached.push((step, point.clone()));
            if struck {
                // Nor is it applied later, to whatever else comes by: a hold nothing would let go.
                self.armed
                    .retain(|_, (of, p, _)| *of != step || *p != point);
            }
            self.reached.insert((point, step));
        }
        any
    }

    /// The Finish steps that wait for something no message says.
    fn settle_finishes(&mut self) {
        let waiting: Vec<(String, u32)> = self
            .jobs
            .iter()
            .flat_map(|(r, j)| j.finishing.iter().map(|s| (r.clone(), *s)))
            .collect();
        for (run, step) in waiting {
            let Some((start, ends)) =
                self.plan
                    .steps
                    .iter()
                    .find(|s| s.id == step)
                    .and_then(|s| match s.act {
                        Act::Finish { step } => Some((step, true)),
                        Act::Say { step } => Some((step, false)),
                        _ => None,
                    })
            else {
                continue;
            };
            if let Some(job) = self.jobs.get_mut(&run) {
                job.finishing.retain(|s| *s != step);
            }
            let over = if ends {
                self.finish(step, start)
            } else {
                self.say(step, start)
            };
            if over {
                self.states.insert(step, State::Over);
            }
        }
    }

    async fn drain_probes(&mut self) -> std::io::Result<()> {
        while self.probes > 0 {
            if !self.turn(STALL).await? {
                break;
            }
        }
        Ok(())
    }

    /// Faults released, clients gone, commands ended.
    async fn calm(&mut self) -> std::io::Result<()> {
        self.events.push(Event::Calm);
        self.calm = true;
        self.broken.clear();
        self.notes
            .unreached
            .extend(self.armed.values().map(|(s, p, _)| (*s, p.clone())));
        self.notes.unreached.sort();
        self.notes.unreached.dedup();
        self.release_all();
        let faulty: BTreeSet<u32> = self
            .calls
            .values()
            .filter(|c| c.open && c.manner != Manner::Prompt)
            .map(|c| c.client)
            .collect();
        for client in faulty {
            self.leave(client);
        }
        // A death asked for late is waited out, so that what is judged is an execd started again.
        while self.dying && self.life.pid != 0 {
            if !self.turn(STALL).await? {
                break;
            }
        }
        if self.life.pid == 0 {
            self.boot().await?;
        }
        let runs: Vec<String> = self.jobs.keys().cloned().collect();
        for run in runs {
            if self.doomed.contains(&run) || self.unanswered(&run) {
                continue;
            }
            if let Some(job) = self.jobs.get_mut(&run) {
                job.told = true;
                for control in job.conns.values() {
                    let _ = control.send("finish".into());
                }
            }
        }
        let started = Instant::now();
        loop {
            let waiting = self.calls.values().any(|c| {
                c.open && !(c.op.lasts() && c.op.run().is_some_and(|r| self.doomed.contains(r)))
            });
            let running = self.jobs.iter().any(|(r, j)| {
                !self.doomed.contains(r) && !self.unanswered(r) && !j.conns.is_empty()
            });
            if !waiting && !running {
                break;
            }
            if started.elapsed() > self.patience(STALL)
                && (self.heard.elapsed() > QUIET || started.elapsed() > HUNG_MOST)
            {
                // A request that waits on nothing left to happen.
                let hung: Vec<String> = self
                    .calls
                    .values()
                    .filter(|c| c.open && !c.op.lasts())
                    .map(|c| format!("{:?}", c.op.kind()))
                    .collect();
                for what in hung {
                    self.saw(Witness::Probe {
                        what,
                        took_ms: None,
                    });
                }
                break;
            }
            self.turn(Duration::from_millis(20)).await?;
        }
        Ok(())
    }

    /// One request of the director's own, to its answer.
    async fn ask(&mut self, scope: &str, op: Op) -> std::io::Result<u32> {
        let id = self.fresh();
        self.send_call(id, 0, scope, &op);
        let began = Instant::now();
        while self.calls.get(&id).is_some_and(|c| c.open) {
            let most = self.patience(STALL);
            if !self.turn(most).await? || began.elapsed() > most {
                self.leave(0);
                self.saw(Witness::Probe {
                    what: format!("{:?}", op.kind()),
                    took_ms: None,
                });
            }
        }
        Ok(id)
    }

    async fn pump(&mut self, wait: Duration) -> std::io::Result<()> {
        let until = Instant::now() + wait;
        while let Some(left) = until.checked_duration_since(Instant::now()) {
            self.turn(left).await?;
        }
        Ok(())
    }

    /// Settle, then look: what the promises that hold after calm are judged by.
    async fn judged(&mut self) -> std::io::Result<()> {
        // Without a cgroup, an adopted job's end is noticed by execd's backstop, every 5 s.
        // So is a job whose cgroup a fault would not let execd make.
        let unfenced = self
            .plan
            .steps
            .iter()
            .any(|s| matches!(&s.act, Act::Inject { point, .. } if point == "cgroup.mkdir"));
        let settle = if self.machine.cgroup().is_some() && !unfenced {
            SETTLE
        } else {
            SETTLE_UNFENCED
        };
        self.pump(settle).await?;
        let until = Instant::now() + self.patience(SETTLE_MOST - SETTLE);
        while Instant::now() < until && self.turn(QUIET).await? {}
        self.events.push(Event::Settled);
        let mut runs: BTreeSet<String> = self.starts.keys().cloned().collect();
        runs.extend(self.jobs.keys().cloned());
        for run in &runs {
            let alive = self.machine.of_run(run);
            self.saw(Witness::Processes {
                run: run.clone(),
                alive,
            });
        }
        let scopes: BTreeSet<String> = self.calls.values().map(|c| c.scope.clone()).collect();
        for scope in &scopes {
            self.ask(scope, Op::List).await?;
        }
        // What a fault made execd give up on stays given up: read each command's output again.
        let started: Vec<(String, String)> = self
            .calls
            .values()
            .filter(|c| matches!(c.op, Op::Start { .. }))
            .filter(|c| matches!(c.answer, Some(Answer::Started { .. })))
            .filter_map(|c| Some((c.scope.clone(), c.op.run()?.to_string())))
            .collect();
        for (scope, run) in started {
            self.ask(&scope, Op::Output { run, from: 0 }).await?;
        }
        self.drain_readers().await?;
        for path in self.written.clone() {
            // A name too long for one call is a tree no plain read reaches.
            if path.len() < 1000 {
                self.sight(&path);
            }
        }
        self.probe();
        self.drain_probes().await?;
        self.leftovers(&scopes).await?;
        Ok(())
    }

    /// Read every logs reader that keeps its place on to the end, as a follower would: until an answer gives
    /// nothing and says there is no more.
    async fn drain_readers(&mut self) -> std::io::Result<()> {
        let gone_on: BTreeSet<u32> = self
            .calls
            .values()
            .filter_map(|c| match c.op {
                Op::Logs { from, before, .. } => from.or(before),
                _ => None,
            })
            .collect();
        let readers: Vec<(u32, String, Op)> = self
            .calls
            .iter()
            .filter(|(id, c)| {
                !gone_on.contains(id) && matches!(c.answer, Some(Answer::Lines { .. }))
            })
            .filter(|(_, c)| matches!(c.op, Op::Logs { before: None, .. }))
            .map(|(id, c)| (*id, c.scope.clone(), c.op.clone()))
            .collect();
        // Whoever read a tail or a page reads once more from the newest line back to the oldest.
        let pagers: BTreeMap<String, Op> = self
            .calls
            .values()
            .filter_map(|c| match &c.op {
                Op::Logs {
                    tail,
                    query,
                    before,
                    ..
                } if tail.is_some() || before.is_some() => Some((
                    c.scope.clone(),
                    Op::Logs {
                        tail: Some(PAGE_LINES),
                        query: query.clone(),
                        from: None,
                        limit: None,
                        before: None,
                        follow_ms: None,
                    },
                )),
                _ => None,
            })
            .collect();
        for (mut last, scope, mut op) in readers {
            for _ in 0..DRAINS {
                if let Op::Logs {
                    tail,
                    from,
                    follow_ms,
                    ..
                } = &mut op
                {
                    (*tail, *from, *follow_ms) = (None, Some(last), None);
                }
                last = self.ask(&scope, op.clone()).await?;
                let Some(Answer::Lines {
                    lines,
                    gaps,
                    exited,
                    more,
                    ..
                }) = self.calls.get(&last).and_then(|c| c.answer.as_ref())
                else {
                    break;
                };
                if lines.is_empty() && gaps.is_empty() && exited.is_empty() && !more {
                    break;
                }
            }
        }
        for (scope, mut op) in pagers {
            let mut last = self.ask(&scope, op.clone()).await?;
            for _ in 0..DRAINS {
                if !matches!(
                    self.calls.get(&last).and_then(|c| c.answer.as_ref()),
                    Some(Answer::Lines { older: true, .. })
                ) {
                    break;
                }
                if let Op::Logs { before, .. } = &mut op {
                    *before = Some(last);
                }
                last = self.ask(&scope, op.clone()).await?;
            }
        }
        Ok(())
    }

    /// Take every job away, and see what execd still holds; then stop it, and see what outlives it.
    async fn leftovers(&mut self, scopes: &BTreeSet<String>) -> std::io::Result<()> {
        // Off the record: a removal in the history would excuse a lost job.
        self.closed = true;
        for scope in scopes {
            let (addr, tx) = (self.addr, self.tx.clone());
            let target = format!("/v1/jobs?scope={}&grace_ms=100", crate::http::encode(scope));
            let done = self.fresh();
            self.states.insert(done, State::Running);
            self.tasks.spawn(async move {
                let request = Request::new("DELETE", target);
                let _ = tokio::time::timeout(DRAIN, async {
                    let mut r = send(addr, &request, Manner::Prompt, || {}).await?;
                    r.body().await
                })
                .await;
                let _ = tx.send(Msg::Applied(done));
            });
            while self.states.get(&done) != Some(&State::Over) {
                if !self.turn(STALL).await? {
                    break;
                }
            }
        }
        // What execd is still giving up is not left behind: the wait is for as long as it changes. A crowd's
        // hundreds of abandoned uploads take it longer than any fixed wait on a small machine.
        let (started, mut changed) = (Instant::now(), Instant::now());
        let mut last = Vec::new();
        let found = loop {
            let found = self.held_over();
            if found != last {
                (last, changed) = (found.clone(), Instant::now());
            }
            if found.is_empty()
                || changed.elapsed() > self.patience(DRAIN)
                || started.elapsed() > LEFT_MOST
            {
                break found;
            }
            self.turn(Duration::from_millis(20)).await?;
        };
        let found = self.unsaid(found);
        self.saw(Witness::Leftovers(found));
        self.end(nix::sys::signal::Signal::SIGTERM).await?;
        let started = Instant::now();
        let outlived = loop {
            let left = self.machine.processes();
            if left.is_empty() || started.elapsed() > DRAIN {
                break left;
            }
            self.turn(Duration::from_millis(20)).await?;
        };
        if !outlived.is_empty() {
            let contained = self.machine.cgroup().is_some();
            self.saw(Witness::Leftovers(
                outlived
                    .into_iter()
                    .map(|(pid, _)| Leftover::Process { pid, contained })
                    .collect(),
            ));
        }
        Ok(())
    }

    /// Without the files execd has logged that it could not remove: that is said, and the next start
    /// sweeps them. (Its cgroups are judged so in [`Self::held_over`].)
    fn unsaid(&self, mut found: Vec<Leftover>) -> Vec<Leftover> {
        let log = std::fs::read_to_string(self.machine.log()).unwrap_or_default();
        found.retain(|l| !matches!(l, Leftover::File(p) if said(&log, p)));
        found
    }

    fn held_over(&self) -> Vec<Leftover> {
        let pid = self.life.pid;
        let contained = self.machine.cgroup().is_some();
        let mut found: Vec<Leftover> = self
            .machine
            .processes()
            .into_iter()
            // execd, and the processes of its own that outlive a job (the output's and the terminals' keepers).
            .filter(|(p, env)| *p != pid && env.contains_key(crate::job::LABEL))
            .map(|(pid, _)| Leftover::Process { pid, contained })
            .collect();
        if pid != 0 {
            found.extend(self.idle.grown(&machine::held(pid)));
            found.extend(machine::stuck_threads(pid));
        }
        // execd keeps a command's empty cgroup for the next command: as many as commands ran, at most.
        let pooled = self
            .calls
            .values()
            .filter(|c| matches!(c.op, Op::Exec { .. }))
            .count();
        let log = std::fs::read_to_string(self.machine.log()).unwrap_or_default();
        let cgroups = self.machine.cgroups();
        let new = cgroups
            .difference(&self.idle_cgroups)
            .map(|c| (c.as_str(), self.machine.empty(c)));
        found.extend(
            unexplained(new, pooled, &log)
                .into_iter()
                .map(|c| Leftover::Cgroup(c.to_string())),
        );
        found.extend(
            self.machine
                .job_files()
                .into_iter()
                // The output keeper's, which lives as long as execd does.
                .filter(|f| !(f.contains("/keeper-") && f.ends_with(".sock")))
                .map(Leftover::File),
        );
        // A death of execd leaves the temporary file of a write under way: that is a known limit.
        let died = self.events.iter().any(|e| {
            matches!(
                e,
                Event::Fault(
                    Fault::KillExecd
                        | Fault::PowerLoss
                        | Fault::PowerCut { .. }
                        | Fault::RestartExecd
                ) | Event::Injected {
                    fault: PointFault::Die,
                    ..
                }
            )
        });
        if !died {
            found.extend(
                machine::strays(&self.machine.disk())
                    .into_iter()
                    .map(Leftover::File),
            );
        }
        found
    }
}

/// execd has logged, as a fault of its own, that it could not remove `path`.
fn said(log: &str, path: &str) -> bool {
    let mark = path.rsplit('/').next().unwrap_or(path);
    log.lines()
        .any(|l| (l.contains(" WARN ") || l.contains(" ERROR ")) && l.contains(mark))
}

/// execd has logged that it could not remove the cgroup `name`: its own sentences for that, and no other
/// warning that happens to hold the mark.
fn said_cgroup(log: &str, name: &str) -> bool {
    const SENTENCES: [&str; 2] = [
        "cannot remove a job's cgroup; left for the next start",
        "a job's cgroup is left for the next start",
    ];
    log.lines()
        .any(|l| SENTENCES.iter().any(|s| l.contains(s)) && l.contains(name))
}

/// The cgroups (`name`, empty) nothing accounts for. One execd said it could not remove is accounted for
/// by that, and does not use up one of the `pooled` places: it did, and the pool's own cgroup was then
/// reported as left behind (seed 120).
fn unexplained<'a>(
    cgroups: impl Iterator<Item = (&'a str, bool)>,
    mut pooled: usize,
    log: &str,
) -> Vec<&'a str> {
    let mut left = Vec::new();
    for (name, empty) in cgroups.filter(|(name, _)| !said_cgroup(log, name)) {
        if pooled > 0 && empty {
            pooled -= 1;
        } else {
            left.push(name);
        }
    }
    left
}

#[cfg(test)]
mod tests {
    use super::{ACCEPTED, Owed, TABLE, blocks_a_server, owed, unexplained};

    #[test]
    fn a_stop_execd_accepted_is_owed_after_its_client_left() {
        let (happened, late, left, accepted, ending) = (false, true, true, true, false);
        assert_eq!(owed(happened, late, left, accepted, ending), Owed::Report);
        assert_eq!(owed(false, false, true, false, false), Owed::Wait);
        assert_eq!(owed(false, true, true, false, false), Owed::Forgive);
        // A client still waiting is owed it whether or not execd was seen to take it up.
        assert_eq!(owed(false, true, false, false, false), Owed::Report);
        assert_eq!(owed(false, true, false, true, true), Owed::Forgive);
        // Without the point, no left stop would ever be owed.
        assert!(TABLE.iter().any(|r| r.name == ACCEPTED), "{ACCEPTED}");
    }

    /// Only a step a serving thread makes is the director's own block: a held effect stays execd's to answer
    /// for, wherever it is made, and so does a step made off those threads.
    #[test]
    fn only_a_held_serving_step_leaves_p7_unjudged() {
        assert!(blocks_a_server("end.output_finished"));
        assert!(blocks_a_server("log.nowait"));
        for effect in ["cgroup.rmdir", "ledger.append", "log.append", "fsync"] {
            assert!(!blocks_a_server(effect), "{effect}");
        }
        for elsewhere in ["search.visit", "ledger.synced", "output.sync.begin"] {
            assert!(!blocks_a_server(elsewhere), "{elsewhere}");
        }
    }

    #[test]
    fn a_cgroup_execd_said_it_left_does_not_take_the_pools_place() {
        let log = "t WARN  cannot remove a job's cgroup; left for the next start mark=1d dir=/x/job-o-1d: full";
        let all = [("job-o-1d", true), ("job-o-3f", true), ("job-o-fd", true)];
        // One command ran: one empty cgroup may be kept. `1d` is said, so `3f` is the pool's.
        assert_eq!(unexplained(all.into_iter(), 1, log), ["job-o-fd"]);
        // Another warning that holds the name accounts for nothing.
        let other = "t ERROR cannot kill what runs in a job's cgroup dir=/x/job-o-3f error=no";
        assert_eq!(
            unexplained([("job-o-3f", true)].into_iter(), 0, other),
            ["job-o-3f"]
        );
        // A cgroup with something in it is never the pool's.
        assert_eq!(
            unexplained([("job-o-3f", false)].into_iter(), 1, ""),
            ["job-o-3f"]
        );
    }
}
