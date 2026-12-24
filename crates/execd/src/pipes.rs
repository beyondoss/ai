//! A job's pipes: its stdout and stderr, which a **keeper** copies into the spool.
//!
//! A job must not hold the files its output is kept in: `> /dev/stderr` opens what fd 2 names afresh, and a
//! file is truncated by that. It holds two pipes, which nothing can truncate. Their read ends must outlive
//! execd (a write with no reader is `SIGPIPE`, and what is in a pipe dies with it), so they are held
//! by a keeper: execd's own binary re-exec'd (`--execd-run-as-helper keep-pipes`), one process for
//! all the jobs of an execd, started with the server. It writes each read to the job's one log
//! (`crate::log::write`), which execd only reads. A pipe read a little at a time is left to fill
//! (`Gather`): a waiting pipe is read before its sibling, and a stop or a job's end waits for nothing.
//!
//! **The jobs' parent.** With a ledger the keeper also starts each job (`crate::kept`): it outlives
//! execd, so the shell's status is never lost to a restart. It is its descendants' subreaper, so an
//! orphan of a job comes to it and is collected at once, and `no child left` stays an answer for a
//! job's end. A keeper that ends takes its jobs' statuses with it: they end with the lost code.
//!
//! **Not execd's child.** A child that never exits would keep execd's "no child left" answer for a
//! job's end from ever being given (`proc::job_gone_owned`). So it is started before any command:
//! through a parent that exits at once, while execd is briefly not the subreaper. (One started again,
//! after the first died, comes back to execd as an orphan, and is reaped as one.)
//!
//! **With a ledger** the jobs outlive execd, so the keeper must be reachable and remembered: it
//! listens on a socket in the spool base, each job's ledger row names it, and a verdict is left in the
//! job's spool, as the name of an empty file (`whole` or `lost`: no data for the end's `fsync` of the
//! output to wait for). Without one there is none of the three.
//!
//! **Protocol** (`SOCK_SEQPACKET`, one message a datagram). `X`, `A` and `L` carry the bytes of text to
//! keep (u64) before the mark; the answer to `C` carries where the output ended. execd → keeper: `L<mark>`
//! (keep this much from now on); `X<mark>` with the spool
//! directory, the job's spawn spec, its stdin and, if it has one, its `cgroup.procs`
//! (the keeper makes the pipes and starts the job on them, in one round trip; answered `X`, then `1`
//! and the pid, `0` and the spawn's errno, or `2`: the pipes could not be taken); `A<mark>` with three
//! descriptors (the spool directory, the two read ends), `S<mark>` (put what the pipes
//! hold now into the log and say so), `C<mark>` (the job's processes are gone: the same, then give
//! the verdict). Keeper → execd: `H<version><socket name>` once, `A<v><mark>` (`0` the job's pipes are
//! held, `1` they could not be taken: the start fails), `S<v><mark>` (`.` done, `b` held: the disk takes
//! nothing now; answered at once either way), `C<v><mark>` with `v` `0` (nothing lost), `1` (lost) or `?`
//! (no such job). Unasked, to the execd that started a job: `E<alone><mark>` with the shell's code and
//! signal (`alone`: the keeper has no other child), and `R` when it has collected an orphan. `X` and `E`
//! carry their two numbers between the byte and the mark. The first connection is a socketpair made at
//! the start; a restarted execd connects to the socket in the spool base (its peer must be execd's
//! uid) that the job's row names.
//!
//! The keeper ends when no execd is connected, every job it holds has its verdict and every shell it
//! started has been collected. Every decision
//! about a job is [`execd_jobs::keeper::pstep`]'s.

use crate::decided::Decided;
use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::ffi::OsString;
use std::fs::File;
use std::io::{self, IoSlice, IoSliceMut, Write as _};
use std::mem::MaybeUninit;
use std::os::fd::{AsFd as _, AsRawFd as _, BorrowedFd, OwnedFd};
use std::path::Path;
use std::process::{Command, ExitCode, Stdio};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use execd_jobs::keeper::{P, PEv, keeps, output_lost};
use execd_jobs::turn::{Next, turn_next};
use execd_jobs::{Expected, KEEPER_VERSION, Peer, PeerCred, admit_peer};
use nix::sys::wait::{Id, WaitPidFlag, WaitStatus, waitid, waitpid};
use rustix::event::epoll;
use rustix::fs::{Mode, OFlags};
use rustix::io::Errno;
use rustix::net::{
    AddressFamily, RecvAncillaryBuffer, RecvAncillaryMessage, RecvFlags, SendAncillaryBuffer,
    SendAncillaryMessage, SendFlags, SocketAddrUnix, SocketFlags, SocketType,
};
use rustix::time::{
    Itimerspec, TimerfdClockId, TimerfdFlags, TimerfdTimerFlags, timerfd_create, timerfd_settime,
};
use tokio::io::unix::AsyncFd;
use tokio::sync::oneshot;
use tokio_util::sync::CancellationToken;

use crate::fault::{self, At, Who};
use crate::kept::Spec;
use crate::log::format::{RECORD, RECORD_MAX, Stream};
use crate::log::write::{Appended, Gather, Writer};
use crate::proc::locked;

/// The helper mode.
pub(crate) const KEEP_PIPES: &str = "keep-pipes";
/// In a job's spool: the keeper's verdict, an empty file: `done.<end>`, or `lost.<end>` when some of the output
/// was not kept, where `end` (16 hex) is where the output ended, what was lost included.
const DONE: &str = "done";
const LOST: &str = "lost";
/// The most descriptors of a message (`X`).
const FDS: usize = 4;
/// Descriptors of an `A` message.
const HELD: usize = 3;
/// How often a write a full disk refused is tried again.
const RETRY: Duration = Duration::from_millis(50);
/// How long a job that is over waits for the disk before what is held is given up, and said so.
const GIVE_UP: Duration = Duration::from_secs(5);
/// How long execd waits for a keeper's first message.
const HELLO: Duration = Duration::from_secs(10);
/// The longest all of a server's start waits for the keepers of the jobs it finds: what has not answered
/// by then is asked again once the server serves.
pub(crate) const STARTUP_ASK: Duration = Duration::from_secs(1);
/// How long execd waits for a keeper to say it holds a new job's pipes.
const TAKEN: Duration = Duration::from_secs(10);
/// How much longer than a start's own limit ([`Spec::by`]) execd waits: a spawn made just inside it is heard.
const SPAWNED: Duration = Duration::from_secs(1);

/// A log line to stderr, which may have no reader: `eprintln!` panics there, and a panic here is every
/// job's output.
macro_rules! say {
    ($($arg:tt)*) => {
        let _ = writeln!(io::stderr(), $($arg)*);
    };
}

// ---------------------------------------------------------------------------------------------
// The wire.
// ---------------------------------------------------------------------------------------------

fn send(sock: BorrowedFd<'_>, msg: &[u8], fds: &[BorrowedFd<'_>]) -> io::Result<()> {
    let mut space = [MaybeUninit::<u8>::uninit(); rustix::cmsg_space!(ScmRights(FDS))];
    let mut anc = SendAncillaryBuffer::new(&mut space);
    if !fds.is_empty() && !anc.push(SendAncillaryMessage::ScmRights(fds)) {
        return Err(io::Error::other("too many descriptors"));
    }
    loop {
        match rustix::net::sendmsg(sock, &[IoSlice::new(msg)], &mut anc, SendFlags::NOSIGNAL) {
            Ok(_) => return Ok(()),
            Err(Errno::INTR) => {}
            Err(e) => return Err(e.into()),
        }
    }
}

/// One message and its descriptors; `Ok(None)`: the peer is gone.
fn recv(sock: BorrowedFd<'_>, buf: &mut [u8]) -> io::Result<Option<(usize, Vec<OwnedFd>)>> {
    let mut space = [MaybeUninit::<u8>::uninit(); rustix::cmsg_space!(ScmRights(FDS))];
    let mut anc = RecvAncillaryBuffer::new(&mut space);
    let got = loop {
        match rustix::net::recvmsg(
            sock,
            &mut [IoSliceMut::new(buf)],
            &mut anc,
            RecvFlags::CMSG_CLOEXEC,
        ) {
            Ok(r) => break r,
            Err(Errno::INTR) => {}
            Err(e) => return Err(e.into()),
        }
    };
    let mut fds = Vec::new();
    for m in anc.drain() {
        if let RecvAncillaryMessage::ScmRights(r) = m {
            fds.extend(r);
        }
    }
    Ok((got.bytes > 0).then_some((got.bytes, fds)))
}

fn seqpacket() -> io::Result<OwnedFd> {
    Ok(rustix::net::socket_with(
        AddressFamily::UNIX,
        SocketType::SEQPACKET,
        SocketFlags::CLOEXEC,
        None,
    )?)
}

/// The socket `name` in the directory open at `dir`, by a path short enough for a unix address.
fn address(dir: BorrowedFd<'_>, name: &str) -> io::Result<SocketAddrUnix> {
    Ok(SocketAddrUnix::new(format!(
        "/proc/self/fd/{}/{name}",
        dir.as_raw_fd()
    ))?)
}

fn admitted(sock: BorrowedFd<'_>) -> bool {
    let cred = rustix::net::sockopt::socket_peercred(sock)
        .ok()
        .map(|c| PeerCred {
            uid: c.uid.as_raw(),
            pid: c.pid.as_raw_nonzero().get(),
        });
    let expected = Expected {
        uid: rustix::process::getuid().as_raw(),
        pid: None,
    };
    admit_peer(cred, expected) != Peer::Refuse
}

// ---------------------------------------------------------------------------------------------
// The keeper process.
// ---------------------------------------------------------------------------------------------

struct Job {
    mark: String,
    p: Decided<P>,
    dir: OwnedFd,
    /// The verdict is left in the spool: a later execd may ask for it (there is a ledger).
    leaves: bool,
    /// The job's log, until nothing more is kept.
    log: Option<Writer>,
    /// Where the program's output ends, what was lost of it included: set when the log is let go.
    end: u64,
    pipes: [Option<OwnedFd>; 2],
    /// Whether the pipe is in the epoll set.
    armed: [bool; 2],
    /// Each pipe's gathering, and until when a pipe is left to fill.
    gather: [Gather; 2],
    wait: [Option<Instant>; 2],
    /// Bytes still to read of what the pipes held when execd asked.
    owed: [u64; 2],
    /// Who waits for `S` (put what is there into the files).
    sync: Vec<u64>,
    /// Who waits for the verdict.
    cut: Vec<u64>,
    /// Whether execd has heard the verdict.
    told: bool,
    /// Since when a job that is over has been waiting for the disk.
    stuck: Option<Instant>,
    /// The shell this keeper started and has not collected: its pid, and the connection to tell.
    shell: Option<(u32, u64)>,
}

impl Job {
    fn blocked(&self) -> bool {
        self.log.as_ref().is_some_and(Writer::blocked)
    }

    /// When a delete of its old output that was refused is asked again.
    fn owes(&self) -> Option<Instant> {
        self.log.as_ref().and_then(Writer::owes)
    }

    fn verdict(&mut self, lost: bool) {
        // A writer given up has already set it.
        if let Some(log) = self.log.take() {
            self.end = log.end();
        }
        // A verdict that cannot be left is heard by the execd that asks, and by no later one, which
        // then says lost, size unknown: never the other way round. Where a lost one's output ended is in
        // its name, which needs no block of a full disk.
        if self.leaves {
            leave_verdict(self.dir.as_fd(), lost, self.end, &self.mark);
        }
    }

    fn event(&mut self, ev: PEv) {
        if let Some(lost) = self.p.step(ev).mark {
            self.verdict(lost);
        }
    }

    /// Say what an append or a retry could not do. Whether the job now waits for the disk.
    fn wrote(&mut self, done: io::Result<Appended>) -> bool {
        let done = match done {
            Ok(done) => done,
            Err(e) => {
                say!(
                    "execd keeper: a job's output was refused mark={}: {e}",
                    self.mark
                );
                return false;
            }
        };
        if let Some(e) = done.unlink {
            say!(
                "execd keeper: cannot delete a job's old output mark={}: {e}",
                self.mark
            );
        }
        done.blocked.is_some()
    }

    /// Read at most `max` bytes of pipe `i` once and write them: how many. `None`: nothing to read now,
    /// or nowhere to put it.
    fn pump(&mut self, i: usize, buf: &mut [u8], max: usize) -> Option<usize> {
        // What the disk has not taken goes first: the order of a stream is the order of its writes.
        if self.blocked() {
            return None;
        }
        let pipe = self.pipes[i].as_ref()?;
        // Leave to append is had before the pipe is read: what is read and then refused is lost.
        let ready = match self.log.as_mut() {
            Some(log) if keeps(&self.p) => Some(log.ready()?),
            _ => None,
        };
        let want = RECORD_MAX.min(max);
        let n = match rustix::io::read(pipe, &mut buf[RECORD..RECORD + want]) {
            Ok(n) => n,
            Err(Errno::INTR) => return Some(0),
            Err(_) => return None,
        };
        if n == 0 {
            self.pipes[i] = None;
            self.armed[i] = false;
            self.owed[i] = 0;
            self.event(PEv::Eof { err: i == 1 });
            return None;
        }
        self.owed[i] = self.owed[i].saturating_sub(n as u64);
        if let Some(ready) = ready {
            let stream = [Stream::Stdout, Stream::Stderr][i];
            let done = ready.append(stream, &mut buf[..RECORD + n], now_us());
            if self.wrote(done) {
                say!(
                    "execd keeper: cannot write a job's output; the job waits mark={}",
                    self.mark
                );
                self.event(PEv::Blocked);
            }
        }
        Some(n)
    }

    /// Read pipe `i`, which the loop found readable or whose wait is over, and its sibling if that one waits.
    fn read(&mut self, i: usize, buf: &mut [u8]) -> Option<usize> {
        let mut own = None;
        for k in order(self.wait, i) {
            if (k == i || self.wait[k].is_some())
                && let Some(n) = {
                    self.wait[k] = None;
                    self.turn(k, buf)
                }
            {
                let now = Instant::now();
                self.wait[k] = self.gather[k].read(n, now).map(|wait| now + wait);
                if k == i {
                    own = Some(n);
                }
            }
        }
        own
    }

    /// Pipe `i`'s turn: a read, and more while [`turn_next`] says so. What the last one of `i` read.
    fn turn(&mut self, i: usize, buf: &mut [u8]) -> Option<usize> {
        let began = Instant::now();
        let mut last = self.pump(i, buf, RECORD_MAX)?;
        let mut reads = 1;
        loop {
            // A test that holds a write in a turn asks for it not to be counted.
            let took = match fault::knob(At::KeeperTurn, Who::Execd) {
                Some(_) => 0,
                None => u64::try_from(began.elapsed().as_nanos()).unwrap_or(u64::MAX),
            };
            match turn_next(reads, last == RECORD_MAX, took) {
                Next::End => break,
                Next::OtherThenSame => {
                    let other = 1 - i;
                    if let Some(n) = self.pump(other, buf, RECORD_MAX) {
                        let now = Instant::now();
                        self.wait[other] = self.gather[other].read(n, now).map(|wait| now + wait);
                        reads += 1;
                    }
                }
                Next::Same => {}
            }
            let Some(n) = self.pump(i, buf, RECORD_MAX) else {
                break;
            };
            last = n;
            reads += 1;
        }
        Some(last)
    }

    /// Read what was owed when execd asked.
    fn settle(&mut self, buf: &mut [u8]) {
        // A stop or a job's end waits for nothing, but what waited is still read first.
        let order = order(self.wait, 0);
        self.wait = [None; 2];
        for i in order {
            while self.owed[i] > 0 {
                let max = usize::try_from(self.owed[i]).unwrap_or(usize::MAX);
                if self.pump(i, buf, max).is_none() {
                    break;
                }
            }
        }
        if self.p.cut && self.owed == [0, 0] {
            self.event(PEv::Copied);
        }
    }

    /// Ask what the pipes hold now.
    fn snapshot(&mut self) {
        for i in 0..2 {
            self.owed[i] = self.unread(i);
        }
    }

    fn unread(&self, i: usize) -> u64 {
        self.pipes[i]
            .as_ref()
            .map_or(0, |p| rustix::io::ioctl_fionread(p).unwrap_or(0))
    }

    /// The disk has taken nothing for too long after the job's end: let the log go, counting what it and
    /// the pipes still hold into where the output ended.
    fn give_up(&mut self) {
        let unread = self.unread(0) + self.unread(1);
        if let Some(log) = self.log.take() {
            self.end = log.end() + unread;
            self.end += log.give_up();
        }
        self.event(PEv::GiveUp);
        self.owed = [0; 2];
    }
}

/// The pipes in the order they are to be read, `first` before the other when neither waits: a waiting one was
/// written first, and of two that wait the one whose wait began first.
fn order(wait: [Option<Instant>; 2], first: usize) -> [usize; 2] {
    let other = 1 - first;
    match (wait[first], wait[other]) {
        (None, Some(_)) => [other, first],
        (Some(mine), Some(theirs)) if theirs < mine => [other, first],
        _ => [first, other],
    }
}

struct Server {
    poll: OwnedFd,
    /// Whether there is a ledger: a listener, and verdicts left in the spools.
    durable: bool,
    conns: HashMap<u64, OwnedFd>,
    jobs: BTreeMap<u64, Job>,
    /// The jobs with something to do on the clock ([`Server::track`]): all that a turn of the loop looks at, so
    /// that a turn costs the same whatever the jobs that only write.
    timed: BTreeSet<u64>,
    marks: HashMap<String, u64>,
    next: u64,
    /// Readable after a child exits, when this process starts jobs.
    signals: Option<OwnedFd>,
    /// The umask the keeper was started with: its jobs', not its own.
    umask: Mode,
    /// The soft open file limit it was started with, where it raised its own: its jobs' ([`raise_nofile`]).
    nofile: Option<u64>,
}

/// The epoll data of the listener; a connection's is its number, a pipe's `PIPE | job << 1 | stream`.
const LISTENER: u64 = 0;
const PIPE: u64 = 1 << 63;
const SIGNALS: u64 = 1 << 62;
const TIMER: u64 = 1 << 61;

impl Server {
    fn watch(&self, fd: BorrowedFd<'_>, data: u64) -> io::Result<()> {
        epoll::add(
            &self.poll,
            fd,
            epoll::EventData::new_u64(data),
            epoll::EventFlags::IN,
        )?;
        Ok(())
    }

    /// Watch the pipes that may be read, and no others: a held job's pipe stays full.
    /// Take pipe `i` of job `id` out of the poll; [`Self::arm`] puts it back, at the end of the list if it has
    /// something to say.
    fn disarm(&mut self, id: u64, i: usize) {
        if let Some(j) = self.jobs.get_mut(&id)
            && j.armed[i]
            && let Some(pipe) = j.pipes[i].as_ref()
        {
            let _ = epoll::delete(&self.poll, pipe);
            j.armed[i] = false;
        }
    }

    fn arm(&mut self, id: u64) {
        let Some(j) = self.jobs.get_mut(&id) else {
            return;
        };
        for i in 0..2 {
            let want = j.pipes[i].is_some() && !j.blocked() && j.wait[i].is_none();
            let Some(pipe) = j.pipes[i].as_ref() else {
                continue;
            };
            if want && !j.armed[i] {
                j.armed[i] = epoll::add(
                    &self.poll,
                    pipe,
                    epoll::EventData::new_u64(PIPE | id << 1 | i as u64),
                    // Edge: a pipe that was read leaves the kernel's list of ready ones, so the list keeps the
                    // order in which the two were next written. A level-triggered one stays on it, ahead.
                    epoll::EventFlags::IN | epoll::EventFlags::ET,
                )
                .is_ok();
            } else if !want && j.armed[i] {
                let _ = epoll::delete(&self.poll, pipe);
                j.armed[i] = false;
            }
        }
    }

    /// Keep [`Self::timed`] true of job `id`: called after whatever may block its log, leave a pipe to fill or
    /// have a delete refused.
    fn track(&mut self, id: u64) {
        let timed = self.jobs.get(&id).is_some_and(|j| {
            j.blocked() || j.wait.iter().any(Option::is_some) || j.owes().is_some()
        });
        if timed {
            self.timed.insert(id);
        } else {
            self.timed.remove(&id);
        }
    }

    /// The jobs of [`Self::timed`].
    fn clocked(&self) -> impl Iterator<Item = &Job> {
        self.timed.iter().filter_map(|id| self.jobs.get(id))
    }

    /// Answer who can be answered, and drop a job nothing more is to be done with.
    fn answer(&mut self, id: u64) {
        let Some(j) = self.jobs.get_mut(&id) else {
            return;
        };
        let mut replies = Vec::new();
        // `S` never waits for the disk: held is not lost, and the caller may be a server starting.
        if j.blocked() {
            replies.extend(j.sync.drain(..).map(|c| (c, b'b', b'S')));
        } else if j.owed == [0, 0] {
            replies.extend(j.sync.drain(..).map(|c| (c, b'.', b'S')));
        }
        if let Some(lost) = j.p.marked {
            let v = if lost { b'1' } else { b'0' };
            replies.extend(j.cut.drain(..).map(|c| (c, v, b'C')));
        }
        let mark = j.mark.clone();
        let mut told = false;
        let end = j.end;
        for (conn, v, op) in replies {
            told |= match op {
                b'C' => self.tell(conn, &verdict_message(v, end, &mark)),
                _ => {
                    self.reply(conn, op, v, &mark);
                    false
                }
            };
        }
        let Some(j) = self.jobs.get_mut(&id) else {
            return;
        };
        j.told |= told;
        // Told, no process holds a pipe and its shell is collected: nothing is left.
        if j.told && j.pipes[0].is_none() && j.pipes[1].is_none() && j.shell.is_none() {
            self.jobs.remove(&id);
            self.marks.remove(&mark);
        } else {
            self.arm(id);
        }
        self.track(id);
    }

    /// Whether the answer was sent.
    fn reply(&mut self, conn: u64, op: u8, v: u8, mark: &str) -> bool {
        let mut msg = vec![op, v];
        msg.extend_from_slice(mark.as_bytes());
        self.tell(conn, &msg)
    }

    fn drop_conn(&mut self, conn: u64) {
        if let Some(c) = self.conns.remove(&conn) {
            let _ = epoll::delete(&self.poll, &c);
        }
    }

    /// Take the job `mark`'s pipes, to copy into a log of the spool directory `dir` that keeps `limit`
    /// bytes of them.
    fn hold(
        &mut self,
        mark: &str,
        dir: OwnedFd,
        limit: u64,
        pipes: [OwnedFd; 2],
    ) -> io::Result<()> {
        for r in &pipes {
            let _ = rustix::fs::fcntl_setfl(r, OFlags::NONBLOCK);
        }
        let log = match Writer::create(dir.as_fd(), mark, limit) {
            Ok(log) => log,
            Err(e) => {
                say!("execd keeper: cannot make a job's log mark={mark}: {e}");
                return Err(e);
            }
        };
        self.next += 1;
        let id = self.next;
        self.jobs.insert(
            id,
            Job {
                mark: mark.to_string(),
                p: Decided::new(P {
                    eof_out: false,
                    eof_err: false,
                    cut: false,
                    copied: false,
                    blocked: false,
                    marked: None,
                }),
                dir,
                leaves: self.durable,
                log: Some(log),
                end: 0,
                pipes: pipes.map(Some),
                armed: [false; 2],
                gather: [Gather::default(); 2],
                wait: [None; 2],
                owed: [0; 2],
                sync: Vec::new(),
                cut: Vec::new(),
                told: false,
                stuck: None,
                shell: None,
            },
        );
        self.marks.insert(mark.to_string(), id);
        self.arm(id);
        let armed = self.jobs.get(&id).is_some_and(|j| j.armed == [true; 2]);
        if !armed {
            self.forget(mark);
            return Err(io::Error::other("a pipe cannot be watched"));
        }
        Ok(())
    }

    fn forget(&mut self, mark: &str) {
        if let Some(id) = self.marks.remove(mark) {
            self.jobs.remove(&id);
            self.track(id);
        }
    }

    /// Start the job `mark` on pipes of this keeper's own: the reply to `X` and its number.
    fn start(&mut self, conn: u64, mark: &str, limit: u64, fds: Vec<OwnedFd>) -> (u8, i32) {
        let mut fds = fds.into_iter();
        let (Some(dir), Some(spec), Some(stdin)) = (fds.next(), fds.next(), fds.next()) else {
            // Fewer than were sent: this process is at its descriptor limit.
            say!("execd keeper: a job's start lacks descriptors mark={mark}");
            return (0, Errno::MFILE.raw_os_error());
        };
        let piped = Spec::from_file(spec).and_then(|spec| {
            let pipe = || -> io::Result<(OwnedFd, OwnedFd)> {
                let (r, w) = rustix::pipe::pipe_with(rustix::pipe::PipeFlags::CLOEXEC)?;
                if let Some((uid, gid)) = spec.run_as {
                    chown_pipe(&w, uid, gid)?;
                }
                Ok((r, w))
            };
            let (out, err) = (pipe()?, pipe()?);
            Ok((spec, out, err))
        });
        let (spec, (r_out, w_out), (r_err, w_err)) = match piped {
            Ok(p) => p,
            Err(e) => {
                say!("execd keeper: cannot make a job's pipes mark={mark}: {e}");
                return no_room(&e);
            }
        };
        if let Err(e) = self.hold(mark, dir, limit, [r_out, r_err]) {
            return no_room(&e);
        }
        // Asked after the disk work: execd has refused a start this late, and nothing may run for it.
        if crate::kept::now() >= spec.by {
            say!("execd keeper: a job's start came too late mark={mark}");
            self.forget(mark);
            return (2, 0);
        }
        fault::point_blocking(At::KeeperExec, Who::Mark(mark));
        rustix::process::umask(self.umask);
        let by = spec.by;
        let pid = spec.spawn([stdin, w_out, w_err], fds.next(), self.nofile);
        rustix::process::umask(Mode::from_raw_mode(0o077));
        match pid {
            // The spawn hung past the limit: execd has refused this start, so nothing would own the program.
            Ok(pid) if crate::kept::now() >= by => {
                say!("execd keeper: a job started too late, killed mark={mark}");
                kill_late(pid);
                self.forget(mark);
                (2, 0)
            }
            Ok(pid) => {
                if let Some(j) = self.marks.get(mark).and_then(|id| self.jobs.get_mut(id)) {
                    j.shell = Some((pid, conn));
                }
                (1, pid.cast_signed())
            }
            Err(e) => {
                // No process will ever write them.
                self.forget(mark);
                (0, e.raw_os_error().unwrap_or(0))
            }
        }
    }

    /// Collect what has exited. A shell's status is left in its spool before anyone is told, so what
    /// execd hears or asks after this finds it.
    fn reap(&mut self) {
        if self.signals.is_none() {
            return;
        }
        let mut shells = Vec::new();
        let mut orphans = false;
        loop {
            let (pid, code, signal) = match waitpid(None, Some(WaitPidFlag::WNOHANG)) {
                Ok(WaitStatus::Exited(pid, code)) => (pid, code, None),
                Ok(WaitStatus::Signaled(pid, sig, _)) => (pid, 128 + sig as i32, Some(sig as i32)),
                Err(nix::errno::Errno::EINTR) => continue,
                _ => break,
            };
            let pid = pid.as_raw().unsigned_abs();
            let job = self
                .jobs
                .iter_mut()
                .find(|(_, j)| j.shell.is_some_and(|s| s.0 == pid));
            let Some((&id, j)) = job else {
                orphans = true;
                continue;
            };
            if let Err(e) = crate::kept::leave_status(j.dir.as_fd(), code, signal) {
                say!(
                    "execd keeper: cannot record a shell's status mark={}: {e}",
                    j.mark
                );
            }
            let conn = j.shell.take().map_or(0, |s| s.1);
            shells.push((id, conn, j.mark.clone(), code, signal.unwrap_or(0)));
        }
        let alone = matches!(
            waitid(
                Id::All,
                WaitPidFlag::WEXITED | WaitPidFlag::WNOHANG | WaitPidFlag::WNOWAIT
            ),
            Err(nix::errno::Errno::ECHILD)
        );
        if orphans {
            let conns: Vec<u64> = self.conns.keys().copied().collect();
            for conn in conns {
                self.tell(conn, b"R\0");
            }
        }
        for (id, conn, mark, code, signal) in shells {
            self.tell(conn, &numbers(b'E', u8::from(alone), code, signal, &mark));
            self.answer(id);
        }
    }

    /// Whether `msg` was sent.
    fn tell(&mut self, conn: u64, msg: &[u8]) -> bool {
        let Some(c) = self.conns.get(&conn) else {
            return false;
        };
        let sent = send(c.as_fd(), msg, &[]).is_ok();
        if !sent {
            self.drop_conn(conn);
        }
        sent
    }

    fn message(&mut self, conn: u64, buf: &mut [u8]) {
        let mut msg = [0u8; 256];
        let got = match self.conns.get(&conn) {
            Some(c) => recv(c.as_fd(), &mut msg),
            None => return,
        };
        let Ok(Some((n, fds))) = got else {
            self.drop_conn(conn);
            return;
        };
        // `A`, `X` and `L` carry the limit between their byte and their mark.
        let (limit, from) = match msg[0] {
            b'A' | b'X' | b'L' => match msg[1..n].first_chunk::<8>() {
                Some(limit) => (u64::from_le_bytes(*limit), 9),
                None => return,
            },
            _ => (0, 1),
        };
        let Ok(mark) = std::str::from_utf8(&msg[from..n]) else {
            return;
        };
        match msg[0] {
            b'A' => {
                // Fewer than were sent: this process is at its descriptor limit.
                let Ok([dir, r_out, r_err]) = <[OwnedFd; HELD]>::try_from(fds) else {
                    say!("execd keeper: a job's assignment lacks descriptors mark={mark}");
                    self.reply(conn, b'A', b'1', mark);
                    return;
                };
                let taken = self.hold(mark, dir, limit, [r_out, r_err]);
                self.reply(conn, b'A', if taken.is_ok() { b'0' } else { b'1' }, mark);
            }
            b'X' => {
                let (v, n) = self.start(conn, mark, limit, fds);
                self.tell(conn, &numbers(b'X', v, n, 0, mark));
            }
            b'L' => {
                let Some(&id) = self.marks.get(mark) else {
                    return;
                };
                if let Some(log) = self.jobs.get_mut(&id).and_then(|j| j.log.as_mut())
                    && let Err(e) = log.set_limit(limit)
                {
                    say!("execd keeper: cannot delete a job's old output mark={mark}: {e}");
                }
                self.track(id);
            }
            op @ (b'S' | b'C') => {
                // What has exited is collected, and its status left, before anything is answered.
                self.reap();
                let Some(&id) = self.marks.get(mark) else {
                    match op {
                        b'C' => self.tell(conn, &verdict_message(b'?', 0, mark)),
                        _ => self.reply(conn, op, b'?', mark),
                    };
                    return;
                };
                if let Some(j) = self.jobs.get_mut(&id) {
                    j.snapshot();
                    if op == b'S' {
                        j.sync.push(conn);
                    } else {
                        j.cut.push(conn);
                        j.event(PEv::Cut);
                    }
                    j.settle(buf);
                }
                self.answer(id);
            }
            _ => {}
        }
    }

    /// The deletes a disk refused whose time has come, again.
    fn delete_owed(&mut self) {
        let ids: Vec<u64> = self.timed.iter().copied().collect();
        for id in ids {
            if let Some(log) = self.jobs.get_mut(&id).and_then(|j| j.log.as_mut()) {
                log.retire_due();
                self.track(id);
            }
        }
    }

    /// The writes a full disk refused, again.
    fn retry(&mut self, buf: &mut [u8]) {
        let ids: Vec<u64> = self
            .timed
            .iter()
            .copied()
            .filter(|id| self.jobs.get(id).is_some_and(Job::blocked))
            .collect();
        for id in ids {
            let Some(j) = self.jobs.get_mut(&id) else {
                continue;
            };
            let done = j.log.as_mut().map(Writer::retry);
            if !done.is_some_and(|done| j.wrote(Ok(done))) {
                j.stuck = None;
                j.event(PEv::Unblocked);
                j.settle(buf);
            } else if j.p.cut && j.stuck.get_or_insert_with(Instant::now).elapsed() >= GIVE_UP {
                say!(
                    "execd keeper: a job's last output is lost, the disk takes nothing mark={}",
                    j.mark
                );
                j.give_up();
            }
            self.answer(id);
        }
    }

    /// The soonest a pipe's wait is over.
    fn due(&self) -> Option<Instant> {
        self.clocked().flat_map(|j| j.wait).flatten().min()
    }

    /// Read the pipes whose wait is over.
    fn waited(&mut self, buf: &mut [u8]) {
        let now = Instant::now();
        let ids: Vec<u64> = self
            .timed
            .iter()
            .copied()
            .filter(|id| {
                self.jobs
                    .get(id)
                    .is_some_and(|j| j.wait.iter().flatten().any(|&at| at <= now))
            })
            .collect();
        for id in ids {
            if let Some(j) = self.jobs.get_mut(&id) {
                for i in 0..2 {
                    if j.wait[i].is_some_and(|at| at <= now) {
                        j.read(i, buf);
                    }
                }
                self.answer(id);
            }
        }
    }

    /// Nobody is connected and every job has its verdict: nothing waits on this process.
    fn over(&self) -> bool {
        self.conns.is_empty()
            && self
                .jobs
                .values()
                .all(|j| j.p.marked.is_some() && j.shell.is_none())
    }
}

/// The keeper's arguments: whether there is a ledger, and whether to leave the process that started it.
const LEDGER: &str = "ledger";
const DETACH: &str = "detach";

/// `keep-pipes [ledger] [detach]`: stdin is the connection to the execd that started it, stdout the
/// spool base. Never returns on success until the keeper's end; with `detach` it starts the keeper and
/// ends at once, so the keeper is nobody's child of execd's.
pub(crate) fn keeper_main(args: &[OsString]) -> ExitCode {
    let has = |a: &str| args.iter().any(|x| x == a);
    let done = if has(DETACH) {
        let mut cmd = Command::new("/proc/self/exe");
        cmd.arg(crate::runas::HELPER_FLAG)
            .arg(KEEP_PIPES)
            .args(has(LEDGER).then_some(LEDGER))
            .env_clear();
        keep_path(&mut cmd);
        fault::forward(&mut cmd);
        fault::io(At::KeeperSpawn, Who::Execd, || cmd.spawn()).map(drop)
    } else {
        keeper(has(LEDGER))
    };
    match done {
        Ok(()) => ExitCode::SUCCESS,
        Err(e) => {
            say!("execd keeper: {e}");
            ExitCode::from(125)
        }
    }
}

/// The reply to `X` where the job's pipes or log could not be made: out of descriptors is said as such, so the
/// caller hears that it may try again.
fn no_room(e: &io::Error) -> (u8, i32) {
    if crate::proc::out_of_fds(e) {
        (0, e.raw_os_error().unwrap_or(0))
    } else {
        (2, 0)
    }
}

/// Raise this process's soft open file limit to its hard one: it holds five descriptors for every running
/// job (two pipes, the log, its directory and the spool's), and execd's own soft limit (1024, where whoever embeds it did not raise it) is 200 of them. What
/// it was, where it was raised: a job is started with that one, never with this process's.
fn raise_nofile() -> Option<u64> {
    use rustix::process::{Resource, Rlimit, getrlimit, setrlimit};
    let was = getrlimit(Resource::Nofile);
    let soft = was
        .current
        .filter(|&soft| was.maximum.is_none_or(|hard| soft < hard))?;
    let all = Rlimit {
        current: was.maximum,
        maximum: was.maximum,
    };
    match setrlimit(Resource::Nofile, all) {
        Ok(()) => Some(soft),
        Err(e) => {
            say!("execd keeper: cannot raise the open file limit: {e}");
            None
        }
    }
}

/// The keeper as a process of its own: detach from what execd handed it, then serve.
fn keeper(durable: bool) -> io::Result<()> {
    let umask = rustix::process::umask(Mode::from_raw_mode(0o077));
    let base = rustix::io::fcntl_dupfd_cloexec(rustix::stdio::stdout(), 3)?;
    let first = rustix::io::fcntl_dupfd_cloexec(rustix::stdio::stdin(), 3)?;
    let null = rustix::fs::open("/dev/null", OFlags::RDWR | OFlags::CLOEXEC, Mode::empty())?;
    rustix::stdio::dup2_stdin(&null)?;
    rustix::stdio::dup2_stdout(&null)?;
    // A session of its own: a signal to execd's process group is not for the jobs' output.
    rustix::process::setsid()?;
    // Nothing of execd's working directory is held.
    rustix::process::chdir("/")?;
    let nofile = raise_nofile();
    // With a ledger this process starts the jobs: their orphans are its to collect, and `SIGCHLD`
    // is read in its loop.
    let signals = if durable {
        nix::sys::prctl::set_child_subreaper(true)?;
        Some(execd_cgroup::sigchld_pipe()?)
    } else {
        None
    };
    serve(base, first, durable, signals, umask, nofile)
}

/// The keeper's loop over the spool base `base` and the connection `first` to the execd that started
/// it, until [`Server::over`].
fn serve(
    base: OwnedFd,
    first: OwnedFd,
    durable: bool,
    signals: Option<OwnedFd>,
    umask: Mode,
    nofile: Option<u64>,
) -> io::Result<()> {
    let name = format!("keeper-{}.sock", std::process::id());
    let listener = seqpacket()?;
    if durable {
        let _ = fault::io(At::KeeperSocket, Who::Execd, || {
            rustix::fs::unlinkat(&base, &name, rustix::fs::AtFlags::empty())
        });
        let at = address(base.as_fd(), &name)?;
        fault::io(At::KeeperSocket, Who::Execd, || {
            rustix::net::bind(&listener, &at)
        })?;
        rustix::net::listen(&listener, 128)?;
    }

    let mut s = Server {
        poll: epoll::create(epoll::CreateFlags::CLOEXEC)?,
        durable,
        conns: HashMap::new(),
        jobs: BTreeMap::new(),
        timed: BTreeSet::new(),
        marks: HashMap::new(),
        next: LISTENER,
        signals,
        umask,
        nofile,
    };
    if let Some(signals) = &s.signals {
        s.watch(signals.as_fd(), SIGNALS)?;
    }
    if durable {
        s.watch(listener.as_fd(), LISTENER)?;
    }
    let mut hello = vec![b'H', KEEPER_VERSION];
    hello.extend_from_slice(name.as_bytes());
    send(first.as_fd(), &hello, &[])?;
    s.next += 1;
    s.watch(first.as_fd(), s.next)?;
    s.conns.insert(s.next, first);

    // A gathering's wait is shorter than the milliseconds `epoll_wait` takes: a timer of the keeper's own,
    // set for the pipe that is due first.
    let timer = timerfd_create(
        TimerfdClockId::Monotonic,
        TimerfdFlags::CLOEXEC | TimerfdFlags::NONBLOCK,
    )?;
    epoll::add(
        &s.poll,
        &timer,
        epoll::EventData::new_u64(TIMER),
        epoll::EventFlags::IN,
    )?;
    let mut set_for = None;
    let mut buf = vec![0u8; RECORD + RECORD_MAX];
    let mut events: Vec<epoll::Event> = Vec::with_capacity(64);
    while !s.over() {
        let held = s.clocked().any(Job::blocked);
        let due = s.due();
        if due != set_for {
            set_timer(&timer, due)?;
            set_for = due;
        }
        let owed = s.clocked().filter_map(Job::owes).min();
        let again = owed.map(|at| at.saturating_duration_since(Instant::now()));
        let timeout = held
            .then_some(RETRY)
            .into_iter()
            .chain(again)
            .min()
            .map(timespec);
        events.clear();
        match epoll::wait(
            &s.poll,
            rustix::buffer::spare_capacity(&mut events),
            timeout.as_ref(),
        ) {
            Ok(_) | Err(Errno::INTR) => {}
            Err(e) => return Err(e.into()),
        }
        // What the pipes hold is read before anything is asked of them: the kernel lists them in the order they
        // became readable, which is the order they were written in, and a `C` listed first would not be.
        events.sort_by_key(|e| e.data.u64() & PIPE == 0);
        for e in &events {
            let data = e.data.u64();
            if data == TIMER {
                // Fired: it is set again for the next that waits.
                let _ = rustix::io::read(&timer, &mut [0u8; 8]);
                set_for = None;
            } else if data == LISTENER {
                if let Ok(c) = rustix::net::accept_with(&listener, SocketFlags::CLOEXEC)
                    && admitted(c.as_fd())
                {
                    s.next += 1;
                    if s.watch(c.as_fd(), s.next).is_ok() {
                        s.conns.insert(s.next, c);
                    }
                }
            } else if data == SIGNALS {
                let mut byte = [0u8; 64];
                while s
                    .signals
                    .as_ref()
                    .is_some_and(|fd| rustix::io::read(fd, &mut byte).is_ok_and(|n| n > 0))
                {
                }
                s.reap();
            } else if data & PIPE != 0 {
                let (id, i) = ((data & !PIPE) >> 1, (data & 1) as usize);
                if let Some(j) = s.jobs.get_mut(&id) {
                    // What one read leaves behind is told of by no new event: a full read may have left bytes, a
                    // closed end its end of file. Taken out and put back in, a pipe still readable is listed again.
                    let flags = e.flags;
                    let closed = flags.intersects(epoll::EventFlags::HUP);
                    if j.read(i, &mut buf) == Some(RECORD_MAX) || closed {
                        s.disarm(id, i);
                    }
                    s.answer(id);
                }
            } else {
                s.message(data, &mut buf);
            }
        }
        s.waited(&mut buf);
        if held {
            s.retry(&mut buf);
        }
        s.delete_owed();
    }
    if durable {
        let _ = fault::io(At::KeeperSocket, Who::Execd, || {
            rustix::fs::unlinkat(&base, &name, rustix::fs::AtFlags::empty())
        });
    }
    Ok(())
}

/// A wait, as the poll takes it.
pub(crate) fn timespec(wait: Duration) -> rustix::event::Timespec {
    rustix::event::Timespec {
        tv_sec: wait.as_secs().try_into().unwrap_or(i64::MAX),
        tv_nsec: wait.subsec_nanos().into(),
    }
}

/// Fire `timer` at `at`, or never.
fn set_timer(timer: &OwnedFd, at: Option<Instant>) -> io::Result<()> {
    // A wait of nothing disarms a timer, so one already due is a nanosecond off.
    let wait = at.map_or(Duration::ZERO, |at| {
        at.saturating_duration_since(Instant::now())
            .max(Duration::from_nanos(1))
    });
    let zero = rustix::time::Timespec {
        tv_sec: 0,
        tv_nsec: 0,
    };
    let value = Itimerspec {
        it_interval: zero,
        it_value: rustix::time::Timespec {
            tv_sec: i64::try_from(wait.as_secs()).unwrap_or(i64::MAX),
            tv_nsec: wait.subsec_nanos().into(),
        },
    };
    timerfd_settime(timer, TimerfdTimerFlags::empty(), &value)?;
    Ok(())
}

// ---------------------------------------------------------------------------------------------
// execd's side.
// ---------------------------------------------------------------------------------------------

/// Who waits for an answer, and it: its byte, and for `C` where the output ended.
type Waiters = HashMap<(u8, String), Vec<oneshot::Sender<(u8, u64)>>>;

/// The keeper's answer to `C`: the verdict and where the output ended.
fn verdict_message(v: u8, end: u64, mark: &str) -> Vec<u8> {
    let mut msg = vec![b'C', v];
    msg.extend_from_slice(&end.to_le_bytes());
    msg.extend_from_slice(mark.as_bytes());
    msg
}

/// A message with the limit between its byte and its mark (`A`, `X`, `L`).
fn limited(op: u8, limit: u64, mark: &str) -> Vec<u8> {
    let mut msg = vec![op];
    msg.extend_from_slice(&limit.to_le_bytes());
    msg.extend_from_slice(mark.as_bytes());
    msg
}

/// Unix microseconds.
fn now_us() -> u64 {
    crate::stamp::now_ns() / 1_000
}

/// A message with two numbers between its byte and its mark (`X`, `E`).
fn numbers(op: u8, v: u8, a: i32, b: i32, mark: &str) -> Vec<u8> {
    let mut msg = vec![op, v];
    msg.extend_from_slice(&a.to_le_bytes());
    msg.extend_from_slice(&b.to_le_bytes());
    msg.extend_from_slice(mark.as_bytes());
    msg
}

/// The numbers and the mark of a [`numbers`] message.
fn read_numbers(msg: &[u8]) -> Option<(i32, i32, String)> {
    let (a, rest) = msg.get(2..)?.split_first_chunk::<4>()?;
    let (b, mark) = rest.split_first_chunk::<4>()?;
    Some((
        i32::from_le_bytes(*a),
        i32::from_le_bytes(*b),
        String::from_utf8_lossy(mark).into_owned(),
    ))
}

/// How the shell of a job the keeper started ended.
pub(crate) struct Ended {
    pub code: i32,
    pub signal: Option<i32>,
    /// The keeper had no child left when it collected the shell.
    pub alone: bool,
}

/// Why the keeper did not start a job.
pub(crate) enum Refused {
    /// Its output has nowhere to go.
    Output(io::Error),
    /// The spawn failed.
    Spawn(io::Error),
}

/// A job the keeper started.
pub(crate) struct Kept {
    pub pid: i32,
    /// Fails if the keeper ends first.
    pub exit: oneshot::Receiver<Ended>,
}

/// What the handle and its reader share.
struct Link {
    sock: AsyncFd<OwnedFd>,
    waiters: Mutex<Waiters>,
    /// Who waits for a start's answer.
    starting: Mutex<HashMap<String, oneshot::Sender<(u8, i32)>>>,
    /// Who waits for a shell to end.
    running: Mutex<HashMap<String, oneshot::Sender<Ended>>>,
    dead: AtomicBool,
}

/// A keeper that has started and said hello.
pub(crate) struct Launched {
    sock: OwnedFd,
    name: Arc<str>,
}

/// The one variable of execd's the keeper is started with: the jobs it starts mostly have it
/// (`crate::kept`).
fn keep_path(cmd: &mut Command) {
    if let Some(path) = std::env::var_os("PATH") {
        cmd.env("PATH", path);
    }
}

/// Start the keeper process: through a parent that exits at once and is waited for here, so the keeper is
/// nobody's child of this process. `at_start`: no command has run yet, so this process stops being the
/// subreaper meanwhile and whoever is above adopts it; later it comes back to the subreaper as an orphan.
///
/// It is born in execd's own cgroup, never the one the callers' work goes in (`cgroup_parent`): it is
/// execd's, a limit on that work must not throttle or kill it.
fn spawn_keeper(
    exe: &Path,
    base: OwnedFd,
    theirs: OwnedFd,
    durable: bool,
    at_start: bool,
) -> io::Result<()> {
    let mut cmd = Command::new(exe);
    cmd.arg(crate::runas::HELPER_FLAG)
        .arg(KEEP_PIPES)
        .args(durable.then_some(LEDGER))
        .arg(DETACH)
        .env_clear()
        .stdin(Stdio::from(theirs))
        .stdout(Stdio::from(File::from(base)))
        .stderr(Stdio::inherit());
    keep_path(&mut cmd);
    fault::forward(&mut cmd);
    let run = move || match fault::io(At::KeeperSpawn, Who::Execd, || cmd.spawn())?.wait() {
        // The reaper collected it first: it has ended, which is what was waited for.
        Err(e) if e.raw_os_error() == Some(Errno::CHILD.raw_os_error()) => Ok(()),
        r => r.map(drop),
    };
    if at_start {
        crate::proc::without_subreaping(run)
    } else {
        let mut run = run;
        run()
    }
}

/// The keeper this execd started, as it holds it. Dropping it closes the connection: the keeper then
/// ends once every job it holds has its verdict.
pub(crate) struct Keeper {
    /// The name of its socket in the spool base.
    pub name: Arc<str>,
    link: Arc<Link>,
    stop: CancellationToken,
}

impl Drop for Keeper {
    fn drop(&mut self) {
        self.stop.cancel();
    }
}

impl Keeper {
    /// Start one over the spool base open at `base`, and hear its `H`. Blocking for the start of one
    /// process (bounded by [`HELLO`]): off the runtime, but for the server's own start.
    ///
    /// `exe` is execd's own binary. `None`: this process cannot be re-exec'd (a host that embeds execd
    /// without [`crate::helper_main`]) and has no ledger, so no job could be adopted by a later one:
    /// the same loop runs on a thread here. `durable`: there is a ledger. `at_start`: no command has run
    /// yet (see [`spawn_keeper`]).
    pub fn launch(
        exe: Option<&Path>,
        base: &OwnedFd,
        durable: bool,
        at_start: bool,
    ) -> io::Result<Launched> {
        let (ours, theirs) = rustix::net::socketpair(
            AddressFamily::UNIX,
            SocketType::SEQPACKET,
            SocketFlags::CLOEXEC,
            None,
        )?;
        let base = base.try_clone()?;
        fault::point_blocking(At::KeeperStart, Who::Execd);
        match exe {
            Some(exe) => spawn_keeper(exe, base, theirs, durable, at_start)?,
            None => {
                fault::io(At::KeeperThread, Who::Execd, || {
                    std::thread::Builder::new()
                        .name("execd-keeper".into())
                        .stack_size(256 << 10)
                        .spawn(move || {
                            // No ledger (a ledger's keeper is a process): no job is started here.
                            if let Err(e) = serve(base, theirs, durable, None, Mode::empty(), None)
                            {
                                crate::log_warn!("the output keeper failed: {e}");
                            }
                        })
                })?;
            }
        }
        rustix::net::sockopt::set_socket_timeout(
            &ours,
            rustix::net::sockopt::Timeout::Recv,
            Some(HELLO),
        )?;
        let mut hello = [0u8; 256];
        let (n, _) = recv(ours.as_fd(), &mut hello)?.ok_or_else(|| {
            io::Error::other(
                "the output keeper ended before it answered (is `helper_main` called?)",
            )
        })?;
        if n < 3 || hello[0] != b'H' || hello[1] != KEEPER_VERSION {
            return Err(io::Error::other(
                "the output keeper's first message is not a hello",
            ));
        }
        rustix::fs::fcntl_setfl(&ours, OFlags::NONBLOCK)?;
        Ok(Launched {
            sock: ours,
            name: String::from_utf8_lossy(&hello[2..n]).into(),
        })
    }

    /// Hold a launched keeper; inside a runtime. `gone` is called once, with the keeper's name, if it
    /// ends while this execd holds it.
    pub fn attach(
        made: Launched,
        gone: impl FnOnce(&str) + Send + 'static,
    ) -> io::Result<Arc<Self>> {
        #[allow(deprecated)]
        let sock = AsyncFd::new(made.sock)?;
        let k = Arc::new(Self {
            name: made.name,
            link: Arc::new(Link {
                sock,
                waiters: Mutex::default(),
                starting: Mutex::default(),
                running: Mutex::default(),
                dead: AtomicBool::new(false),
            }),
            stop: CancellationToken::new(),
        });
        let (link, stop, name) = (k.link.clone(), k.stop.clone(), k.name.clone());
        tokio::spawn(async move {
            let read = async {
                let mut msg = [0u8; 256];
                while let Ok(Some(n)) = recv_async(&link.sock, &mut msg).await {
                    if n < 2 {
                        continue;
                    }
                    match msg[0] {
                        b'R' => {
                            crate::proc::orphan_reaped();
                            continue;
                        }
                        op @ (b'X' | b'E') => {
                            let Some((a, b, mark)) = read_numbers(&msg[..n]) else {
                                continue;
                            };
                            if op == b'X' {
                                let waiter = locked(&link.starting).remove(&mark);
                                let heard = waiter.is_some_and(|tx| tx.send((msg[1], a)).is_ok());
                                // Started, and the start was already refused: nobody else would end it.
                                if !heard && msg[1] == 1 {
                                    kill_late(a.cast_unsigned());
                                }
                            } else if let Some(tx) = locked(&link.running).remove(&mark) {
                                let _ = tx.send(Ended {
                                    code: a,
                                    signal: Some(b).filter(|&s| s > 0),
                                    alone: msg[1] == 1,
                                });
                            }
                            continue;
                        }
                        _ => {}
                    }
                    let (end, from) = match (msg[0], msg[2..n].first_chunk::<8>()) {
                        (b'C', Some(end)) => (u64::from_le_bytes(*end), 10),
                        (b'C', None) => continue,
                        _ => (0, 2),
                    };
                    let mark = String::from_utf8_lossy(&msg[from..n]).into_owned();
                    let waiting = locked(&link.waiters).remove(&(msg[0], mark));
                    for tx in waiting.into_iter().flatten() {
                        let _ = tx.send((msg[1], end));
                    }
                }
            };
            tokio::select! {
                () = stop.cancelled() => return,
                () = read => {}
            }
            link.dead.store(true, Ordering::SeqCst);
            locked(&link.waiters).clear();
            locked(&link.starting).clear();
            locked(&link.running).clear();
            crate::log_warn!("the output keeper ended; the jobs it held lose their output");
            gone(&name);
        });
        Ok(k)
    }

    pub fn dead(&self) -> bool {
        self.link.dead.load(Ordering::SeqCst)
    }

    async fn send(&self, msg: &[u8], fds: &[BorrowedFd<'_>]) -> io::Result<()> {
        loop {
            let mut ready = self.link.sock.writable().await?;
            match send(self.link.sock.get_ref().as_fd(), msg, fds) {
                Err(e) if e.kind() == io::ErrorKind::WouldBlock => ready.clear_ready(),
                r => return r,
            }
        }
    }

    /// Ask `op` of the job `mark`. `None`: the keeper is gone.
    pub async fn ask(&self, op: u8, mark: &str) -> Option<(u8, u64)> {
        let mut msg = vec![op];
        msg.extend_from_slice(mark.as_bytes());
        self.ask_with(op, mark, &msg, &[]).await
    }

    /// Keep `limit` bytes of the job `mark` from now on.
    pub async fn set_limit(&self, mark: &str, limit: u64) -> io::Result<()> {
        self.send(&limited(b'L', limit, mark), &[]).await
    }

    async fn ask_with(
        &self,
        op: u8,
        mark: &str,
        msg: &[u8],
        fds: &[BorrowedFd<'_>],
    ) -> Option<(u8, u64)> {
        let (tx, rx) = oneshot::channel();
        locked(&self.link.waiters)
            .entry((op, mark.to_string()))
            .or_default()
            .push(tx);
        // The reader clears the waiters after it says dead, so one added later sees it here.
        if self.dead() {
            return None;
        }
        self.send(msg, fds).await.ok()?;
        rx.await.ok()
    }

    /// Start the job `mark` as `spec` says, `limit` bytes of its output kept in a log of the spool
    /// directory `dir`, in the cgroup whose `cgroup.procs` is `procs`. A spawn's error is the one
    /// this process would have had.
    pub async fn start(
        &self,
        mark: &str,
        spec: &mut Spec,
        limit: u64,
        [dir, stdin]: [BorrowedFd<'_>; 2],
        procs: Option<BorrowedFd<'_>>,
    ) -> Result<Kept, Refused> {
        let gone = || io::Error::other("the output keeper ended");
        spec.by =
            crate::kept::now().saturating_add(u64::try_from(TAKEN.as_nanos()).unwrap_or(u64::MAX));
        let spec = spec.to_file().map_err(Refused::Spawn)?;
        let (tx, started) = oneshot::channel();
        let (done, exit) = oneshot::channel();
        locked(&self.link.starting).insert(mark.to_string(), tx);
        locked(&self.link.running).insert(mark.to_string(), done);
        if self.dead() {
            return Err(Refused::Output(gone()));
        }
        let msg = limited(b'X', limit, mark);
        let mut fds = vec![dir, spec.as_fd(), stdin];
        fds.extend(procs);
        // Bounded, so a keeper stuck on a disk holds no start; it starts nothing it reads of too late.
        let asked = async {
            self.send(&msg, &fds).await?;
            started.await.map_err(|_| gone())
        };
        let answer = tokio::time::timeout(TAKEN + SPAWNED, asked)
            .await
            .unwrap_or_else(|_| Err(io::Error::other("the output keeper did not answer")));
        if answer.is_err() {
            locked(&self.link.starting).remove(mark);
        }
        let refused = match answer {
            Ok((1, pid)) => return Ok(Kept { pid, exit }),
            Ok((0, errno)) if errno != 0 => Refused::Spawn(io::Error::from_raw_os_error(errno)),
            Ok((0, _)) => Refused::Spawn(io::Error::other(
                "the output keeper could not start the job",
            )),
            Ok(_) => Refused::Output(io::Error::other(
                "the output keeper could not take the job's pipes",
            )),
            Err(e) => Refused::Output(e),
        };
        locked(&self.link.running).remove(mark);
        Err(refused)
    }

    /// Give the job `mark` its two pipes, written to be its stdout and stderr, owned by `run_as`:
    /// the keeper copies them into a log of the spool directory `dir` that keeps `limit` bytes.
    pub async fn assign(
        &self,
        mark: &str,
        dir: &OwnedFd,
        limit: u64,
        run_as: Option<(u32, u32)>,
    ) -> io::Result<(OwnedFd, OwnedFd)> {
        let flags = rustix::pipe::PipeFlags::CLOEXEC;
        let (r_out, w_out) = rustix::pipe::pipe_with(flags)?;
        let (r_err, w_err) = rustix::pipe::pipe_with(flags)?;
        // `/dev/stderr` is opened through `/proc`, with the pipe's owner and mode: the command's.
        if let Some((uid, gid)) = run_as {
            for w in [&w_out, &w_err] {
                chown_pipe(w, uid, gid)?;
            }
        }
        let fds = [dir.as_fd(), r_out.as_fd(), r_err.as_fd()];
        let msg = limited(b'A', limit, mark);
        // Heard before the job is spawned: a job whose pipes nothing holds would die of `SIGPIPE`.
        match tokio::time::timeout(TAKEN, self.ask_with(b'A', mark, &msg, &fds)).await {
            Ok(Some((b'0', _))) => Ok((w_out, w_err)),
            Ok(_) => Err(io::Error::other(
                "the output keeper could not take the job's pipes",
            )),
            Err(_) => Err(io::Error::other("the output keeper did not answer")),
        }
    }
}

/// End the process group of a job that started after its start was refused.
fn kill_late(pid: u32) {
    let pid = i32::try_from(pid)
        .ok()
        .and_then(rustix::process::Pid::from_raw);
    if let Some(pid) = pid {
        // Already over is as good.
        let _ = rustix::process::kill_process_group(pid, rustix::process::Signal::KILL);
    }
}

/// `w`, a job's end of one of its pipes, becomes the job's user's.
fn chown_pipe(w: &OwnedFd, uid: u32, gid: u32) -> io::Result<()> {
    fault::io(At::KeeperChown, Who::Execd, || {
        rustix::fs::fchown(
            w,
            Some(rustix::fs::Uid::from_raw(uid)),
            Some(rustix::fs::Gid::from_raw(gid)),
        )
    })?;
    Ok(())
}

async fn recv_async(sock: &AsyncFd<OwnedFd>, buf: &mut [u8]) -> io::Result<Option<usize>> {
    loop {
        let mut ready = sock.readable().await?;
        match recv(sock.get_ref().as_fd(), buf) {
            Ok(r) => return Ok(r.map(|(n, _)| n)),
            Err(e) if e.kind() == io::ErrorKind::WouldBlock => ready.clear_ready(),
            Err(e) => return Err(e),
        }
    }
}

/// Leave a keeper's verdict in the spool `dir`, as a name, which needs no block of a full disk. One that
/// cannot be left is heard by the execd that asks, and by no later one, which then says lost, size unknown:
/// never the other way round.
pub(crate) fn leave_verdict(dir: BorrowedFd<'_>, lost: bool, end: u64, mark: &str) {
    let name = format!("{}.{end:016x}", if lost { LOST } else { DONE });
    let left = fault::io(At::KeeperVerdict, Who::Mark(mark), || {
        rustix::fs::openat(
            dir,
            name.as_str(),
            OFlags::WRONLY | OFlags::CREATE | OFlags::NOFOLLOW | OFlags::CLOEXEC,
            Mode::from_raw_mode(0o600),
        )
    });
    if let Err(e) = left
        && e != Errno::NOENT
    {
        say!("execd keeper: cannot record a job's verdict mark={mark}: {e}");
    }
}

/// A keeper's word on a job that is over: whether some of its output was not kept, and where it ended.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Verdict {
    Done(u64),
    Lost(u64),
}

/// The verdict a keeper left in the spool.
fn left(dir: &Path) -> Option<bool> {
    let said = verdict_left(dir).ok().flatten();
    said.map(|v| matches!(v, Verdict::Lost(_)))
}

/// The verdict a keeper left in `dir`. **A failure to look is not "no verdict"**, which says output was lost:
/// it is tried again for about a second, and then it is an error.
pub(crate) fn verdict_left(dir: &Path) -> io::Result<Option<Verdict>> {
    let look = || -> io::Result<Option<Verdict>> {
        let mut found = None;
        for entry in fault::io(At::VerdictRead, Who::Path(dir), || std::fs::read_dir(dir))? {
            let name = entry?.file_name();
            let Some((word, end)) = name.to_str().and_then(|n| n.split_once('.')) else {
                continue;
            };
            let Ok(end) = u64::from_str_radix(end, 16) else {
                continue;
            };
            match word {
                DONE => found = Some(Verdict::Done(end)),
                LOST => return Ok(Some(Verdict::Lost(end))),
                _ => {}
            }
        }
        Ok(found)
    };
    let mut wait = Duration::from_millis(20);
    loop {
        match look() {
            Ok(found) => return Ok(found),
            Err(e) if e.kind() == io::ErrorKind::NotFound => return Ok(None),
            Err(e) if wait < Duration::from_secs(1) => {
                say!("execd: cannot look for a job's verdict: {e}; retrying");
                std::thread::sleep(wait);
                wait *= 2;
            }
            Err(e) => {
                crate::log_error!("cannot look for a job's verdict dir={}: {e}", dir.display());
                return Err(e);
            }
        }
    }
}

/// What a keeper this execd did not start said, over its socket in `base`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Heard {
    Said(u8),
    /// No keeper is there for it: refused, or it closed.
    Gone,
    /// None in time: it may be there, so nothing is concluded.
    Silent,
}

/// Ask `op` of `mark`. `wait`: the longest to wait, `None` for as long as the keeper takes.
pub(crate) fn ask_foreign(
    base: &OwnedFd,
    name: &str,
    op: u8,
    mark: &str,
    wait: Option<Duration>,
) -> Heard {
    use rustix::net::sockopt::{Timeout, set_socket_timeout};
    let heard = || -> io::Result<Option<u8>> {
        if wait == Some(Duration::ZERO) {
            return Err(io::ErrorKind::WouldBlock.into());
        }
        let sock = seqpacket()?;
        // The send timeout bounds the connect too: a stopped keeper's backlog fills.
        set_socket_timeout(&sock, Timeout::Send, wait)?;
        set_socket_timeout(&sock, Timeout::Recv, wait)?;
        rustix::net::connect(&sock, &address(base.as_fd(), name)?)?;
        if !admitted(sock.as_fd()) {
            return Ok(None);
        }
        let mut msg = vec![op];
        msg.extend_from_slice(mark.as_bytes());
        send(sock.as_fd(), &msg, &[])?;
        let mut reply = [0u8; 256];
        let got = recv(sock.as_fd(), &mut reply)?;
        Ok(got.and_then(|(n, _)| (n >= 2 && reply[0] == op).then(|| reply[1])))
    };
    match heard() {
        Ok(Some(v)) => Heard::Said(v),
        Ok(None) => Heard::Gone,
        Err(e) if e.kind() == io::ErrorKind::WouldBlock => Heard::Silent,
        Err(_) => Heard::Gone,
    }
}

/// Tell a keeper this execd did not start to keep `limit` bytes of `mark`, and wait until it has read that.
/// `false`: it did not say so within `wait`.
pub(crate) fn tell_foreign(
    base: &OwnedFd,
    name: &str,
    mark: &str,
    limit: u64,
    wait: Duration,
) -> bool {
    use rustix::net::sockopt::{Timeout, set_socket_timeout};
    let told = || -> io::Result<bool> {
        let sock = seqpacket()?;
        set_socket_timeout(&sock, Timeout::Send, Some(wait))?;
        set_socket_timeout(&sock, Timeout::Recv, Some(wait))?;
        rustix::net::connect(&sock, &address(base.as_fd(), name)?)?;
        if !admitted(sock.as_fd()) {
            return Ok(false);
        }
        send(sock.as_fd(), &limited(b'L', limit, mark), &[])?;
        let mut ask = vec![b'S'];
        ask.extend_from_slice(mark.as_bytes());
        send(sock.as_fd(), &ask, &[])?;
        Ok(recv(sock.as_fd(), &mut [0u8; 256])?.is_some())
    };
    told().unwrap_or(false)
}

/// Whether the job lost output, from what its keeper said to `S` or `C`; `None`: nothing is known yet.
pub(crate) fn said_lost(heard: Heard, dir: &Path) -> Option<bool> {
    match heard {
        Heard::Silent => None,
        Heard::Said(b'.' | b'b') => Some(false),
        Heard::Said(v) => Some(lost(verdict(v), dir)),
        Heard::Gone => Some(lost(None, dir)),
    }
}

/// The job's processes are gone: everything it wrote is put into its files before this returns.
/// `true`: some of it is lost. Blocking, for as long as the keeper takes: `own` is asked through
/// [`Keeper::ask`] instead.
pub(crate) fn finish_blocking(base: &OwnedFd, dir: &Path, name: &str, mark: &str) -> bool {
    said_lost(ask_foreign(base, name, b'C', mark, None), dir).unwrap_or(true)
}

/// What execd makes of a keeper's answer to `C`, with what the spool holds.
pub(crate) fn lost(answer: Option<bool>, dir: &Path) -> bool {
    let left = if answer.is_none() { left(dir) } else { None };
    output_lost(answer, left)
}

/// A keeper's `C` answer: `None` when it does not know the job.
pub(crate) fn verdict(v: u8) -> Option<bool> {
    match v {
        b'0' => Some(false),
        b'1' => Some(true),
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    // Inside: whether a gather's wait is pending when the other pipe is written is a 200 us window no client
    // can hit on purpose.
    #[test]
    fn a_pipe_left_to_gather_is_read_before_its_sibling() {
        let now = Instant::now();
        let later = now + Duration::from_micros(100);
        for first in [0, 1] {
            let other = 1 - first;
            let mut wait = [None; 2];
            assert_eq!(order(wait, first), [first, other]);
            wait[other] = Some(now);
            assert_eq!(order(wait, first), [other, first]);
            wait[first] = Some(later);
            assert_eq!(order(wait, first), [other, first]);
            wait = [None; 2];
            wait[first] = Some(now);
            wait[other] = Some(later);
            assert_eq!(order(wait, first), [first, other]);
        }
    }
}
