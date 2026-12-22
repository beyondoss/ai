//! A job's pipes: its stdout and stderr, which a **keeper** copies into the spool.
//!
//! A job must not hold its spool files: `> /dev/stderr` opens what fd 2 names afresh, and a file is
//! truncated by that. It holds two pipes, which nothing can truncate. Their read ends must outlive
//! execd (a write with no reader is `SIGPIPE`, and what is in a pipe dies with it), so they are held
//! by a keeper: execd's own binary re-exec'd (`--execd-run-as-helper keep-pipes`), one process for
//! all the jobs of an execd, started with the server. It appends what it reads to the job's `out` and
//! `err`, and everything from those files onwards (tail, ring, journal, recovery) is as it was.
//!
//! **Not execd's child.** A child that never exits would keep execd's "no child left" answer for a
//! job's end from ever being given (`proc::job_gone_owned`). So it is started before any command:
//! through a parent that exits at once, while execd is briefly not the subreaper. (One started again,
//! after the first died, is a child.)
//!
//! **With a ledger** the jobs outlive execd, so the keeper must be reachable and remembered: it
//! listens on a socket in the spool base, each job's spool names it (`keeper`), and a verdict is left
//! there (`eof`). Without one there is none of the three.
//!
//! **Protocol** (`SOCK_SEQPACKET`, one message a datagram). execd → keeper: `A<mark>` with five
//! descriptors (the spool directory, `out`, `err`, the two read ends), `S<mark>` (put what the pipes
//! hold now into the files and say so), `C<mark>` (the job's processes are gone: the same, then give
//! the verdict). Keeper → execd: `H<version><socket name>` once, `S.<mark>`, `C<v><mark>` with `v`
//! `0` (nothing lost), `1` (lost) or `?` (no such job). The first connection is a socketpair made at
//! the start; a restarted execd connects to the socket in the spool base (its peer must be execd's
//! uid) that the job's `keeper` file names.
//!
//! The keeper ends when no execd is connected and every job it holds has its verdict. Every decision
//! about a job is [`execd_jobs::keeper::pstep`]'s.

use std::collections::{BTreeMap, HashMap};
use std::ffi::OsString;
use std::fs::File;
use std::io::{self, IoSlice, IoSliceMut, Read as _, Write as _};
use std::mem::MaybeUninit;
use std::os::fd::{AsFd as _, AsRawFd as _, BorrowedFd, OwnedFd};
use std::path::Path;
use std::process::{Command, ExitCode, Stdio};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use execd_jobs::keeper::{P, PEv, keeps, output_lost, pstep};
use execd_jobs::{Expected, KEEPER_VERSION, Peer, PeerCred, admit_peer};
use rustix::event::epoll;
use rustix::fs::{Mode, OFlags};
use rustix::io::Errno;
use rustix::net::{
    AddressFamily, RecvAncillaryBuffer, RecvAncillaryMessage, RecvFlags, SendAncillaryBuffer,
    SendAncillaryMessage, SendFlags, SocketAddrUnix, SocketFlags, SocketType,
};
use tokio::io::unix::AsyncFd;
use tokio::sync::oneshot;
use tokio_util::sync::CancellationToken;

use crate::proc::locked;

/// The helper mode.
pub(crate) const KEEP_PIPES: &str = "keep-pipes";
/// In a job's spool: the name of the keeper's socket. A spool without it is a job whose stdout is
/// the file itself (a terminal, or a job an execd before the pipes started).
const NAME: &str = "keeper";
/// In a job's spool: the keeper's verdict, `0` or `1` (lost).
const EOF: &str = "eof";
/// Descriptors of an `A` message.
const FDS: usize = 5;
/// Bytes read from a pipe at once.
const CHUNK: usize = 64 * 1024;
/// How often a write a full disk refused is tried again.
const RETRY: Duration = Duration::from_millis(50);
/// How long a job that is over waits for the disk before what is held is given up, and said so.
const GIVE_UP: Duration = Duration::from_secs(5);
/// How long execd waits for a keeper's first message.
const HELLO: Duration = Duration::from_secs(10);
/// How long execd waits for a keeper it did not start to answer.
const ANSWER: Duration = Duration::from_secs(30);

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
    p: P,
    dir: OwnedFd,
    /// The verdict is left in the spool: a later execd may ask for it (there is a ledger).
    leaves: bool,
    /// The spool's `out` and `err`, until nothing more is kept.
    files: Option<[File; 2]>,
    pipes: [Option<OwnedFd>; 2],
    /// Whether the pipe is in the epoll set.
    armed: [bool; 2],
    /// Read and not yet written.
    held: [Vec<u8>; 2],
    /// Bytes still to read of what the pipes held when execd asked.
    owed: [u64; 2],
    /// Who waits for `S` (put what is there into the files).
    sync: Vec<u64>,
    /// Who waits for the verdict.
    cut: Vec<u64>,
    /// Since when a job that is over has been waiting for the disk.
    stuck: Option<Instant>,
}

impl Job {
    fn blocked(&self) -> bool {
        !self.held[0].is_empty() || !self.held[1].is_empty()
    }

    fn verdict(&mut self, lost: bool) {
        let body: &[u8] = if lost { b"1" } else { b"0" };
        // A verdict that cannot be left is heard by the execd that asks, and by no later one, which
        // then says lost: never the other way round (one byte: whole or absent).
        if self.leaves {
            let left = rustix::fs::openat(
                &self.dir,
                EOF,
                OFlags::WRONLY | OFlags::CREATE | OFlags::EXCL | OFlags::NOFOLLOW | OFlags::CLOEXEC,
                Mode::from_raw_mode(0o600),
            )
            .map_err(io::Error::from)
            .and_then(|fd| File::from(fd).write_all(body));
            if let Err(e) = left
                && e.kind() != io::ErrorKind::NotFound
            {
                eprintln!(
                    "execd keeper: cannot record a job's verdict mark={}: {e}",
                    self.mark
                );
            }
        }
        self.files = None;
        self.held = [Vec::new(), Vec::new()];
    }

    fn event(&mut self, ev: PEv) {
        if let Some(lost) = pstep(&mut self.p, ev).mark {
            self.verdict(lost);
        }
    }

    /// Write what is held; what the file refuses stays held.
    fn flush(&mut self, i: usize) -> io::Result<()> {
        let Some(files) = self.files.as_mut() else {
            self.held[i].clear();
            return Ok(());
        };
        let mut done = 0;
        let r = loop {
            if done == self.held[i].len() {
                break Ok(());
            }
            match files[i].write(&self.held[i][done..]) {
                Ok(0) => break Err(io::Error::from(io::ErrorKind::StorageFull)),
                Ok(n) => done += n,
                Err(e) if e.kind() == io::ErrorKind::Interrupted => {}
                Err(e) => break Err(e),
            }
        };
        self.held[i].drain(..done);
        r
    }

    /// Read at most `max` bytes of pipe `i` once and keep them. `false`: nothing to read now.
    fn pump(&mut self, i: usize, buf: &mut [u8], max: usize) -> bool {
        // What is held goes first: the order of a stream is the order of its writes.
        if !self.held[i].is_empty() {
            return false;
        }
        let Some(pipe) = self.pipes[i].as_ref() else {
            return false;
        };
        let want = buf.len().min(max);
        let n = match rustix::io::read(pipe, &mut buf[..want]) {
            Ok(n) => n,
            Err(Errno::INTR) => return true,
            Err(_) => return false,
        };
        if n == 0 {
            self.pipes[i] = None;
            self.armed[i] = false;
            self.owed[i] = 0;
            self.event(PEv::Eof { err: i == 1 });
            return false;
        }
        self.owed[i] = self.owed[i].saturating_sub(n as u64);
        if keeps(&self.p) {
            let Some(files) = self.files.as_mut() else {
                return true;
            };
            let mut done = 0;
            while done < n {
                match files[i].write(&buf[done..n]) {
                    Ok(w) if w > 0 => done += w,
                    Err(e) if e.kind() == io::ErrorKind::Interrupted => {}
                    r => {
                        let e = r.err().unwrap_or_else(|| io::ErrorKind::StorageFull.into());
                        eprintln!(
                            "execd keeper: cannot write a job's output; the job waits mark={}: {e}",
                            self.mark
                        );
                        self.held[i] = buf[done..n].to_vec();
                        self.event(PEv::Blocked);
                        return false;
                    }
                }
            }
        }
        true
    }

    /// Read what was owed when execd asked.
    fn settle(&mut self, buf: &mut [u8]) {
        for i in 0..2 {
            while self.owed[i] > 0 {
                let max = usize::try_from(self.owed[i]).unwrap_or(usize::MAX);
                if !self.pump(i, buf, max) {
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
            self.owed[i] = self.pipes[i]
                .as_ref()
                .map_or(0, |p| rustix::io::ioctl_fionread(p).unwrap_or(0));
        }
    }
}

struct Server {
    poll: OwnedFd,
    /// Whether there is a ledger: a listener, and verdicts left in the spools.
    durable: bool,
    conns: HashMap<u64, OwnedFd>,
    jobs: BTreeMap<u64, Job>,
    marks: HashMap<String, u64>,
    next: u64,
}

/// The epoll data of the listener; a connection's is its number, a pipe's `PIPE | job << 1 | stream`.
const LISTENER: u64 = 0;
const PIPE: u64 = 1 << 63;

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
    fn arm(&mut self, id: u64) {
        let Some(j) = self.jobs.get_mut(&id) else {
            return;
        };
        for i in 0..2 {
            let want = j.pipes[i].is_some() && j.held[i].is_empty();
            let Some(pipe) = j.pipes[i].as_ref() else {
                continue;
            };
            if want && !j.armed[i] {
                j.armed[i] = epoll::add(
                    &self.poll,
                    pipe,
                    epoll::EventData::new_u64(PIPE | id << 1 | i as u64),
                    epoll::EventFlags::IN,
                )
                .is_ok();
            } else if !want && j.armed[i] {
                let _ = epoll::delete(&self.poll, pipe);
                j.armed[i] = false;
            }
        }
    }

    /// Answer who can be answered, and drop a job nothing more is to be done with.
    fn answer(&mut self, id: u64) {
        let Some(j) = self.jobs.get_mut(&id) else {
            return;
        };
        let mut replies = Vec::new();
        if j.owed == [0, 0] && !j.blocked() {
            replies.extend(j.sync.drain(..).map(|c| (c, b'.', b'S')));
        }
        let mut told = false;
        if let Some(lost) = j.p.marked {
            let v = if lost { b'1' } else { b'0' };
            told = !j.cut.is_empty();
            replies.extend(j.cut.drain(..).map(|c| (c, v, b'C')));
        }
        let mark = j.mark.clone();
        // Told, and no process holds a pipe: nothing is left.
        let gone = told && j.pipes[0].is_none() && j.pipes[1].is_none();
        for (conn, v, op) in replies {
            self.reply(conn, op, v, &mark);
        }
        if gone {
            self.jobs.remove(&id);
            self.marks.remove(&mark);
        } else {
            self.arm(id);
        }
    }

    fn reply(&mut self, conn: u64, op: u8, v: u8, mark: &str) {
        let Some(c) = self.conns.get(&conn) else {
            return;
        };
        let mut msg = vec![op, v];
        msg.extend_from_slice(mark.as_bytes());
        if send(c.as_fd(), &msg, &[]).is_err() {
            self.drop_conn(conn);
        }
    }

    fn drop_conn(&mut self, conn: u64) {
        if let Some(c) = self.conns.remove(&conn) {
            let _ = epoll::delete(&self.poll, &c);
        }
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
        let Ok(mark) = std::str::from_utf8(&msg[1..n]) else {
            return;
        };
        match msg[0] {
            b'A' => {
                let Ok([dir, out, err, r_out, r_err]) = <[OwnedFd; FDS]>::try_from(fds) else {
                    eprintln!("execd keeper: a job's assignment lacks descriptors mark={mark}");
                    return;
                };
                for r in [&r_out, &r_err] {
                    let _ = rustix::fs::fcntl_setfl(r, OFlags::NONBLOCK);
                }
                self.next += 1;
                let id = self.next;
                self.jobs.insert(
                    id,
                    Job {
                        mark: mark.to_string(),
                        p: P {
                            eof_out: false,
                            eof_err: false,
                            cut: false,
                            copied: false,
                            blocked: false,
                            marked: None,
                        },
                        dir,
                        leaves: self.durable,
                        files: Some([File::from(out), File::from(err)]),
                        pipes: [Some(r_out), Some(r_err)],
                        armed: [false; 2],
                        held: [Vec::new(), Vec::new()],
                        owed: [0; 2],
                        sync: Vec::new(),
                        cut: Vec::new(),
                        stuck: None,
                    },
                );
                self.marks.insert(mark.to_string(), id);
                self.arm(id);
            }
            op @ (b'S' | b'C') => {
                let Some(&id) = self.marks.get(mark) else {
                    self.reply(conn, op, b'?', mark);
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

    /// The writes a full disk refused, again.
    fn retry(&mut self, buf: &mut [u8]) {
        let ids: Vec<u64> = self
            .jobs
            .iter()
            .filter(|(_, j)| j.blocked())
            .map(|(&id, _)| id)
            .collect();
        for id in ids {
            let Some(j) = self.jobs.get_mut(&id) else {
                continue;
            };
            let taken = [j.flush(0).is_ok(), j.flush(1).is_ok()] == [true, true];
            if taken {
                j.stuck = None;
                j.event(PEv::Unblocked);
                j.settle(buf);
            } else if j.p.cut && j.stuck.get_or_insert_with(Instant::now).elapsed() >= GIVE_UP {
                eprintln!(
                    "execd keeper: a job's last output is lost, the disk takes nothing mark={}",
                    j.mark
                );
                j.event(PEv::GiveUp);
                j.owed = [0; 2];
            }
            self.answer(id);
        }
    }

    /// Nobody is connected and every job has its verdict: nothing waits on this process.
    fn over(&self) -> bool {
        self.conns.is_empty() && self.jobs.values().all(|j| j.p.marked.is_some())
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
        cmd.spawn().map(drop)
    } else {
        keeper(has(LEDGER))
    };
    match done {
        Ok(()) => ExitCode::SUCCESS,
        Err(e) => {
            eprintln!("execd keeper: {e}");
            ExitCode::from(125)
        }
    }
}

/// The keeper as a process of its own: detach from what execd handed it, then serve.
fn keeper(durable: bool) -> io::Result<()> {
    rustix::process::umask(Mode::from_raw_mode(0o077));
    let base = rustix::io::fcntl_dupfd_cloexec(rustix::stdio::stdout(), 3)?;
    let first = rustix::io::fcntl_dupfd_cloexec(rustix::stdio::stdin(), 3)?;
    let null = rustix::fs::open("/dev/null", OFlags::RDWR | OFlags::CLOEXEC, Mode::empty())?;
    rustix::stdio::dup2_stdin(&null)?;
    rustix::stdio::dup2_stdout(&null)?;
    // Nothing of execd's working directory is held.
    rustix::process::chdir("/")?;
    serve(base, first, durable)
}

/// The keeper's loop over the spool base `base` and the connection `first` to the execd that started
/// it, until [`Server::over`].
fn serve(base: OwnedFd, first: OwnedFd, durable: bool) -> io::Result<()> {
    let name = format!("keeper-{}.sock", std::process::id());
    let listener = seqpacket()?;
    if durable {
        let _ = rustix::fs::unlinkat(&base, &name, rustix::fs::AtFlags::empty());
        rustix::net::bind(&listener, &address(base.as_fd(), &name)?)?;
        rustix::net::listen(&listener, 8)?;
    }

    let mut s = Server {
        poll: epoll::create(epoll::CreateFlags::CLOEXEC)?,
        durable,
        conns: HashMap::new(),
        jobs: BTreeMap::new(),
        marks: HashMap::new(),
        next: LISTENER,
    };
    if durable {
        s.watch(listener.as_fd(), LISTENER)?;
    }
    let mut hello = vec![b'H', KEEPER_VERSION];
    hello.extend_from_slice(name.as_bytes());
    send(first.as_fd(), &hello, &[])?;
    s.next += 1;
    s.watch(first.as_fd(), s.next)?;
    s.conns.insert(s.next, first);

    let mut buf = vec![0u8; CHUNK];
    let mut events: Vec<epoll::Event> = Vec::with_capacity(64);
    let retry = rustix::event::Timespec {
        tv_sec: 0,
        tv_nsec: RETRY.subsec_nanos().into(),
    };
    while !s.over() {
        let held = s.jobs.values().any(Job::blocked);
        events.clear();
        match epoll::wait(
            &s.poll,
            rustix::buffer::spare_capacity(&mut events),
            held.then_some(&retry),
        ) {
            Ok(_) | Err(Errno::INTR) => {}
            Err(e) => return Err(e.into()),
        }
        for e in &events {
            let data = e.data.u64();
            if data == LISTENER {
                if let Ok(c) = rustix::net::accept_with(&listener, SocketFlags::CLOEXEC)
                    && admitted(c.as_fd())
                {
                    s.next += 1;
                    if s.watch(c.as_fd(), s.next).is_ok() {
                        s.conns.insert(s.next, c);
                    }
                }
            } else if data & PIPE != 0 {
                let (id, i) = ((data & !PIPE) >> 1, (data & 1) as usize);
                if let Some(j) = s.jobs.get_mut(&id) {
                    j.pump(i, &mut buf, CHUNK);
                    s.answer(id);
                }
            } else {
                s.message(data, &mut buf);
            }
        }
        if held {
            s.retry(&mut buf);
        }
    }
    if durable {
        let _ = rustix::fs::unlinkat(&base, &name, rustix::fs::AtFlags::empty());
    }
    Ok(())
}

// ---------------------------------------------------------------------------------------------
// execd's side.
// ---------------------------------------------------------------------------------------------

type Waiters = HashMap<(u8, String), Vec<oneshot::Sender<u8>>>;

/// What the handle and its reader share.
struct Link {
    sock: AsyncFd<OwnedFd>,
    waiters: Mutex<Waiters>,
    dead: AtomicBool,
}

/// Start the keeper process. Detached, it is started through a parent that exits at once, waited for
/// here while this process is not the subreaper, so it is reaped by whoever is above.
fn spawn_keeper(
    exe: &Path,
    base: OwnedFd,
    theirs: OwnedFd,
    durable: bool,
    detach: bool,
) -> io::Result<()> {
    let mut cmd = Command::new(exe);
    cmd.arg(crate::runas::HELPER_FLAG)
        .arg(KEEP_PIPES)
        .args(durable.then_some(LEDGER))
        .args(detach.then_some(DETACH))
        .env_clear()
        .stdin(Stdio::from(theirs))
        .stdout(Stdio::from(File::from(base)))
        .stderr(Stdio::inherit());
    if detach {
        return crate::proc::without_subreaping(|| cmd.status().map(drop));
    }
    let mut child = crate::proc::spawn(&mut cmd)?;
    // Collected whenever it ends.
    tokio::spawn(async move {
        let st = child.wait().await;
        crate::log_debug!("the output keeper ended: {st:?}");
    });
    Ok(())
}

/// The keeper this execd started, as it holds it. Dropping it closes the connection: the keeper then
/// ends once every job it holds has its verdict.
pub(crate) struct Keeper {
    /// The name of its socket in the spool base.
    pub name: Arc<str>,
    durable: bool,
    link: Arc<Link>,
    stop: CancellationToken,
}

impl Drop for Keeper {
    fn drop(&mut self) {
        self.stop.cancel();
    }
}

impl Keeper {
    /// Start one over the spool base open at `base`, and hear its `H`. `gone` is called once, with
    /// the keeper's name, if it ends while this execd holds it. Blocking for the start of one process;
    /// must be called inside a runtime.
    ///
    /// `exe` is execd's own binary. `None`: this process cannot be re-exec'd (a host that embeds execd
    /// without [`crate::helper_main`]) and has no ledger, so no job could be adopted by a later one:
    /// the same loop runs on a thread here. `durable`: there is a ledger. `detach`: no command has run
    /// yet, so the keeper is started as nobody's child of this process (see the module).
    pub fn start(
        exe: Option<&Path>,
        base: &OwnedFd,
        durable: bool,
        detach: bool,
        gone: impl FnOnce(&str) + Send + 'static,
    ) -> io::Result<Arc<Self>> {
        let (ours, theirs) = rustix::net::socketpair(
            AddressFamily::UNIX,
            SocketType::SEQPACKET,
            SocketFlags::CLOEXEC,
            None,
        )?;
        let base = base.try_clone()?;
        match exe {
            Some(exe) => spawn_keeper(exe, base, theirs, durable, detach)?,
            None => {
                std::thread::Builder::new()
                    .name("execd-keeper".into())
                    .stack_size(256 << 10)
                    .spawn(move || {
                        if let Err(e) = serve(base, theirs, durable) {
                            crate::log_warn!("the output keeper failed: {e}");
                        }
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
        #[allow(deprecated)]
        let sock = AsyncFd::new(ours)?;
        let name: Arc<str> = String::from_utf8_lossy(&hello[2..n]).into();
        let k = Arc::new(Self {
            name,
            durable,
            link: Arc::new(Link {
                sock,
                waiters: Mutex::default(),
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
                    let mark = String::from_utf8_lossy(&msg[2..n]).into_owned();
                    let waiting = locked(&link.waiters).remove(&(msg[0], mark));
                    for tx in waiting.into_iter().flatten() {
                        let _ = tx.send(msg[1]);
                    }
                }
            };
            tokio::select! {
                () = stop.cancelled() => return,
                () = read => {}
            }
            link.dead.store(true, Ordering::SeqCst);
            locked(&link.waiters).clear();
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
    pub async fn ask(&self, op: u8, mark: &str) -> Option<u8> {
        let (tx, rx) = oneshot::channel();
        locked(&self.link.waiters)
            .entry((op, mark.to_string()))
            .or_default()
            .push(tx);
        // The reader clears the waiters after it says dead, so one added later sees it here.
        if self.dead() {
            return None;
        }
        let mut msg = vec![op];
        msg.extend_from_slice(mark.as_bytes());
        self.send(&msg, &[]).await.ok()?;
        rx.await.ok()
    }

    /// Give the job `mark` its two pipes, written to be its stdout and stderr, owned by `run_as`:
    /// the keeper copies them into `out` and `err` of the spool directory `dir`.
    pub async fn assign(
        &self,
        mark: &str,
        dir: &OwnedFd,
        out: &File,
        err: &File,
        run_as: Option<(u32, u32)>,
    ) -> io::Result<(OwnedFd, OwnedFd)> {
        let flags = rustix::pipe::PipeFlags::CLOEXEC;
        let (r_out, w_out) = rustix::pipe::pipe_with(flags)?;
        let (r_err, w_err) = rustix::pipe::pipe_with(flags)?;
        // `/dev/stderr` is opened through `/proc`, with the pipe's owner and mode: the command's.
        if let Some((uid, gid)) = run_as {
            for w in [&w_out, &w_err] {
                rustix::fs::fchown(
                    w,
                    Some(rustix::fs::Uid::from_raw(uid)),
                    Some(rustix::fs::Gid::from_raw(gid)),
                )?;
            }
        }
        // A later execd finds the keeper by this; with no ledger there is none.
        if self.durable {
            rustix::fs::openat(
                dir,
                NAME,
                OFlags::WRONLY | OFlags::CREATE | OFlags::EXCL | OFlags::NOFOLLOW | OFlags::CLOEXEC,
                Mode::from_raw_mode(0o600),
            )
            .map_err(io::Error::from)
            .and_then(|fd| File::from(fd).write_all(self.name.as_bytes()))?;
        }
        let mut msg = vec![b'A'];
        msg.extend_from_slice(mark.as_bytes());
        self.send(
            &msg,
            &[
                dir.as_fd(),
                out.as_fd(),
                err.as_fd(),
                r_out.as_fd(),
                r_err.as_fd(),
            ],
        )
        .await?;
        Ok((w_out, w_err))
    }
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

/// The name of the keeper the job whose spool is at `dir` was given, if it was given one.
pub(crate) fn keeper_of_spool(dir: &Path) -> Option<Arc<str>> {
    let name = std::fs::read_to_string(dir.join(NAME)).ok()?;
    (!name.is_empty() && !name.contains('/')).then(|| name.into())
}

/// The verdict a keeper left in the spool.
fn left(dir: &Path) -> Option<bool> {
    let mut b = [0u8; 1];
    File::open(dir.join(EOF)).ok()?.read_exact(&mut b).ok()?;
    Some(b[0] != b'0')
}

/// Ask a keeper this execd did not start, over its socket in `base`: `None` if it does not answer.
fn ask_foreign(base: &OwnedFd, name: &str, op: u8, mark: &str) -> Option<u8> {
    let sock = seqpacket().ok()?;
    rustix::net::connect(&sock, &address(base.as_fd(), name).ok()?).ok()?;
    if !admitted(sock.as_fd()) {
        return None;
    }
    rustix::net::sockopt::set_socket_timeout(
        &sock,
        rustix::net::sockopt::Timeout::Recv,
        Some(ANSWER),
    )
    .ok()?;
    let mut msg = vec![op];
    msg.extend_from_slice(mark.as_bytes());
    send(sock.as_fd(), &msg, &[]).ok()?;
    let mut reply = [0u8; 256];
    let (n, _) = recv(sock.as_fd(), &mut reply).ok()??;
    (n >= 2 && reply[0] == op).then(|| reply[1])
}

/// The job's processes are gone: everything it wrote is put into its files before this returns.
/// `true`: some of it is lost. Blocking: `own` is asked through [`Keeper::ask`] instead.
pub(crate) fn finish_blocking(base: &OwnedFd, dir: &Path, name: &str, mark: &str) -> bool {
    let answer = ask_foreign(base, name, b'C', mark).and_then(verdict);
    lost(answer, dir)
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

/// Put what a foreign keeper's pipes of `mark` hold now into its files. `false`: it does not answer
/// for that job.
pub(crate) fn sync_blocking(base: &OwnedFd, name: &str, mark: &str) -> bool {
    ask_foreign(base, name, b'S', mark) == Some(b'.')
}
