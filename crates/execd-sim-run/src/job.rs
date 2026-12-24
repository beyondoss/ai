//! The command a plan runs: one small program that records, to the director and before it does it, what
//! it writes, and does what [`Go`] tells it. Its records are independent of execd.

use std::io::{BufReader, Read as _, Write as _};
use std::os::unix::net::UnixStream;
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};

use execd_sim::history::Witness;
use nix::sys::signal::{SigSet, Signal};
use serde::{Deserialize, Serialize};

/// The environment variable that names a command's run.
pub const LABEL: &str = "SIM_LABEL";
/// The environment variable that names the simulation run a process belongs to.
pub const RUN: &str = "SIM_RUN";

/// What a job connecting to the director says.
#[derive(Debug, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Hello {
    /// The control connection: held until the process exits.
    Job {
        run: String,
        pid: u32,
        mark: String,
        daemon: bool,
    },
    /// One record, acknowledged before the job goes on.
    Record(Witness),
}

/// What the director tells a job when it starts.
#[derive(Clone, Copy, Debug, Default, Serialize, Deserialize)]
pub struct Go {
    pub input: bool,
    pub rewrites: bool,
    pub ignores_term: bool,
    pub forks: bool,
    pub floods: bool,
    pub overflows: bool,
}

/// The code of a command that finishes by itself: not 0, so that a lost status shows.
pub const CODE: i32 = 3;
/// What a flooding job writes: 24 blocks of 8 KiB.
const FLOOD_BLOCKS: usize = 24;
/// What a job that overflows writes, enough for four segments of its log: 128 blocks of 8 KiB.
const OVERFLOW_BLOCKS: usize = 128;

/// The next line. One reader for a connection: a second would lose what the first had buffered.
fn line(stream: &mut impl std::io::BufRead) -> Option<String> {
    let mut s = String::new();
    match stream.read_line(&mut s) {
        Ok(n) if n > 0 => Some(s),
        _ => None,
    }
}

fn send(stream: &mut UnixStream, hello: &Hello) -> std::io::Result<()> {
    let mut bytes = serde_json::to_vec(hello)?;
    bytes.push(b'\n');
    stream.write_all(&bytes)
}

struct Job {
    sock: PathBuf,
    run: String,
    tty: bool,
    /// Held over a record and its write, so that the two agree on order.
    out: Mutex<u32>,
    ending: AtomicBool,
}

impl Job {
    fn record(&self, what: Witness) {
        let done = (|| -> std::io::Result<()> {
            let mut s = UnixStream::connect(&self.sock)?;
            send(&mut s, &Hello::Record(what))?;
            line(&mut BufReader::new(&s));
            Ok(())
        })();
        if done.is_err() {
            // The director is gone: there is nobody to do anything for.
            std::process::exit(0);
        }
    }

    /// One numbered line of this run, recorded and then written. A terminal has one stream.
    fn say(&self, stderr: bool, pad: usize) {
        let stderr = stderr && !self.tty;
        let mut n = self.out.lock().unwrap_or_else(|e| e.into_inner());
        let mut data = String::new();
        for _ in 0..if pad > 0 { 8 } else { 1 } {
            *n += 1;
            let stream = if stderr { 'e' } else { 'o' };
            data.push_str(&format!(
                "{}:{stream}:{}:{}\n",
                self.run,
                *n,
                "x".repeat(pad)
            ));
        }
        self.record(Witness::Wrote {
            run: self.run.clone(),
            stderr,
            data: data.clone(),
        });
        // A reader that has gone is what a fault does, not this program's business.
        let _ = if stderr {
            std::io::stderr().write_all(data.as_bytes())
        } else {
            let mut out = std::io::stdout();
            out.write_all(data.as_bytes()).and_then(|()| out.flush())
        };
    }
}

fn read_input(job: &Job) {
    let mut buf = [0u8; 4096];
    let mut input = std::io::stdin().lock();
    loop {
        match input.read(&mut buf) {
            Ok(0) => {
                return job.record(Witness::InputEnded {
                    run: job.run.clone(),
                });
            }
            Ok(n) => job.record(Witness::Received {
                run: job.run.clone(),
                data: String::from_utf8_lossy(&buf[..n]).into_owned(),
            }),
            Err(e) if e.kind() == std::io::ErrorKind::Interrupted => {}
            Err(_) => return,
        }
    }
}

fn raw_terminal() {
    let stdin = rustix::stdio::stdin();
    if let Ok(mut t) = rustix::termios::tcgetattr(stdin) {
        t.make_raw();
        let _ = rustix::termios::tcsetattr(stdin, rustix::termios::OptionalActions::Now, &t);
    }
}

fn signals(job: &Arc<Job>, ignores_term: bool) -> std::io::Result<()> {
    let mut set = SigSet::empty();
    for s in [
        Signal::SIGTERM,
        Signal::SIGINT,
        Signal::SIGHUP,
        Signal::SIGUSR1,
    ] {
        set.add(s);
    }
    // Before any other thread, so that every one of them has it blocked.
    set.thread_block()?;
    let job = job.clone();
    std::thread::spawn(move || {
        while let Ok(signal) = set.wait() {
            let run = job.run.clone();
            if signal == Signal::SIGTERM {
                job.record(Witness::Signalled { run });
                if !ignores_term && !job.ending.load(Ordering::SeqCst) {
                    std::process::exit(128 + Signal::SIGTERM as i32);
                }
            } else {
                job.record(Witness::Caught {
                    run,
                    signal: signal.as_str().to_string(),
                });
            }
        }
    });
    Ok(())
}

/// `execd-sim job <socket> [--daemon]`.
pub fn main(sock: &Path, daemon: bool, spawn: bool) -> std::io::Result<i32> {
    let run = std::env::var(LABEL).unwrap_or_default();
    if spawn {
        // The middle of a double fork: start the daemon and go.
        let _ = rustix::process::setsid();
        Command::new(std::env::current_exe()?)
            .arg("job")
            .arg(sock)
            .arg("--daemon")
            .stdin(Stdio::null())
            .spawn()?;
        return Ok(0);
    }
    let mut control = UnixStream::connect(sock)?;
    send(
        &mut control,
        &Hello::Job {
            run: run.clone(),
            pid: std::process::id(),
            mark: std::env::var("EXECD_JOB_MARK").unwrap_or_default(),
            daemon,
        },
    )?;
    let mut control = BufReader::new(control);
    if daemon {
        // Lives until told to finish, or the director goes.
        line(&mut control);
        return Ok(0);
    }
    let Some(go) = line(&mut control).and_then(|l| serde_json::from_str::<Go>(&l).ok()) else {
        return Ok(0);
    };
    let tty = rustix::termios::isatty(rustix::stdio::stdin());
    if tty {
        raw_terminal();
    }
    let job = Arc::new(Job {
        sock: sock.to_path_buf(),
        run: run.clone(),
        tty,
        out: Mutex::new(0),
        ending: AtomicBool::new(false),
    });
    signals(&job, go.ignores_term)?;
    job.record(Witness::Ran {
        run: run.clone(),
        pid: std::process::id(),
    });
    if go.forks {
        Command::new(std::env::current_exe()?)
            .arg("job")
            .arg(sock)
            .arg("--spawn")
            .stdin(Stdio::null())
            .spawn()?
            .wait()?;
    }
    job.say(false, 0);
    job.say(true, 0);
    job.say(false, 0);
    if go.rewrites {
        if let Ok(mut f) = std::fs::OpenOptions::new()
            .write(true)
            .truncate(true)
            .open("/proc/self/fd/2")
        {
            let _ = f.flush();
        }
        job.say(true, 0);
    }
    if go.floods {
        for _ in 0..FLOOD_BLOCKS {
            job.say(false, 1000);
        }
    }
    if go.overflows {
        for _ in 0..OVERFLOW_BLOCKS {
            job.say(false, 1000);
        }
    }
    if go.input {
        let job = job.clone();
        std::thread::spawn(move || read_input(&job));
    }
    // "say" any number of times, then "finish"; or the end of the connection: the director is gone.
    loop {
        match line(&mut control) {
            None => return Ok(0),
            Some(l) if l.trim().trim_matches('"') == "say" => {
                job.say(false, 0);
                job.say(true, 0);
            }
            Some(_) => break,
        }
    }
    job.say(false, 0);
    job.say(true, 0);
    // From here it exits with its own status, whatever arrives: that is what the record says.
    job.ending.store(true, Ordering::SeqCst);
    job.record(Witness::Exited { run, code: CODE });
    std::process::exit(CODE);
}
