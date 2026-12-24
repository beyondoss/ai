//! What the director listens to: execd's points, the commands' records, and callbacks. Each turns a
//! connection into a [`Msg`] for the one loop that orders everything.

use std::path::Path;
use std::sync::Arc;
use std::sync::atomic::{AtomicI64, Ordering};

use execd_sim::history::{Answer, Witness};
use serde_json::Value;
use tokio::io::{AsyncBufReadExt as _, AsyncReadExt as _, AsyncWriteExt as _, BufReader};
use tokio::net::{TcpListener, UnixListener};
use tokio::sync::{mpsc, oneshot};
use tokio::task::JoinSet;

use crate::job::Hello;

/// execd at a point, waiting for its word.
pub struct Arrival {
    pub point: String,
    /// `execd`, `mark`, `path` or `scope`.
    pub kind: String,
    pub who: String,
    pub len: usize,
    pub pid: u32,
    /// The step of the request whose work reached it, and the job whose work it is, where execd says.
    pub call: Option<u32>,
    pub job: Option<String>,
    pub word: oneshot::Sender<String>,
    /// Over when execd stops waiting: the task at the point was dropped, or the process died.
    pub gone: oneshot::Receiver<()>,
}

pub enum Msg {
    Arrived(Arrival),
    Job {
        run: String,
        mark: String,
        daemon: bool,
        /// Lines to the process. Dropping it closes the connection.
        control: mpsc::UnboundedSender<String>,
        conn: u64,
    },
    JobGone {
        run: String,
        conn: u64,
    },
    Record {
        what: Witness,
        ack: oneshot::Sender<()>,
    },
    Sent(u32),
    /// `None`: no answer, so the operation may or may not have happened.
    Done(u32, Option<Answer>),
    Called(String),
    Probed {
        what: String,
        took_ms: Option<u64>,
        /// The faults applied when it was asked.
        faults: usize,
    },
    Up {
        life: u32,
        pid: u32,
        addr: std::net::SocketAddrV4,
    },
    Exited(u32),
    /// A fault that takes time is over.
    Applied(u32),
}

pub type Tx = mpsc::UnboundedSender<Msg>;

/// The knobs: a value a test may set, not a moment a plan can act at.
const KNOBS: [&str; 4] = [
    "body.idle",
    "search.budget",
    "ledger.force_fold",
    "upload.chunk_steps",
];

/// The one log's segment in every run: small, so that a flooding command rolls and retires several.
const SEGMENT: u64 = 16 << 10;

/// `shadow`: where each fsync is to be recorded, in a plan that loses the power.
pub fn points(
    set: &mut JoinSet<()>,
    at: &Path,
    tx: Tx,
    shadow: Option<String>,
    clock: Arc<AtomicI64>,
) -> std::io::Result<()> {
    let listener = UnixListener::bind(at)?;
    set.spawn(async move {
        let mut connections = JoinSet::new();
        while let Ok((sock, _)) = listener.accept().await {
            let (tx, shadow, clock) = (tx.clone(), shadow.clone(), clock.clone());
            connections.spawn(async move {
                let (read, mut write) = sock.into_split();
                let mut read = BufReader::new(read);
                let mut line = String::new();
                if read.read_line(&mut line).await.is_err() {
                    return;
                }
                let Ok(said) = serde_json::from_str::<Value>(&line) else {
                    return;
                };
                let point = said["point"].as_str().unwrap_or_default().to_string();
                if point == "sync.shadow" {
                    let word = shadow.map_or_else(|| "go".to_string(), |s| format!("set {s}"));
                    let _ = write.write_all(format!("{word}\n").as_bytes()).await;
                    return;
                }
                if point == "wall.offset" {
                    let word = match clock.load(Ordering::Relaxed) {
                        0 => "go".to_string(),
                        ms => format!("set {ms}"),
                    };
                    let _ = write.write_all(format!("{word}\n").as_bytes()).await;
                    return;
                }
                if point == "log.segment" {
                    let _ = write.write_all(format!("set {SEGMENT}\n").as_bytes()).await;
                    return;
                }
                if KNOBS.contains(&point.as_str()) {
                    let _ = write.write_all(b"go\n").await;
                    return;
                }
                let (word, mut answer) = oneshot::channel::<String>();
                let (closed, gone) = oneshot::channel();
                let _ = tx.send(Msg::Arrived(Arrival {
                    point,
                    kind: said["kind"].as_str().unwrap_or_default().to_string(),
                    who: said["who"].as_str().unwrap_or_default().to_string(),
                    len: said["len"]
                        .as_u64()
                        .and_then(|n| usize::try_from(n).ok())
                        .unwrap_or(0),
                    pid: said["pid"]
                        .as_u64()
                        .and_then(|n| u32::try_from(n).ok())
                        .unwrap_or(0),
                    call: said["call"].as_str().and_then(|c| c.parse().ok()),
                    job: said["job"].as_str().map(str::to_string),
                    word,
                    gone,
                }));
                let mut rest = [0u8; 1];
                tokio::select! {
                    word = &mut answer => if let Ok(word) = word {
                        let _ = write.write_all(format!("{word}\n").as_bytes()).await;
                    },
                    _ = read.read(&mut rest) => {
                        let _ = closed.send(());
                    }
                }
            });
            while connections.try_join_next().is_some() {}
        }
    });
    Ok(())
}

pub fn jobs(set: &mut JoinSet<()>, at: &Path, tx: Tx) -> std::io::Result<()> {
    let listener = UnixListener::bind(at)?;
    set.spawn(async move {
        let mut connections = JoinSet::new();
        let mut conn = 0u64;
        while let Ok((sock, _)) = listener.accept().await {
            let tx = tx.clone();
            conn += 1;
            connections.spawn(async move {
                let (read, mut write) = sock.into_split();
                let mut read = BufReader::new(read);
                let mut line = String::new();
                if read.read_line(&mut line).await.is_err() {
                    return;
                }
                match serde_json::from_str::<Hello>(&line) {
                    Ok(Hello::Record(what)) => {
                        let (ack, done) = oneshot::channel();
                        let _ = tx.send(Msg::Record { what, ack });
                        if done.await.is_ok() {
                            let _ = write.write_all(b"ok\n").await;
                        }
                    }
                    Ok(Hello::Job {
                        run, mark, daemon, ..
                    }) => {
                        let (control, mut lines) = mpsc::unbounded_channel::<String>();
                        let _ = tx.send(Msg::Job {
                            run: run.clone(),
                            mark,
                            daemon,
                            control,
                            conn,
                        });
                        let mut rest = [0u8; 1];
                        loop {
                            tokio::select! {
                                Some(l) = lines.recv() => {
                                    let _ = write.write_all(format!("{l}\n").as_bytes()).await;
                                }
                                _ = read.read(&mut rest) => break,
                            }
                        }
                        let _ = tx.send(Msg::JobGone { run, conn });
                    }
                    Err(_) => {}
                }
            });
            while connections.try_join_next().is_some() {}
        }
    });
    Ok(())
}

/// Any POST is a callback: its path's last part is the run.
pub fn callbacks(set: &mut JoinSet<()>, listener: TcpListener, tx: Tx) {
    set.spawn(async move {
        let mut connections = JoinSet::new();
        while let Ok((sock, _)) = listener.accept().await {
            let tx = tx.clone();
            connections.spawn(async move {
                let mut sock = BufReader::new(sock);
                let mut first = String::new();
                if sock.read_line(&mut first).await.is_err() {
                    return;
                }
                let mut length = 0usize;
                loop {
                    let mut l = String::new();
                    if sock.read_line(&mut l).await.unwrap_or(0) == 0 || l == "\r\n" {
                        break;
                    }
                    if let Some(n) = l.to_ascii_lowercase().strip_prefix("content-length:") {
                        length = n.trim().parse().unwrap_or(0);
                    }
                }
                let mut body = vec![0u8; length.min(64 * 1024)];
                let _ = sock.read_exact(&mut body).await;
                let _ = sock
                    .get_mut()
                    .write_all(b"HTTP/1.1 204 No Content\r\nConnection: close\r\n\r\n")
                    .await;
                // Only the callback for an end counts, not the one that proves the target is reached.
                let ended =
                    serde_json::from_slice::<Value>(&body).is_ok_and(|b| b["type"] == "job_ended");
                let run = first.split(' ').nth(1).and_then(|p| p.rsplit('/').next());
                if let (true, Some(run)) = (ended, run) {
                    let _ = tx.send(Msg::Called(run.to_string()));
                }
            });
            while connections.try_join_next().is_some() {}
        }
    });
}
