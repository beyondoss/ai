//! The director of execd's test points (`src/fault.rs`), for one test: a thread on the socket execd is given. It
//! says what each point does when reached, and remembers every arrival, so a test waits for a thing to have
//! happened and never for a time.
//!
//! A point is `go` unless a rule says otherwise. A hold lasts until [`Points::release`], or until the director is
//! dropped. Rules may be changed while execd runs.

use std::collections::HashMap;
use std::io::{BufRead as _, BufReader, Write as _};
use std::os::unix::fs::PermissionsExt as _;
use std::os::unix::net::{UnixListener, UnixStream};
use std::path::PathBuf;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::Duration;

use execd::__points::{DIE, ENV, FAIL, PANIC, SET, SHORT, TABLE};
use tokio::sync::watch;

/// One arrival at a point.
#[derive(Clone, Debug)]
pub struct Arrival {
    pub point: String,
    pub pid: u32,
    /// The job's mark, the path or the scope.
    pub who: String,
    /// The mark of the job whose work is under way, where `who` does not say.
    pub job: Option<String>,
    /// The bytes a write was asked to write.
    pub len: usize,
}

type Act = Arc<dyn Fn(&Arrival) + Send + Sync>;

#[derive(Clone)]
enum Rule {
    Say(String),
    /// `go`, after this long: a slow disk.
    Slow(Duration),
    Hold,
    /// Half of a write lands.
    Half,
    /// `die` at the `n`th arrival from when the rule was set, `go` before it.
    DieAt(usize),
    /// The test does something from outside, then execd dies.
    ThenDie(Act),
}

#[derive(Default)]
struct State {
    rules: HashMap<String, Rule>,
    arrivals: Vec<Arrival>,
    held: HashMap<String, Vec<UnixStream>>,
    most_held: HashMap<String, usize>,
    closed: bool,
}

pub struct Points {
    _dir: tempfile::TempDir,
    socket: PathBuf,
    state: Arc<Mutex<State>>,
    /// Counts arrivals, to wake a waiter.
    seen: watch::Receiver<usize>,
}

fn locked(state: &Mutex<State>) -> MutexGuard<'_, State> {
    state.lock().unwrap_or_else(PoisonError::into_inner)
}

fn say(mut to: UnixStream, word: &str) {
    // A process that died meanwhile has nothing to hear.
    let _ = writeln!(to, "{word}");
}

fn arrival(from: &UnixStream) -> Option<Arrival> {
    let mut line = String::new();
    BufReader::new(from).read_line(&mut line).ok()?;
    let v: serde_json::Value = serde_json::from_str(&line).ok()?;
    Some(Arrival {
        point: v["point"].as_str()?.to_string(),
        pid: u32::try_from(v["pid"].as_u64()?).ok()?,
        who: v["who"].as_str()?.to_string(),
        job: v["job"].as_str().map(str::to_string),
        len: usize::try_from(v["len"].as_u64().unwrap_or(0)).ok()?,
    })
}

fn answer(state: &Mutex<State>, seen: &watch::Sender<usize>, to: UnixStream, a: Arrival) {
    let mut s = locked(state);
    s.arrivals.push(a.clone());
    let n = s.arrivals.len();
    match s.rules.get(&a.point).cloned() {
        None => say(to, "go"),
        Some(Rule::Say(word)) => say(to, &word),
        Some(Rule::Half) => say(to, &format!("short {}", a.len / 2)),
        Some(Rule::DieAt(1)) => say(to, "die"),
        Some(Rule::DieAt(left)) => {
            s.rules.insert(a.point.clone(), Rule::DieAt(left - 1));
            say(to, "go");
        }
        Some(Rule::Slow(by)) => {
            std::thread::spawn(move || {
                std::thread::sleep(by);
                say(to, "go");
            });
        }
        Some(Rule::Hold) => {
            let held = s.held.entry(a.point.clone()).or_default();
            held.push(to);
            let now = held.len();
            let most = s.most_held.entry(a.point.clone()).or_default();
            *most = (*most).max(now);
        }
        Some(Rule::ThenDie(act)) => {
            drop(s);
            act(&a);
            say(to, "die");
        }
    }
    // After the arrival is filed, so a waiter that wakes finds it held.
    let _ = seen.send(n);
}

impl Default for Points {
    fn default() -> Self {
        Self::new()
    }
}

impl Points {
    pub fn new() -> Self {
        let dir = tempfile::tempdir().unwrap();
        let socket = dir.path().join("points");
        // The file helper reaches it as the user it runs as.
        std::fs::set_permissions(dir.path(), std::fs::Permissions::from_mode(0o755)).unwrap();
        Self::listen(dir, socket)
    }

    /// The director at a socket this process was told about before it began: for a test that embeds execd in
    /// a process of its own, which reads [`ENV`] from the environment it was started with.
    pub fn at(socket: PathBuf) -> Self {
        Self::listen(tempfile::tempdir().unwrap(), socket)
    }

    fn listen(dir: tempfile::TempDir, socket: PathBuf) -> Self {
        let listener = UnixListener::bind(&socket).unwrap();
        std::fs::set_permissions(&socket, std::fs::Permissions::from_mode(0o777)).unwrap();
        let state = Arc::new(Mutex::new(State::default()));
        let (tx, seen) = watch::channel(0);
        let theirs = state.clone();
        std::thread::spawn(move || {
            for conn in listener.incoming() {
                let Ok(conn) = conn else { break };
                if locked(&theirs).closed {
                    break;
                }
                if let Some(a) = arrival(&conn) {
                    answer(&theirs, &tx, conn, a);
                }
            }
        });
        Self {
            _dir: dir,
            socket,
            state,
            seen,
        }
    }

    /// What to add to execd's environment.
    pub fn env(&self) -> (&'static str, &str) {
        (ENV, self.socket.to_str().unwrap())
    }

    fn rule(&self, point: &str, word: u8, rule: Rule) {
        let row = TABLE
            .iter()
            .find(|r| r.name == point)
            .unwrap_or_else(|| panic!("no point is named {point}"));
        assert!(
            word & !row.words == 0,
            "point {point} does not obey that word"
        );
        locked(&self.state).rules.insert(point.to_string(), rule);
    }

    fn word(&self, point: &str, bit: u8, word: String) {
        self.rule(point, bit, Rule::Say(word));
    }

    /// Every arrival from here fails with `errno`.
    pub fn fail(&self, point: &str, errno: i32) {
        self.word(point, FAIL, format!("fail {errno}"));
        // A disk that refuses a log's reads refuses the ones made on the runtime too, though they have a point of
        // their own: a director that holds `log.read` must not hold the runtime.
        if point == "log.read" {
            self.word("log.nowait", FAIL, format!("fail {errno}"));
        }
    }

    /// Every arrival from here kills the process.
    pub fn die(&self, point: &str) {
        self.word(point, DIE, "die".into());
    }

    /// The `n`th arrival from here kills the process.
    pub fn die_at(&self, point: &str, n: usize) {
        self.rule(point, DIE, Rule::DieAt(n));
    }

    pub fn panic(&self, point: &str) {
        self.word(point, PANIC, "panic".into());
    }

    /// `value` for a knob.
    pub fn set(&self, point: &str, value: impl std::fmt::Display) {
        self.word(point, SET, format!("set {value}"));
    }

    /// A write lands `n` bytes and the process dies.
    pub fn torn(&self, point: &str, n: usize) {
        self.word(point, SHORT | DIE, format!("torn {n}"));
    }

    /// A write lands half its bytes and fails.
    pub fn short_half(&self, point: &str) {
        self.rule(point, SHORT, Rule::Half);
    }

    /// Every arrival from here goes after `by`.
    pub fn slow(&self, point: &str, by: Duration) {
        self.rule(point, 0, Rule::Slow(by));
    }

    /// Every arrival from here waits for [`Self::release`].
    pub fn hold(&self, point: &str) {
        self.rule(point, 0, Rule::Hold);
    }

    /// At each arrival from here, `act`, and then the process dies.
    pub fn then_die(&self, point: &str, act: impl Fn(&Arrival) + Send + Sync + 'static) {
        self.rule(point, DIE, Rule::ThenDie(Arc::new(act)));
    }

    /// The point goes again, and whoever it holds stays held.
    pub fn pass_new(&self, point: &str) {
        locked(&self.state).rules.remove(point);
        if point == "log.read" {
            locked(&self.state).rules.remove("log.nowait");
        }
    }

    /// The point goes again, and whoever it holds is let go.
    pub fn release(&self, point: &str) {
        let held = {
            let mut s = locked(&self.state);
            s.rules.remove(point);
            s.held.remove(point).unwrap_or_default()
        };
        for to in held {
            say(to, "go");
        }
    }

    /// Those held at `point` go, and the next to arrive is held.
    pub fn step(&self, point: &str) {
        let held = locked(&self.state).held.remove(point).unwrap_or_default();
        for to in held {
            say(to, "go");
        }
    }

    /// Every rule gone, everything held let go.
    pub fn clear(&self) {
        let held: Vec<UnixStream> = {
            let mut s = locked(&self.state);
            s.rules.clear();
            s.held.drain().flat_map(|(_, h)| h).collect()
        };
        for to in held {
            say(to, "go");
        }
    }

    pub fn arrivals(&self, point: &str) -> Vec<Arrival> {
        let s = locked(&self.state);
        s.arrivals
            .iter()
            .filter(|a| a.point == point)
            .cloned()
            .collect()
    }

    pub fn count(&self, point: &str) -> usize {
        self.arrivals(point).len()
    }

    /// How many are held at `point` now, and the most there have been.
    pub fn held(&self, point: &str) -> usize {
        locked(&self.state).held.get(point).map_or(0, Vec::len)
    }

    pub fn most_held(&self, point: &str) -> usize {
        locked(&self.state)
            .most_held
            .get(point)
            .copied()
            .unwrap_or(0)
    }

    /// Wait until `ok` is true of what has arrived. The bound only says a test is stuck.
    pub async fn until(&self, what: &str, ok: impl Fn(&Self) -> bool) {
        let mut seen = self.seen.clone();
        let waited = tokio::time::timeout(Duration::from_secs(60), async {
            while !ok(self) {
                if seen.changed().await.is_err() {
                    break;
                }
            }
        })
        .await;
        assert!(waited.is_ok() && ok(self), "never: {what}");
    }

    /// Wait for an arrival at `point` by `who`.
    pub async fn reached_by(&self, point: &str, who: impl AsRef<std::path::Path>) {
        let who = who.as_ref().display().to_string();
        self.until(&format!("{who} at {point}"), |p| {
            p.arrivals(point).iter().any(|a| a.who == who)
        })
        .await;
    }

    /// Wait for the `n`th arrival at `point`.
    pub async fn reached(&self, point: &str, n: usize) {
        self.until(&format!("{n} at {point}"), |p| p.count(point) >= n)
            .await;
    }
}

impl Drop for Points {
    fn drop(&mut self) {
        {
            let mut s = locked(&self.state);
            s.closed = true;
            s.held.clear();
        }
        // Wakes the thread so it ends and closes the socket.
        let _ = UnixStream::connect(&self.socket);
    }
}

/// The process died at a point: as by `SIGKILL`, no destructor run.
pub fn assert_died(status: std::process::ExitStatus) {
    use std::os::unix::process::ExitStatusExt as _;
    assert_eq!(
        status.signal(),
        Some(9),
        "execd did not die at the point: {status}"
    );
}
