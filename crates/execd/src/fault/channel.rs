//! The wire to a director, in a debug build: one connection to its Unix socket for each arrival at a point.
//! execd writes one line, `{"point":..,"pid":..,"kind":..,"who":..,"len":..}`, and waits for one line back:
//! `go`, `fail <errno>`, `short <n>`, `torn <n>`, `die`, `panic` or `set <value>`. A director holds a point by not
//! answering. One that closes the connection, or is not there, lets the point go, so execd never hangs on a dead
//! test. A connection per arrival needs no thread, no lock and no state a child process would have to inherit.

use std::io::{BufRead as _, Write as _};
use std::os::unix::net::UnixStream;
use std::path::Path;

/// What a director said.
#[derive(Debug, PartialEq, Eq)]
pub(super) enum Reply {
    Go,
    Fail(i32),
    Short(usize),
    Torn(usize),
    Die,
    Panic,
    Set(String),
}

impl Reply {
    /// The bit of [`super::table::Row::words`] that allows this word.
    pub(super) fn word(&self) -> u8 {
        match self {
            Reply::Go => 0,
            Reply::Fail(_) => super::table::FAIL,
            Reply::Short(_) | Reply::Torn(_) => super::table::SHORT,
            Reply::Die => super::table::DIE,
            Reply::Panic => super::table::PANIC,
            Reply::Set(_) => super::table::SET,
        }
    }

    /// `None`: not a word of this protocol.
    pub(super) fn parse(line: &str) -> Option<Self> {
        let line = line.strip_suffix('\n').unwrap_or(line);
        let (word, rest) = line.split_once(' ').unwrap_or((line, ""));
        Some(match word {
            "go" => Reply::Go,
            "fail" => Reply::Fail(rest.parse().ok()?),
            "short" => Reply::Short(rest.parse().ok()?),
            "torn" => Reply::Torn(rest.parse().ok()?),
            "die" => Reply::Die,
            "panic" => Reply::Panic,
            "set" => Reply::Set(rest.to_string()),
            _ => return None,
        })
    }
}

/// A path through execd's own descriptors, as another process names it.
fn seen_from_outside(p: &Path) -> String {
    match p.strip_prefix("/proc/self") {
        Ok(rest) => format!("/proc/{}/{}", std::process::id(), rest.display()),
        Err(_) => p.to_string_lossy().into_owned(),
    }
}

/// The line that says a point was reached.
pub(super) fn arrival(point: &str, who: super::Who<'_>, len: Option<usize>) -> Vec<u8> {
    let (kind, who) = match who {
        super::Who::Execd => ("execd", String::new()),
        super::Who::Mark(m) => ("mark", m.to_string()),
        super::Who::Path(p) => ("path", seen_from_outside(p)),
        super::Who::Scope(s) => ("scope", s.to_string()),
    };
    let context = crate::fault::context::current();
    let mut line = serde_json::json!({
        "call": context.call,
        "job": context.job,
        "point": point,
        "pid": std::process::id(),
        "kind": kind,
        "who": who,
        "len": len,
    })
    .to_string()
    .into_bytes();
    line.push(b'\n');
    line
}

/// No director, or one that has gone: the point goes. Anything else is said, since a fault a test asked for would
/// be silently lost.
fn gone(e: &std::io::Error) {
    use std::io::ErrorKind as K;
    if !matches!(
        e.kind(),
        K::NotFound | K::ConnectionRefused | K::ConnectionReset | K::BrokenPipe
    ) {
        crate::log_warn!("cannot reach the director of the test points: {e}");
    }
}

#[allow(clippy::panic)] // a director that speaks nonsense fails the test loudly
fn read(line: &str) -> Reply {
    // Nothing: the director closed the connection.
    if line.is_empty() {
        return Reply::Go;
    }
    Reply::parse(line).unwrap_or_else(|| panic!("the director said {line:?}"))
}

/// Connect and say the line: neither waits for the director, so no task yields with its line unsent, where a
/// held thread could keep it from ever being sent while the director waits to read it.
fn tell(socket: &Path, arrival: &[u8]) -> std::io::Result<UnixStream> {
    let mut s = UnixStream::connect(socket)?;
    s.write_all(arrival)?;
    Ok(s)
}

pub(super) fn ask(socket: &Path, arrival: &[u8]) -> Reply {
    let said = || -> std::io::Result<String> {
        let mut line = String::new();
        std::io::BufReader::new(tell(socket, arrival)?).read_line(&mut line)?;
        Ok(line)
    };
    said().map_or_else(
        |e| {
            gone(&e);
            Reply::Go
        },
        |l| read(&l),
    )
}

pub(super) async fn ask_async(socket: &Path, arrival: &[u8]) -> Reply {
    use tokio::io::AsyncBufReadExt as _;
    let said = async {
        let s = tell(socket, arrival)?;
        s.set_nonblocking(true)?;
        let mut line = String::new();
        tokio::io::BufReader::new(tokio::net::UnixStream::from_std(s)?)
            .read_line(&mut line)
            .await?;
        std::io::Result::Ok(line)
    };
    match said.await {
        Ok(line) => read(&line),
        Err(e) => {
            gone(&e);
            Reply::Go
        }
    }
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]
mod tests {
    use std::io::{BufRead as _, BufReader, Write as _};
    use std::os::unix::net::UnixListener;

    use super::*;

    fn director() -> (tempfile::TempDir, std::path::PathBuf, UnixListener) {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("points");
        let listener = UnixListener::bind(&path).unwrap();
        (dir, path, listener)
    }

    fn arrived(l: &UnixListener) -> (UnixStream, serde_json::Value) {
        let (s, _) = l.accept().unwrap();
        let mut line = String::new();
        BufReader::new(&s).read_line(&mut line).unwrap();
        (s, serde_json::from_str(&line).unwrap())
    }

    #[test]
    fn a_point_says_who_reached_it_and_waits_for_the_word() {
        let (_dir, path, l) = director();
        let line = arrival("a.point", super::super::Who::Mark("m1"), Some(7));
        let asker = std::thread::spawn(move || ask(&path, &line));
        let (mut s, said) = arrived(&l);
        assert_eq!(
            (&said["point"], &said["kind"], &said["who"], &said["len"]),
            (&"a.point".into(), &"mark".into(), &"m1".into(), &7.into())
        );
        assert!(!asker.is_finished(), "held until the director answers");
        s.write_all(b"fail 28\n").unwrap();
        assert_eq!(asker.join().unwrap(), Reply::Fail(28));
    }

    #[test]
    fn a_director_that_goes_away_releases_what_it_held() {
        let (_dir, path, l) = director();
        let line = arrival("a.point", super::super::Who::Execd, None);
        let held = path.clone();
        let theirs = line.clone();
        let asker = std::thread::spawn(move || ask(&held, &theirs));
        let (s, _) = arrived(&l);
        drop(s);
        assert_eq!(asker.join().unwrap(), Reply::Go);
        drop(l);
        assert_eq!(ask(&path, &line), Reply::Go, "nobody listens");
    }

    #[tokio::test]
    async fn a_held_task_leaves_its_thread_to_others() {
        let (_dir, path, l) = director();
        let line = arrival("a.point", super::super::Who::Execd, None);
        let asker = tokio::spawn(async move { ask_async(&path, &line).await });
        // The only thread of this runtime runs the director's half while the task is held.
        let l = tokio::net::UnixListener::from_std({
            l.set_nonblocking(true).unwrap();
            l
        })
        .unwrap();
        let (s, _) = l.accept().await.unwrap();
        assert!(!asker.is_finished());
        s.writable().await.unwrap();
        assert_eq!(s.try_write(b"set a b\n").unwrap(), 8);
        assert_eq!(asker.await.unwrap(), Reply::Set("a b".into()));
    }

    #[test]
    fn every_word_is_read() {
        for (line, want) in [
            ("go\n", Reply::Go),
            ("short 3\n", Reply::Short(3)),
            ("torn 24\n", Reply::Torn(24)),
            ("die\n", Reply::Die),
            ("panic\n", Reply::Panic),
        ] {
            assert_eq!(Reply::parse(line), Some(want), "{line}");
        }
        assert_eq!(Reply::parse("later\n"), None);
    }
}
