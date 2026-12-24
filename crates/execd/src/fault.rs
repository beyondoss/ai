//! Test points: the named places where a test's director may act, and the one wrapper every effect goes through.
//!
//! [`point`] sits between two steps and [`io`], [`write`] and the rest around an effect. Each says it was reached
//! and by whom, then obeys one word ([`channel`]). `table.rs` names them all. Only a build with `debug_assertions`
//! has any of this: in a release build (what ships) every function here is its effect and nothing else, and no
//! name is in the binary. A debug build reads `EXECD_POINTS`, the director's socket; without it a point costs one
//! relaxed atomic load.

#[cfg(debug_assertions)]
mod channel;
mod table;

use std::fs::File;
use std::future::Future;
use std::io;
use std::path::Path;
use std::process::Command;

pub(crate) use table::At;
pub use table::{DIE, FAIL, Form, PANIC, Row, SET, SHORT, TABLE};

/// The variable that names the director's socket.
pub const ENV: &str = "EXECD_POINTS";

/// Who reached a point: what a director can tell one arrival from another by.
#[derive(Clone, Copy)]
#[cfg_attr(not(debug_assertions), allow(dead_code))]
pub(crate) enum Who<'a> {
    /// execd itself.
    Execd,
    /// A job, by its mark.
    Mark(&'a str),
    /// A file or directory.
    Path(&'a Path),
    /// A scope.
    Scope(&'a str),
}

/// An error a director can inject, as the effect's own type.
pub(crate) trait Injected {
    fn injected(errno: i32) -> Self;
}

impl Injected for io::Error {
    fn injected(errno: i32) -> Self {
        io::Error::from_raw_os_error(errno)
    }
}

impl Injected for rustix::io::Errno {
    fn injected(errno: i32) -> Self {
        rustix::io::Errno::from_raw_os_error(errno)
    }
}

impl Injected for nix::errno::Errno {
    fn injected(errno: i32) -> Self {
        nix::errno::Errno::from_raw(errno)
    }
}

/// What a write is told to do.
#[cfg_attr(not(debug_assertions), allow(dead_code))]
enum Cut {
    Whole,
    /// Only this much is written; the caller is told so.
    Short(usize),
    /// This much is written and the process dies.
    Torn(usize),
}

#[cfg(debug_assertions)]
mod live {
    use std::path::PathBuf;
    use std::sync::OnceLock;
    use std::sync::atomic::{AtomicU8, Ordering};

    use super::channel::{self, Reply};
    use super::{At, Who};

    const UNREAD: u8 = 0;
    const OFF: u8 = 1;
    const ON: u8 = 2;
    static STATE: AtomicU8 = AtomicU8::new(UNREAD);
    static SOCKET: OnceLock<PathBuf> = OnceLock::new();

    /// The director's socket, if this process has one.
    pub(super) fn socket() -> Option<&'static PathBuf> {
        match STATE.load(Ordering::Relaxed) {
            OFF => None,
            ON => SOCKET.get(),
            _ => {
                let named = std::env::var_os(super::ENV);
                let found = named.map(|p| SOCKET.get_or_init(|| PathBuf::from(p)));
                // After the path is set, so a thread that reads `ON` finds it, or reads the variable itself.
                STATE.store(if found.is_some() { ON } else { OFF }, Ordering::Release);
                found
            }
        }
    }

    /// The word, if the row allows it. `die` and `panic` are obeyed here.
    #[allow(clippy::panic)] // the fault is the panic, and a word a row does not allow fails the test
    fn obey(at: At, reply: Reply) -> Reply {
        let row = &super::TABLE[at as usize];
        if reply.word() & !row.words != 0 {
            panic!("point {} does not obey {reply:?}", row.name);
        }
        match reply {
            Reply::Die => die(),
            Reply::Panic => panic!("injected panic at {}", row.name),
            r => r,
        }
    }

    /// The process exits as by `SIGKILL`: no destructor, no handler.
    pub(super) fn die() -> ! {
        let _ =
            rustix::process::kill_process(rustix::process::getpid(), rustix::process::Signal::KILL);
        std::process::abort()
    }

    pub(super) fn reach(at: At, who: Who<'_>, len: Option<usize>) -> Reply {
        let Some(socket) = socket() else {
            return Reply::Go;
        };
        let line = channel::arrival(super::TABLE[at as usize].name, who, len);
        obey(at, channel::ask(socket, &line))
    }

    pub(super) async fn reach_async(at: At, who: Who<'_>, len: Option<usize>) -> Reply {
        let Some(socket) = socket() else {
            return Reply::Go;
        };
        let line = channel::arrival(super::TABLE[at as usize].name, who, len);
        obey(at, channel::ask_async(socket, &line).await)
    }
}

/// Whose work is under way, for points whose `who` cannot say: the request (the director's header) and
/// the job. Carried to the tasks and threads that do a request's work. Nothing in a release build.
#[cfg(debug_assertions)]
pub(crate) mod context {
    use std::cell::RefCell;
    use std::future::Future;

    #[derive(Clone, Default)]
    pub(crate) struct Context {
        pub call: Option<String>,
        pub job: Option<String>,
    }

    tokio::task_local!(static TASK: Context);
    thread_local!(static THREAD: RefCell<Context> = RefCell::default());

    pub(crate) fn current() -> Context {
        TASK.try_with(Clone::clone)
            .unwrap_or_else(|_| THREAD.with(|c| c.borrow().clone()))
    }

    /// `f`, as the work of the request that names itself `call`.
    pub(crate) fn of_call<F: Future>(
        call: Option<String>,
        f: F,
    ) -> impl Future<Output = F::Output> {
        TASK.scope(Context { call, job: None }, f)
    }

    /// `f`, for a task of its own, doing the work of whoever spawns it.
    pub(crate) fn carried<F: Future>(f: F) -> impl Future<Output = F::Output> {
        TASK.scope(current(), f)
    }

    fn within<T>(to: Context, f: impl FnOnce() -> T) -> T {
        let was = THREAD.with(|c| c.replace(to));
        let out = f();
        THREAD.with(|c| c.replace(was));
        out
    }

    /// `f`, for a thread of its own, doing the work of whoever spawns it.
    pub(crate) fn carried_fn<T>(f: impl FnOnce() -> T) -> impl FnOnce() -> T {
        let at = current();
        move || within(at, f)
    }

    /// `f`, on this thread, for the job `mark` names.
    pub(crate) fn of_job<T>(mark: impl FnOnce() -> String, f: impl FnOnce() -> T) -> T {
        let mut to = current();
        to.job = Some(mark());
        within(to, f)
    }
}
#[cfg(not(debug_assertions))]
pub(crate) mod context {
    #[inline(always)]
    pub(crate) fn carried<F>(f: F) -> F {
        f
    }
    #[inline(always)]
    pub(crate) fn carried_fn<F>(f: F) -> F {
        f
    }
    #[inline(always)]
    pub(crate) fn of_job<T>(_: impl FnOnce() -> String, f: impl FnOnce() -> T) -> T {
        f()
    }
}

/// Between two steps of a task: held, the thread serves others, and the request can be dropped here.
#[cfg(debug_assertions)]
pub(crate) async fn point(at: At, who: Who<'_>) {
    live::reach_async(at, who, None).await;
}

/// A release build's: ready at once, and nothing of it is left in the task.
#[cfg(not(debug_assertions))]
#[inline(always)]
pub(crate) fn point(_: At, _: Who<'_>) -> std::future::Ready<()> {
    std::future::ready(())
}

/// Between two steps, holding the thread: on a blocking thread, or where the code never yields.
#[inline(always)]
pub(crate) fn point_blocking(at: At, who: Who<'_>) {
    #[cfg(debug_assertions)]
    live::reach(at, who, None);
    #[cfg(not(debug_assertions))]
    let _ = (at, who);
}

/// An effect: a failed one does not happen.
#[inline(always)]
pub(crate) fn io<T, E: Injected>(
    at: At,
    who: Who<'_>,
    effect: impl FnOnce() -> Result<T, E>,
) -> Result<T, E> {
    #[cfg(debug_assertions)]
    if let channel::Reply::Fail(errno) = live::reach(at, who, None) {
        return Err(E::injected(errno));
    }
    #[cfg(not(debug_assertions))]
    let _ = (at, who);
    effect()
}

#[cfg(debug_assertions)]
fn cut(reply: channel::Reply) -> Result<Cut, i32> {
    match reply {
        channel::Reply::Fail(errno) => Err(errno),
        channel::Reply::Short(n) => Ok(Cut::Short(n)),
        channel::Reply::Torn(n) => Ok(Cut::Torn(n)),
        _ => Ok(Cut::Whole),
    }
}

#[inline(always)]
fn asked(at: At, who: Who<'_>, len: usize) -> Result<Cut, i32> {
    #[cfg(debug_assertions)]
    return cut(live::reach(at, who, Some(len)));
    #[cfg(not(debug_assertions))]
    {
        let _ = (at, who, len);
        Ok(Cut::Whole)
    }
}

#[cfg(debug_assertions)]
async fn asked_async(at: At, who: Who<'_>, len: usize) -> Result<Cut, i32> {
    cut(live::reach_async(at, who, Some(len)).await)
}

/// Never reached in a release build, which never cuts a write.
fn die() -> ! {
    #[cfg(debug_assertions)]
    live::die();
    #[cfg(not(debug_assertions))]
    std::process::abort()
}

/// [`io`] for an effect a task makes: held, the thread serves others, and the request can be dropped here.
#[cfg(debug_assertions)]
pub(crate) async fn io_async<T, E: Injected, F>(
    at: At,
    who: Who<'_>,
    effect: impl FnOnce() -> F,
) -> Result<T, E>
where
    F: Future<Output = Result<T, E>>,
{
    if let channel::Reply::Fail(errno) = live::reach_async(at, who, None).await {
        return Err(E::injected(errno));
    }
    effect().await
}

/// A release build's: the effect's own future.
#[cfg(not(debug_assertions))]
#[inline(always)]
pub(crate) fn io_async<F: Future>(_: At, _: Who<'_>, effect: impl FnOnce() -> F) -> F {
    effect()
}

/// One `write`, which may take less than all of `buf`: a short one takes `n` bytes and says so.
#[inline(always)]
pub(crate) fn write<T, E: Injected>(
    at: At,
    who: Who<'_>,
    buf: &[u8],
    effect: impl FnOnce(&[u8]) -> Result<T, E>,
) -> Result<T, E> {
    match asked(at, who, buf.len()).map_err(E::injected)? {
        Cut::Whole => effect(buf),
        Cut::Short(n) => effect(&buf[..n.min(buf.len())]),
        Cut::Torn(n) => {
            let _ = effect(&buf[..n.min(buf.len())]);
            die()
        }
    }
}

/// A write of all of `buf`: a short one lands `n` bytes and fails with a full disk.
#[inline(always)]
pub(crate) fn write_all<E: Injected>(
    at: At,
    who: Who<'_>,
    buf: &[u8],
    effect: impl FnOnce(&[u8]) -> Result<(), E>,
) -> Result<(), E> {
    match asked(at, who, buf.len()).map_err(E::injected)? {
        Cut::Whole => effect(buf),
        Cut::Short(n) => {
            effect(&buf[..n.min(buf.len())])?;
            Err(E::injected(nix::libc::ENOSPC))
        }
        Cut::Torn(n) => {
            let _ = effect(&buf[..n.min(buf.len())]);
            die()
        }
    }
}

/// [`write`] for a task's write.
#[cfg(debug_assertions)]
pub(crate) async fn write_async<'b, T, F>(
    at: At,
    who: Who<'_>,
    buf: &'b [u8],
    effect: impl FnOnce(&'b [u8]) -> F,
) -> io::Result<T>
where
    F: Future<Output = io::Result<T>>,
{
    match asked_async(at, who, buf.len())
        .await
        .map_err(io::Error::from_raw_os_error)?
    {
        Cut::Whole => effect(buf).await,
        Cut::Short(n) => effect(&buf[..n.min(buf.len())]).await,
        Cut::Torn(n) => {
            let _ = effect(&buf[..n.min(buf.len())]).await;
            die()
        }
    }
}

/// [`write_all`] for a task's write.
#[cfg(debug_assertions)]
pub(crate) async fn write_all_async<'b, F>(
    at: At,
    who: Who<'_>,
    buf: &'b [u8],
    effect: impl FnOnce(&'b [u8]) -> F,
) -> io::Result<()>
where
    F: Future<Output = io::Result<()>>,
{
    match asked_async(at, who, buf.len())
        .await
        .map_err(io::Error::from_raw_os_error)?
    {
        Cut::Whole => effect(buf).await,
        Cut::Short(n) => {
            effect(&buf[..n.min(buf.len())]).await?;
            Err(io::Error::from_raw_os_error(nix::libc::ENOSPC))
        }
        Cut::Torn(n) => {
            let _ = effect(&buf[..n.min(buf.len())]).await;
            die()
        }
    }
}

/// A release build's: the effect's own future.
#[cfg(not(debug_assertions))]
#[inline(always)]
pub(crate) fn write_async<'b, T, F>(
    _: At,
    _: Who<'_>,
    buf: &'b [u8],
    effect: impl FnOnce(&'b [u8]) -> F,
) -> F
where
    F: Future<Output = io::Result<T>>,
{
    effect(buf)
}

#[cfg(not(debug_assertions))]
pub(crate) use write_async as write_all_async;

/// A test's value for a limit or a choice; `None` with no director, which is always so in a release build.
#[inline(always)]
pub(crate) fn knob(at: At, who: Who<'_>) -> Option<String> {
    #[cfg(debug_assertions)]
    return match live::reach(at, who, None) {
        channel::Reply::Set(v) => Some(v),
        _ => None,
    };
    #[cfg(not(debug_assertions))]
    {
        let _ = (at, who);
        None
    }
}

/// An `fsync` of `file`, whose success a director may record: see [`shadow`].
#[inline(always)]
pub(crate) fn sync(
    at: At,
    who: Who<'_>,
    file: &File,
    effect: impl FnOnce() -> io::Result<()>,
) -> io::Result<()> {
    io(at, who, effect)?;
    shadow(file);
    Ok(())
}

/// Hand the director's socket to a child of execd's own that starts with a cleared environment.
#[inline(always)]
pub(crate) fn forward(cmd: &mut Command) {
    #[cfg(debug_assertions)]
    if let Some(socket) = live::socket() {
        cmd.env(ENV, socket);
    }
    #[cfg(not(debug_assertions))]
    let _ = cmd;
}

/// Record what an `fsync` of `f` just made durable in the directory the director names (`sync.shadow`): a file's
/// bytes as `f-<key>`, a directory's entries as `d-<key>`, one `kind mode key name` line each. The key is the inode
/// and its birth time, so a reused inode number is not mistaken for the file that was synced. What no record names
/// was never durable. Best effort: a record that cannot be written reads as never synced.
#[inline(always)]
fn shadow(f: &File) {
    #[cfg(not(debug_assertions))]
    let _ = f;
    #[cfg(debug_assertions)]
    {
        use std::os::fd::AsRawFd as _;
        use std::os::unix::fs::PermissionsExt as _;
        use std::sync::atomic::{AtomicU64, Ordering};
        let Some(to) = knob(At::SyncShadow, Who::Execd).map(std::path::PathBuf::from) else {
            return;
        };
        let through = std::path::PathBuf::from(format!("/proc/self/fd/{}", f.as_raw_fd()));
        let Ok(meta) = f.metadata() else { return };
        let (name, bytes) = if meta.is_dir() {
            let mut lines = String::new();
            for e in std::fs::read_dir(&through).into_iter().flatten().flatten() {
                let Ok(m) = e.metadata() else { continue };
                let kind = match () {
                    () if m.is_dir() => "d",
                    () if m.is_file() => "f",
                    () => continue,
                };
                let mode = m.permissions().mode() & 0o7777;
                let name = e.file_name();
                lines.push_str(&format!(
                    "{kind} {mode} {} {}\n",
                    shadow_key(&m),
                    name.to_string_lossy()
                ));
            }
            (format!("d-{}", shadow_key(&meta)), lines.into_bytes())
        } else {
            let Ok(bytes) = std::fs::read(&through) else {
                return;
            };
            (format!("f-{}", shadow_key(&meta)), bytes)
        };
        static N: AtomicU64 = AtomicU64::new(0);
        let tmp = to.join(format!(
            "tmp-{}-{}",
            std::process::id(),
            N.fetch_add(1, Ordering::Relaxed)
        ));
        if std::fs::write(&tmp, bytes).is_ok() {
            let _ = std::fs::rename(&tmp, to.join(name));
        }
    }
}

#[cfg(debug_assertions)]
fn shadow_key(m: &std::fs::Metadata) -> String {
    use std::os::unix::fs::MetadataExt as _;
    let born = m
        .created()
        .ok()
        .and_then(|t| t.duration_since(std::time::UNIX_EPOCH).ok())
        .map_or(0, |d| d.as_nanos());
    format!("{}-{born}", m.ino())
}
