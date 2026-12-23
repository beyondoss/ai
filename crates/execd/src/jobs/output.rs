//! A job's output and its one owner: the ring, the time index, the journal and the spool, behind a lock of
//! their own, apart from the job's cell.
//!
//! **Lock order: `map` then `cell`, and `output` then `cell`; a cell's lock is a leaf.** Nothing that holds a
//! cell (or the map) takes an output's lock, and no I/O happens under a cell's lock: the runtime thread takes
//! every cell's lock ([`super::Jobs::alive`], `list`), so a disk that stops answering under one would stop the
//! server. The output's lock is async: the runtime only ever *awaits* it, and a thread blocks on it
//! ([`try_thread`]). Whoever holds it is the only one that reads or changes the ring, and publishes the
//! ring's `base` and `end` to the cell before letting go, so under this lock the cell's numbers are the
//! ring's.
//!
//! **A removal and a batch in flight** (ai#810). A batch takes this lock before the kernel's `Push` and holds it
//! through the journal's write. A removal marks the cell under the cell's lock and then deletes the files under
//! this one ([`delete`]), so it either waits for the batch or the batch is refused (`Discard`).
//!
//! **A removal and an ended job's `fsync`** (`jobs::sync_output`). The sync holds [`Output::files`], not this
//! lock, so reads go on; a deletion lets go of the output, then takes the files before it unlinks.
//! Order: output, then files.

use std::sync::Arc;

use tokio::sync::{Mutex, OwnedMutexGuard};

use crate::fault::{self, At, Who};
use crate::proc;
use crate::reads;
use crate::ring::Ring;
use crate::tail::{Journal, Spool};
use crate::times::Times;

pub(crate) struct Output {
    pub ring: Ring,
    /// When each read of the output happened ([`Times`]); written with the ring.
    pub times: Times,
    /// The unfinished chunk, on disk beside the ring ([`Journal`]); `None` for a job with no spool.
    pub journal: Option<Journal>,
    /// Where the output goes while the job runs ([`Spool`]), until it is removed or dropped.
    pub spool: Option<Spool>,
    /// Bytes past the ring's end that could not be read from the spool: the output ends that much
    /// later, and a read of them is a gap.
    pub lost: u64,
    /// The spool's files: an ended job's `fsync` holds them, and a deletion takes them before it unlinks.
    pub files: Arc<Mutex<()>>,
}

pub(crate) type Shared = Arc<Mutex<Output>>;
pub(crate) type Guard = OwnedMutexGuard<Output>;
pub(crate) use crate::ring::Window;

impl Output {
    /// An output with no files: a job before its spool is made, or one with none.
    pub fn new(ring: Ring) -> Self {
        Self {
            ring,
            times: Times::memory(),
            journal: None,
            spool: None,
            lost: 0,
            files: Arc::default(),
        }
    }

    /// [`Ring::trim`], and the time index with it. Whether anything left.
    pub fn trim(&mut self) -> bool {
        let base = self.ring.base;
        self.ring.trim();
        let left = self.ring.base != base;
        if left {
            self.times.trim(self.ring.base);
        }
        left
    }

    /// Where the job's output ends: the ring's end, and past it what was lost.
    pub fn end(&self) -> u64 {
        self.ring.end().saturating_add(self.lost)
    }

    /// [`Ring::read`], with what was lost past the ring's end answered as a gap (no bytes, at the end), or, where
    /// the disk refused the first byte of it, why. Bytes read before a refusal are answered, and the read that goes
    /// on from them is told.
    fn window_checked(&self, offset: u64, max: usize) -> std::io::Result<Window> {
        if self.lost > 0 && offset >= self.ring.end() {
            return Ok((self.end(), Vec::new(), Vec::new()));
        }
        match self.ring.read_checked(offset, max) {
            ((_, data, _), Some(e)) if data.is_empty() => Err(e),
            (window, _) => Ok(window),
        }
    }

    pub fn shared(self) -> Shared {
        Arc::new(Mutex::new(self))
    }

    /// Drop what is held, in memory and as handles: what to delete is handed back.
    fn let_go(&mut self) -> Unlink {
        let chunks = self.ring.evict_all();
        self.times.drop_all();
        self.journal = None;
        Unlink {
            chunks,
            spool: self.spool.take(),
            files: self.files.clone(),
        }
    }

    /// The job ended and its output is all read: an ended job holds no descriptor.
    pub fn close(&mut self) {
        self.ring.close_pack();
        self.times.close();
        self.journal = None;
    }
}

/// A starting job's output, before it has a spool.
pub(crate) fn fresh(retain: usize, ctx: &crate::Ctx) -> Shared {
    Output::new(Ring::new(retain, ctx.spool.new_job(), ctx.ring_layout())).shared()
}

/// Run `f`, which may block on an output's lock, on a thread of its own. `None`: no thread could be made, and
/// `f` did **not** run. It must not run on the runtime as [`proc::off_runtime`]'s does: a released lock is handed
/// to its next waiter, and a reader on the runtime lets go only once the runtime runs it, so the runtime blocking
/// on that lock would never wake. The caller's way out awaits the lock and then works with it held.
/// `Some(None)`: `f` panicked.
pub(crate) async fn try_thread<T: Send + 'static>(
    f: impl FnOnce() -> T + Send + 'static,
) -> Option<Option<T>> {
    let (tx, rx) = tokio::sync::oneshot::channel();
    let f = crate::fault::context::carried_fn(f);
    fault::io(At::OutputThread, Who::Execd, || {
        std::thread::Builder::new()
            .name("execd-output".into())
            .stack_size(256 << 10)
            .spawn(move || {
                let _ = tx.send(f());
            })
    })
    .ok()?;
    Some(rx.await.ok())
}

/// [`delete`] each output, off the runtime; where no thread can be made, here, each lock awaited (a process at its
/// limit still removes its jobs). `false`: the deletion panicked.
pub(crate) async fn delete_all(outputs: Vec<Shared>) -> bool {
    let theirs = outputs.clone();
    match try_thread(move || theirs.iter().for_each(|out| delete(out))).await {
        Some(ran) => ran.is_some(),
        None => {
            for out in &outputs {
                let gone = out.lock().await.let_go();
                let _files = gone.files.clone().lock_owned().await;
                gone.unlink();
            }
            true
        }
    }
}

/// [`Ring::read`] for a caller on the runtime: inline when the window is in memory, else on a thread of its own,
/// which holds the lock while it reads. `None`: the read panicked.
pub(crate) async fn read_checked(
    out: Guard,
    offset: u64,
    max: usize,
) -> Option<(Guard, std::io::Result<Window>)> {
    if out.ring.in_memory(offset, max) || cfg!(feature = "mut_ring_read_inline") {
        let w = out.window_checked(offset, max);
        return Some((out, w));
    }
    if cfg!(feature = "mut_read_thread_per_piece") {
        return proc::off_runtime(move || {
            let w = out.window_checked(offset, max);
            Some((out, w))
        })
        .await;
    }
    if cfg!(feature = "mut_read_on_runtime_pool") {
        let read = move || {
            let w = out.window_checked(offset, max);
            (out, w)
        };
        return tokio::task::spawn_blocking(crate::fault::context::carried_fn(read))
            .await
            .ok();
    }
    let Some(place) = reads::place().await else {
        return Some((out, Err(no_reader())));
    };
    reads::run(place, move || {
        let w = out.window_checked(offset, max);
        Some((out, w))
    })
    .await
}

/// Every place for a read is taken: the read fails as one the disk refused does.
fn no_reader() -> std::io::Error {
    std::io::Error::other("no reader is free")
}

/// [`read_checked`] for a caller that may wait on its client before it looks at the answer: the lock is let go of by
/// whoever read, never handed back.
pub(crate) async fn window(out: Guard, offset: u64, max: usize) -> Option<std::io::Result<Window>> {
    if out.ring.in_memory(offset, max) || cfg!(feature = "mut_ring_read_inline") {
        return Some(out.window_checked(offset, max));
    }
    let Some(place) = reads::place().await else {
        return Some(Err(no_reader()));
    };
    reads::run(place, move || Some(out.window_checked(offset, max))).await
}

#[cfg(test)]
#[allow(clippy::expect_used)]
impl super::Job {
    /// What the tail does to an output, for a test's job: push, and publish.
    pub(crate) fn push(&mut self, data: &[u8], stderr: bool) {
        let mut o = self.output.try_lock().expect("unshared");
        o.ring.push(data, stderr);
        (self.out_base, self.out_end) = (o.ring.base, o.end());
    }

    pub(crate) fn window(&self, offset: u64, max: usize) -> Window {
        self.output
            .try_lock()
            .expect("unshared")
            .ring
            .read(offset, max)
    }
}

/// Delete what the output holds on disk: a removal, or the retention dropping it. The cell is already marked
/// (`removed`, or `tombstoned`), so a batch that takes the lock afterwards writes nothing. Blocking, for a thread
/// of its own ([`delete_all`]), and idempotent.
fn delete(out: &Mutex<Output>) {
    let gone = out.blocking_lock().let_go();
    let _files = gone.files.blocking_lock();
    gone.unlink();
}

/// What a deletion unlinks, once it holds the output's files.
struct Unlink {
    chunks: Vec<std::path::PathBuf>,
    spool: Option<Spool>,
    files: Arc<Mutex<()>>,
}

impl Unlink {
    fn unlink(&self) {
        if let Some(sp) = &self.spool {
            sp.remove();
        }
        for f in &self.chunks {
            let _ = fault::io(At::OutputRemove, Who::Path(f), || std::fs::remove_file(f));
        }
    }
}
