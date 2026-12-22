//! A job's output and its one owner: the ring, the time index, the journal and the spool, behind a lock of
//! their own, apart from the job's cell.
//!
//! **Lock order: `map` then `cell`, and `output` then `cell`; a cell's lock is a leaf.** Nothing that holds a
//! cell (or the map) takes an output's lock, and no I/O happens under a cell's lock: the runtime thread takes
//! every cell's lock ([`super::Jobs::alive`], `list`), so a disk that stops answering under one would stop the
//! server. The output's lock is async: the runtime only ever *awaits* it, and a thread blocks on it
//! ([`lock_blocking`]). Whoever holds it is the only one that reads or changes the ring, and publishes the
//! ring's `base` and `end` to the cell before letting go, so under this lock the cell's numbers are the
//! ring's.
//!
//! **A removal and a batch in flight** (ai#810). A batch takes this lock before the kernel's `Push` and holds it
//! through the journal's write. A removal marks the cell under the cell's lock and then deletes the files under
//! this one ([`delete`]), so it either waits for the batch or the batch is refused (`Discard`).

use std::future::Future;
use std::sync::Arc;
use std::task::{Context, Poll, Wake, Waker};

use tokio::sync::{Mutex, MutexGuard, OwnedMutexGuard};

use crate::proc;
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
}

pub(crate) type Shared = Arc<Mutex<Output>>;
pub(crate) type Guard = OwnedMutexGuard<Output>;
/// What [`Ring::read`] answers: where the bytes start, the bytes, and their stderr ranges.
pub(crate) type Window = (u64, Vec<u8>, Vec<(u64, u64)>);

impl Output {
    /// An output with no files: a job before its spool is made, or one with none.
    pub fn new(ring: Ring) -> Self {
        Self {
            ring,
            times: Times::memory(),
            journal: None,
            spool: None,
        }
    }

    pub fn shared(self) -> Shared {
        Arc::new(Mutex::new(self))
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

struct Unpark(std::thread::Thread);

impl Wake for Unpark {
    fn wake(self: Arc<Self>) {
        self.0.unpark();
    }
}

/// Take the output's lock on a thread that may block. Unlike `Mutex::blocking_lock` it does not panic where
/// [`proc::off_runtime`] could make no thread and runs its closure on the runtime's.
pub(crate) fn lock_blocking(out: &Mutex<Output>) -> MutexGuard<'_, Output> {
    if let Ok(g) = out.try_lock() {
        return g;
    }
    let waker = Waker::from(Arc::new(Unpark(std::thread::current())));
    let mut cx = Context::from_waker(&waker);
    let mut lock = std::pin::pin!(tokio::task::unconstrained(out.lock()));
    loop {
        match lock.as_mut().poll(&mut cx) {
            Poll::Ready(g) => return g,
            Poll::Pending => std::thread::park(),
        }
    }
}

/// [`Ring::read`] for a caller on the runtime: inline when the window is in memory, else on a thread of its
/// own, which holds the lock while it reads. `None`: the read panicked.
pub(crate) async fn read(out: Guard, offset: u64, max: usize) -> Option<(Guard, Window)> {
    if out.ring.in_memory(offset, max) || cfg!(feature = "mut_ring_read_inline") {
        let w = out.ring.read(offset, max);
        return Some((out, w));
    }
    proc::off_runtime(move || {
        let w = out.ring.read(offset, max);
        Some((out, w))
    })
    .await
}

#[cfg(test)]
#[allow(clippy::expect_used)]
impl super::Job {
    /// What the tail does to an output, for a test's job: push, and publish.
    pub(crate) fn push(&mut self, data: &[u8], stderr: bool) {
        let mut o = self.output.try_lock().expect("unshared");
        o.ring.push(data, stderr);
        (self.out_base, self.out_end) = (o.ring.base, o.ring.end());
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
/// (`removed`, or `tombstoned`), so a batch that takes the lock afterwards writes nothing. Blocking, and
/// idempotent.
pub(crate) fn delete(out: &Mutex<Output>) {
    let (files, spool) = {
        let mut o = lock_blocking(out);
        let files = o.ring.evict_all();
        o.times.drop_all();
        o.journal = None;
        (files, o.spool.take())
    };
    if let Some(sp) = spool {
        sp.remove();
    }
    for f in files {
        let _ = std::fs::remove_file(f);
    }
}
