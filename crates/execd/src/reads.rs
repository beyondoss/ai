//! The threads a job's output on disk is read on, one piece a time.
//!
//! **Kept**, for ten idle seconds: a thread made for each piece waits for its first turn on a busy CPU, some
//! milliseconds every time, where one that was asleep runs at once. A search over 8 MiB took 1.5 s for 40 ms of
//! work.
//!
//! **Execd's own**, not the runtime's blocking pool. A read the disk never answers cannot be cancelled: here it
//! takes no thread from the archive, the journal or the listener, and no runtime waits for it to end, so a stop
//! and a restart end in their time.
//!
//! **Bounded** by [`PLACES`]. A read holds its job's output lock from before it asks for a place until the disk
//! answers, so a job has at most one place, and a disk that hangs for some jobs leaves the others theirs. A read
//! that gets none within [`PLACE_WAIT`] fails as one the disk refused does: nothing is moved past, try again.

use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::mpsc::{Receiver, SyncSender, sync_channel};
use std::sync::{Arc, Mutex, OnceLock};
use std::time::Duration;

use tokio::sync::{OwnedSemaphorePermit, Semaphore};

use crate::fault::{self, At, Who};
use crate::proc::locked;

/// The most reads under way at once.
const PLACES: usize = 64;
/// How long a read waits for a place.
const PLACE_WAIT: Duration = Duration::from_secs(5);
/// Threads kept waiting for the next read, and for how long.
const IDLE_MAX: usize = 4;
const IDLE_FOR: Duration = Duration::from_secs(10);

/// One read's right to a thread.
pub(crate) type Place = OwnedSemaphorePermit;

fn knob(at: At) -> Option<u64> {
    fault::knob(at, Who::Execd).and_then(|v| v.parse().ok())
}

/// A place, or `None` after [`PLACE_WAIT`] of others holding all of them.
pub(crate) async fn place() -> Option<Place> {
    static FREE: OnceLock<Arc<Semaphore>> = OnceLock::new();
    let free = FREE.get_or_init(|| {
        let places = if cfg!(feature = "mut_read_no_place_bound") {
            Semaphore::MAX_PERMITS
        } else {
            knob(At::ReadPlaces).map_or(PLACES, |n| usize::try_from(n).unwrap_or(PLACES))
        };
        Arc::new(Semaphore::new(places))
    });
    let wait = knob(At::ReadWait).map_or(PLACE_WAIT, Duration::from_millis);
    tokio::time::timeout(wait, free.clone().acquire_owned())
        .await
        .ok()?
        .ok()
}

type Job = Box<dyn FnOnce() + Send>;

/// The threads waiting for a read, by a number of their own.
static IDLE: Mutex<Vec<(u64, SyncSender<Job>)>> = Mutex::new(Vec::new());

/// Run `read` on a kept thread, holding `place` until it returns. It is not begun for a caller that has left by
/// the time a thread has it. Where no thread can be had it runs here, on the runtime. `T::default()` if it
/// panics.
pub(crate) async fn run<T: Default + Send + 'static>(
    place: Place,
    read: impl FnOnce() -> T + Send + 'static,
) -> T {
    let (tx, rx) = tokio::sync::oneshot::channel();
    let read = crate::fault::context::carried_fn(read);
    let job: Job = Box::new(move || {
        if !tx.is_closed() {
            let out = read();
            drop(place);
            let _ = tx.send(out);
        }
    });
    let idle = locked(&IDLE).pop();
    let left = match idle {
        Some((_, worker)) => worker.send(job).err().map(|e| e.0),
        None => Some(job),
    };
    if let Some(job) = left
        && let Some(job) = start(job)
    {
        job();
    }
    rx.await.unwrap_or_default()
}

/// A new thread for `job`; `job` back where none can be made.
fn start(job: Job) -> Option<Job> {
    static NEXT: AtomicU64 = AtomicU64::new(0);
    let id = NEXT.fetch_add(1, Ordering::Relaxed);
    let (send, recv) = sync_channel::<Job>(1);
    // The job goes through the channel, so that it is still here if the thread is not made.
    if let Err(e) = send.send(job) {
        return Some(e.0);
    }
    let recv = Arc::new(Mutex::new(recv));
    let theirs = recv.clone();
    let spawned = fault::io(At::ProcThread, Who::Execd, || {
        std::thread::Builder::new()
            .name("execd-read".into())
            .stack_size(256 << 10)
            .spawn(move || work(id, &send, &locked(&theirs)))
    });
    if spawned.is_ok() {
        return None;
    }
    let left = locked(&recv);
    left.try_recv().ok()
}

fn work(id: u64, send: &SyncSender<Job>, jobs: &Receiver<Job>) {
    let mut next = jobs.recv().ok();
    while let Some(job) = next {
        job();
        {
            let mut idle = locked(&IDLE);
            if idle.len() >= IDLE_MAX {
                return;
            }
            idle.push((id, send.clone()));
        }
        next = jobs.recv_timeout(IDLE_FOR).ok().or_else(|| {
            let mut idle = locked(&IDLE);
            match idle.iter().position(|w| w.0 == id) {
                // Still listed: nothing is coming.
                Some(at) => {
                    idle.remove(at);
                    None
                }
                // Taken off the list: its job is on the way.
                None => {
                    drop(idle);
                    jobs.recv().ok()
                }
            }
        });
    }
}
