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
//! that gets none within [`PLACE_WAIT`], or no thread, fails as one the disk refused does: nothing is moved past,
//! try again. It is never made on the runtime.

use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::mpsc::{Receiver, SyncSender, sync_channel};
use std::sync::{Arc, Mutex, OnceLock};
use std::time::Duration;

use tokio::sync::{Notify, Semaphore};

use crate::fault::{self, At, Who};
use crate::proc::locked;

/// The most reads under way at once.
const PLACES: usize = 64;
/// The most of them that may be followers' looks ([`look`]): a look stuck on a hung disk never takes the places
/// readers are served from.
const LOOKS: usize = 16;
/// How long a read waits for a place.
const PLACE_WAIT: Duration = Duration::from_secs(5);
/// Threads kept waiting for the next read, and for how long.
const IDLE_MAX: usize = 4;
const IDLE_FOR: Duration = Duration::from_secs(10);

fn knob(at: At) -> Option<u64> {
    fault::knob(at, Who::Execd).and_then(|v| v.parse().ok())
}

fn places() -> Arc<Semaphore> {
    static FREE: OnceLock<Arc<Semaphore>> = OnceLock::new();
    FREE.get_or_init(|| {
        let places = if cfg!(feature = "mut_read_no_place_bound") {
            Semaphore::MAX_PERMITS
        } else {
            knob(At::ReadPlaces).map_or(PLACES, |n| usize::try_from(n).unwrap_or(PLACES))
        };
        Arc::new(Semaphore::new(places))
    })
    .clone()
}

type Job = Box<dyn FnOnce() + Send>;

/// The threads waiting for a read, by a number of their own.
static IDLE: Mutex<Vec<(u64, SyncSender<Job>)>> = Mutex::new(Vec::new());
/// The threads there are, and word that one of them is free or gone.
static LIVE: AtomicU64 = AtomicU64::new(0);
static FREED: Notify = Notify::const_new();

/// A kept thread, or a new one. Where none can be made, one of those there are when it is free, within `wait`;
/// `None` where there is none.
async fn thread(wait: Duration) -> Option<SyncSender<Job>> {
    let deadline = tokio::time::Instant::now() + wait;
    loop {
        let freed = FREED.notified();
        tokio::pin!(freed);
        freed.as_mut().enable();
        let idle = locked(&IDLE).pop();
        if let Some((_, worker)) = idle {
            return Some(worker);
        }
        if let Some(worker) = start() {
            return Some(worker);
        }
        if LIVE.load(Ordering::SeqCst) == 0
            || tokio::time::timeout_at(deadline, freed).await.is_err()
        {
            return None;
        }
    }
}

/// Run `read` of `state` on a thread of its own, never on the runtime: a disk that hangs would hang execd. `Err`
/// gives `state` back with nothing read: no place or no thread came within [`PLACE_WAIT`]. It is not begun for a
/// caller that has left by the time a thread has it. `T::default()` if it panics.
pub(crate) async fn run<S: Send + 'static, T: Default + Send + 'static>(
    state: S,
    read: impl FnOnce(S) -> T + Send + 'static,
) -> Result<T, S> {
    let wait = knob(At::ReadWait).map_or(PLACE_WAIT, Duration::from_millis);
    let Ok(Ok(place)) = tokio::time::timeout(wait, places().acquire_owned()).await else {
        return Err(state);
    };
    let Some(worker) = thread(wait).await else {
        return Err(state);
    };
    // Nothing is awaited between a thread's being taken and its being given the job.
    let (tx, rx) = tokio::sync::oneshot::channel();
    let read = crate::fault::context::carried_fn(move || read(state));
    let job: Job = Box::new(move || {
        if !tx.is_closed() {
            let out = read();
            drop(place);
            let _ = tx.send(out);
        }
    });
    let _ = worker.send(job);
    Ok(rx.await.unwrap_or_default())
}

/// [`run`] for a follower's look, which holds one of [`LOOKS`] while it does.
pub(crate) async fn look<S: Send + 'static, T: Default + Send + 'static>(
    state: S,
    look: impl FnOnce(S) -> T + Send + 'static,
) -> Result<T, S> {
    static FREE: OnceLock<Arc<Semaphore>> = OnceLock::new();
    // A quarter of the places at most, so that looks hung on a disk never take a reader's last one.
    let free = FREE
        .get_or_init(|| {
            let places =
                knob(At::ReadPlaces).map_or(PLACES, |n| usize::try_from(n).unwrap_or(PLACES));
            Arc::new(Semaphore::new(LOOKS.min(places / 4).max(1)))
        })
        .clone();
    let wait = knob(At::ReadWait).map_or(PLACE_WAIT, Duration::from_millis);
    let Ok(Ok(share)) = tokio::time::timeout(wait, free.acquire_owned()).await else {
        return Err(state);
    };
    run(state, move |state| {
        let _share = share;
        look(state)
    })
    .await
}

/// A new thread, waiting for its first read; `None` where none can be made.
fn start() -> Option<SyncSender<Job>> {
    static NEXT: AtomicU64 = AtomicU64::new(0);
    let id = NEXT.fetch_add(1, Ordering::Relaxed);
    let (send, recv) = sync_channel::<Job>(1);
    let back = send.clone();
    fault::io(At::ProcThread, Who::Execd, || {
        std::thread::Builder::new()
            .name("execd-read".into())
            .stack_size(256 << 10)
            .spawn(move || work(id, &back, &recv))
    })
    .ok()?;
    LIVE.fetch_add(1, Ordering::SeqCst);
    Some(send)
}

/// One thread's reads, until it has been idle for [`IDLE_FOR`] or enough others are.
fn work(id: u64, send: &SyncSender<Job>, jobs: &Receiver<Job>) {
    /// Counts the thread out however it ends, a read that panics among them.
    struct Gone;
    impl Drop for Gone {
        fn drop(&mut self) {
            LIVE.fetch_sub(1, Ordering::SeqCst);
            FREED.notify_waiters();
        }
    }
    let _gone = Gone;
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
        FREED.notify_waiters();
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
