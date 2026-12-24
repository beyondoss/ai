//! One `inotify` instance for a server: what wakes a job's follower (`jobs::output`) when its log changes, and
//! a fence's watcher when its cgroup empties.

use std::collections::HashMap;
use std::io;
use std::os::fd::{AsFd, AsRawFd, RawFd};
use std::path::Path;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};

use nix::sys::inotify::{AddWatchFlags, InitFlags, Inotify, WatchDescriptor};
use tokio::io::unix::AsyncFd;
use tokio::sync::Notify;

use crate::proc::locked;

/// What a change under a watched path wakes. A wake that finds nothing new is harmless, and one that arrives
/// while the waiter is busy is kept (a permit), so none is lost.
#[derive(Default)]
pub(crate) struct Wake {
    notify: Notify,
    /// A file was made or deleted under the path since [`Wake::listed`] last asked.
    moved: AtomicBool,
}

impl Wake {
    /// Something changed.
    pub fn signal(&self) {
        self.notify.notify_one();
    }

    /// Whether the files under the path changed (not only what is in them) since this last answered.
    pub fn listed(&self) -> bool {
        self.moved.swap(false, Ordering::AcqRel)
    }

    /// Say that they did: what was found out about them does not hold.
    pub fn list_again(&self) {
        self.moved.store(true, Ordering::Release);
    }

    /// What [`Wake::notified`] waits on, for a waiter that waits on one of several.
    pub fn changes(&self) -> &Notify {
        &self.notify
    }

    pub async fn notified(&self) {
        self.notify.notified().await;
    }
}

/// `inotify`'s descriptor, for the runtime.
struct Fd(Inotify);

impl AsRawFd for Fd {
    fn as_raw_fd(&self) -> RawFd {
        self.0.as_fd().as_raw_fd()
    }
}

struct Inner {
    fd: AsyncFd<Fd>,
    wakes: Mutex<HashMap<WatchDescriptor, Arc<Wake>>>,
}

impl Inner {
    /// Wake the waiter of every watch with a change since the last call.
    fn dispatch(&self) {
        loop {
            match self.fd.get_ref().0.read_events() {
                Ok(events) => {
                    let wakes = locked(&self.wakes);
                    for e in events {
                        if e.mask.contains(AddWatchFlags::IN_Q_OVERFLOW) {
                            // Events were lost: every waiter looks again, which is all a wake asks of it.
                            wakes.values().for_each(|n| {
                                n.list_again();
                                n.signal();
                            });
                        } else if let Some(n) = wakes.get(&e.wd) {
                            // Said before the wake, which the waiter answers to.
                            if e.mask
                                .intersects(AddWatchFlags::IN_CREATE | AddWatchFlags::IN_DELETE)
                            {
                                n.list_again();
                            }
                            n.signal();
                        }
                    }
                }
                Err(_) => return, // EAGAIN: drained
            }
        }
    }
}

/// The one `inotify` instance of a server, and whom each watch wakes. Dropping it stops its
/// task.
pub(crate) struct Hub {
    inner: Arc<Inner>,
    stop: tokio_util::sync::CancellationToken,
}

impl Hub {
    /// Must be called inside a runtime.
    pub fn new() -> io::Result<Arc<Self>> {
        let inotify = Inotify::init(InitFlags::IN_NONBLOCK | InitFlags::IN_CLOEXEC)
            .map_err(io::Error::from)?;
        // `AsyncFd::new` is deprecated because it takes any `AsRawFd`, which cannot promise the fd
        // stays open; `Fd` owns the `Inotify`, which closes it only when `Inner` drops. (`register`,
        // its replacement, is `unsafe`.)
        #[allow(deprecated)]
        let fd = AsyncFd::new(Fd(inotify))?;
        let inner = Arc::new(Inner {
            fd,
            wakes: Mutex::new(HashMap::new()),
        });
        let stop = tokio_util::sync::CancellationToken::new();
        let (task, cancel) = (inner.clone(), stop.clone());
        tokio::spawn(async move {
            loop {
                tokio::select! {
                    () = cancel.cancelled() => return,
                    ready = task.fd.readable() => {
                        let Ok(mut guard) = ready else { return };
                        task.dispatch();
                        guard.clear_ready();
                    }
                }
            }
        });
        Ok(Arc::new(Self { inner, stop }))
    }

    /// Wake `wake` whenever `path` is written or, for a directory, a file in it is made, written or deleted.
    pub(crate) fn watch(&self, path: &Path, wake: &Arc<Wake>) -> io::Result<WatchDescriptor> {
        let wd = self.add(path, true)?;
        locked(&self.inner.wakes).insert(wd, wake.clone());
        Ok(wd)
    }

    /// Whether writes under `path`, which [`Hub::watch`] already watches, wake too. Without them only a file
    /// made or deleted does, and a write makes no event at all: nothing runs for it, here or in the writer.
    pub(crate) fn writes(&self, path: &Path, on: bool) -> io::Result<()> {
        // A watch of what is watched replaces its events and keeps its descriptor.
        self.add(path, on).map(drop)
    }

    fn add(&self, path: &Path, writes: bool) -> io::Result<WatchDescriptor> {
        let mut events = AddWatchFlags::IN_CREATE | AddWatchFlags::IN_DELETE;
        events.set(AddWatchFlags::IN_MODIFY, writes);
        self.inner
            .fd
            .get_ref()
            .0
            .add_watch(path, events)
            .map_err(io::Error::from)
    }

    pub(crate) fn unwatch(&self, wd: WatchDescriptor) {
        locked(&self.inner.wakes).remove(&wd);
        let _ = self.inner.fd.get_ref().0.rm_watch(wd);
    }
}

impl Drop for Hub {
    fn drop(&mut self) {
        self.stop.cancel();
    }
}
