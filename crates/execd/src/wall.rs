//! A wait for a moment on the wall clock: a `timerfd` on `CLOCK_REALTIME` with an absolute time,
//! which the kernel re-arms when the clock is set. A machine that slept wakes with its wall clock set
//! forward and its monotonic clock where it was, so a deadline that means "this long after it
//! happened" is waited for here, never with a monotonic sleep.

use std::io;
use std::os::fd::{AsFd as _, AsRawFd, RawFd};
use std::time::Duration;

use nix::sys::time::TimeSpec;
use nix::sys::timerfd::{ClockId, Expiration, TimerFd, TimerFlags, TimerSetTimeFlags};
use tokio::io::unix::AsyncFd;

struct Fd(TimerFd);

impl AsRawFd for Fd {
    fn as_raw_fd(&self) -> RawFd {
        self.0.as_fd().as_raw_fd()
    }
}

/// One timer, armed again for each wait. Must be made inside a runtime.
pub(crate) struct Alarm(Option<AsyncFd<Fd>>);

impl Alarm {
    pub fn new() -> Self {
        let made = TimerFd::new(
            ClockId::CLOCK_REALTIME,
            TimerFlags::TFD_NONBLOCK | TimerFlags::TFD_CLOEXEC,
        )
        .map_err(io::Error::from)
        .and_then(|t| {
            // `Fd` owns the timer, which closes its descriptor only when the `AsyncFd` drops.
            #[allow(deprecated)]
            AsyncFd::new(Fd(t))
        });
        Self(
            made.map_err(|e| {
                crate::log_error!("no wall-clock timer; deadlines wait out a sleep: {e}");
            })
            .ok(),
        )
    }

    /// Return once the wall clock is at or past `at_ms` (ms since the epoch).
    pub async fn at(&self, at_ms: u64) {
        match self.arm(at_ms) {
            Ok(fd) => match fd.readable().await {
                Ok(mut ready) => {
                    ready.clear_ready();
                    return;
                }
                Err(e) => crate::log_error!("cannot wait on the wall-clock timer: {e}"),
            },
            Err(e) => crate::log_error!("cannot arm the wall-clock timer: {e}"),
        }
        let left = at_ms.saturating_sub(crate::wall_ms());
        tokio::time::sleep(Duration::from_millis(left)).await;
    }

    fn arm(&self, at_ms: u64) -> io::Result<&AsyncFd<Fd>> {
        let fd = self.0.as_ref().ok_or(io::ErrorKind::Unsupported)?;
        fd.get_ref()
            .0
            .set(
                Expiration::OneShot(TimeSpec::from_duration(Duration::from_millis(at_ms))),
                TimerSetTimeFlags::TFD_TIMER_ABSTIME,
            )
            .map_err(io::Error::from)?;
        Ok(fd)
    }
}
