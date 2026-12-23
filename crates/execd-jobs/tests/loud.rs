//! The kernels behind execd's loud failures, called as execd calls them (TR4 to TR6, RT6, NL1, NL2).

use execd_jobs::retire::Clock;
use execd_jobs::tail::{READ_TRIES, RECLAIM_ROOM, lost_bytes, read_gives_up, reclaim_now};
use execd_jobs::{Notify, notify_lost_after, notify_record};

#[test]
fn a_running_jobs_output_is_never_given_up_on() {
    assert!(!read_gives_up(false, u32::MAX));
}

#[test]
fn an_ended_jobs_read_is_given_up_on_after_its_tries_and_no_sooner() {
    assert!(!read_gives_up(true, READ_TRIES - 1));
    assert!(read_gives_up(true, READ_TRIES));
}

#[test]
fn a_loss_is_what_the_file_holds_past_the_offset_and_never_nothing_unknown() {
    assert_eq!(lost_bytes(Some(10), 4), 6);
    assert_eq!(lost_bytes(Some(4), 4), 0);
    assert_eq!(lost_bytes(None, 4), 1);
}

#[test]
fn a_nearly_full_disk_puts_nothing_off() {
    assert!(reclaim_now(false, None));
    assert!(reclaim_now(false, Some(RECLAIM_ROOM - 1)));
    assert!(!reclaim_now(false, Some(RECLAIM_ROOM)));
}

#[test]
fn a_batchs_end_returns_what_it_read() {
    assert!(reclaim_now(true, Some(u64::MAX)));
}

#[test]
fn the_lease_clock_runs_with_whichever_clock_ran_further() {
    let c = Clock {
        now: 0,
        mono: 100,
        wall: 1_000,
    };
    // A sleep the monotonic clock did not see.
    let c = c.tick(101, 61_000);
    assert_eq!(c.now, 60_000);
    // A wall clock set back gains nothing; the monotonic one still runs.
    let c = c.tick(1_101, 500);
    assert_eq!(c.now, 61_000);
}

#[test]
fn a_lost_notify_target_is_recorded_until_a_target_is_given_or_cleared() {
    assert!(notify_record(true, false));
    assert!(notify_record(false, true));
    assert!(!notify_record(false, false));
    assert!(notify_lost_after(true, &Notify::Keep));
    assert!(!notify_lost_after(true, &Notify::Set));
    assert!(!notify_lost_after(true, &Notify::Clear));
}
