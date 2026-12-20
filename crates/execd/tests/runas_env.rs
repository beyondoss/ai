//! The run-as helper passes its environment to the command it becomes: the archive sets `LC_ALL=C` on the
//! wrapper (`rest/archive/journal.rs`), so `tar` and `sh` speak English for `stderr_error`.
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

mod support;

use std::process::Command;

use support::{BIN, Execd};

fn helper_prints_lc_all(set: bool) -> String {
    assert!(Execd::can_be_root(), "this test needs root or sudo -n");
    let mut c = Command::new("sudo");
    c.arg("-n").arg("env").arg("-u").arg("LC_ALL");
    if set {
        c.arg("LC_ALL=C");
    }
    c.args([
        BIN,
        "--execd-run-as-helper",
        "run",
        "65534",
        "65534",
        "65534",
        "/",
    ])
    .args(["sh", "-c", "printf %s \"${LC_ALL-unset}\""]);
    let out = c.output().unwrap();
    assert!(
        out.status.success(),
        "{}",
        String::from_utf8_lossy(&out.stderr)
    );
    String::from_utf8(out.stdout).unwrap()
}

#[test]
fn the_helper_hands_lc_all_c_to_the_command() {
    assert_eq!(helper_prints_lc_all(true), "C");
    // The control: with nothing set on the wrapper, the command sees nothing.
    assert_eq!(helper_prints_lc_all(false), "unset");
}
