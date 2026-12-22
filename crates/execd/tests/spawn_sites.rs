//! Every place execd's code starts a process, listed. A process execd starts for a caller must be
//! born in the cgroup `Options::cgroup_parent` names, or it is customer work nothing bounds; so
//! there are two functions that start one, `proc::spawn` and `proc::spawn_oneshot`, both taking
//! the `Join` only `fence::Base` makes. A new spawn anywhere else turns this red: route it through
//! them, or add it here with why it needs no cgroup.
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

use std::collections::BTreeMap;
use std::path::Path;

/// The crates whose code runs in execd's process or in one of its helpers.
const CRATES: &[&str] = &[
    "execd",
    "execd-cgroup",
    "execd-jobs",
    "execd-ring",
    "execd-wire",
    "exec-notify",
];

/// What starts a process, by the text that does it. `.spawn()` with no argument is `Command`'s
/// (a thread's or a task's takes one).
const STARTS: &[&str] = &[
    ".spawn()",
    ".output()",
    "spawn_joined(",
    "libc::clone(",
    "libc::fork",
    "libc::vfork",
    "libc::posix_spawn",
    "libc::system",
    "forkpty",
    "tokio::process::Command",
    "Command::status",
];

/// `(file, what, how many)`, and why each may be there.
const KNOWN: &[(&str, &str, usize)] = &[
    // The probe of the named cgroup (a program that is not there) and a one-shot's child.
    ("execd/src/proc.rs", "spawn_joined(", 2),
    // `proc::spawn`, which every other spawn goes through.
    ("execd/src/proc.rs", ".spawn()", 1),
    // The clone `spawn_joined` is made of, and its definition.
    ("execd-cgroup/src/lib.rs", "libc::clone(", 1),
    ("execd-cgroup/src/lib.rs", "spawn_joined(", 1),
    // The terminal keeper starts its session: the keeper is already in the job's cgroup, and the
    // session inherits it.
    ("execd/src/term.rs", ".spawn()", 1),
    // The jobs' output keeper: its parent, which `spawn_keeper` starts and waits for, and the keeper that
    // parent starts. execd's own infrastructure, born in execd's cgroup so a limit on the callers' work
    // never throttles or kills it.
    ("execd/src/pipes.rs", ".spawn()", 2),
    // With a ledger the keeper starts the jobs, in the cgroup of the `Join` execd passes it.
    ("execd/src/kept.rs", ".spawn()", 1),
    // The start-up check that execd can switch identity: execd's own binary, before it serves.
    ("execd/src/runas.rs", ".spawn()", 1),
];

/// `text` without its `#[cfg(test)] mod` blocks and its comments.
fn product(text: &str) -> String {
    let mut out = String::new();
    let mut lines = text.lines().peekable();
    while let Some(l) = lines.next() {
        if l == "#[cfg(test)]" {
            while let Some(a) = lines.next_if(|n| n.starts_with("#[")) {
                out.push_str(a);
            }
            if lines
                .peek()
                .is_some_and(|n| n.starts_with("mod ") && n.ends_with('{'))
            {
                for n in lines.by_ref() {
                    if n == "}" {
                        break;
                    }
                }
            }
            continue;
        }
        if !l.trim_start().starts_with("//") {
            out.push_str(l);
            out.push('\n');
        }
    }
    out
}

fn walk(dir: &Path, root: &Path, found: &mut BTreeMap<(String, String), usize>) {
    for e in std::fs::read_dir(dir).unwrap() {
        let p = e.unwrap().path();
        if p.is_dir() {
            walk(&p, root, found);
        } else if p.extension().is_some_and(|x| x == "rs") {
            let text = product(&std::fs::read_to_string(&p).unwrap());
            let file = p.strip_prefix(root).unwrap().to_str().unwrap().to_string();
            for what in STARTS {
                let n = text.matches(what).count();
                if n > 0 {
                    found.insert((file.clone(), (*what).to_string()), n);
                }
            }
        }
    }
}

#[test]
fn every_process_execd_starts_is_started_by_a_listed_site() {
    let root = Path::new(env!("CARGO_MANIFEST_DIR")).parent().unwrap();
    let mut found = BTreeMap::new();
    for c in CRATES {
        walk(&root.join(c).join("src"), root, &mut found);
    }
    let known: BTreeMap<(String, String), usize> = KNOWN
        .iter()
        .map(|(f, w, n)| (((*f).to_string(), (*w).to_string()), *n))
        .collect();
    assert_eq!(
        found, known,
        "execd starts processes somewhere new (left: the code, right: KNOWN): start them with \
         proc::spawn or proc::spawn_oneshot"
    );
}
