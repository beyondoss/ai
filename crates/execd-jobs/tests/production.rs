//! Production runs the code Verus proves: execd's job table calls this crate's functions, the
//! decisions are written inside `verus!`, and no other source carries a second copy of them.

#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

fn crates() -> std::path::PathBuf {
    std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("..")
}

#[test]
fn production_calls_the_verified_kernel() {
    let read = |p: &str| std::fs::read_to_string(crates().join(p)).unwrap();
    assert!(
        read("execd/src/lib.rs").contains("pub use execd_jobs as job_kernel;"),
        "execd::job_kernel is the verified crate, not a copy"
    );
    assert!(
        !crates().join("execd/src/job_kernel.rs").exists(),
        "a second job_kernel in execd"
    );
    let jobs = read("execd/src/jobs.rs");
    for needle in [
        "kernel::step(",
        // The read window is `execd_ring::window` now (`ring.rs`, checked by its own structure test).
        "kernel::stream_next(",
        "kernel::bound(",
        "kernel::State::new(",
        ".admit(&key)",
        ".begin(",
    ] {
        assert!(jobs.contains(needle), "jobs.rs no longer calls {needle}");
    }
}

/// Every decision is inside `verus!`: the verified block holds each function, and the code after
/// it is only accessors that reshape a field and the table's `Clone`, `Debug` and `Eq`.
#[test]
fn the_decisions_are_in_the_verified_block() {
    let src = std::fs::read_to_string(
        std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("src/lib.rs"),
    )
    .unwrap();
    let open = src.find("verus! {").expect("verus! block");
    let close = src.find("} // verus!").expect("end of verus! block");
    let verified = &src[open..close];
    let storage = &src[close..];
    for decision in [
        "pub fn step(",
        "pub fn follow(",
        "pub fn bound<",
        "pub fn admit(",
        "pub fn start_decision(",
        "pub fn keeps_record(",
        "pub fn keeps_spool(",
        "pub fn begin(",
        "pub fn record(",
        "fn forget(",
        "fn lookup(",
        "pub fn visible(",
        "pub struct Table<",
        "fn locate(",
        "pub fn is_held(",
        "pub fn insert(",
        "pub fn get(",
        "pub fn in_scope(",
        "pub fn take(",
        "fn has(",
        "pub proof fn lemma_end_progress(",
        "pub proof fn lemma_follow_progress(",
    ] {
        assert!(
            verified.contains(decision),
            "{decision} is not inside verus!"
        );
    }
    for banned in ["assume(", "admit()", "external_body", "verifier::external"] {
        assert!(!verified.contains(banned), "{banned} inside verus!");
    }
    // The table's storage is verified too: no unverified map behind it, and the code after `verus!`
    // never reaches into `entries` to look a key up, put one in or take one out.
    for stray in [
        "HashMap",
        ".entries.remove(",
        ".entries.insert(",
        ".entries.push(",
        ".recs.push(",
        ".recs.remove(",
        ".entries.get(",
        "fn locate(",
        "fn has(",
        "fn take(",
        "fn get(",
        "fn insert(",
        "fn in_scope(",
    ] {
        assert!(
            !storage.contains(stray),
            "{stray} outside verus!: the table's storage is not the verified one"
        );
    }
    for stray in ["fn step(", "fn follow(", "fn bound<", "Ev::", "Phase::"] {
        assert!(
            !storage.contains(stray),
            "{stray} outside verus!: a decision the proof does not see"
        );
    }
}

/// No second copy of the kernel's state machine anywhere else in the workspace.
#[test]
fn no_second_copy() {
    let mut copies = Vec::new();
    let mut dirs = vec![crates()];
    while let Some(d) = dirs.pop() {
        for e in std::fs::read_dir(&d).unwrap().flatten() {
            let p = e.path();
            if p.is_dir() {
                if !matches!(
                    p.file_name().and_then(|n| n.to_str()),
                    Some("target" | "node_modules" | ".git")
                ) {
                    dirs.push(p);
                }
            } else if p.extension().is_some_and(|x| x == "rs")
                && !p.starts_with(crates().join("execd-jobs"))
                && std::fs::read_to_string(&p)
                    .is_ok_and(|s| s.contains("shell_told: bool") && s.contains("Exited {"))
            {
                copies.push(p);
            }
        }
    }
    assert!(
        copies.is_empty(),
        "a second copy of the job kernel: {copies:?}"
    );
}

/// The log decisions (`execd_jobs::logs`) are called by production, and no second copy decides a name, a
/// retention or an index entry.
#[test]
fn production_calls_the_log_kernels() {
    let read = |p: &str| std::fs::read_to_string(crates().join(p)).unwrap();
    let jobs = read("execd/src/jobs.rs");
    for needle in ["kernel::logs::name_start(", "kernel::logs::retain_admit("] {
        assert!(jobs.contains(needle), "jobs.rs no longer calls {needle}");
    }
    // The reader is `jobs/logs.rs` and the modules under it, its tests apart.
    let mut reader = read("execd/src/jobs/logs.rs");
    for e in std::fs::read_dir(crates().join("execd/src/jobs/logs")).unwrap() {
        let p = e.unwrap().path();
        if p.file_name().and_then(|n| n.to_str()) != Some("tests.rs") {
            reader += &std::fs::read_to_string(p).unwrap();
        }
    }
    for needle in [
        "item_time(",
        "given(",
        "mark_advance(",
        "cursor_lists(",
        "by_mark(",
        "tail_holds(",
        "tail_reads(",
        "tail_start(",
        "over_budget(",
        "merge_lt(",
    ] {
        assert!(
            reader.contains(needle),
            "the reader no longer calls {needle}"
        );
    }
    assert!(jobs.contains("kernel::logs::log_stamp("));
    let times = read("execd/src/times.rs");
    for needle in ["index_push(", "index_load(", "index_cover("] {
        assert!(times.contains(needle), "times.rs no longer calls {needle}");
    }
    // The kernel is inside `verus!`.
    let src = read("execd-jobs/src/logs.rs");
    let open = src.find("verus! {").expect("verus! block");
    let close = src.find("} // verus!").expect("end of verus! block");
    let verified = &src[open..close];
    for decision in [
        "pub fn name_start(",
        "pub fn retain_admit(",
        "pub fn index_push(",
        "pub fn index_load(",
        "pub fn index_cover(",
        "pub fn cursor_resume(",
        "pub fn merge_lt(",
        "pub fn log_stamp(",
        "pub fn item_time(",
        "pub fn given(",
        "pub fn mark_advance(",
        "pub fn may_omit(",
        "pub fn by_mark(",
        "pub fn cursor_lists(",
        "pub fn tail_holds(",
        "pub fn tail_reads(",
        "pub fn tail_start(",
        "pub fn over_budget(",
    ] {
        assert!(verified.contains(decision), "{decision} is outside verus!");
    }
}
