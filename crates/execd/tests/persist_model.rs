//! Stateright model of what execd knows of a job reaching the disk: a save that fails, is retried, and a crash of
//! execd or of the machine at any point. Is a job, its exit status, its end offset or an owed callback lost
//! without a caller being told (P1, P3, P10)?
//!
//! Every decision is `execd_jobs::persist`'s or `execd_jobs`'s own, the functions production calls. The model
//! keeps the **world** apart from what execd **believes**: what the page cache holds, what the disk holds and
//! what a caller was told are the environment's; the table and the ledger's flags are execd's. It takes the
//! steps in the order the shell does (`jobs::settle`, `Ledger::save`, `ledger::sync_loop`,
//! `jobs::start_ledger_retry`, `jobs::recover`).
//!
//! The world, as Linux with a journalling filesystem is assumed to be: the page cache survives a death of execd
//! and not of the machine; it may reach the disk at any time; a failed `fsync` drops what it could not write, so
//! syncing that file again succeeds and writes nothing; a record cut short hides what is appended after it.
//!
//! One job, at most [`FAULTS`] disk failures and [`CRASHES`] deaths.
//!
//! **Liveness.** Under one fairness assumption, the disk takes writes again (the faults are finite), execd left to
//! itself ends with the disk holding what its table says: in every state where no step of execd's changes
//! anything. The kernel's writeback is not a step of execd's, so it does not stand in for a sync.
//!
//! Not modelled: a keyed start's claim (K10, `job_model`), a removal, and the log's format beyond a record cut
//! short (its checksum and its header's name of the table: `tests/ledger.rs`).

#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

use execd::job_kernel::persist::{self, Synced, Write};
use execd::job_kernel::{self as kernel, Claim, Ev, Keeper, Phase, Recovery, State, Term};
use stateright::{Checker, Model, Property};

const FAULTS: u8 = 2;
const CRASHES: u8 = 2;
/// The status the job exits with.
const CODE: i32 = 7;
const PGID: i32 = 100;

/// A row of the ledger, as `jobs::entries` writes it.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
struct Row {
    ended: bool,
    code: Option<i32>,
    notify: bool,
    boot: u8,
}

/// The ledger's files as a reader finds them.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Hash)]
struct Files {
    row: Option<Row>,
    /// The log ends in a record cut short.
    torn: bool,
}

/// The table's job.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
struct Job {
    k: State,
    notify_lost: bool,
    /// Its end's output sync is still to run.
    owed: bool,
    /// A sync of its output failed.
    unvouched: bool,
    /// A previous execd spawned it: its status does not arrive here.
    adopted: bool,
}

/// What execd knows; gone with it.
#[derive(Clone, Debug, Default, PartialEq, Eq, Hash)]
struct Execd {
    job: Option<Job>,
    /// A change of the job's life whose save has not run.
    save_due: bool,
    /// The row the log says (`Log::base`).
    base: Option<Row>,
    repair: bool,
    sync_repair: bool,
    unwritten: bool,
    unsynced: bool,
    /// A sync pass is asked for.
    asked: bool,
    /// A sync pass is running; whether something was written since it began.
    pass: Option<bool>,
}

#[derive(Clone, Debug, PartialEq, Eq, Hash)]
struct St {
    // The world.
    spawned: bool,
    running: bool,
    boot: u8,
    cache: Files,
    disk: Files,
    /// A failed sync dropped pages of the ledger: they will not reach the disk.
    dropped: bool,
    /// The job's output, all of it, in the page cache and on the disk.
    out_cache: bool,
    out_disk: bool,
    out_dropped: bool,
    // What a caller was told, and what has happened.
    /// The start was answered with its row written.
    told_start: bool,
    /// The end's status was written.
    told_end: bool,
    machine_lost: bool,
    faults: u8,
    crashes: u8,
    execd: Option<Execd>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
enum A {
    // The job.
    Start,
    Exit,
    // execd.
    End,
    /// `full`: the log has outgrown the table.
    Save {
        full: bool,
        ok: bool,
    },
    SyncOutput {
        ok: bool,
    },
    PassBegin,
    PassEnd {
        ok: bool,
    },
    Restart,
    // The environment.
    Writeback,
    WritebackOutput,
    Die,
    /// execd dies in the middle of an append.
    DieAppending,
    PowerLoss,
}

/// Whether `a` is a step execd takes on its own, or the job's: what fairness lets happen.
fn progress(a: A) -> bool {
    match a {
        A::Exit | A::End | A::PassBegin | A::Restart => true,
        A::Save { ok, .. } | A::SyncOutput { ok } | A::PassEnd { ok } => ok,
        A::Start | A::Writeback | A::WritebackOutput => false,
        A::Die | A::DieAppending | A::PowerLoss => false,
    }
}

/// `jobs::entries`: the row of a job.
fn row(j: &Job, boot: u8) -> Row {
    let ended = match j.k.phase {
        Phase::Ended { code, .. } => Some(code),
        _ => None,
    };
    let notify = kernel::notify_record(j.k.notify, j.notify_lost);
    let says = persist::says_ended(j.owed, j.unvouched, false);
    let code = match (&j.k.phase, ended) {
        (_, Some(code)) if says => Some(code),
        (_, Some(code)) => persist::unended_status(code),
        (&Phase::Exited { code, .. }, None) => Some(code),
        _ => None,
    };
    Row {
        ended: ended.is_some() && says,
        code,
        notify,
        boot,
    }
}

/// `Entry::state`: the kernel state a row saved.
fn state(r: Row) -> State {
    let phase = match (r.ended, r.code) {
        (true, code) => Phase::Ended {
            pgid: PGID,
            code: code.unwrap_or(0),
            signal: None,
            at: 0,
            shell_told: false,
        },
        (false, _) => Phase::Running { pgid: PGID },
    };
    State {
        phase,
        claim: Claim::Kept {
            num: None,
            kind: None,
        },
        seen: 0,
        removed: false,
        started: 0,
        term: Term::No,
        notify: false,
        stop_owed: false,
    }
}

/// `Ledger::save`.
fn save(s: &mut St, full: bool, ok: bool) {
    let boot = s.boot;
    let Some(e) = &mut s.execd else { return };
    let new = e.job.as_ref().map(|j| row(j, boot));
    e.save_due = false;
    e.repair |= std::mem::take(&mut e.sync_repair);
    let way = persist::write_way(e.repair, true, false, full, new == e.base);
    if way == Write::Nothing {
        return;
    }
    if !ok {
        // `Ledger::lost`. A failed append leaves part of its record; a failed fold, the old files.
        s.cache.torn |= way == Write::Append;
        e.repair = true;
        e.unwritten = true;
        return;
    }
    if way == Write::Fold {
        s.cache = Files {
            row: new,
            torn: false,
        };
        s.dropped = false;
        e.repair = false;
        e.unwritten = false;
    } else if !s.cache.torn {
        s.cache.row = new;
    }
    e.base = new;
    if persist::sync_runs() {
        e.asked = true;
    }
    if let Some(wrote) = &mut e.pass {
        *wrote = true;
    }
}

/// `jobs::recover`, on what the page cache holds.
fn restart(s: &mut St) {
    let mut e = Execd {
        repair: persist::load_repair(s.cache.torn, s.cache.row.is_none()),
        base: s.cache.row,
        save_due: true,
        ..Execd::default()
    };
    if let Some(r) = s.cache.row {
        let same_boot = r.boot == s.boot;
        let mut was = state(r);
        if persist::status_stands(!r.ended, same_boot, r.code.is_some())
            && let Some(code) = r.code
        {
            kernel::step(&mut was, Ev::ShellExit { code, signal: None });
        }
        let alive = kernel::alive_in_boot(same_boot, !r.ended && s.running);
        let (k, how, _) = kernel::recover(was, alive, Keeper::NotTerminal, 1, false);
        if how != Recovery::Drop {
            let unvouched = persist::found_over_unvouched(r.ended, k.ended(), true);
            e.job = Some(Job {
                k,
                notify_lost: r.notify,
                // `recover` syncs it all the same.
                owed: unvouched,
                unvouched,
                adopted: true,
            });
        }
    }
    s.execd = Some(e);
}

fn die(s: &mut St) {
    s.crashes -= 1;
    s.execd = None;
}

struct Persists;

impl Model for Persists {
    type State = St;
    type Action = A;

    fn init_states(&self) -> Vec<St> {
        vec![St {
            spawned: false,
            running: false,
            boot: 0,
            cache: Files::default(),
            disk: Files::default(),
            dropped: false,
            out_cache: false,
            out_disk: false,
            out_dropped: false,
            told_start: false,
            told_end: false,
            machine_lost: false,
            faults: FAULTS,
            crashes: CRASHES,
            execd: Some(Execd::default()),
        }]
    }

    fn actions(&self, s: &St, out: &mut Vec<A>) {
        let faulty = s.faults > 0;
        if s.running {
            out.push(A::Exit);
        }
        if !s.dropped && s.disk != s.cache {
            out.push(A::Writeback);
        }
        if !s.out_dropped && s.out_disk != s.out_cache {
            out.push(A::WritebackOutput);
        }
        if s.crashes > 0 {
            out.push(A::PowerLoss);
        }
        let Some(e) = &s.execd else {
            out.push(A::Restart);
            return;
        };
        if s.crashes > 0 {
            out.push(A::Die);
        }
        if !s.spawned {
            out.push(A::Start);
        }
        if let Some(j) = &e.job {
            // The supervisor saw the group empty.
            if !j.k.ended() && !s.running {
                out.push(A::End);
            }
            // `settle`: the end is saved, then the output synced.
            if j.owed && j.k.ended() && !e.save_due {
                out.push(A::SyncOutput { ok: true });
                if faulty {
                    out.push(A::SyncOutput { ok: false });
                }
            }
        }
        if e.save_due || persist::retries(e.unwritten, e.unsynced) {
            for full in [false, true] {
                out.push(A::Save { full, ok: true });
                if faulty {
                    out.push(A::Save { full, ok: false });
                }
            }
            if s.crashes > 0 {
                out.push(A::DieAppending);
            }
        }
        if e.asked && e.pass.is_none() {
            out.push(A::PassBegin);
        }
        if e.pass.is_some() {
            out.push(A::PassEnd { ok: true });
            if faulty {
                out.push(A::PassEnd { ok: false });
            }
        }
    }

    fn next_state(&self, last: &St, a: A) -> Option<St> {
        let mut s = last.clone();
        match a {
            A::Start => {
                let e = s.execd.as_mut()?;
                let mut k = State::new(0, false, None);
                kernel::step(&mut k, Ev::Spawned { pgid: PGID });
                k.notify = true;
                e.job = Some(Job {
                    k,
                    notify_lost: false,
                    owed: false,
                    unvouched: false,
                    adopted: false,
                });
                e.save_due = true;
                s.spawned = true;
                s.running = true;
            }
            A::Exit => {
                s.running = false;
                s.out_cache = true;
            }
            A::End => {
                let e = s.execd.as_mut()?;
                let j = e.job.as_mut()?;
                let code = match j.k.phase {
                    Phase::Exited { code, .. } => code,
                    _ if j.adopted => kernel::LOST_CODE,
                    _ => CODE,
                };
                let ev = Ev::GroupEmpty {
                    code,
                    signal: None,
                    now: 1,
                };
                kernel::step(&mut j.k, ev);
                // The ledger is enabled: the sync is owed.
                j.owed = true;
                e.save_due = true;
            }
            A::Save { full, ok } => {
                s.faults -= u8::from(!ok);
                save(&mut s, full, ok);
                let written = ok && s.execd.as_ref().is_some_and(|e| !e.unwritten);
                if written && let Some(r) = s.execd.as_ref().and_then(|e| e.base) {
                    s.told_start = true;
                    s.told_end |= r.code == Some(CODE);
                }
            }
            A::SyncOutput { ok } => {
                if ok {
                    s.out_disk |= s.out_cache && !s.out_dropped;
                } else {
                    s.faults -= 1;
                    s.out_dropped = true;
                }
                let e = s.execd.as_mut()?;
                let j = e.job.as_mut()?;
                j.owed = false;
                j.unvouched |= !ok;
                e.save_due = true;
            }
            A::PassBegin => {
                let e = s.execd.as_mut()?;
                e.asked = false;
                e.pass = Some(false);
            }
            A::PassEnd { ok } => {
                let e = s.execd.as_mut()?;
                let wrote = e.pass.take()?;
                if !ok {
                    s.faults -= 1;
                    s.dropped = true;
                } else if !wrote && !s.dropped {
                    // What was written since it began is the next pass's.
                    s.disk = s.cache;
                }
                match persist::sync_verdict(ok, e.sync_repair) {
                    Synced::Durable => e.unsynced = false,
                    Synced::Owed => {}
                    Synced::Failed => {
                        e.sync_repair = true;
                        e.unsynced = true;
                    }
                }
            }
            A::Restart => restart(&mut s),
            A::Writeback => s.disk = s.cache,
            A::WritebackOutput => s.out_disk = s.out_cache,
            A::Die => die(&mut s),
            A::DieAppending => {
                s.cache.torn = true;
                die(&mut s);
            }
            A::PowerLoss => {
                die(&mut s);
                s.boot += 1;
                s.running = false;
                s.cache = s.disk;
                s.out_cache = s.out_disk;
                s.dropped = false;
                s.out_dropped = false;
                s.machine_lost = true;
            }
        }
        (s != *last).then_some(s)
    }

    fn properties(&self) -> Vec<Property<Self>> {
        fn job(s: &St) -> Option<&Job> {
            s.execd.as_ref()?.job.as_ref()
        }
        fn status(j: &Job) -> Option<i32> {
            match j.k.phase {
                Phase::Ended { code, .. } => Some(code),
                _ => None,
            }
        }
        vec![
            Property::always("a job told saved is there after execd dies", |_, s: &St| {
                s.execd.is_none() || !s.told_start || s.machine_lost || job(s).is_some()
            }),
            Property::always("a status saved stands after execd dies", |_, s: &St| {
                !s.told_end || s.machine_lost || job(s).and_then(status).is_none_or(|c| c == CODE)
            }),
            Property::always("a status vouches for the output to its end", |_, s: &St| {
                // Anything but the lost status says the job's output is all there.
                job(s)
                    .and_then(status)
                    .is_none_or(|c| c == kernel::LOST_CODE || s.out_cache)
            }),
            Property::always("an owed callback is not forgotten", |_, s: &St| {
                job(s).is_none_or(|j| kernel::notify_record(j.k.notify, j.notify_lost))
            }),
            Property::always("left to itself, the disk holds the table", |m, s: &St| {
                let mut actions = Vec::new();
                m.actions(s, &mut actions);
                if actions
                    .into_iter()
                    .any(|a| progress(a) && m.next_state(s, a).is_some())
                {
                    return true;
                }
                let Some(j) = job(s) else { return true };
                let Some(r) = s.disk.row else { return false };
                let ended = status(j);
                r.notify
                    // Said ended only over output that is on the disk, and said so wherever this execd saw it
                    // end and every sync of it succeeded.
                    && (!r.ended || (ended.is_some() && s.out_disk))
                    && (r.ended || ended.is_none() || j.unvouched)
                    && ended.is_none_or(|c| r.code.unwrap_or(kernel::LOST_CODE) == c)
            }),
            Property::sometimes("a log is cut short", |_, s: &St| s.cache.torn),
            Property::sometimes("a sync drops the ledger's pages", |_, s: &St| s.dropped),
            Property::sometimes("an output is lost and said", |_, s: &St| {
                !s.out_cache && !s.running && job(s).and_then(status) == Some(kernel::LOST_CODE)
            }),
            // What is documented, not promised: a change not yet synced goes with the machine, unsaid.
            Property::sometimes("an unsynced job goes with the machine", |_, s: &St| {
                s.told_start && s.machine_lost && s.execd.is_some() && job(s).is_none()
            }),
        ]
    }
}

#[test]
fn what_execd_told_reaches_the_disk_or_is_said_lost() {
    let started = std::time::Instant::now();
    let checker = Persists.checker().spawn_bfs().join();
    println!(
        "{} states in {:?}",
        checker.unique_state_count(),
        started.elapsed()
    );
    checker.assert_properties();
}

/// Run under a `mut_*` feature: the property that must go red does.
#[test]
fn the_mutation_turns_a_property_red() {
    let red = [
        (cfg!(feature = "mut_ledger_no_retry"), "left to itself"),
        (
            cfg!(feature = "mut_ledger_appends_after_restart"),
            "left to itself",
        ),
        (cfg!(feature = "mut_ledger_sync_skipped"), "left to itself"),
        (
            cfg!(feature = "mut_ledger_appends_past_tail"),
            "left to itself",
        ),
        (
            cfg!(feature = "mut_ledger_appends_after_failure"),
            "left to itself",
        ),
        (
            cfg!(feature = "mut_ledger_sync_clears_debt"),
            "left to itself",
        ),
        (
            cfg!(feature = "mut_end_before_output_synced"),
            "a status vouches",
        ),
        (
            cfg!(feature = "mut_unvouched_output_ended"),
            "a status vouches",
        ),
        (
            cfg!(feature = "mut_recover_drops_announced_status"),
            "a status saved",
        ),
        (
            cfg!(feature = "mut_recover_trusts_unsynced_status"),
            "a status vouches",
        ),
        (
            cfg!(feature = "mut_recover_vouches_found_over"),
            "a status vouches",
        ),
    ];
    let checker = Persists.checker().spawn_bfs().join();
    for (_, name) in red.into_iter().filter(|(on, _)| *on) {
        let p = Persists
            .properties()
            .into_iter()
            .find(|p| p.name.starts_with(name))
            .unwrap();
        let path = checker
            .discovery(p.name)
            .unwrap_or_else(|| panic!("`{}` did not go red", p.name));
        println!("red: `{}` {:?}", p.name, path.into_actions());
    }
}

/// The model proves nothing of a decision the shell does not take from the kernel.
#[test]
fn production_calls_the_kernel() {
    let ledger = include_str!("../src/ledger.rs");
    let jobs = include_str!("../src/jobs.rs");
    for needle in [
        "persist::write_way(",
        "persist::load_repair(",
        "persist::sync_runs()",
        "persist::sync_verdict(",
        "persist::retries(",
        "persist::unended_status",
    ] {
        assert!(
            ledger.contains(needle),
            "ledger.rs no longer calls {needle}"
        );
    }
    for needle in [
        "persist::says_ended(",
        "persist::status_stands(",
        "persist::found_over_unvouched(",
    ] {
        assert!(jobs.contains(needle), "jobs.rs no longer calls {needle}");
    }
}
