//! Stateright model of K4, the conditional file write: `file_kernel::decide`, the function production calls,
//! under concurrent REST writers and a writer outside execd.
//!
//! Two things are kept apart, as `docs/rest/DESIGN.md` K4 asks:
//!
//! - the **world**: the file on the disk, as an ETag version (`0` = no file). Anyone may change it: a REST
//!   writer by committing, and, when the configuration allows, a writer outside execd at any moment;
//! - each writer's **belief**: the ETag it read after taking the path's lock. The kernel decides on the belief
//!   alone; it is never told the world.
//!
//! The model owns the environment (the lock, the disk, the outside writer) and performs what the kernel's verdict
//! names. It restates no decision: a writer commits exactly when `decide(belief, conditions)` says `Commit`.
//!
//! ## Properties
//!
//! - K4a **one winner**: among REST writers that hold the same `If-Match` ETag (or race on `If-None-Match: *`
//!   for a file that is not there), at most one commits.
//! - K4b **no commit on a tag not held**: an `If-Match` write commits only to a file whose ETag it listed, as
//!   the writer saw it.
//! - K4c **no REST writer overwrites another's unseen commit**: with no outside writer, the world at commit is
//!   the world the writer read.
//! - K4d (liveness, a lock handed on): every writer ends (committed or refused), under the lock being released.
//! - K4e (documented non-guarantee): with an outside writer, a commit CAN overwrite a change made between the
//!   writer's read and its commit. The model finds the trace: execd promises one winner among REST writers
//!   and nothing about writers outside it.
//!
//! `the_mutation_turns_its_property_red` runs the kernel with `mut_file_commit_ignores_if_match` (it skips the
//! `If-Match` test) and expects K4b red, alone. K4a cannot be: it speaks of writers that read the same file, and
//! under the lock the second reads only after the first has committed, so it reads another version. What the
//! mutation loses is that the second is then refused, which is K4b. (For K4a to go red two writers would have to
//! be between their read and their commit at once: the model's lock, as execd's, lets one; that execd's does is
//! K5a's subject.)

#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

use execd::file_kernel::{Conditions, Verdict, decide};
use stateright::{Checker, Model, Property};

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
enum Phase {
    /// Has not asked for the lock.
    Idle,
    /// Holds the lock and has not read the file.
    Locked,
    /// Holds the lock and read this ETag version (`0` = no file).
    Read(u8),
    Committed,
    Refused,
}

#[derive(Clone, Debug, PartialEq, Eq, Hash)]
struct St {
    /// The file on the disk: an ETag version, `0` for none.
    world: u8,
    /// The next version a commit or an outside write makes.
    next: u8,
    lock: Option<usize>,
    phases: Vec<Phase>,
    /// What the file was when each committed writer read it, and when it committed.
    read_at: Vec<u8>,
    outside_writes: u8,
    /// Set when a commit overwrote a change made after the writer's read.
    overwrote_unseen: bool,
    /// Set when an `If-Match` write committed although the tag it read was not one it listed.
    committed_unlisted: bool,
}

#[derive(Clone, Debug)]
struct Cfg {
    world: u8,
    /// Each writer's conditions: the `If-Match` version, or `None`; and `If-None-Match: *`.
    writers: Vec<(Option<u8>, bool)>,
    outside: u8,
}

fn tag(v: u8) -> String {
    format!("\"v{v}\"")
}

impl Cfg {
    fn conditions(&self, w: usize) -> Conditions {
        let (m, none_match) = self.writers[w];
        Conditions {
            if_match: m.map(|v| vec![tag(v)]),
            if_none_match: none_match.then(|| vec!["*".to_owned()]),
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Hash)]
enum Act {
    Lock(usize),
    Read(usize),
    Decide(usize),
    Outside,
}

impl Model for Cfg {
    type State = St;
    type Action = Act;

    fn init_states(&self) -> Vec<St> {
        vec![St {
            world: self.world,
            next: self.world.max(1) + 1,
            lock: None,
            phases: vec![Phase::Idle; self.writers.len()],
            read_at: vec![0; self.writers.len()],
            outside_writes: 0,
            overwrote_unseen: false,
            committed_unlisted: false,
        }]
    }

    fn actions(&self, s: &St, out: &mut Vec<Act>) {
        for (w, p) in s.phases.iter().enumerate() {
            match p {
                Phase::Idle if s.lock.is_none() => out.push(Act::Lock(w)),
                Phase::Locked => out.push(Act::Read(w)),
                Phase::Read(_) => out.push(Act::Decide(w)),
                _ => {}
            }
        }
        if s.outside_writes < self.outside {
            out.push(Act::Outside);
        }
    }

    fn next_state(&self, s: &St, a: Act) -> Option<St> {
        let mut n = s.clone();
        match a {
            Act::Lock(w) => {
                n.lock = Some(w);
                n.phases[w] = Phase::Locked;
            }
            Act::Read(w) => {
                n.phases[w] = Phase::Read(s.world);
                n.read_at[w] = s.world;
            }
            Act::Decide(w) => {
                let Phase::Read(belief) = s.phases[w] else {
                    return None;
                };
                let cond = self.conditions(w);
                let current = (belief != 0).then(|| tag(belief));
                match decide(current.as_deref(), &cond) {
                    Verdict::Commit => {
                        if let Some(v) = self.writers[w].0
                            && belief != v
                        {
                            n.committed_unlisted = true;
                        }
                        if s.world != belief {
                            n.overwrote_unseen = true;
                        }
                        n.world = s.next;
                        n.next += 1;
                        n.phases[w] = Phase::Committed;
                    }
                    Verdict::Refuse => n.phases[w] = Phase::Refused,
                }
                n.lock = None;
            }
            Act::Outside => {
                n.world = s.next;
                n.next += 1;
                n.outside_writes += 1;
            }
        }
        Some(n)
    }

    fn properties(&self) -> Vec<Property<Self>> {
        vec![
            Property::always("K4a one winner per held tag", |m: &Cfg, s: &St| {
                // Writers with the same conditions that all read the same file: at most one commits.
                let committed = |w: usize| s.phases[w] == Phase::Committed;
                (0..m.writers.len()).all(|a| {
                    (a + 1..m.writers.len()).all(|b| {
                        let racing = m.writers[a] == m.writers[b]
                            && (m.writers[a].0.is_some() || m.writers[a].1)
                            && s.read_at[a] == s.read_at[b];
                        !(racing && committed(a) && committed(b))
                    })
                })
            }),
            Property::always(
                "K4b an If-Match write commits only on a listed tag",
                |_, s: &St| !s.committed_unlisted,
            ),
            Property::always(
                "K4c no REST writer overwrites an unseen change",
                |m: &Cfg, s: &St| m.outside > 0 || !s.overwrote_unseen,
            ),
            Property::sometimes("K4e an outside write is overwritten", |m: &Cfg, s: &St| {
                m.outside > 0 && s.overwrote_unseen
            }),
            Property::eventually("K4d every writer ends", |_, s: &St| {
                s.phases
                    .iter()
                    .all(|p| matches!(p, Phase::Committed | Phase::Refused))
            }),
        ]
    }
}

/// (name, whether a trace was found, whether the property is a `sometimes`).
fn check(cfg: Cfg) -> Vec<(&'static str, bool, bool)> {
    let props = cfg.properties();
    let checker = cfg.checker().spawn_bfs().join();
    props
        .into_iter()
        .map(|p| {
            (
                p.name,
                checker.discovery(p.name).is_some(),
                matches!(p.expectation, stateright::Expectation::Sometimes),
            )
        })
        .collect()
}

/// The properties that failed: an `always` or `eventually` with a counterexample.
fn red(results: &[(&'static str, bool, bool)]) -> Vec<&'static str> {
    results
        .iter()
        .filter(|(_, found, sometimes)| *found && !*sometimes)
        .map(|(n, _, _)| *n)
        .collect()
}

#[test]
fn rest_writers_have_one_winner_and_never_commit_on_a_tag_they_do_not_hold() {
    for cfg in [
        // Two writers, one tag, a file that is there.
        Cfg {
            world: 1,
            writers: vec![(Some(1), false), (Some(1), false)],
            outside: 0,
        },
        // Create-only against a file that is not there.
        Cfg {
            world: 0,
            writers: vec![(None, true), (None, true)],
            outside: 0,
        },
        // Three writers: one holds the tag, one a stale one, one writes unconditionally.
        Cfg {
            world: 1,
            writers: vec![(Some(1), false), (Some(7), false), (None, false)],
            outside: 0,
        },
    ] {
        if cfg!(feature = "mut_file_commit_ignores_if_match") {
            continue;
        }
        let hit = red(&check(cfg.clone()));
        assert!(hit.is_empty(), "{cfg:?}: red {hit:?}");
    }
}

/// K4e: the non-guarantee is a trace the model finds, not a hope: an outside writer between a REST writer's read
/// and its commit is overwritten. `If-Match` still never commits on a tag it does not list.
#[test]
fn an_outside_writer_between_read_and_commit_is_overwritten() {
    if cfg!(feature = "mut_file_commit_ignores_if_match") {
        return;
    }
    let cfg = Cfg {
        world: 1,
        writers: vec![(Some(1), false)],
        outside: 1,
    };
    let r = check(cfg);
    assert!(red(&r).is_empty(), "{r:?}");
    assert!(
        r.iter().any(|(n, found, _)| n.starts_with("K4e") && *found),
        "the overwrite trace: {r:?}"
    );
}

/// The kernel with its `If-Match` test removed (`mut_file_commit_ignores_if_match`) lets a writer holding a stale
/// tag commit: K4a and K4b turn red. Without the feature this test is the green control of the same run.
#[test]
fn the_mutation_turns_its_property_red() {
    let cfg = Cfg {
        world: 1,
        writers: vec![(Some(1), false), (Some(1), false)],
        outside: 0,
    };
    let hit = red(&check(cfg));
    if cfg!(feature = "mut_file_commit_ignores_if_match") {
        assert_eq!(hit, ["K4b an If-Match write commits only on a listed tag"]);
    } else {
        assert!(hit.is_empty(), "{hit:?}");
    }
}

// ---- K5: the path lock the file writes and the archive upload share -------------------------------------------

mod lock {
    use super::{Checker, Model, Property};
    use execd::file_kernel::LockTable;
    use std::path::Path;

    #[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
    pub enum Ph {
        Idle,
        /// Refused with this ticket.
        Waiting(u64),
        Held,
        /// Released, or gave up waiting.
        Done,
    }

    /// Who wants which path: an archive upload to `/D`, writes under and beside it.
    #[derive(Clone, Debug)]
    pub struct Cfg(pub Vec<&'static str>);

    #[derive(Clone, Debug, PartialEq, Eq, Hash)]
    pub struct St {
        /// Production's table: `lock()` and the guard's drop call nothing else.
        table: LockTable,
        phases: Vec<Ph>,
        /// The world's own record of who asked first, among those still waiting.
        queue: Vec<usize>,
        /// A grant went past an earlier waiter that conflicts with it.
        overtaken: bool,
    }

    #[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
    pub enum Act {
        Ask(usize),
        /// The client of a waiter left.
        Leave(usize),
        Release(usize),
    }

    /// The world's own test of a conflict, not the kernel's.
    fn clash(a: &str, b: &str) -> bool {
        Path::new(a).starts_with(b) || Path::new(b).starts_with(a)
    }

    impl Model for Cfg {
        type State = St;
        type Action = Act;

        fn init_states(&self) -> Vec<St> {
            vec![St {
                table: LockTable::new(),
                phases: vec![Ph::Idle; self.0.len()],
                queue: Vec::new(),
                overtaken: false,
            }]
        }

        fn actions(&self, s: &St, out: &mut Vec<Act>) {
            for (i, p) in s.phases.iter().enumerate() {
                match *p {
                    Ph::Idle => out.push(Act::Ask(i)),
                    Ph::Waiting(t) => {
                        // A woken waiter asks again; asking when nothing changed is no transition.
                        if s.table.clone().ask(Some(t), Path::new(self.0[i])).is_ok() {
                            out.push(Act::Ask(i));
                        }
                        out.push(Act::Leave(i));
                    }
                    Ph::Held => out.push(Act::Release(i)),
                    Ph::Done => {}
                }
            }
        }

        fn next_state(&self, s: &St, a: Act) -> Option<St> {
            let mut n = s.clone();
            match a {
                Act::Ask(i) => {
                    let ticket = match s.phases[i] {
                        Ph::Waiting(t) => Some(t),
                        _ => None,
                    };
                    match n.table.ask(ticket, Path::new(self.0[i])) {
                        Ok(()) => {
                            let at = n.queue.iter().position(|q| *q == i);
                            let ahead = &n.queue[..at.unwrap_or(n.queue.len())];
                            n.overtaken |= ahead.iter().any(|q| clash(self.0[*q], self.0[i]));
                            n.queue.retain(|q| *q != i);
                            n.phases[i] = Ph::Held;
                        }
                        Err(t) => {
                            if ticket.is_none() {
                                n.queue.push(i);
                            }
                            n.phases[i] = Ph::Waiting(t);
                        }
                    }
                }
                Act::Leave(i) => {
                    let Ph::Waiting(t) = s.phases[i] else {
                        return None;
                    };
                    n.table.leave(t);
                    n.queue.retain(|q| *q != i);
                    n.phases[i] = Ph::Done;
                }
                Act::Release(i) => {
                    n.table.release(Path::new(self.0[i]));
                    n.phases[i] = Ph::Done;
                }
            }
            Some(n)
        }

        fn properties(&self) -> Vec<Property<Self>> {
            vec![
                Property::always(
                    "K5a no two holders of one path, an ancestor or a descendant",
                    |m: &Cfg, s: &St| {
                        let held: Vec<usize> = (0..m.0.len())
                            .filter(|i| s.phases[*i] == Ph::Held)
                            .collect();
                        held.iter()
                            .all(|a| held.iter().all(|b| a == b || !clash(m.0[*a], m.0[*b])))
                    },
                ),
                Property::eventually("K5b every request gets its turn", |_, s: &St| {
                    s.phases.iter().all(|p| *p == Ph::Done)
                }),
                // What makes K5b hold for a waiter however many later requests arrive.
                Property::always("K5c no grant passes an earlier waiter", |_, s: &St| {
                    !s.overtaken
                }),
            ]
        }
    }

    pub fn red(cfg: Cfg) -> Vec<&'static str> {
        let props = cfg.properties();
        let c = cfg.checker().spawn_bfs().join();
        props
            .into_iter()
            .filter(|p| c.discovery(p.name).is_some())
            .map(|p| p.name)
            .collect()
    }
}

/// K5: a write under `/D`, an upload to `/D`, a later write under it and a sibling `/E`, asking in every order,
/// waiters giving up at any point. The table production holds never grants a path with its ancestor or
/// descendant, never lets a request pass an earlier conflicting waiter, and grants every request in the end.
#[test]
fn an_upload_and_the_writes_under_it_never_hold_the_lock_together() {
    let hit = lock::red(lock::Cfg(vec!["/x/D/sub/f", "/x/D", "/x/D/g", "/x/E"]));
    if cfg!(feature = "mut_lock_ignores_descendants") {
        assert!(
            hit.contains(&"K5a no two holders of one path, an ancestor or a descendant"),
            "{hit:?}"
        );
    } else if cfg!(feature = "mut_lock_overtakes") {
        assert!(
            hit.contains(&"K5c no grant passes an earlier waiter"),
            "{hit:?}"
        );
    } else {
        assert!(hit.is_empty(), "{hit:?}");
    }
}

// ---- K5: an upload that is over is never run again --------------------------------------------------------------

mod replay {
    use super::{Checker, Model, Property};
    use execd::file_kernel::{archive_over, archive_replays, archive_syncs_removal};

    /// Where `archive/journal.rs` `retire` is.
    #[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
    pub enum At {
        Rename,
        Remove,
        SyncRemoval,
        Decide,
        Released,
    }

    /// The disk and execd around one committed upload (`archive/journal.rs`: `finish`, `retire`, `recover`). Each step
    /// is one the code takes, in its order; the rename, the removal and either sync may fail, and execd or the machine
    /// may die between any two. The lock is held from the commit until the answer, and again by `recover` before the
    /// first request. The world is apart from what execd saw: what a power loss leaves of the record and the stage is
    /// only what was synced, or what the kernel happened to write back.
    #[derive(Clone, Debug, PartialEq, Eq, Hash)]
    pub struct S {
        record: bool,
        stage: bool,
        /// Whether each is still there after a power loss. The record was synced before the apply began.
        record_disk: bool,
        stage_disk: bool,
        alive: bool,
        at: At,
        renamed: bool,
        /// The stage is gone from its name: renamed now or before.
        gone: bool,
        rename_synced: bool,
        record_gone: bool,
        removal_synced: bool,
        /// The upload was answered and its lock released.
        over: bool,
        /// A later write to the path (a new file, or the deletion of a directory the apply made) has been
        /// acknowledged and is there.
        newer: bool,
        /// The upload ran again after it was over.
        ran_again: bool,
    }

    #[derive(Clone, Copy, Debug, PartialEq)]
    pub enum A {
        /// The stage is renamed away (and its parent's sync works or not), or the rename fails.
        Rename {
            synced: bool,
        },
        RenameFails,
        Remove(bool),
        SyncRemoval(bool),
        /// The kernel says whether the upload is over: the lock is released, or the retirement is tried again.
        Decide,
        Write,
        Writeback,
        Crash,
        PowerLoss {
            keeps_newer: bool,
        },
        /// A new execd: `recover`.
        Start,
    }

    pub struct M;

    impl Model for M {
        type State = S;
        type Action = A;

        fn init_states(&self) -> Vec<S> {
            vec![S {
                record: true,
                stage: true,
                record_disk: true,
                stage_disk: true,
                alive: true,
                at: At::Rename,
                renamed: false,
                gone: false,
                rename_synced: false,
                record_gone: false,
                removal_synced: false,
                over: false,
                newer: false,
                ran_again: false,
            }]
        }

        fn actions(&self, s: &S, out: &mut Vec<A>) {
            out.push(A::Writeback);
            for keeps_newer in [false, true] {
                out.push(A::PowerLoss { keeps_newer });
            }
            if !s.alive {
                out.push(A::Start);
                return;
            }
            out.push(A::Crash);
            match s.at {
                At::Rename => out.extend([
                    A::Rename { synced: true },
                    A::Rename { synced: false },
                    A::RenameFails,
                ]),
                At::Remove => out.extend([A::Remove(true), A::Remove(false)]),
                At::SyncRemoval => out.extend([A::SyncRemoval(true), A::SyncRemoval(false)]),
                At::Decide => out.push(A::Decide),
                At::Released => out.push(A::Write),
            }
        }

        fn next_state(&self, s: &S, a: A) -> Option<S> {
            let mut n = s.clone();
            match a {
                A::Rename { synced } => {
                    n.renamed = n.stage;
                    n.gone = true;
                    n.stage = false;
                    n.rename_synced = n.renamed && synced;
                    n.stage_disk &= !n.rename_synced;
                    n.at = At::Remove;
                }
                A::RenameFails => {
                    n.renamed = false;
                    n.gone = !n.stage;
                    n.rename_synced = false;
                    n.at = At::Remove;
                }
                A::Remove(ok) => {
                    n.record &= !ok;
                    n.record_gone = !n.record;
                    n.at = if n.record_gone && archive_syncs_removal(n.renamed, n.rename_synced) {
                        At::SyncRemoval
                    } else {
                        At::Decide
                    };
                }
                A::SyncRemoval(ok) => {
                    n.removal_synced = ok;
                    n.record_disk &= !ok;
                    n.at = At::Decide;
                }
                A::Decide => {
                    if !n.gone && n.record_gone {
                        n.stage = false;
                    }
                    if archive_over(n.renamed, n.rename_synced, n.record_gone, n.removal_synced) {
                        n.over = true;
                        n.at = At::Released;
                    } else {
                        n.at = At::Rename;
                        n.removal_synced = false;
                    }
                }
                A::Write => n.newer = true,
                A::Writeback => {
                    n.record_disk = n.record;
                    n.stage_disk = n.stage;
                }
                A::Crash => n.alive = false,
                A::PowerLoss { keeps_newer } => {
                    n.alive = false;
                    n.record = n.record_disk;
                    n.stage = n.stage_disk;
                    n.newer &= keeps_newer;
                }
                A::Start => {
                    n.alive = true;
                    n.renamed = false;
                    n.rename_synced = false;
                    n.record_gone = false;
                    n.removal_synced = false;
                    n.at = if n.record { At::Rename } else { At::Released };
                    // The roll-forward, then it is retired like any apply.
                    if n.record && archive_replays(true, n.stage) {
                        n.ran_again |= n.over;
                    }
                }
            }
            (n != *s).then_some(n)
        }

        fn properties(&self) -> Vec<Property<Self>> {
            vec![
                // P5 and P6 at once: a later write is never replayed over, and an upload answered in an error never
                // changes anything afterwards.
                Property::always(
                    "K5c an upload that is over is never run again",
                    |_, s: &S| !s.ran_again,
                ),
                Property::sometimes("a record outlives its answer", |_, s: &S| {
                    s.record && s.newer
                }),
                Property::sometimes(
                    "an upload is over with its stage never renamed",
                    |_, s: &S| s.over && !s.renamed,
                ),
            ]
        }
    }

    pub fn red() -> (bool, bool) {
        let c = M.checker().spawn_bfs().join();
        println!("{} states", c.unique_state_count());
        (
            c.discovery("K5c an upload that is over is never run again")
                .is_some(),
            c.discovery("a record outlives its answer").is_some()
                && c.discovery("an upload is over with its stage never renamed")
                    .is_some(),
        )
    }
}

/// K5: whatever fails and wherever execd or the machine dies, no restart runs an upload that was over: `recover`'s
/// `archive_replays` needs the stage, and `retire`'s `archive_over` holds the path until a power loss cannot bring
/// both the record and the stage back.
#[test]
fn an_upload_that_is_over_is_never_run_again() {
    let (ran_again, reached) = replay::red();
    assert!(reached, "the model never gets there");
    assert_eq!(
        ran_again,
        cfg!(feature = "mut_archive_replay_ignores_stage")
            || cfg!(feature = "mut_archive_retire_trusts_unsynced")
    );
}
