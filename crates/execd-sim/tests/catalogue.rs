//! The bug catalogue's seed: every bug of the December 2026 audits, and for each one a promise
//! covers, the history it produces, which that promise must reject. A bug no promise covers says why.
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

mod support;

use std::collections::BTreeSet;

use execd_sim::coverage::{Coverage, strikes};
use execd_sim::generate::generate;
use execd_sim::history::{Answer, Event, Fault, FileKind, Leftover, Meta, Op, PointFault, Witness};
use execd_sim::ops::OpKind;
use execd_sim::oracle::Promise::{self, P1, P2, P3, P4, P5, P6, P7, P8, P10, P11, P12};
use execd_sim::plan::{Act, ClientFault, JobFault, Plan, Thing};
use execd_sim::sweep::{Outside, Strike, combos, plan};
use support::universe::universe;
use support::*;

enum Covered {
    By(Promise, fn() -> H),
    No(&'static str),
}
use Covered::{By, No};

/// `R`: the first audit's findings. `U`: the second's.
const BUGS: &[(&str, &str, Covered)] = &[
    (
        "R1",
        "a start whose client hangs up after the spawn has no supervisor",
        By(P1, unsupervised),
    ),
    (
        "R1b",
        "a kill whose client hangs up sends SIGTERM and never SIGKILL",
        By(P2, half_stop),
    ),
    (
        "R2",
        "a disk write under a job's lock freezes the server",
        By(P7, frozen),
    ),
    (
        "R3",
        "a job that reopens its stderr erases output, with no gap",
        By(P3, truncated),
    ),
    (
        "R4",
        "a restart drops an ended job's output and answers done",
        By(P3, restart_drops_output),
    ),
    (
        "R4b",
        "a restart forgets the callback a job owes",
        By(P10, callback_forgotten),
    ),
    (
        "R5",
        "nothing restarts an execd that stops answering",
        No("layer 4: a duty of what runs execd, in Beyond"),
    ),
    (
        "R6",
        "execd is memory-throttled with the commands it must stop",
        No("layer 4: the cgroup layout of the guest, in Beyond"),
    ),
    (
        "R7",
        "a disconnected one-shot sleeps on the runtime thread",
        By(P7, frozen),
    ),
    (
        "R7b",
        "a cgroup that cannot be removed is leaked in silence",
        By(P8, cgroup_left),
    ),
    (
        "R8",
        "a journal append that failed corrupts what a restart serves",
        By(P3, journal_corrupt),
    ),
    (
        "R9a",
        "a spool read error counts as the end of the output",
        By(P3, truncated),
    ),
    (
        "R9b",
        "a start whose row was not saved is answered 200, and a restart drops the job",
        By(P10, job_gone),
    ),
    (
        "R9c",
        "a spool that cannot be removed is left, silently",
        By(P8, file_left),
    ),
    (
        "R10a",
        "retention keeps output past its age across a sleep",
        No(
            "a unit test of the age arithmetic of retention, wall clock against timer; keeping longer breaks no promise",
        ),
    ),
    (
        "R10b",
        "a retire lease can refuse requests after a sleep",
        By(P7, lease_outlives_sleep),
    ),
    (
        "U1",
        "a failed archive apply is replayed over newer data at the next start",
        By(P6, replayed_apply),
    ),
    (
        "U2",
        "a recursive delete of a deep tree aborts execd",
        By(P7, died),
    ),
    (
        "U3",
        "a write by root gives the file to root",
        By(P11, owner_taken),
    ),
    (
        "U4",
        "one upload's quadratic path check freezes every request",
        By(P7, frozen),
    ),
    (
        "U5",
        "512 uploads waiting for bodies stop every file operation",
        By(P7, files_stuck),
    ),
    (
        "U6",
        "a FIFO holds a search or list thread for good",
        By(P8, thread_left),
    ),
    (
        "U7",
        "list and stat keep working after their client leaves",
        By(P8, work_left),
    ),
    (
        "U8",
        "a /proc file reads as empty, with 200",
        By(P11, proc_empty),
    ),
    (
        "U9",
        "an abandoned terminal write types protocol bytes into the terminal",
        By(P11, protocol_typed),
    ),
    (
        "U10",
        "the lock key folds `..` as text, so two conditional writers both win",
        By(P5, two_winners),
    ),
    (
        "U11",
        "later writes overtake a waiting upload, which can starve",
        By(P12, overtaken),
    ),
    ("U12", "an upload to a long name is 500", By(P7, long_name)),
    (
        "U13",
        "a file write replaces a FIFO with a regular file",
        By(P11, fifo_replaced),
    ),
    (
        "U14",
        "a bad EXECD_TERMINALS_MAX is ignored",
        No("a unit test of config.rs"),
    ),
    // Not bugs of the audits' count, and reproduced since: what P4 and P5 are for.
    (
        "K1",
        "a retry after a restart runs a keyed command a second time",
        By(P4, ran_twice),
    ),
    (
        "F1",
        "a completed write is undone by an older one",
        By(P5, stale_read),
    ),
    // Found by `job_model`'s `CRASHES`, and unfixed.
    (
        "K2",
        "without a cgroup, an unkeyed start cut off by a crash runs on, unlisted",
        By(P1, unlisted_after_crash),
    ),
    // `mut_adopted_status_lost` puts it back.
    (
        "K3",
        "a job that lives through a restart ends -1, not with its own status",
        By(P10, adopted_status_lost),
    ),
];

fn unsupervised() -> H {
    let mut h = H::default();
    let id = h.send(start("r1", None));
    h.left(id);
    h.ran("r1", 10);
    h.exited("r1", 0);
    h.settle(&[("r1", &[])], &[("r1", None)]);
    h
}

fn half_stop() -> H {
    let mut h = H::default();
    h.start("r1", None);
    h.ran("r1", 10);
    let id = h.send(stop("r1"));
    h.saw(Witness::Signalled { run: "r1".into() });
    h.left(id);
    h.settle(&[("r1", &[10])], &[("r1", None)]);
    h
}

fn frozen() -> H {
    let mut h = H::default();
    h.start("r1", None);
    h.events.push(Event::Injected {
        id: 1,
        point: "journal.append".into(),
        fault: PointFault::Hold,
    });
    h.probe(None);
    h.settle(&[("r1", &[])], &[("r1", Some(0))]);
    h
}

fn truncated() -> H {
    let mut h = H::default();
    h.start("r1", None);
    h.wrote("r1", "aaa\n");
    h.wrote("r1", "bbb\n");
    h.exited("r1", 0);
    h.output("r1", 0, 0, "aaa\n", true);
    h.settle(&[("r1", &[])], &[("r1", Some(0))]);
    h
}

fn restart_drops_output() -> H {
    let mut h = H::default();
    h.start("r1", None);
    h.wrote("r1", "1\n2\n");
    h.exited("r1", 0);
    h.output("r1", 0, 0, "1\n", false);
    h.events.push(Event::Fault(Fault::RestartExecd));
    // A client that had read two bytes attaches there, and is told it has everything.
    h.output("r1", 2, 2, "", true);
    h.settle(&[("r1", &[])], &[("r1", Some(0))]);
    h
}

fn callback_forgotten() -> H {
    let mut h = H::default();
    h.start("r1", None);
    h.call(
        Op::Keep {
            run: "r1".into(),
            notify: true,
        },
        Answer::Ok,
    );
    h.events.push(Event::Fault(Fault::RestartExecd));
    h.exited("r1", 0);
    h.settle(&[("r1", &[])], &[("r1", Some(0))]);
    h
}

fn adopted_status_lost() -> H {
    let mut h = H::default();
    h.start("r1", None);
    h.events.push(Event::Fault(Fault::RestartExecd));
    h.exited("r1", 7);
    h.settle(&[("r1", &[])], &[("r1", Some(-1))]);
    h
}

fn cgroup_left() -> H {
    leftover(Leftover::Cgroup("job-1".into()))
}

fn file_left() -> H {
    leftover(Leftover::File("spool/1/out".into()))
}

fn thread_left() -> H {
    leftover(Leftover::Thread("search blocked in open".into()))
}

fn work_left() -> H {
    leftover(Leftover::InFlight(1))
}

fn leftover(what: Leftover) -> H {
    let mut h = H::default();
    h.call(Op::List, Answer::Rows(Vec::new()));
    h.settle_with(&[], &[], vec![what]);
    h
}

fn journal_corrupt() -> H {
    let mut h = H::default();
    h.start("r1", None);
    h.wrote("r1", "1\n2\n3\n");
    h.output("r1", 0, 0, "1\n2\n", false);
    h.events.push(Event::Fault(Fault::RestartExecd));
    h.output("r1", 4, 4, "2\n", false);
    h.settle(&[("r1", &[])], &[("r1", Some(0))]);
    h
}

fn job_gone() -> H {
    let mut h = H::default();
    h.start("r1", None);
    h.ran("r1", 10);
    h.events.push(Event::Fault(Fault::KillExecd));
    h.settle(&[("r1", &[])], &[]);
    h
}

fn replayed_apply() -> H {
    let mut h = H::default();
    h.call(
        Op::Upload {
            files: vec![("b/f2".into(), "staged".into())],
        },
        failed(&[]),
    );
    h.write("b/f2", "new");
    h.events.push(Event::Fault(Fault::RestartExecd));
    h.read("b/f2", Some("staged"));
    h.settle(&[], &[]);
    h
}

fn died() -> H {
    let mut h = H::default();
    h.send(Op::Delete {
        path: "deep".into(),
    });
    h.saw(Witness::ExecdDied);
    h.settle(&[], &[]);
    h
}

fn files_stuck() -> H {
    let mut h = H::default();
    h.send(write("f", "a"));
    h.saw(Witness::Probe {
        what: "stat".into(),
        took_ms: None,
    });
    h.settle(&[], &[]);
    h
}

fn ran_twice() -> H {
    let mut h = H::default();
    let id = h.send(start("r1", Some("k")));
    h.ran("r1", 10);
    h.left(id);
    h.events.push(Event::Fault(Fault::RestartExecd));
    h.start("r1", Some("k"));
    h.ran("r1", 11);
    h.settle(&[("r1", &[])], &[("r1", Some(0))]);
    h
}

fn stale_read() -> H {
    let mut h = H::default();
    h.write("f", "old");
    h.write("f", "new");
    h.read("f", Some("old"));
    h.settle(&[], &[]);
    h
}

fn unlisted_after_crash() -> H {
    let mut h = H::default();
    let id = h.send(start("r1", None));
    h.ran("r1", 10);
    h.events.push(Event::Fault(Fault::KillExecd));
    h.left(id);
    h.settle(&[("r1", &[10])], &[]);
    h
}

fn lease_outlives_sleep() -> H {
    let mut h = H::default();
    h.events
        .push(Event::Fault(Fault::PauseExecd { ms: 60_000 }));
    h.settle(&[], &[]);
    h.call(
        Op::List,
        Answer::Error {
            code: 503,
            changed: Vec::new(),
            later: Vec::new(),
        },
    );
    h
}

fn long_name() -> H {
    let mut h = H::default();
    h.call(
        Op::Upload {
            files: vec![("n".repeat(240), "a".into())],
        },
        Answer::Error {
            code: 500,
            changed: Vec::new(),
            later: Vec::new(),
        },
    );
    h.settle(&[], &[]);
    h
}

const OWNED: Meta = Meta {
    owner: 65534,
    group: 65534,
    mode: 0o600,
    kind: FileKind::File,
};

fn written_over(before: Meta, after: Meta) -> H {
    let mut h = H::default();
    h.saw(Witness::Meta {
        file: "f".into(),
        meta: before,
    });
    h.write("f", "a");
    h.saw(Witness::Meta {
        file: "f".into(),
        meta: after,
    });
    h.settle(&[], &[]);
    h
}

fn owner_taken() -> H {
    written_over(
        OWNED,
        Meta {
            owner: 0,
            group: 0,
            ..OWNED
        },
    )
}

fn fifo_replaced() -> H {
    let fifo = Meta {
        kind: FileKind::Fifo,
        ..OWNED
    };
    written_over(fifo, OWNED)
}

fn proc_empty() -> H {
    let mut h = H::default();
    h.saw(Witness::File {
        path: "/proc/version".into(),
        value: Some("Linux".into()),
    });
    h.read("/proc/version", Some(""));
    h.settle(&[], &[]);
    h
}

fn protocol_typed() -> H {
    let mut h = H::default();
    h.start("r1", None);
    let id = h.send(Op::Input {
        run: "r1".into(),
        data: "abc".into(),
    });
    h.left(id);
    h.call(
        Op::Input {
            run: "r1".into(),
            data: "xyz".into(),
        },
        Answer::Ok,
    );
    // Half a frame, completed by the next one's header.
    h.saw(Witness::Received {
        run: "r1".into(),
        data: "a\u{10}\u{8}\0xyz".into(),
    });
    h.settle(&[("r1", &[])], &[("r1", Some(0))]);
    h
}

fn two_winners() -> H {
    let mut h = H::default();
    h.write("other/f", "v0");
    let a = h.send(write_over("other/f", "a", "v0"));
    let b = h.send(write_over("w/link/../f", "b", "v0"));
    h.saw(Witness::Resolved {
        id: b,
        path: "w/link/../f".into(),
        file: "other/f".into(),
    });
    h.answer(a, Answer::Ok);
    h.answer(b, Answer::Ok);
    h.read("other/f", Some("b"));
    h.settle(&[], &[]);
    h
}

fn overtaken() -> H {
    let mut h = H::default();
    let upload = h.send(Op::Upload {
        files: vec![("d/f".into(), "u".into())],
    });
    h.queued(upload);
    let later = h.send(write("d/g", "w"));
    let under = h.send(write("d/f", "w"));
    for id in [later, under] {
        h.queued(id);
        h.granted(id);
        h.answer(id, Answer::Ok);
    }
    h.settle(&[], &[]);
    h
}

#[test]
fn every_covered_bug_is_rejected_by_its_promise() {
    let mut covered = 0;
    for (id, title, how) in BUGS {
        match how {
            By(promise, history) => {
                let v = history().judge();
                assert!(
                    v.broke(*promise),
                    "{id} ({title}): {promise:?} holds: {v:#?}"
                );
                // By that promise and no accident of the history: nothing is unjudged or malformed.
                assert!(
                    v.malformed.is_empty() && v.too_ambiguous.is_empty(),
                    "{id}: {v:#?}"
                );
                covered += 1;
            }
            No(why) => println!("not covered: {id} {title}: {why}"),
        }
    }
    println!("{covered} of {} covered", BUGS.len());
}

/// Where the sweep and the generator stand on each covered bug.
enum Found {
    /// One plan of the sweep has what it takes: this combination.
    Sweep(&'static str),
    /// Two things the sweep does not put together: only a generated plan can.
    Pair(&'static str),
    /// A value or a setup the sweep does not choose, so only a generated plan can.
    Random(&'static str),
}

type Needs = fn(&Plan) -> bool;

fn has(p: &Plan, pred: impl Fn(&Act) -> bool) -> bool {
    p.steps.iter().any(|s| pred(&s.act))
}
fn calls(p: &Plan, pred: impl Fn(&Op) -> bool) -> Vec<u32> {
    p.steps
        .iter()
        .filter(|s| matches!(&s.act, Act::Call { op, .. } if pred(op)))
        .map(|s| s.id)
        .collect()
}
fn asks(p: &Plan, pred: impl Fn(&Op) -> bool) -> bool {
    !calls(p, pred).is_empty()
}
fn struck(p: &Plan, kind: OpKind, strike: impl Fn(&Strike) -> bool) -> bool {
    strikes(p)
        .iter()
        .any(|(_, c)| c.op == kind && strike(&c.strike))
}
fn at(p: &Plan, kind: OpKind, point: &str, faults: &[PointFault]) -> bool {
    struck(
        p,
        kind,
        |s| matches!(s, Strike::At { point: q, fault } if q == point && faults.contains(fault)),
    )
}
fn outside(p: &Plan, kind: OpKind, o: Outside) -> bool {
    struck(p, kind, |s| *s == Strike::Outside(o))
}
fn does(p: &Plan, what: JobFault) -> bool {
    has(p, |a| matches!(a, Act::Job { does, .. } if *does == what))
}
fn places(p: &Plan, pred: impl Fn(&Thing) -> bool) -> bool {
    has(p, |a| matches!(a, Act::Place { what, .. } if pred(what)))
}
/// execd is started again after a fault at a point: killed for it, or restarted.
fn restarts(p: &Plan) -> bool {
    has(p, |a| *a == Act::Fault(Fault::RestartExecd))
}
fn writes(p: &Plan, of: &str) -> bool {
    asks(p, |o| matches!(o, Op::Write { path, .. } if path == of))
}

const DISK: &[PointFault] = &[PointFault::Fail, PointFault::Full, PointFault::Partial];

const EXPOSED: &[(&str, Found, Needs)] = &[
    ("R1", Found::Sweep("start@start.spawned:leave"), |p| {
        at(p, OpKind::Start, "start.spawned", &[PointFault::Leave])
    }),
    ("R1b", Found::Sweep("stop@stop.termed:leave"), |p| {
        at(p, OpKind::Stop, "stop.termed", &[PointFault::Leave])
            && does(p, JobFault::IgnoresSigterm)
    }),
    ("R2", Found::Sweep("start@journal.append:hold"), |p| {
        at(p, OpKind::Start, "journal.append", &[PointFault::Hold]) && asks(p, |o| *o == Op::List)
    }),
    (
        "R3",
        Found::Random("a job that reopens its own stderr"),
        |p| does(p, JobFault::RewritesOutput) && asks(p, |o| matches!(o, Op::Output { .. })),
    ),
    ("R4", Found::Sweep("output!restart_execd"), |p| {
        outside(p, OpKind::Output, Outside::RestartExecd)
    }),
    ("R4b", Found::Sweep("keep!restart_execd"), |p| {
        outside(p, OpKind::Keep, Outside::RestartExecd)
            && has(p, |a| matches!(a, Act::Finish { .. }))
    }),
    ("R7", Found::Sweep("exec!client_leaves"), |p| {
        outside(p, OpKind::Exec, Outside::ClientLeaves)
    }),
    ("R7b", Found::Sweep("stop_remove@remove.cgroup:fail"), |p| {
        at(p, OpKind::StopRemove, "remove.cgroup", &[PointFault::Fail])
    }),
    (
        "R8",
        Found::Sweep("start@journal.append:fail+restart"),
        |p| at(p, OpKind::Start, "journal.append", DISK) && restarts(p),
    ),
    ("R9a", Found::Sweep("output@spool.read:fail"), |p| {
        at(p, OpKind::Output, "spool.read", &[PointFault::Fail])
    }),
    (
        "R9b",
        Found::Sweep("start@start.ledger_append:fail+restart"),
        |p| at(p, OpKind::Start, "start.ledger_append", DISK) && restarts(p),
    ),
    (
        "R9c",
        Found::Sweep("remove@remove.unlink_spool:fail"),
        |p| {
            at(
                p,
                OpKind::Remove,
                "remove.unlink_spool",
                &[PointFault::Fail],
            )
        },
    ),
    ("R10b", Found::Sweep("retire!pause_execd"), |p| {
        outside(p, OpKind::Retire, Outside::PauseExecd)
    }),
    (
        "U1",
        Found::Sweep("upload@archive.apply:fail+restart"),
        |p| at(p, OpKind::Upload, "archive.apply", DISK) && restarts(p),
    ),
    ("U2", Found::Random("a deep tree"), |p| {
        places(p, |t| matches!(t, Thing::Tree { .. }))
            && asks(p, |o| matches!(o, Op::Delete { path } if path == "deep"))
    }),
    ("U3", Found::Random("a file of another user's"), |p| {
        places(p, |t| matches!(t, Thing::Owned { .. })) && writes(p, "owned")
    }),
    (
        "U4",
        Found::Random("an upload of half a million components"),
        |p| {
            asks(
                p,
                |o| matches!(o, Op::Upload { files } if files.iter().any(|(f, _)| f.len() > 900_000)),
            )
        },
    ),
    (
        "U5",
        Found::Random("more stalled uploads than execd has threads"),
        |p| {
            has(p, |a| {
                matches!(
                    a,
                    Act::Client {
                        does: ClientFault::StallsBody,
                        ..
                    }
                )
            }) && calls(p, |o| matches!(o, Op::Upload { .. })).len() > 512
        },
    ),
    (
        "U6",
        Found::Random("a FIFO under a directory searched"),
        |p| {
            places(p, |t| *t == Thing::Fifo)
                && asks(
                    p,
                    |o| matches!(o, Op::Search { path, .. } | Op::ListDir { path } if path.is_empty()),
                )
        },
    ),
    ("U7", Found::Sweep("list_dir@list.walk:leave"), |p| {
        at(p, OpKind::ListDir, "list.walk", &[PointFault::Leave])
    }),
    ("U8", Found::Random("a /proc path"), |p| {
        asks(
            p,
            |o| matches!(o, Op::Read { path } if path == "/proc/version"),
        )
    }),
    (
        "U9",
        Found::Random("input to a terminal, and its client leaving"),
        |p| {
            let terminals: Vec<&str> = p
                .steps
                .iter()
                .filter_map(|s| match &s.act {
                    Act::Call {
                        op: Op::Start { run, pty: true, .. },
                        ..
                    } => Some(run.as_str()),
                    _ => None,
                })
                .collect();
            strikes(p).iter().any(|(call, c)| {
                c.op == OpKind::Input
                    && matches!(
                        c.strike,
                        Strike::Outside(Outside::ClientLeaves)
                            | Strike::At {
                                fault: PointFault::Leave,
                                ..
                            }
                    )
                    && p.call(*call)
                        .is_some_and(|(_, o)| o.run().is_some_and(|r| terminals.contains(&r)))
            })
        },
    ),
    (
        "U10",
        Found::Random("two conditional writes of one file by two names"),
        |p| {
            let conditional = |name: &str| {
                asks(
                    p,
                    |o| matches!(o, Op::Write { path, over: Some(_), .. } if path == name),
                )
            };
            places(p, |t| matches!(t, Thing::Link { .. }))
                && conditional("d/f")
                && conditional("l/../d/f")
        },
    ),
    (
        "U11",
        Found::Random("an upload held while writes under it come after"),
        |p| {
            asks(p, |o| matches!(o, Op::Upload { .. }))
                && calls(
                    p,
                    |o| matches!(o, Op::Write { path, .. } if path.starts_with("d/")),
                )
                .len()
                    > 2
        },
    ),
    (
        "U12",
        Found::Random("a name as long as a name can be"),
        |p| {
            asks(
                p,
                |o| matches!(o, Op::Upload { files } if files.iter().any(|(f, _)| f.len() == 255)),
            )
        },
    ),
    ("U13", Found::Random("a write of a FIFO"), |p| {
        places(p, |t| *t == Thing::Fifo) && writes(p, "pipe")
    }),
    ("K1", Found::Sweep("start_keyed@start.spawned:die"), |p| {
        at(p, OpKind::StartKeyed, "start.spawned", &[PointFault::Die])
            && calls(p, |o| matches!(o, Op::Start { key: Some(_), .. })).len() > 1
    }),
    (
        "F1",
        Found::Pair("two writes of one file under way at once"),
        |p| calls(p, |o| matches!(o, Op::Write { path, .. } if path == "d/f")).len() > 2,
    ),
    // And a director that gives execd no cgroup.
    ("K2", Found::Sweep("start@start.spawned:die"), |p| {
        at(p, OpKind::Start, "start.spawned", &[PointFault::Die])
    }),
    (
        "K3",
        Found::Random("execd restarted or killed while a job runs that exits by itself"),
        |p| {
            has(p, |a| {
                matches!(a, Act::Fault(Fault::KillExecd | Fault::RestartExecd))
            }) && !calls(p, |o| matches!(o, Op::Start { .. })).is_empty()
        },
    ),
];

#[test]
fn every_covered_bug_has_its_place_in_the_sweep_or_among_the_random_plans() {
    let covered: BTreeSet<&str> = BUGS
        .iter()
        .filter(|(_, _, how)| matches!(how, By(..)))
        .map(|(id, _, _)| *id)
        .collect();
    assert_eq!(covered, EXPOSED.iter().map(|e| e.0).collect());
    let (table, reach) = universe();
    let all = combos(&table, &reach);
    let (mut sweep, mut pair, mut random) = (0, 0, 0);
    for (id, found, needs) in EXPOSED {
        match found {
            Found::Sweep(name) => {
                let combo = all
                    .iter()
                    .find(|c| c.to_string() == *name)
                    .unwrap_or_else(|| panic!("{id}: the sweep has no {name}"));
                let p = plan(combo);
                assert!(needs(&p), "{id}: {name} lacks what it takes: {p:#?}");
                sweep += 1;
            }
            Found::Pair(why) => {
                println!("{id}: a pair: {why}");
                pair += 1;
            }
            Found::Random(why) => {
                println!("{id}: random only: {why}");
                random += 1;
            }
        }
    }
    println!("{sweep} in the sweep, {pair} need a pair, {random} only random plans");
}

/// The plan language can say what every covered bug takes, and the generator says it unaided.
#[test]
fn the_generator_reaches_what_every_covered_bug_takes() {
    let (table, reach) = universe();
    let mut tried = Coverage::default();
    let mut wanted: Vec<(&str, Needs)> = EXPOSED.iter().map(|e| (e.0, e.2)).collect();
    for seed in 0..SEEDS {
        let p = generate(seed, &table, &reach, &tried);
        wanted.retain(|(id, needs)| {
            let met = needs(&p);
            if met {
                println!("{id}: seed {seed}");
            }
            !met
        });
        if wanted.is_empty() {
            return;
        }
        for (_, c) in strikes(&p) {
            tried.add(&c.to_string(), "~list");
        }
    }
    let left: Vec<&str> = wanted.iter().map(|w| w.0).collect();
    panic!("never generated in {SEEDS} seeds: {left:?}");
}

const SEEDS: u64 = 60_000;
