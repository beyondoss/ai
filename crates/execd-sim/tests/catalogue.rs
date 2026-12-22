//! The bug catalogue's seed: every bug of the December 2026 audits, and for each one a promise
//! covers, the history it produces, which that promise must reject. A bug no promise covers says why.
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

mod support;

use execd_sim::history::{Answer, Event, Fault, Leftover, Op, PointFault, Witness};
use execd_sim::oracle::Promise::{self, P1, P2, P3, P4, P5, P6, P7, P8, P10};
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
        No("a duty of what runs execd, not a promise of execd's"),
    ),
    (
        "R6",
        "execd is memory-throttled with the commands it must stop",
        No("the cgroup layout of the guest; only a bound it breaks would show, as P7"),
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
        No("no promise bounds how long output is kept"),
    ),
    (
        "R10b",
        "a retire lease can refuse requests after a sleep",
        No("a refusal that says so; P7 asks only for an answer"),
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
        No("no promise is about a file's owner or mode"),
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
        No("P5 is over values the run wrote; nothing writes /proc"),
    ),
    (
        "U9",
        "an abandoned terminal write types protocol bytes into the terminal",
        No("no promise is about what a job's input receives"),
    ),
    (
        "U10",
        "the lock key folds `..` as text",
        No(
            "overlapping writes may land either way; no promise is about which spellings lock together",
        ),
    ),
    (
        "U11",
        "later writes overtake a waiting upload, which can starve",
        No("no promise of progress against other clients' operations"),
    ),
    (
        "U12",
        "an upload to a long name is 500",
        No("a refusal that changes nothing breaks no promise"),
    ),
    (
        "U13",
        "a file write replaces a FIFO with a regular file",
        No("no promise is about a file's kind"),
    ),
    (
        "U14",
        "a bad EXECD_TERMINALS_MAX is ignored",
        No("configuration is outside every promise"),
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
