//! For every promise, a history that keeps it and one that breaks it.
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

mod support;

use execd_sim::history::{
    Answer, Chunk, Event, Fault, FileKind, Leftover, Line, Meta, Op, PointFault, Row, SYNCED,
    Witness,
};
use execd_sim::oracle::Promise::{P1, P2, P3, P4, P5, P6, P7, P8, P9, P10, P11, P12};
use support::*;

/// A job that writes, is read to its end and exits, with every after-calm sight of it.
fn one_job() -> H {
    let mut h = H::default();
    h.start("r1", None);
    h.ran("r1", 10);
    h.wrote("r1", "1\n");
    h.wrote("r1", "2\n");
    h.output("r1", 0, 0, "1\n", false);
    h.exited("r1", 0);
    h.output("r1", 2, 2, "2\n", true);
    h.settle(&[("r1", &[])], &[("r1", Some(0))]);
    h
}

#[test]
fn a_good_job_keeps_every_promise() {
    one_job().holds();
}

#[test]
fn p1_a_job_is_listed_as_its_processes_are() {
    let mut h = H::default();
    h.start("r1", None);
    h.ran("r1", 10);
    h.settle(&[("r1", &[10])], &[("r1", None)]);
    h.holds();

    let mut h = H::default();
    h.start("r1", None);
    h.ran("r1", 10);
    h.settle(&[("r1", &[])], &[("r1", None)]);
    h.breaks(P1);
}

#[test]
fn p2_a_stop_kills_or_names_the_survivors() {
    let mut h = H::default();
    h.start("r1", None);
    h.ran("r1", 10);
    h.call(stop("r1"), stopped(&[10]));
    h.settle(&[("r1", &[10])], &[("r1", None)]);
    h.holds();

    let mut h = H::default();
    h.start("r1", None);
    h.ran("r1", 10);
    h.call(stop("r1"), stopped(&[]));
    h.settle(&[("r1", &[10])], &[("r1", None)]);
    h.breaks(P2);

    // No answer and no sign of it: the stop may never have happened.
    let mut h = H::default();
    h.start("r1", None);
    h.ran("r1", 10);
    let id = h.send(stop("r1"));
    h.left(id);
    h.settle(&[("r1", &[10])], &[("r1", None)]);
    h.holds();
}

#[test]
fn p3_served_bytes_are_the_jobs_bytes() {
    // A declared gap.
    let mut h = H::default();
    h.start("r1", None);
    h.wrote("r1", "1\n2\n3\n");
    h.exited("r1", 0);
    h.output("r1", 0, 4, "3\n", true);
    h.settle(&[("r1", &[])], &[("r1", Some(0))]);
    h.holds();

    // The same bytes served without a gap, at the wrong offset.
    let mut h = H::default();
    h.start("r1", None);
    h.wrote("r1", "1\n2\n3\n");
    h.output("r1", 0, 0, "3\n", false);
    h.settle(&[("r1", &[])], &[("r1", Some(0))]);
    h.breaks(P3);

    // One offset, two different bytes.
    let mut h = H::default();
    h.start("r1", None);
    h.wrote("r1", "1\n2\n");
    h.output("r1", 2, 2, "2\n", false);
    h.output("r1", 2, 2, "1\n", false);
    h.settle(&[("r1", &[])], &[("r1", Some(0))]);
    h.breaks(P3);
}

#[test]
fn p3_what_was_said_to_be_gone_is_not_served_after() {
    let read = |died: bool, again: u64, data: &str| {
        let mut h = H::default();
        h.start("r1", None);
        h.wrote("r1", "1\n2\n");
        h.exited("r1", 0);
        h.output("r1", 0, 2, "2\n", true);
        if died {
            h.events.push(Event::Fault(Fault::KillExecd));
            h.events.push(Event::Fault(Fault::RestartExecd));
        }
        h.output("r1", 0, again, data, true);
        h.settle(&[("r1", &[])], &[("r1", Some(0))]);
        h
    };
    read(false, 2, "2\n").holds();
    read(false, 0, "1\n2\n").breaks(P3);
    // Another execd may have what the dead one had not read.
    read(true, 0, "1\n2\n").holds();
}

#[test]
fn p4_a_keyed_start_runs_once() {
    let mut h = H::default();
    let lost = h.send(start("r1", Some("k")));
    h.left(lost);
    h.ran("r1", 10);
    h.events
        .push(Event::Fault(execd_sim::history::Fault::RestartExecd));
    h.start("r1", Some("k"));
    h.settle(&[("r1", &[])], &[("r1", Some(-1))]);
    h.holds();

    let mut twice = h;
    twice.ran("r1", 11);
    twice.breaks(P4);

    // A removal frees the key.
    let mut h = H::default();
    h.start("r1", Some("k"));
    h.ran("r1", 10);
    h.call(Op::Remove { run: "r1".into() }, Answer::Ok);
    h.start("r1", Some("k"));
    h.ran("r1", 11);
    h.settle(&[("r1", &[])], &[("r1", Some(0))]);
    h.holds();
}

#[test]
fn p5_a_read_never_returns_an_older_value() {
    // Overlapping writes may land in either order, and an unanswered one at any time or never.
    let mut h = H::default();
    let first = h.send(write("f", "a"));
    let second = h.send(write("f", "b"));
    for id in [second, first] {
        h.queued(id);
    }
    h.granted(second);
    h.granted(first);
    h.answer(second, Answer::Ok);
    h.answer(first, Answer::Ok);
    h.read("f", Some("a"));
    let lost = h.send(write("f", "c"));
    h.left(lost);
    h.read("f", Some("a"));
    h.read("f", Some("c"));
    h.read("f", Some("c"));
    h.settle(&[], &[]);
    h.holds();

    let mut h = H::default();
    h.write("f", "a");
    h.write("f", "b");
    h.read("f", Some("a"));
    h.settle(&[], &[]);
    h.breaks(P5);

    // What the lost write left is there, and then is not.
    let mut h = H::default();
    h.write("f", "a");
    let lost = h.send(write("f", "b"));
    h.left(lost);
    h.read("f", Some("b"));
    h.read("f", Some("a"));
    h.settle(&[], &[]);
    h.breaks(P5);

    // A value nothing wrote, seen on the disk itself.
    let mut h = H::default();
    h.write("f", "a");
    h.saw(Witness::File {
        path: "f".into(),
        value: None,
    });
    h.settle(&[], &[]);
    h.breaks(P5);
}

#[test]
fn p6_a_failed_operation_changes_only_what_it_says_and_nothing_later() {
    let mut h = H::default();
    let upload = Op::Upload {
        files: vec![("f".into(), "u".into()), ("g".into(), "u".into())],
    };
    h.call(upload.clone(), failed(&["f"]));
    h.read("f", Some("u"));
    h.read("g", None);
    h.write("f", "new");
    h.read("f", Some("new"));
    h.settle(&[], &[]);
    h.holds();

    // It said it would still be applied, and was.
    let mut h = H::default();
    h.events.push(Event::Injected {
        id: 1,
        point: "archive.apply".into(),
        fault: PointFault::Full,
    });
    h.call(
        upload.clone(),
        Answer::Error {
            code: 507,
            changed: Vec::new(),
            later: vec!["g".into()],
        },
    );
    h.read("g", None);
    h.read("g", Some("u"));
    h.settle(&[], &[]);
    h.holds();

    // It changed a path it did not name.
    let mut h = H::default();
    h.call(upload.clone(), failed(&["f"]));
    h.read("g", Some("u"));
    h.settle(&[], &[]);
    h.breaks(P6);

    // It changed something after its answer.
    let mut h = H::default();
    h.call(upload, failed(&["f"]));
    h.write("f", "new");
    h.read("f", Some("u"));
    h.settle(&[], &[]);
    h.breaks(P6);

    // A refused start runs all the same.
    let mut h = H::default();
    h.call(start("r1", None), failed(&[]));
    h.ran("r1", 10);
    h.settle(&[("r1", &[])], &[("r1", Some(0))]);
    h.breaks(P6);
}

#[test]
fn p7_the_server_answers() {
    let mut h = one_job();
    h.probe(Some(1000));
    h.holds();
    h.probe(Some(1001));
    h.breaks(P7);
    let mut h = one_job();
    h.probe(None);
    h.breaks(P7);
    let mut h = one_job();
    h.saw(Witness::ExecdDied);
    h.breaks(P7);
}

#[test]
fn p8_nothing_leaks() {
    // What execd documents it cannot contain is not a leak of execd's.
    let mut h = H::default();
    h.call(Op::List, Answer::Rows(Vec::new()));
    h.settle_with(
        &[],
        &[],
        vec![Leftover::Process {
            pid: 9,
            contained: false,
        }],
    );
    h.holds();

    for leftover in [
        Leftover::Process {
            pid: 9,
            contained: true,
        },
        Leftover::Cgroup("job-x".into()),
        Leftover::Thread("tokio".into()),
        Leftover::InFlight(1),
    ] {
        let mut h = H::default();
        h.call(Op::List, Answer::Rows(Vec::new()));
        h.settle_with(&[], &[], vec![leftover]);
        h.breaks(P8);
    }
}

#[test]
fn p9_a_scope_reaches_only_its_own_jobs() {
    let mut h = one_job();
    h.call_as("b", Op::List, Answer::Rows(Vec::new()));
    h.call_as("b", stop("r1"), failed(&[]));
    h.holds();

    h.call_as(
        "b",
        Op::List,
        Answer::Rows(vec![Row {
            notify_lost: false,
            run: "r1".into(),
            ended: Some(0),
        }]),
    );
    h.breaks(P9);

    let mut h = one_job();
    h.call_as("b", stop("r1"), stopped(&[]));
    h.breaks(P9);
}

#[test]
fn p10_a_loss_is_said() {
    // A lost status is said to be lost.
    let mut h = H::default();
    h.start("r1", None);
    h.exited("r1", 3);
    h.settle(&[("r1", &[])], &[("r1", Some(-1))]);
    h.holds();

    // The job is gone and no one asked for that.
    let mut h = H::default();
    h.start("r1", None);
    h.settle(&[("r1", &[])], &[]);
    h.breaks(P10);

    // Another status than the job's own.
    let mut h = H::default();
    h.start("r1", None);
    h.exited("r1", 3);
    h.settle(&[("r1", &[])], &[("r1", Some(0))]);
    h.breaks(P10);
}

/// Not a pass: the history does not show what would decide it.
#[test]
fn what_was_not_seen_is_not_judged() {
    let mut h = H::default();
    h.start("r1", None);
    let v = h.judge();
    assert!(v.violations.is_empty() && !v.passed(), "{v:#?}");
    assert_eq!(
        v.not_judged.iter().copied().collect::<Vec<_>>(),
        [P1, P7, P8, P10]
    );
}

#[test]
fn past_the_search_bound_is_too_ambiguous_never_a_pass() {
    let mut h = H::default();
    // Unanswered writes that all overlap, and a value none of them wrote: every subset in every
    // order would have to be tried.
    for i in 0..40 {
        let id = h.send(write("f", &i.to_string()));
        h.left(id);
    }
    h.read("f", Some("nobody"));
    h.settle(&[], &[]);
    let v = h.judge();
    assert_eq!(v.too_ambiguous, [(P5, "f".to_string())], "{v:#?}");
    assert!(!v.passed() && !v.broke(P5));
}

#[test]
fn an_impossible_history_is_refused() {
    let mut h = H::default();
    h.answer(7, Answer::Ok);
    let id = h.send(write("f", "a"));
    h.answer(id, Answer::Value(None));
    h.answer(id, Answer::Ok);
    assert_eq!(h.judge().malformed.len(), 3);
}

#[test]
fn p5_two_spellings_are_one_file() {
    // Two writers each replace the value they both read: one of them must be refused.
    let racing = |second: Answer| {
        let mut h = H::default();
        h.write("other/f", "v0");
        let a = h.send(write_over("other/f", "a", "v0"));
        let b = h.send(write_over("w/link/../f", "b", "v0"));
        h.saw(Witness::Resolved {
            id: b,
            path: "w/link/../f".into(),
            file: "other/f".into(),
        });
        for id in [a, b] {
            h.queued(id);
            h.granted(id);
        }
        h.answer(a, Answer::Ok);
        h.answer(b, second);
        h.read("other/f", Some("a"));
        h.settle(&[], &[]);
        h
    };
    racing(failed(&[])).holds();
    racing(Answer::Ok).breaks(P5);
}

#[test]
fn p7_no_internal_error_without_a_fault_and_none_after_calm() {
    let five_hundred = || Answer::Error {
        code: 500,
        changed: Vec::new(),
        later: Vec::new(),
    };
    let refused = |faulted: bool| {
        let mut h = H::default();
        let id = h.send(Op::List);
        if faulted {
            h.events.push(Event::Injected {
                id,
                point: "list.read".into(),
                fault: PointFault::Fail,
            });
        }
        h.answer(id, five_hundred());
        h.settle(&[], &[]);
        h
    };
    refused(true).holds();
    refused(false).breaks(P7);

    let mut h = refused(true);
    h.call(Op::List, five_hundred());
    h.breaks(P7);
}

#[test]
fn p11_a_read_returns_what_a_plain_read_gives() {
    let read = |got: &str| {
        let mut h = H::default();
        h.saw(Witness::File {
            path: "/proc/version".into(),
            value: Some("Linux".into()),
        });
        h.read("/proc/version", Some(got));
        h.settle(&[], &[]);
        h
    };
    read("Linux").holds();
    read("").breaks(P11);
}

#[test]
fn p11_a_write_keeps_owner_mode_and_kind() {
    let was = Meta {
        owner: 65534,
        group: 65534,
        mode: 0o600,
        kind: FileKind::File,
    };
    let write_then = |after: Meta| {
        let mut h = H::default();
        h.saw(Witness::Meta {
            file: "f".into(),
            meta: was,
        });
        h.write("f", "a");
        h.saw(Witness::Meta {
            file: "f".into(),
            meta: after,
        });
        h.settle(&[], &[]);
        h
    };
    write_then(was).holds();
    write_then(Meta { owner: 0, ..was }).breaks(P11);
    write_then(Meta { mode: 0o644, ..was }).breaks(P11);
    write_then(Meta {
        kind: FileKind::Fifo,
        ..was
    })
    .breaks(P11);
}

#[test]
fn p11_input_arrives_as_sent() {
    // One input answered, one whose client left, and what the job read.
    let read = |got: &str| {
        let mut h = H::default();
        h.start("r1", None);
        h.call(
            Op::Input {
                run: "r1".into(),
                data: "one;".into(),
            },
            Answer::Ok,
        );
        let lost = h.send(Op::Input {
            run: "r1".into(),
            data: "two;".into(),
        });
        h.left(lost);
        h.saw(Witness::Received {
            run: "r1".into(),
            data: got.into(),
        });
        h.settle(&[("r1", &[])], &[("r1", Some(0))]);
        h
    };
    for legal in ["one;", "on", "one;tw", "one;two;"] {
        read(legal).holds();
    }
    for wrong in ["two;", "one;one;", "one;\u{8}two;", "onetwo;"] {
        read(wrong).breaks(P11);
    }
}

#[test]
fn p12_a_later_request_does_not_hold_back_an_earlier_one() {
    // An upload waits behind a write; a second write asks after it.
    let after = |overtakes: bool| {
        let mut h = H::default();
        let first = h.send(write("d/f", "a"));
        h.queued(first);
        h.granted(first);
        let upload = h.send(Op::Upload {
            files: vec![("d/f".into(), "u".into())],
        });
        h.queued(upload);
        let later = h.send(write("d", "w"));
        h.queued(later);
        let order = if overtakes {
            [later, upload]
        } else {
            [upload, later]
        };
        h.answer(first, Answer::Ok);
        for id in order {
            h.granted(id);
            h.answer(id, Answer::Ok);
        }
        h.settle(&[], &[]);
        h
    };
    after(false).holds();
    after(true).breaks(P12);
}

/// An upload locks the directory it unpacks into. A name outside it is refused and was never locked.
#[test]
fn p12_an_upload_does_not_lock_a_file_outside_where_it_unpacks() {
    let overtaken = |path: &str| {
        let mut h = H::default();
        let upload = h.send(Op::Upload {
            files: vec![(path.into(), "u".into())],
        });
        h.queued(upload);
        let delete = h.send(Op::Delete { path: path.into() });
        h.queued(delete);
        h.granted(delete);
        h.answer(delete, Answer::Ok);
        h.granted(upload);
        h.answer(upload, Answer::Ok);
        h.settle(&[], &[]);
        h
    };
    overtaken("d/f").breaks(P12);
    assert!(!overtaken("/proc/version").judge().broke(P12));
}

#[test]
fn p1_across_a_power_loss() {
    let lost = |row: Option<i32>| {
        let mut h = H::default();
        h.start("r1", Some("k"));
        h.ran("r1", 10);
        h.power_loss();
        h.settle(&[("r1", &[])], &[("r1", row)]);
        h
    };
    lost(Some(-1)).holds();
    lost(None).breaks(P1);
}

#[test]
fn p3_across_a_power_loss() {
    // Excused only where the machine was cut, the ended row was not on the disk, the job came back lost and
    // the missing output is told as a gap.
    let after = |loss: Fault, on_disk: &[&str], code: i32, from: u64, served: &str| {
        let mut h = H::default();
        h.start("r1", Some("k"));
        h.wrote("r1", "1\n2\n");
        h.exited("r1", 0);
        h.events.push(Event::Fault(loss));
        h.events.push(Event::Witness(Witness::DurableEnded {
            runs: on_disk.iter().map(|r| r.to_string()).collect(),
        }));
        h.output("r1", 0, from, served, true);
        h.settle(&[("r1", &[])], &[("r1", Some(code))]);
        h
    };
    let cut = || Fault::PowerLoss;
    after(cut(), &[], -1, 0, "1\n2\n").holds();
    after(cut(), &[], -1, 1, "").holds();
    after(cut(), &[], -1, 0, "2\n").breaks(P3);
    // Short with no gap told.
    after(cut(), &[], -1, 0, "1\n").breaks(P3);
    // The row was on the disk, so the output was to be.
    after(cut(), &["r1"], -1, 1, "").breaks(P3);
    // All of it gone behind an exact end: excused only while the row was not on the disk.
    after(cut(), &[], -1, 4, "").holds();
    after(cut(), &["r1"], 0, 4, "").breaks(P3);
    // It did not come back lost.
    after(cut(), &[], 0, 1, "").breaks(P3);
    // execd alone was ended: nothing was taken from the machine.
    after(Fault::KillExecd, &[], -1, 1, "").breaks(P3);
}

#[test]
fn p3_an_end_told_moves_only_where_the_cut_took_it() {
    let moved = |loss: Fault, on_disk: &[&str]| {
        let mut h = H::default();
        h.start("r1", Some("k"));
        h.wrote("r1", "1\n2\n");
        h.exited("r1", 0);
        h.output("r1", 0, 0, "1\n2\n", true);
        h.events.push(Event::Fault(loss));
        h.events.push(Event::Witness(Witness::DurableEnded {
            runs: on_disk.iter().map(|r| r.to_string()).collect(),
        }));
        h.output("r1", 0, 1, "", true);
        h.settle(&[("r1", &[])], &[("r1", Some(-1))]);
        h
    };
    moved(Fault::PowerLoss, &[]).holds();
    moved(Fault::PowerLoss, &["r1"]).breaks(P3);
    moved(Fault::KillExecd, &[]).breaks(P3);
}

#[test]
fn p3_a_removal_never_answered_leaves_a_told_gap_only_where_execd_was_killed() {
    let cut = |fault| {
        let mut h = H::default();
        h.start("r1", None);
        h.wrote("r1", "1\n2\n");
        h.exited("r1", 0);
        h.send(Op::Remove { run: "r1".into() });
        h.events.push(Event::Fault(fault));
        h.output("r1", 0, 1, "", true);
        h.settle(&[("r1", &[])], &[("r1", Some(-1))]);
        h
    };
    cut(Fault::KillExecd).holds();
    cut(Fault::PowerLoss).holds();
    cut(Fault::RestartExecd).breaks(P3);
}

#[test]
fn p3_a_removal_no_sync_let_be_written_takes_the_output() {
    let back = |fault: PointFault, remove: bool| {
        let mut h = H::default();
        h.start("r1", None);
        h.wrote("r1", "1\n");
        h.exited("r1", 0);
        let id = h.send(Op::Stop {
            run: "r1".into(),
            remove,
        });
        h.events.push(Event::Injected {
            id,
            point: "fsync".into(),
            fault,
        });
        h.answer(id, Answer::Stopped { survivors: vec![] });
        h.events.push(Event::Fault(Fault::RestartExecd));
        h.output("r1", 0, 1, "", true);
        h.settle(&[("r1", &[])], &[("r1", Some(-1))]);
        h
    };
    back(PointFault::FullStays, true).holds();
    back(PointFault::Full, true).breaks(P3);
    back(PointFault::FullStays, false).breaks(P3);
}

#[test]
fn p10_a_removed_job_comes_back_only_after_its_refused_write_and_with_no_false_status() {
    let back = |refused: bool, steps: &[&str], died: bool, code: i32, gap: bool| {
        let mut h = H::default();
        h.start("r1", None);
        h.wrote("r1", "1\n2\n");
        h.exited("r1", 0);
        let id = h.send(Op::Remove { run: "r1".into() });
        if refused {
            h.events.push(Event::Injected {
                id,
                point: "ledger.append".into(),
                fault: PointFault::Fail,
            });
        }
        h.answer(id, Answer::Ok);
        for step in steps {
            h.point(step, None);
        }
        if died {
            h.events.push(Event::Fault(Fault::KillExecd));
        }
        if gap {
            h.output("r1", 0, 4, "", true);
        } else {
            h.output("r1", 0, 0, "1\n2\n", true);
        }
        h.settle(&[("r1", &[])], &[("r1", Some(code))]);
        h
    };
    back(true, &[], true, -1, true).holds();
    back(false, &[], true, -1, true).breaks(P10);
    back(true, &["ledger.append", "ledger.sync"], true, -1, true).breaks(P10);
    back(true, &["ledger.rename", "ledger.folding"], true, -1, true).breaks(P10);
    // Killed at the write itself.
    back(true, &["ledger.append"], true, -1, true).holds();
    back(true, &["ledger.write", "ledger.rename"], true, -1, true).holds();
    back(true, &[], false, -1, true).breaks(P10);
    // Its own status, which its keeper left, is no lie; another is.
    back(true, &[], true, 0, true).holds();
    back(true, &[], true, 7, true).breaks(P10);
    back(true, &["ledger.append", "ledger.sync"], true, 0, true).breaks(P10);
    back(true, &[], true, -1, false).breaks(P10);
}

#[test]
fn p4_across_a_power_loss() {
    let twice = |durable: bool| {
        let mut h = H::default();
        h.start("r1", Some("k"));
        h.ran("r1", 10);
        h.power_loss();
        h.start("r1", Some("k"));
        h.ran("r1", 11);
        h.settle(&[("r1", &[])], &[("r1", Some(0))]);
        let mut history = h.history();
        history.ledger_durable = durable;
        execd_sim::oracle::judge(&history)
    };
    // In memory the ledger went with the power, and the key with it.
    assert!(twice(false).passed());
    assert!(twice(true).broke(P4));
}

#[test]
fn p5_across_a_power_loss() {
    let read = |value: Option<&str>| {
        let mut h = H::default();
        h.write("f", "a");
        h.write("f", "b");
        h.power_loss();
        h.read("f", value);
        // What is on the disk then stays.
        h.read("f", value);
        h.settle(&[], &[]);
        h
    };
    for survived in [Some("b"), Some("a"), None] {
        read(survived).holds();
    }
    read(Some("never written")).breaks(P5);
    read(Some("ab")).breaks(P5);

    let mut h = read(Some("a"));
    h.read("f", Some("b"));
    h.breaks(P5);
}

#[test]
fn p10_across_a_power_loss() {
    let gone = |key: Option<&str>, synced: bool, durable: bool| {
        let mut h = H::default();
        h.start("r1", key);
        if synced {
            h.synced();
        }
        h.events.push(Event::Fault(Fault::PowerLoss));
        h.settle(&[("r1", &[])], &[]);
        let mut history = h.history();
        history.ledger_durable = durable;
        execd_sim::oracle::judge(&history)
    };
    // Not yet on the disk, or never going to be: it may be gone.
    assert!(gone(None, false, true).passed());
    assert!(gone(None, true, false).passed());
    assert!(gone(Some("k"), false, false).passed());
    // A pass under way when the change was made does not hold it, though it ends after.
    let mut h = H::default();
    h.syncing();
    h.start("r1", None);
    h.point(SYNCED, None);
    h.power_loss();
    h.settle(&[("r1", &[])], &[]);
    h.holds();
    // The cut falls while the answer is on its way, so it is read after: the row was on no disk.
    let mut h = H::default();
    let id = h.send(start("r1", None));
    h.power_loss();
    h.answer(id, started("r1"));
    h.settle(&[("r1", &[])], &[]);
    h.holds();
    // On the disk: a change the sync covered, and a keyed start's claim.
    assert!(gone(None, true, true).broke(P10));
    assert!(gone(Some("k"), false, true).broke(P10));
}

#[test]
fn p2_a_wipe_stops_every_job_of_its_scope() {
    for (alive, holds) in [(&[][..], true), (&[10][..], false)] {
        let mut h = H::default();
        h.start("r1", None);
        h.ran("r1", 10);
        h.call(Op::Wipe, stopped(&[]));
        h.settle(&[("r1", alive)], &[]);
        if holds { h.holds() } else { h.breaks(P2) }
    }
}

fn exec(h: &mut H, run: &str, data: &str, code: Option<i32>) {
    h.call(
        Op::Exec {
            run: run.into(),
            stream: false,
        },
        Answer::Ran {
            code,
            chunks: vec![Chunk {
                stderr: false,
                data: data.into(),
            }],
        },
    );
}

fn command(data: &str, code: Option<i32>) -> H {
    let mut h = H::default();
    h.ran("x", 10);
    h.wrote("x", "out\n");
    h.exited("x", 0);
    exec(&mut h, "x", data, code);
    h.settle(&[], &[]);
    h
}

#[test]
fn p3_and_p11_a_command_answers_its_own_output_and_status() {
    command("out\n", Some(0)).holds();
    command("ou", None).holds();
    command("ou", Some(0)).breaks(P3);
    command("other", None).breaks(P3);
    command("out\n", Some(1)).breaks(P11);
}

#[test]
fn p4_a_command_runs_once() {
    let mut h = command("out\n", Some(0));
    h.ran("x", 11);
    h.breaks(P4);
}

fn logged(tail: Option<u32>, lines: &[&str]) -> H {
    let mut h = H::default();
    h.start("r1", None);
    h.wrote("r1", "one\ntwo\nthree\n");
    let lines = lines
        .iter()
        .map(|text| Line {
            run: "r1".into(),
            stderr: false,
            text: (*text).into(),
            after_exit: false,
        })
        .collect();
    let answer = Answer::Lines {
        lines,
        gaps: Vec::new(),
        exited: Vec::new(),
        // What is judged here is each line and their order, not that none is left out.
        more: true,
        older: false,
    };
    h.call(
        Op::Logs {
            tail,
            query: None,
            from: None,
            limit: None,
            before: None,
            follow_ms: None,
        },
        answer,
    );
    h.settle(&[("r1", &[])], &[("r1", Some(0))]);
    h
}

#[test]
fn p3_a_log_of_every_line_leaves_none_out_unsaid() {
    let read = |lines: &[&str], gap: Option<u64>, exited: bool| {
        let mut h = H::default();
        h.start("r1", None);
        h.wrote("r1", "1\n2\n3\n");
        h.exited("r1", 0);
        let answer = Answer::Lines {
            lines: lines
                .iter()
                .map(|text| Line {
                    run: "r1".into(),
                    stderr: false,
                    text: (*text).into(),
                    after_exit: false,
                })
                .collect(),
            gaps: gap.map(|n| ("r1".into(), Some(n))).into_iter().collect(),
            exited: exited.then(|| "r1".into()).into_iter().collect(),
            more: false,
            older: false,
        };
        h.call(
            Op::Logs {
                tail: None,
                query: None,
                from: None,
                limit: None,
                before: None,
                follow_ms: None,
            },
            answer,
        );
        h.settle(&[("r1", &[])], &[("r1", Some(0))]);
        h
    };
    read(&["1", "2", "3"], None, true).holds();
    // Not all read yet.
    read(&["1", "2"], None, false).holds();
    read(&["1", "3"], None, false).breaks(P3);
    read(&["1", "2"], None, true).breaks(P3);
    read(&["3"], Some(4), true).holds();
    read(&["3"], Some(2), true).breaks(P3);
}

#[test]
fn p3_logs_are_lines_the_job_wrote_in_order() {
    logged(None, &["ne", "three"]).holds();
    logged(None, &["two", "one"]).breaks(P3);
    logged(None, &["one", "one"]).breaks(P3);
    logged(None, &["onetwo"]).breaks(P3);
    logged(Some(2), &["two", "three"]).holds();
    logged(Some(1), &["two", "three"]).breaks(P3);
}

fn after_two_writes(op: Op, answer: Answer) -> H {
    let mut h = H::default();
    h.write("d/f", "old;");
    h.write("d/f", "newer;");
    h.call(op, answer);
    h.settle(&[], &[]);
    h
}

#[test]
fn p5_a_stat_a_list_a_search_and_an_archive_are_reads() {
    let stat = || Op::Stat { path: "d/f".into() };
    after_two_writes(stat(), Answer::Size(Some(6))).holds();
    after_two_writes(stat(), Answer::Size(Some(4))).breaks(P5);
    after_two_writes(stat(), Answer::Size(None)).breaks(P5);

    let list = || Op::ListDir { path: "d".into() };
    after_two_writes(list(), Answer::Paths(vec!["d/f".into(), "d/other".into()])).holds();
    after_two_writes(list(), Answer::Paths(Vec::new())).breaks(P5);

    let search = || Op::Search {
        path: "d".into(),
        query: "old;".into(),
    };
    after_two_writes(search(), Answer::Paths(Vec::new())).holds();
    after_two_writes(search(), Answer::Paths(vec!["d/f".into()])).breaks(P5);

    let archive = || Op::ReadArchive { path: "d".into() };
    let files = |v: &str| Answer::Files(vec![("d/f".into(), v.into())]);
    after_two_writes(archive(), files("newer;")).holds();
    after_two_writes(archive(), files("old;")).breaks(P5);
}

fn refused(code: u16) -> Answer {
    Answer::Error {
        code,
        changed: Vec::new(),
        later: Vec::new(),
    }
}

#[test]
fn p7_and_p11_a_retired_server_is_shut_until_it_is_reopened() {
    let idle = Answer::Retired {
        idle: true,
        lease_ms: 0,
    };
    let mut h = H::default();
    h.call(Op::Retire, idle.clone());
    h.call(Op::List, refused(503));
    h.call(Op::Reopen, Answer::Ok);
    h.call(Op::List, Answer::Rows(Vec::new()));
    h.settle(&[], &[]);
    h.holds();

    // Served while shut.
    let mut h = H::default();
    h.call(Op::Retire, idle.clone());
    h.call(Op::List, Answer::Rows(Vec::new()));
    h.settle(&[], &[]);
    h.breaks(P11);

    // An execd started again after the retire holds none, whatever failed before it; a fault before the retire
    // opens nothing.
    for restart in [true, false] {
        let mut h = H::default();
        h.events.push(Event::Fault(Fault::RestartExecd));
        h.call(Op::Retire, idle.clone());
        if restart {
            h.events.push(Event::Fault(Fault::RestartExecd));
        }
        h.call(Op::List, Answer::Rows(Vec::new()));
        h.settle(&[], &[]);
        if restart { h.holds() } else { h.breaks(P11) }
    }

    // Still shut after a reopen, and after calm with no commit.
    let mut h = H::default();
    h.call(Op::Retire, idle.clone());
    h.call(Op::Reopen, Answer::Ok);
    h.call(Op::List, refused(503));
    h.settle(&[], &[]);
    h.breaks(P7);
    let mut h = H::default();
    h.call(Op::Retire, idle.clone());
    h.settle(&[], &[]);
    h.call(Op::List, refused(503));
    h.breaks(P7);

    // Idle with a command under way.
    let mut h = H::default();
    h.start("r1", None);
    h.ran("r1", 10);
    h.call(Op::Retire, idle);
    h.settle(&[("r1", &[10])], &[("r1", None)]);
    h.breaks(P11);
}

#[test]
fn p9_no_operation_reaches_another_scopes_job() {
    let ops = [
        Op::Get { run: "r1".into() },
        Op::Signal {
            run: "r1".into(),
            signal: "SIGHUP".into(),
        },
        Op::CloseInput { run: "r1".into() },
    ];
    for op in ops {
        let answer = match op {
            Op::Get { .. } => Answer::Rows(Vec::new()),
            _ => Answer::Ok,
        };
        for (scope, holds) in [("a", true), ("b", false)] {
            let mut h = H::default();
            h.start("r1", None);
            h.call_as(scope, op.clone(), answer.clone());
            h.settle(&[("r1", &[])], &[("r1", Some(0))]);
            if holds { h.holds() } else { h.breaks(P9) }
        }
    }
}

fn signalled(signal: &str, caught: &str, alive: &[u32]) -> H {
    let mut h = H::default();
    h.start("r1", None);
    h.ran("r1", 10);
    h.call(
        Op::Signal {
            run: "r1".into(),
            signal: signal.into(),
        },
        Answer::Ok,
    );
    if !caught.is_empty() {
        h.saw(Witness::Caught {
            run: "r1".into(),
            signal: caught.into(),
        });
    }
    h.settle(
        &[("r1", alive)],
        &[("r1", alive.is_empty().then_some(0).or(None))],
    );
    h
}

#[test]
fn p11_a_signal_lands_and_no_other() {
    signalled("SIGHUP", "SIGHUP", &[10]).holds();
    signalled("SIGHUP", "SIGINT", &[10]).breaks(P11);
    signalled("SIGKILL", "", &[]).holds();
    signalled("SIGKILL", "", &[10]).breaks(P11);
}

fn input(close: bool, received: &str) -> H {
    let mut h = H::default();
    h.start("r1", None);
    h.call(
        Op::Input {
            run: "r1".into(),
            data: "abc".into(),
        },
        Answer::Ok,
    );
    if close {
        h.call(Op::CloseInput { run: "r1".into() }, Answer::Ok);
    }
    h.saw(Witness::Received {
        run: "r1".into(),
        data: received.into(),
    });
    h.saw(Witness::InputEnded { run: "r1".into() });
    h.settle(&[("r1", &[])], &[("r1", Some(0))]);
    h
}

#[test]
fn p11_input_ends_only_when_closed_and_after_what_was_accepted() {
    input(true, "abc").holds();
    input(true, "ab").breaks(P11);
    input(false, "abc").breaks(P11);
}

#[test]
fn p3_and_p10_a_terminal_whose_spool_failed_says_so() {
    let ended_at = |point: &str, fault: Option<PointFault>, code: i32| {
        let mut h = H::default();
        h.start("r1", None);
        h.wrote("r1", "1\n2\n");
        h.exited("r1", 3);
        if let Some(fault) = fault {
            h.events.push(Event::Injected {
                id: 1,
                point: point.into(),
                fault,
            });
        }
        h.output("r1", 0, 0, "1\n", true);
        h.settle(&[("r1", &[])], &[("r1", Some(code))]);
        execd_sim::oracle::judge(&h.history())
    };
    // Whichever write of the spool failed: a segment made, its header, a record.
    for point in ["log.create", "log.header", "log.append"] {
        assert!(ended_at(point, Some(PointFault::FullStays), 74).passed());
    }
    assert!(ended_at("log.read", Some(PointFault::FullStays), 74).broke(P3));
    let ended = |fault, code| ended_at("log.append", fault, code);
    assert!(ended(Some(PointFault::Fail), 74).passed());
    // A keeper that died there: the status is the lost one.
    assert!(ended(Some(PointFault::Die), -1).passed());
    // Neither the status alone nor the fault alone says anything was dropped.
    assert!(ended(None, 74).broke(P3));
    assert!(ended(None, -1).broke(P3));
    assert!(ended(Some(PointFault::Fail), 3).broke(P3));
    assert!(ended(Some(PointFault::Die), 74).broke(P3));
}

#[test]
fn p3_a_keeper_that_dies_at_a_header_loses_its_output_with_a_gap() {
    // Nothing was logged: the job comes back lost, and how much is missing is not known.
    let after = |point: &str, code: i32, from: u64| {
        let mut h = H::default();
        h.start("r1", Some("k"));
        h.wrote("r1", "1\n2\n");
        h.events.push(Event::Injected {
            id: 1,
            point: point.into(),
            fault: PointFault::Die,
        });
        h.exited("r1", 0);
        h.output("r1", 0, from, "", true);
        h.settle(&[("r1", &[])], &[("r1", Some(code))]);
        h
    };
    after("log.header", -1, 1).holds();
    // No gap told, a job not told as lost, and a death that was not the keeper's.
    after("log.header", -1, 0).breaks(P3);
    after("log.header", 0, 1).breaks(P3);
    after("cgroup.kill", -1, 1).breaks(P3);
}

#[test]
fn p3_a_reader_that_keeps_its_place_is_owed_every_line_and_exit() {
    let line = |text: &str| Line {
        run: "r1".into(),
        stderr: false,
        text: text.into(),
        after_exit: false,
    };
    let read = |rest: &[&str], told: bool| {
        let logs = |from| Op::Logs {
            tail: None,
            query: None,
            from,
            limit: None,
            before: None,
            follow_ms: None,
        };
        let answer = |lines: Vec<Line>, exited: bool| Answer::Lines {
            lines,
            gaps: Vec::new(),
            exited: exited.then(|| "r1".into()).into_iter().collect(),
            more: false,
            older: false,
        };
        let mut h = H::default();
        h.start("r1", None);
        h.wrote("r1", "1\n");
        let first = h.send(logs(None));
        h.answer(first, answer(vec![line("1")], false));
        h.wrote("r1", "2\n");
        h.exited("r1", 0);
        h.settle(&[("r1", &[])], &[("r1", Some(0))]);
        let second = h.send(logs(Some(first)));
        let lines = rest.iter().map(|t| line(t)).collect();
        h.answer(second, answer(lines, told));
        let last = h.send(logs(Some(second)));
        h.answer(last, answer(Vec::new(), false));
        h
    };
    read(&["2"], true).holds();
    // A mark that passed the line, or the exit.
    read(&[], true).breaks(P3);
    read(&["2"], false).breaks(P3);
}

#[test]
fn p3_a_reader_that_began_with_a_tail_is_owed_the_runs_started_after_it() {
    let logs = |tail, from| Op::Logs {
        tail,
        query: None,
        from,
        limit: None,
        before: None,
        follow_ms: None,
    };
    let answer = |run: &str, older: bool| Answer::Lines {
        lines: (!run.is_empty())
            .then(|| Line {
                run: run.into(),
                stderr: false,
                text: "2".into(),
                after_exit: false,
            })
            .into_iter()
            .collect(),
        gaps: Vec::new(),
        exited: Vec::new(),
        more: false,
        older,
    };
    // The tail answers with `r`'s second line, then an empty read ends the chain.
    let read = |older_run: bool| {
        let mut h = H::default();
        if older_run {
            h.start("r1", Some("k"));
            h.wrote("r1", "1\n2\n");
        }
        let first = h.send(logs(Some(1), None));
        h.answer(first, answer(if older_run { "r1" } else { "" }, older_run));
        // A retry of the old run's start, or the start of a new one.
        h.start("r1", Some("k"));
        if !older_run {
            h.wrote("r1", "1\n2\n");
        }
        // Still running.
        h.settle(&[("r1", &[7])], &[("r1", None)]);
        let second = h.send(logs(None, Some(first)));
        h.answer(second, answer(if older_run { "" } else { "r1" }, false));
        let last = h.send(logs(None, Some(second)));
        h.answer(last, answer("", false));
        h
    };
    // Its first line was there before the reader asked for one line: left out on purpose.
    read(true).holds();
    // All of it was written after the first answer: the first line may not be passed over.
    read(false).breaks(P3);
}

#[test]
fn p3_a_job_lost_in_its_start_promises_no_output() {
    // execd died with the start unanswered, or answered; the row that came back is on the disk at the cut.
    let cut = |answered: bool, code: i32| {
        let mut h = H::default();
        let id = h.send(start("r1", Some("k")));
        if answered {
            h.answer(id, started("r1"));
        }
        h.wrote("r1", "1\n2\n");
        h.exited("r1", 0);
        h.events.push(Event::Fault(Fault::RestartExecd));
        h.power_loss();
        h.saw(Witness::DurableEnded {
            runs: vec!["r1".into()],
        });
        h.output("r1", 0, 4, "", true);
        h.settle(&[("r1", &[])], &[("r1", Some(code))]);
        h
    };
    cut(false, -1).holds();
    // Its start was answered: it was a job, and one with a status of its own is one too.
    cut(true, -1).breaks(P3);
    cut(false, 0).breaks(P3);
}

#[test]
fn p3_a_row_written_after_a_cut_owes_no_output_at_the_next() {
    // `rows`: whether the first and the second cut found the ended row on the disk.
    let cuts = |rows: [bool; 2]| {
        let mut h = H::default();
        h.start("r1", Some("k"));
        h.wrote("r1", "1\n");
        for row in rows {
            h.power_loss();
            h.saw(Witness::DurableEnded {
                runs: row.then(|| "r1".into()).into_iter().collect(),
            });
        }
        h.output("r1", 0, 1, "", true);
        h.settle(&[("r1", &[])], &[("r1", Some(-1))]);
        h
    };
    cuts([false, true]).holds();
    cuts([true, true]).breaks(P3);
}

#[test]
fn p3_a_keeper_that_dies_loses_only_what_it_held_and_had_not_logged() {
    // `before`: what the job wrote before the death; `served`: whether the log had already given it.
    let dies = |point: &str, before: bool, served: bool| {
        let mut h = H::default();
        h.start("r1", Some("k"));
        if before {
            h.wrote("r1", "1\n");
        }
        if served {
            h.output("r1", 0, 0, "1\n", false);
        }
        h.events.push(Event::Injected {
            id: 1,
            point: point.into(),
            fault: PointFault::Die,
        });
        h.wrote("r1", "2\n");
        h.exited("r1", 0);
        h.output("r1", 0, 1, "", true);
        h.settle(&[("r1", &[])], &[("r1", Some(-1))]);
        h
    };
    for point in [
        "keeper.exec",
        "keeper.verdict",
        "log.create",
        "log.header",
        "term.status",
    ] {
        dies(point, true, false).holds();
        // A job the dead keeper never held.
        dies(point, false, false).breaks(P3);
        // Bytes the log had are still owed.
        dies(point, true, true).breaks(P3);
    }
    // execd died, not the keeper.
    dies("ledger.append", true, false).breaks(P3);
    dies("verdict.read", true, false).breaks(P3);
}

#[test]
fn p3_a_keeper_holds_a_job_it_was_asked_to_spawn_before_it_died() {
    // The job's first record comes in after the death: its start still reached that keeper.
    let after = |spawned: bool| {
        let mut h = H::default();
        h.start("r1", Some("k"));
        if spawned {
            h.events.push(Event::Point {
                name: "keeper.exec".into(),
                id: Some(1),
            });
        }
        h.events.push(Event::Injected {
            id: 2,
            point: "keeper.exec".into(),
            fault: PointFault::Die,
        });
        h.wrote("r1", "1\n");
        h.exited("r1", 0);
        h.output("r1", 0, 1, "", true);
        h.settle(&[("r1", &[])], &[("r1", Some(-1))]);
        h
    };
    after(true).holds();
    after(false).breaks(P3);
}
