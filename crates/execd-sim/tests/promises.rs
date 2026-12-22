//! For every promise, a history that keeps it and one that breaks it.
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

mod support;

use execd_sim::history::{Answer, Event, Leftover, Op, Row, Witness};
use execd_sim::oracle::Promise::{P1, P2, P3, P4, P5, P6, P7, P8, P9, P10};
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
