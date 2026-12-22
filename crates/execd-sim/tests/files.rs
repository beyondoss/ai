//! Plans of file operations, and what the oracle says of a delete of a directory and of an upload
//! whose answer was lost.
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

mod support;

use execd_sim::MAX_FAULTS;
use execd_sim::coverage::{Coverage, strikes};
use execd_sim::files::{OPS, generate_files};
use execd_sim::history::{Answer, Event, Op};
use execd_sim::oracle::Promise::P5;
use support::universe::universe;
use support::*;

#[test]
fn every_file_plan_is_well_formed_and_of_file_operations() {
    let (table, reach) = universe();
    let mut tried = Coverage::default();
    for seed in 0..5_000 {
        let p = generate_files(seed, &table, &reach, &tried);
        p.check()
            .unwrap_or_else(|why| panic!("seed {seed}: {why}\n{p:#?}"));
        assert!(p.faults() <= MAX_FAULTS, "seed {seed}");
        for s in &p.steps {
            if let Some((_, op)) = p.call(s.id) {
                assert!(
                    OPS.contains(&op.kind()) || op.kind().name() == "list",
                    "seed {seed}: {op:?}"
                );
            }
        }
        for (_, c) in strikes(&p) {
            tried.add(&c.to_string(), "~list");
        }
    }
}

fn delete_dir(read: Option<&str>) -> H {
    let mut h = H::default();
    h.write("d/f", "v1");
    h.call(Op::Delete { path: "d".into() }, Answer::Ok);
    h.read("d/f", read);
    h.settle(&[], &[]);
    h
}

#[test]
fn a_delete_of_a_directory_takes_what_is_under_it() {
    assert!(delete_dir(None).judge().violations.is_empty());
    assert!(delete_dir(Some("v1")).judge().broke(P5));
}

fn upload(journaled: bool, after: &str) -> H {
    let mut h = H::default();
    h.write("d/f", "v1");
    let id = h.send(Op::Upload {
        files: vec![("d/f".into(), "v2".into())],
    });
    if journaled {
        h.point("upload.journaled", Some(id));
    }
    h.left(id);
    h.settle(&[], &[]);
    h.events
        .push(Event::Witness(execd_sim::history::Witness::File {
            path: "d/f".into(),
            value: Some(after.into()),
        }));
    h
}

#[test]
fn a_journaled_upload_with_no_answer_is_there_once_settled() {
    assert!(upload(true, "v2").judge().violations.is_empty());
    assert!(upload(false, "v1").judge().violations.is_empty());
    assert!(upload(true, "v1").judge().broke(P5));
}
