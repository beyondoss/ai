//! Random histories of a correct execd are accepted; each corrupted in one place is rejected by
//! the promise the corruption breaks. Plans and histories round-trip through their JSON.
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

mod support;

use execd_sim::history::{Answer, Event, History, Op, PointFault, Witness};
use execd_sim::oracle::Promise::{self, P1, P3, P4, P5, P6, P7, P8, P9, P10};
use execd_sim::oracle::judge;
use execd_sim::plan::{Act, After, Plan, Step};
use execd_sim::{LoadError, VERSION};
use hegel::TestCase;
use hegel::generators as gs;
use support::*;

fn draw(tc: &TestCase, below: u64) -> u64 {
    tc.draw(gs::integers::<u64>().max_value(below - 1))
}

/// A history of jobs and file operations as a correct execd would answer them: every write takes
/// effect at a drawn instant between its send and its answer, and an unanswered one maybe never.
fn good(tc: &TestCase) -> H {
    let mut h = H::default();
    let mut processes = Vec::new();
    let mut rows = Vec::new();
    for i in 0..1 + draw(tc, 3) {
        let run = format!("r{i}");
        let key = (draw(tc, 2) == 0).then(|| format!("k{i}"));
        h.start(&run, key.as_deref());
        h.ran(&run, 100 + i as u32);
        let lines: String = (0..1 + draw(tc, 4))
            .map(|n| format!("{run}.{n};"))
            .collect();
        h.wrote(&run, &lines);
        // Read in two pieces, the second past a declared gap or not.
        let cut = draw(tc, lines.len() as u64) as usize;
        let resume = cut + draw(tc, (lines.len() - cut) as u64) as usize;
        let done = draw(tc, 2) == 0;
        h.output(&run, 0, 0, &lines[..cut], false);
        if done {
            h.exited(&run, 0);
        }
        h.output(&run, cut as u64, resume as u64, &lines[resume..], done);
        processes.push((
            run.clone(),
            if done { vec![] } else { vec![100 + i as u32] },
        ));
        rows.push((run, done.then_some(0)));
    }

    // Files: the value of each, and the writes in flight.
    let mut values: [Option<String>; 2] = [None, None];
    let mut open: Vec<(u32, usize, String, bool)> = Vec::new();
    let mut next = 0;
    for _ in 0..draw(tc, 24) {
        let path = draw(tc, 2) as usize;
        match draw(tc, 4) {
            0 => {
                next += 1;
                let value = format!("v{next}");
                let id = h.send(write(&format!("f{path}"), &value));
                open.push((id, path, value, false));
            }
            1 if !open.is_empty() => {
                let i = draw(tc, open.len() as u64) as usize;
                let (_, path, value, applied) = &mut open[i];
                if !*applied {
                    values[*path] = Some(value.clone());
                    *applied = true;
                }
            }
            2 if !open.is_empty() => {
                let (id, path, value, applied) = open.remove(draw(tc, open.len() as u64) as usize);
                if draw(tc, 4) == 0 {
                    h.left(id);
                } else {
                    if !applied {
                        values[path] = Some(value);
                    }
                    h.answer(id, Answer::Ok);
                }
            }
            _ => {
                let value = values[path].clone();
                h.read(&format!("f{path}"), value.as_deref());
            }
        }
    }
    for (id, ..) in open {
        h.left(id);
    }
    let processes: Vec<(&str, &[u32])> = processes
        .iter()
        .map(|(r, a)| (r.as_str(), a.as_slice()))
        .collect();
    let rows: Vec<(&str, Option<i32>)> = rows.iter().map(|(r, e)| (r.as_str(), *e)).collect();
    h.settle(&processes, &rows);
    h
}

#[hegel::test(test_cases = 300)]
fn a_correct_history_is_accepted(tc: TestCase) {
    good(&tc).holds();
}

/// Change one thing in `h`, and say which promise that breaks.
fn corrupt(tc: &TestCase, h: &mut H) -> Promise {
    // The first job's answers and sights, which every history has.
    match draw(tc, 10) {
        // A byte served is not the byte written.
        0 => {
            for e in &mut h.events {
                if let Event::Answered {
                    answer: Answer::Output { chunks, .. },
                    ..
                } = e
                    && !chunks[0].data.is_empty()
                {
                    chunks[0].data.replace_range(0..1, "#");
                    return P3;
                }
            }
            tc.reject()
        }
        1 => {
            h.ran("r0", 999);
            P4
        }
        // A read of a value nothing wrote.
        2 => {
            h.read("f0", Some("never written"));
            P5
        }
        // A failed write is seen after all.
        3 => {
            h.call(write("f9", "refused"), failed(&[]));
            h.read("f9", Some("refused"));
            P6
        }
        4 => {
            h.probe(None);
            P7
        }
        5 => {
            let Some(Event::Witness(Witness::Leftovers(found))) = h.events.last_mut() else {
                panic!("a history ends with its leftovers");
            };
            found.push(execd_sim::history::Leftover::Descriptor("pipe".into()));
            P8
        }
        6 => {
            h.call_as("b", stop("r0"), stopped(&[]));
            P9
        }
        // The last list drops the first job.
        7 => {
            rows(h).remove(0);
            P10
        }
        // The last list has the first job's state wrong.
        8 => {
            let row = &mut rows(h)[0];
            row.ended = if row.ended.is_none() { Some(0) } else { None };
            P1
        }
        // A write that had completed is undone.
        _ => {
            h.write("f9", "old");
            h.write("f9", "new");
            h.read("f9", Some("old"));
            P5
        }
    }
}

fn rows(h: &mut H) -> &mut Vec<execd_sim::history::Row> {
    h.events
        .iter_mut()
        .rev()
        .find_map(|e| match e {
            Event::Answered {
                answer: Answer::Rows(rows),
                ..
            } => Some(rows),
            _ => None,
        })
        .unwrap()
}

#[hegel::test(test_cases = 500)]
fn one_corruption_is_rejected(tc: TestCase) {
    let mut h = good(&tc);
    let promise = corrupt(&tc, &mut h);
    h.breaks(promise);
}

#[hegel::test(test_cases = 100)]
fn a_history_round_trips(tc: TestCase) {
    let history = good(&tc).history();
    let json = history.to_json().unwrap();
    assert_eq!(History::from_json(&json).unwrap(), history);
}

#[test]
fn a_plan_round_trips_and_its_order_and_version_are_checked() {
    let call = Act::Call {
        client: 1,
        scope: "a".into(),
        op: start("r1", Some("k")),
    };
    let mut plan = Plan::new(
        7,
        vec![
            Step {
                id: 1,
                after: vec![],
                act: call,
            },
            Step {
                id: 2,
                after: vec![After::Reached {
                    point: "start.spawned".into(),
                    step: 1,
                }],
                act: Act::Inject {
                    step: 1,
                    point: "start.spawned".into(),
                    fault: PointFault::Leave,
                },
            },
            Step {
                id: 3,
                after: vec![After::Done(2)],
                act: Act::Call {
                    client: 2,
                    scope: "a".into(),
                    op: Op::List,
                },
            },
        ],
    );
    let json = plan.to_json().unwrap();
    assert_eq!(Plan::from_json(&json).unwrap(), plan);

    // A fault names a call that came before it.
    let mut wrong = plan.clone();
    wrong.steps[1].act = Act::Release {
        step: 3,
        point: "start.spawned".into(),
    };
    let json = wrong.to_json().unwrap();
    assert!(matches!(Plan::from_json(&json), Err(LoadError::Order(2))));

    plan.steps.swap(0, 1);
    let json = plan.to_json().unwrap();
    assert!(matches!(Plan::from_json(&json), Err(LoadError::Order(2))));

    plan.version = VERSION + 1;
    let json = plan.to_json().unwrap();
    assert!(matches!(Plan::from_json(&json), Err(LoadError::Version(_))));
    assert_eq!(
        judge(&History::new(1, vec![])).violations,
        [],
        "an empty history accuses nothing"
    );
}
