//! Random histories of a correct execd are accepted; each corrupted in one place is rejected by
//! the promise the corruption breaks. Plans and histories round-trip through their JSON.
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

mod support;

use execd_sim::history::{Answer, Event, History, Op, PointFault, Witness};
use execd_sim::oracle::Promise::{self, P1, P3, P4, P5, P6, P7, P8, P9, P10, P11, P12};
use execd_sim::oracle::judge;
use execd_sim::plan::{Act, After, ClientFault, JobFault, Plan, Step};
use execd_sim::{LoadError, VERSION};
use hegel::TestCase;
use hegel::generators as gs;
use support::*;

fn draw(tc: &TestCase, below: u64) -> u64 {
    tc.draw(gs::integers::<u64>().max_value(below - 1))
}

struct Pending {
    id: u32,
    path: usize,
    value: String,
    applied: bool,
}

fn apply(h: &mut H, values: &mut [Option<String>; 2], w: &mut Pending) {
    h.granted(w.id);
    values[w.path] = Some(w.value.clone());
    w.applied = true;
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
        if draw(tc, 2) == 0 {
            let data = format!("{run} in;");
            h.call(
                Op::Input {
                    run: run.clone(),
                    data: data.clone(),
                },
                Answer::Ok,
            );
            let read = draw(tc, data.len() as u64 + 1) as usize;
            h.saw(Witness::Received {
                run: run.clone(),
                data: data[..read].into(),
            });
        }
        processes.push((
            run.clone(),
            if done { vec![] } else { vec![100 + i as u32] },
        ));
        rows.push((run, done.then_some(0)));
    }

    // Files: the value of each, and the writes in flight, in the order they asked for the lock.
    let mut values: [Option<String>; 2] = [None, None];
    let mut open: Vec<Pending> = Vec::new();
    let mut next = 0;
    for _ in 0..draw(tc, 24) {
        let path = draw(tc, 2) as usize;
        match draw(tc, 4) {
            0 => {
                next += 1;
                let value = format!("v{next}");
                let id = h.send(write(&format!("f{path}"), &value));
                h.queued(id);
                open.push(Pending {
                    id,
                    path,
                    value,
                    applied: false,
                });
            }
            // The lock goes to whoever has waited longest.
            1 => {
                if let Some(w) = open.iter_mut().find(|w| w.path == path && !w.applied) {
                    apply(&mut h, &mut values, w);
                }
            }
            2 if !open.is_empty() => {
                let i = draw(tc, open.len() as u64) as usize;
                if draw(tc, 4) == 0 {
                    h.left(open.remove(i).id);
                } else {
                    let path = open[i].path;
                    for w in open[..=i].iter_mut().filter(|w| w.path == path) {
                        if !w.applied {
                            apply(&mut h, &mut values, w);
                        }
                    }
                    h.answer(open.remove(i).id, Answer::Ok);
                }
            }
            _ => {
                let value = values[path].clone();
                h.read(&format!("f{path}"), value.as_deref());
            }
        }
    }
    for w in open {
        h.left(w.id);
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
    match draw(tc, 13) {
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
        // A byte the job read that no one sent.
        9 => {
            h.saw(Witness::Received {
                run: "r0".into(),
                data: "#".into(),
            });
            P11
        }
        // A read of a file no one writes, short.
        10 => {
            h.saw(Witness::File {
                path: "p".into(),
                value: Some("whole".into()),
            });
            h.read("p", Some("who"));
            P11
        }
        // A later writer is given the lock first.
        11 => {
            let first = h.send(write("f9", "a"));
            let second = h.send(write("f9", "b"));
            for id in [first, second] {
                h.queued(id);
            }
            h.granted(second);
            P12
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
                id: 4,
                after: vec![After::Sent(1)],
                act: Act::Client {
                    client: 1,
                    does: ClientFault::ReadsNothing,
                },
            },
            Step {
                id: 5,
                after: vec![],
                act: Act::Job {
                    step: 1,
                    does: JobFault::IgnoresSigterm,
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
