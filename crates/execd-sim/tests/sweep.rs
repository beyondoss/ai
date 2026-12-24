//! The sweep over a made-up table of 40 points.
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

mod support;

use std::collections::BTreeSet;

use execd_sim::history::{Fault, PointFault};
use execd_sim::ops::OpKind;
use execd_sim::plan::{Act, After, Plan};
use execd_sim::sweep::{Combo, Outside, Strike, Then, combos, missing, plan, unswept};
use support::universe::universe;

#[test]
fn one_plan_for_each_operation_point_and_fault() {
    let (table, reach) = universe();
    let all = combos(&table, &reach);
    let words = || reach.values().flatten().flat_map(|point| &table[point]);
    let at_points = words().count();
    // Each disk fault again, before a restart and before a power loss.
    let disk = words()
        .filter(|w| matches!(w, PointFault::Fail | PointFault::Full | PointFault::Partial))
        .count();
    let outside = OpKind::ALL.len() * Outside::ALL.len();
    assert_eq!(all.len(), at_points + outside + disk * Then::ALL.len());
    assert_eq!(all.iter().filter(|c| c.then.is_some()).count(), disk * 2);
    println!(
        "{} combinations: {at_points} at points, {outside} from outside, {} in the second tier",
        all.len(),
        disk * 2
    );
    let names: BTreeSet<String> = all.iter().map(Combo::to_string).collect();
    assert_eq!(names.len(), all.len(), "two combinations share a name");
    assert_eq!(all, combos(&table, &reach), "the order is stable");
    assert_eq!(unswept(&table, &reach), (Vec::new(), Vec::new()));
}

#[test]
fn every_plan_of_the_sweep_runs_to_its_end_and_strikes_once() {
    let (table, reach) = universe();
    for combo in combos(&table, &reach) {
        let p = plan(&combo);
        p.check()
            .unwrap_or_else(|why| panic!("{combo}: {why}\n{p:#?}"));
        assert_eq!(Plan::from_json(&p.to_json().unwrap()).unwrap(), p);
        let calls = p.steps.iter().filter_map(|s| match &s.act {
            Act::Call { op, .. } => Some(op.kind()),
            _ => None,
        });
        assert!(
            calls.into_iter().any(|k| k == combo.op),
            "{combo} never asks"
        );
        let struck: Vec<Combo> = execd_sim::coverage::strikes(&p)
            .into_iter()
            .map(|s| s.1)
            .collect();
        let mut wanted = vec![Combo {
            then: None,
            ..combo.clone()
        }];
        wanted.extend(combo.then.map(|then| Combo {
            op: combo.op,
            strike: Strike::Outside(match then {
                Then::Restart => Outside::KillExecd,
                Then::PowerLoss => Outside::PowerLoss,
            }),
            then: None,
        }));
        assert_eq!(struck, wanted, "{combo}: {p:#?}");
        if combo.then.is_some() {
            killed_once_the_call_is_over(&combo, &p);
        }
    }
}

/// The kill waits for the call under test to be over, and for a command it started to have ended.
fn killed_once_the_call_is_over(combo: &Combo, p: &Plan) {
    let asked = |id: u32| p.call(id).is_some_and(|(client, _)| client == 1);
    let kill = p
        .steps
        .iter()
        .find(|s| matches!(s.act, Act::Fault(Fault::KillExecd | Fault::PowerLoss)))
        .unwrap();
    assert!(
        kill.after
            .iter()
            .any(|a| matches!(a, After::Done(c) if asked(*c))),
        "{combo}: {kill:?}"
    );
    let (call, starts) = p
        .steps
        .iter()
        .find_map(|s| match &s.act {
            Act::Call { client: 1, op, .. } => Some((s.id, op.starts())),
            _ => None,
        })
        .unwrap();
    if starts {
        let ended = p
            .steps
            .iter()
            .find(|s| s.act == Act::Finish { step: call })
            .unwrap();
        assert!(kill.after.contains(&After::Done(ended.id)), "{combo}");
    }
}

/// A resize writes nothing: its terminal's command is ended before the fault that follows, so that it
/// has written past the point by then.
#[test]
fn a_terminals_command_has_ended_before_what_follows_a_fault_in_its_output() {
    let p = plan(&Combo {
        op: OpKind::Resize,
        strike: Strike::At {
            point: "log.append".into(),
            fault: PointFault::Fail,
        },
        then: Some(Then::Restart),
    });
    p.check().unwrap();
    let kill = p
        .steps
        .iter()
        .find(|s| matches!(s.act, Act::Fault(Fault::KillExecd)))
        .unwrap();
    assert!(
        kill.after.iter().any(|a| matches!(a, After::Done(f)
            if p.steps.iter().any(|s| s.id == *f && matches!(s.act, Act::Finish { .. })))),
        "{p:#?}"
    );
}

/// A command writing past its share into a disk that stays broken cannot end: execd is ended while
/// the disk still refuses, once it has, and no step waits for the command.
#[test]
fn what_follows_a_refused_overflow_does_not_wait_for_the_command() {
    for then in Then::ALL.map(Some).into_iter().chain([None]) {
        let p = plan(&Combo {
            op: OpKind::StartOverflow,
            strike: Strike::At {
                point: "log.append".into(),
                fault: PointFault::FailStays,
            },
            then,
        });
        p.check().unwrap();
        let call = p
            .steps
            .iter()
            .find(|s| matches!(s.act, Act::Call { client: 1, .. }))
            .unwrap()
            .id;
        assert!(
            !p.steps.iter().any(|s| s.act == Act::Finish { step: call }),
            "{p:#?}"
        );
        let kill = p
            .steps
            .iter()
            .find(|s| matches!(s.act, Act::Fault(Fault::KillExecd | Fault::PowerLoss)));
        assert_eq!(kill.is_some(), then.is_some());
        if let Some(kill) = kill {
            assert!(
                kill.after.contains(&After::Struck {
                    point: "log.append".into(),
                    step: call,
                }),
                "{p:#?}"
            );
        }
    }
}

#[test]
fn what_was_not_run_is_named() {
    let (table, reach) = universe();
    let all = combos(&table, &reach);
    let mut ran: BTreeSet<String> = all.iter().map(Combo::to_string).collect();
    assert!(missing(&all, &ran).is_empty());
    ran.remove("start@start.spawned:die");
    ran.remove("retire!pause_execd");
    ran.remove("start@log.append:full+restart");
    ran.remove("upload@archive.apply:fail+power_loss");
    let left: Vec<String> = missing(&all, &ran).iter().map(|c| c.to_string()).collect();
    assert_eq!(
        left,
        [
            "start@log.append:full+restart",
            "start@start.spawned:die",
            "upload@archive.apply:fail+power_loss",
            "retire!pause_execd"
        ]
    );
}

#[test]
fn a_gap_between_the_table_and_the_reach_map_is_said() {
    let (mut table, mut reach) = universe();
    table.insert("new.point".into(), BTreeSet::new());
    reach
        .get_mut(&OpKind::List)
        .map_or_else(Default::default, std::mem::take);
    reach
        .entry(OpKind::List)
        .or_default()
        .insert("gone.point".into());
    assert_eq!(
        unswept(&table, &reach),
        (
            vec!["new.point".to_string()],
            vec!["gone.point".to_string()]
        )
    );
    let list = combos(&table, &reach)
        .into_iter()
        .filter(|c| c.op == OpKind::List && matches!(c.strike, Strike::At { .. }))
        .count();
    assert_eq!(list, 0);
}
