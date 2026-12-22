//! The sweep over a made-up table of 40 points.
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

mod support;

use std::collections::BTreeSet;

use execd_sim::ops::OpKind;
use execd_sim::plan::{Act, Plan};
use execd_sim::sweep::{Combo, Outside, Strike, combos, missing, plan, unswept};
use support::universe::universe;

#[test]
fn one_plan_for_each_operation_point_and_fault() {
    let (table, reach) = universe();
    let all = combos(&table, &reach);
    let at_points: usize = reach
        .values()
        .flatten()
        .map(|point| table[point].len())
        .sum();
    assert_eq!(
        all.len(),
        at_points + OpKind::ALL.len() * Outside::ALL.len()
    );
    println!(
        "{} combinations: {at_points} at points, {} from outside",
        all.len(),
        all.len() - at_points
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
        let struck = execd_sim::coverage::strikes(&p);
        assert_eq!(
            struck.iter().map(|s| &s.1).collect::<Vec<_>>(),
            vec![&combo],
            "{p:#?}"
        );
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
    let left: Vec<String> = missing(&all, &ran).iter().map(|c| c.to_string()).collect();
    assert_eq!(left, ["start@start.spawned:die", "retire!pause_execd"]);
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
