//! Failures planted in generated plans shrink to the smallest plan that shows them.
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

mod support;

use execd_sim::coverage::Coverage;
use execd_sim::generate::{Rng, generate};
use execd_sim::history::{Fault, Op};
use execd_sim::ops::OpKind;
use execd_sim::plan::{Act, Plan};
use execd_sim::shrink::shrink;
use support::universe::universe;

fn has(plan: &Plan, pred: impl Fn(&Act) -> bool) -> bool {
    plan.steps.iter().any(|s| pred(&s.act))
}

fn asks(plan: &Plan, kind: OpKind) -> bool {
    has(
        plan,
        |a| matches!(a, Act::Call { op, .. } if op.kind() == kind),
    )
}

/// The first plan from `seed` on that `fails` accepts.
fn failing(fails: impl Fn(&Plan) -> bool) -> Plan {
    let (table, reach) = universe();
    (0..)
        .map(|seed| generate(seed, &table, &reach, &Coverage::default()))
        .find(|p| fails(p) && p.steps.len() > 12)
        .unwrap()
}

/// Shrink `plan`, and count the calls.
fn shrunk(plan: &Plan, runs: u32, mut fails: impl FnMut(&Plan) -> bool) -> (Plan, usize) {
    let mut calls = 0;
    let small = shrink(plan, runs, |p| {
        calls += 1;
        fails(p)
    });
    assert_eq!(small.check(), Ok(()));
    (small, calls)
}

#[test]
fn one_call_is_one_step() {
    let fails = |p: &Plan| asks(p, OpKind::Logs);
    let plan = failing(fails);
    let (small, calls) = shrunk(&plan, 1, fails);
    assert_eq!(small.steps.len(), 1, "{small:#?}");
    assert!(small.steps[0].after.is_empty());
    assert!(calls <= 120, "{calls} calls for {} steps", plan.steps.len());
}

#[test]
fn a_stop_and_a_kill_are_what_is_left() {
    // A job, a stop of it, a kill and the restart a kill needs.
    let fails = |p: &Plan| asks(p, OpKind::Stop) && has(p, |a| *a == Act::Fault(Fault::KillExecd));
    let plan = failing(fails);
    let (small, calls) = shrunk(&plan, 1, fails);
    assert_eq!(small.steps.len(), 4, "{small:#?}");
    assert_eq!(small.faults(), 1);
    assert!(calls <= 250, "{calls} calls for {} steps", plan.steps.len());
}

#[test]
fn a_flaky_failure_is_asked_again_and_only_seen_failures_are_kept() {
    let planted = |p: &Plan| asks(p, OpKind::Delete);
    let plan = failing(planted);
    // Fails one time in three.
    let mut rng = Rng::new(1);
    let mut seen = Vec::new();
    let (small, calls) = shrunk(&plan, 30, |p| {
        let failed = planted(p) && rng.one_in(3);
        if failed {
            seen.push(p.clone());
        }
        failed
    });
    assert!(seen.contains(&small), "kept a plan never seen to fail");
    assert_eq!(small.steps.len(), 1, "{small:#?}");
    assert!(calls <= 2_000, "{calls}");
}

#[test]
fn a_check_that_never_fails_again_leaves_the_plan() {
    let plan = failing(|_| true);
    let (same, _) = shrunk(&plan, 2, |_| false);
    assert_eq!(same, plan);
}

#[test]
fn values_get_simpler() {
    let paused = |p: &Plan| {
        has(p, |a| matches!(a, Act::Fault(Fault::PauseExecd { .. })))
            && has(p, |a| {
                matches!(
                    a,
                    Act::Call {
                        op: Op::Upload { .. },
                        ..
                    }
                )
            })
    };
    let plan = failing(paused);
    let (small, _) = shrunk(&plan, 1, paused);
    assert!(
        has(&small, |a| *a == Act::Fault(Fault::PauseExecd { ms: 1 })),
        "{small:#?}"
    );
    assert!(has(
        &small,
        |a| matches!(a, Act::Call { client: 1, op: Op::Upload { files }, .. } if files.len() == 1)
    ));
}
