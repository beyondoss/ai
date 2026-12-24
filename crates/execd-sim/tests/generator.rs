//! The generator over many seeds, and the account of what it has tried.
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

mod support;

use std::collections::BTreeSet;

use execd_sim::MAX_FAULTS;
use execd_sim::coverage::{Coverage, strikes};
use execd_sim::generate::{Rng, generate};
use execd_sim::history::{Answer, Event, History, Op, PointFault};
use execd_sim::ops::OpKind;
use execd_sim::plan::{Act, After, Plan, Step};
use execd_sim::sweep::{Strike, combos};
use support::universe::universe;

#[test]
fn every_plan_is_well_formed() {
    let (table, reach) = universe();
    let mut tried = Coverage::default();
    for seed in 0..5_000 {
        let p = generate(seed, &table, &reach, &tried);
        p.check()
            .unwrap_or_else(|why| panic!("seed {seed}: {why}\n{p:#?}"));
        assert!(p.faults() <= MAX_FAULTS, "seed {seed}");
        // A point is only waited for, or struck, where the operation reaches it.
        let reaches = |call: u32, point: &str| {
            let (_, op) = p.call(call).unwrap();
            reach.get(&op.kind()).is_some_and(|r| r.contains(point))
        };
        for s in &p.steps {
            for a in &s.after {
                if let After::Reached { point, step } = a {
                    assert!(reaches(*step, point), "seed {seed}: {point}");
                }
            }
            if let Act::Inject { step, point, fault } = &s.act {
                assert!(reaches(*step, point), "seed {seed}: {point}");
                assert!(table[point].contains(fault), "seed {seed}: {point}");
            }
        }
        for (_, a) in strikes(&p) {
            tried.add(&a.to_string(), "~list");
        }
    }
}

#[test]
fn several_clients_overlap() {
    let (table, reach) = universe();
    let p = generate(7, &table, &reach, &Coverage::default());
    let clients: BTreeSet<u32> = p
        .steps
        .iter()
        .filter_map(|s| match s.act {
            Act::Call { client, .. } => Some(client),
            _ => None,
        })
        .collect();
    assert!(clients.len() >= 3, "{clients:?}");
}

/// FNV-1a over the JSON of the plans of the first 200 seeds.
#[test]
fn a_seed_gives_the_same_plan_everywhere() {
    // SplitMix64's published first outputs for seed 0.
    let mut rng = Rng::new(0);
    assert_eq!(rng.next_u64(), 0xe220_a839_7b1d_cdaf);
    assert_eq!(rng.next_u64(), 0x6e78_9e6a_a1b9_65f4);
    let (table, reach) = universe();
    let mut hash = 0xcbf2_9ce4_8422_2325_u64;
    for seed in 0..200 {
        let p = generate(seed, &table, &reach, &Coverage::default());
        for byte in serde_json::to_vec(&p).unwrap() {
            hash = (hash ^ u64::from(byte)).wrapping_mul(0x100_0000_01b3);
        }
    }
    assert_eq!(
        hash, PINNED,
        "the plans a seed gives have changed: {hash:#x}"
    );
}

/// Changes when the generator does, and only then.
const PINNED: u64 = 0x4bda_79e5_f51e_3b55;

/// The seeds needed until each of `want` has been in a plan.
fn seeds_until(want: usize, mut seen_in: impl FnMut(&Plan) -> Vec<String>) -> u64 {
    let (table, reach) = universe();
    let mut tried = Coverage::default();
    let mut seen = BTreeSet::new();
    for seed in 0..20_000 {
        let p = generate(seed, &table, &reach, &tried);
        seen.extend(seen_in(&p));
        for (_, combo) in strikes(&p) {
            tried.add(&combo.to_string(), "~list");
        }
        if seen.len() == want {
            return seed + 1;
        }
    }
    panic!("only {} of {want} after 20000 seeds", seen.len());
}

#[test]
fn every_operation_point_and_fault_shows_up() {
    let (table, reach) = universe();
    let operations = seeds_until(OpKind::ALL.len(), |p| {
        p.steps
            .iter()
            .filter_map(|s| match &s.act {
                Act::Call { op, .. } => Some(op.kind().name().to_string()),
                _ => None,
            })
            .collect()
    });
    let points = seeds_until(table.len(), |p| {
        strikes(p)
            .into_iter()
            .filter_map(|(_, c)| match c.strike {
                Strike::At { point, .. } => Some(point),
                Strike::Outside(_) => None,
            })
            .collect()
    });
    // Every word at a point, and every fault from outside.
    let words: BTreeSet<PointFault> = table.values().flatten().copied().collect();
    let faults = seeds_until(words.len() + 7, |p| {
        strikes(p)
            .into_iter()
            .map(|(_, c)| match c.strike {
                Strike::At { fault, .. } => format!("{fault:?}"),
                Strike::Outside(o) => o.name().to_string(),
            })
            .collect()
    });
    let all = combos(&table, &reach)
        .iter()
        .filter(|c| c.then.is_none())
        .count();
    let every = seeds_until(all, |p| {
        strikes(p).iter().map(|(_, c)| c.to_string()).collect()
    });
    println!(
        "seeds for every operation {operations}, point {points}, fault {faults}, all {all} combinations {every}"
    );
    assert!(operations <= 50, "{operations}");
    assert!(points <= 350, "{points}");
    assert!(faults <= 100, "{faults}");
    assert!(every <= 2 * all as u64, "{every}");
}

/// P9's plan: two scopes start under one job name and one key, and both list, none waiting for the
/// other to be answered.
#[test]
fn two_scopes_meet_under_one_name_and_key() {
    let (table, reach) = universe();
    let meets = |p: &Plan| {
        let calls = |scope: &str, pred: &dyn Fn(&Op) -> bool| -> Vec<&Step> {
            p.steps
                .iter()
                .filter(
                    |s| matches!(&s.act, Act::Call { scope: x, op, .. } if x == scope && pred(op)),
                )
                .collect()
        };
        let start = |scope: &str| {
            calls(
                scope,
                &|o| matches!(o, Op::Start { job, key: Some(k), .. } if job == "twin" && k == "k-twin"),
            )
        };
        let (a, b) = (start("a"), start("b"));
        if a.is_empty() || b.is_empty() {
            return false;
        }
        let twins = [a[0].id, b[0].id];
        // The lists of both scopes that wait only for one of those starts to be sent.
        ["a", "b"].iter().all(|scope| {
            calls(scope, &|o| *o == Op::List).iter().any(|l| {
                l.after
                    .iter()
                    .any(|w| matches!(w, After::Sent(s) if twins.contains(s)))
            })
        })
    };
    let first =
        (0..SCOPE_SEEDS).find(|seed| meets(&generate(*seed, &table, &reach, &Coverage::default())));
    println!("two scopes meet at seed {first:?}");
    assert!(first.is_some(), "not within {SCOPE_SEEDS} seeds");
}

const SCOPE_SEEDS: u64 = 40;

fn step(id: u32, after: Vec<After>, act: Act) -> Step {
    Step { id, after, act }
}

fn call(id: u32, client: u32, op: Op) -> Step {
    let scope = "a".into();
    step(id, Vec::new(), Act::Call { client, scope, op })
}

#[test]
fn coverage_counts_only_what_the_history_shows() {
    let plan = Plan::new(
        0,
        vec![
            call(1, 1, Op::List),
            call(
                2,
                2,
                Op::Logs {
                    tail: None,
                    query: None,
                    from: None,
                    limit: None,
                    before: None,
                    follow_ms: None,
                },
            ),
            step(
                3,
                Vec::new(),
                Act::Inject {
                    step: 1,
                    point: "p".into(),
                    fault: PointFault::Hold,
                },
            ),
        ],
    );
    let sent = |id, op| Event::Sent {
        id,
        scope: "a".into(),
        op,
    };
    let done = |id| Event::Answered {
        id,
        answer: Answer::Ok,
    };
    let injected = Event::Injected {
        id: 1,
        point: "p".into(),
        fault: PointFault::Hold,
    };
    let mut met = Coverage::default();
    met.record(
        &plan,
        &History::new(
            1,
            vec![
                sent(1, Op::List),
                injected.clone(),
                sent(
                    2,
                    Op::Logs {
                        tail: None,
                        query: None,
                        from: None,
                        limit: None,
                        before: None,
                        follow_ms: None,
                    },
                ),
                done(2),
                done(1),
            ],
        ),
    );
    assert_eq!(met.tried("list@p:hold", "~logs"), 1);

    // One after the other, and a fault that never happened.
    for events in [
        vec![
            sent(1, Op::List),
            injected,
            done(1),
            sent(
                2,
                Op::Logs {
                    tail: None,
                    query: None,
                    from: None,
                    limit: None,
                    before: None,
                    follow_ms: None,
                },
            ),
            done(2),
        ],
        vec![
            sent(1, Op::List),
            sent(
                2,
                Op::Logs {
                    tail: None,
                    query: None,
                    from: None,
                    limit: None,
                    before: None,
                    follow_ms: None,
                },
            ),
            done(2),
            done(1),
        ],
    ] {
        let mut apart = Coverage::default();
        apart.record(&plan, &History::new(1, events));
        assert_eq!(apart, Coverage::default());
    }
}

#[test]
fn coverage_merges_and_shares() {
    let (table, reach) = universe();
    let mut all = combos(&table, &reach);
    let both_tiers = all.clone();
    all.retain(|c| c.then.is_none());
    let n = all.len() as u64;
    let total = n * (n - 1) / 2 + n * OpKind::ALL.len() as u64;
    let name = |i: usize| all[i].to_string();
    let mut one = Coverage::default();
    one.add(&name(0), &name(1));
    one.add(&name(0), "~list");
    let mut two = Coverage::default();
    two.add(&name(1), &name(0));
    two.add(&name(2), "~list");
    // A pair of a point that is gone is not of this sweep.
    two.add(&name(0), "start@gone:die");
    one.merge(&two);
    assert_eq!(one.tried(&name(0), &name(1)), 2);
    assert_eq!(one.share(&both_tiers), (3, total));
    let json = serde_json::to_string(&one).unwrap();
    assert_eq!(serde_json::from_str::<Coverage>(&json).unwrap(), one);
}

#[test]
fn a_plan_that_waits_on_itself_is_refused() {
    // Held, and released only once it is answered.
    let plan = Plan::new(
        0,
        vec![
            call(1, 1, Op::List),
            step(
                2,
                Vec::new(),
                Act::Inject {
                    step: 1,
                    point: "p".into(),
                    fault: PointFault::Hold,
                },
            ),
            step(
                3,
                vec![After::Done(1)],
                Act::Release {
                    step: 1,
                    point: "p".into(),
                },
            ),
        ],
    );
    assert!(plan.check().is_err());
    // A command nobody ends, waited for.
    let mut exec = vec![
        call(
            1,
            1,
            Op::Exec {
                run: "r".into(),
                stream: false,
            },
        ),
        call(2, 2, Op::List),
    ];
    exec[1].after = vec![After::Done(1)];
    assert!(Plan::new(0, exec.clone()).check().is_err());
    exec.insert(1, step(3, vec![After::Sent(1)], Act::Finish { step: 1 }));
    assert_eq!(Plan::new(0, exec).check(), Ok(()));
    // Held and never released, killed and never restarted, a job never started.
    let held = Act::Inject {
        step: 1,
        point: "p".into(),
        fault: PointFault::Die,
    };
    let dies = Plan::new(0, vec![call(1, 1, Op::List), step(2, Vec::new(), held)]);
    assert!(dies.check().is_err());
    let lost = Plan::new(0, vec![call(1, 1, Op::Get { run: "r".into() })]);
    assert!(lost.check().is_err());
}

#[test]
fn every_plan_of_readers_runs_to_its_end() {
    for seed in 0..5_000 {
        let p = execd_sim::readers::generate_readers(seed);
        p.check()
            .unwrap_or_else(|why| panic!("seed {seed}: {why}\n{p:#?}"));
    }
}
