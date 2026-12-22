//! Is there one order of a file's writes that explains every read? A register per path: each
//! operation takes effect at one instant between its send and its answer, one with no answer at
//! any later instant or never.

use std::collections::HashSet;

/// Visited states past which a path is too ambiguous to judge.
pub(crate) const MAX_STATES: usize = 200_000;

#[derive(Clone, Copy, Debug)]
pub(crate) struct Act<'a> {
    /// The event that sent it.
    pub sent: usize,
    /// It takes effect before this event, if at all. `None`: at any later time.
    pub by: Option<usize>,
    /// It took effect (answered ok, or a read's answer).
    pub must: bool,
    pub read: bool,
    pub value: Option<&'a str>,
}

#[derive(Debug, PartialEq, Eq)]
pub(crate) enum Found {
    Order,
    None,
    TooMany,
}

/// Search for an order of `acts` over a file that does not exist at first.
pub(crate) fn search(acts: &[Act<'_>]) -> Found {
    // A set of operations is a bit mask.
    if acts.len() > 128 {
        return Found::TooMany;
    }
    let mask = |pred: &dyn Fn(&Act<'_>) -> bool| {
        acts.iter()
            .enumerate()
            .filter(|(_, b)| pred(b))
            .fold(0u128, |m, (i, _)| m | (1 << i))
    };
    let musts = mask(&|b| b.must);
    // Per operation: those whose time ran out before it was sent. A must among them has to be
    // placed first; the others never happen once it is.
    let over: Vec<u128> = acts
        .iter()
        .map(|a| mask(&|b| b.by.is_some_and(|by| by < a.sent)))
        .collect();
    let mut seen: HashSet<(u128, Option<&str>)> = HashSet::new();
    let mut todo: Vec<(u128, Option<&str>)> = vec![(0, None)];
    while let Some((done, value)) = todo.pop() {
        if done & musts == musts {
            return Found::Order;
        }
        for (i, (a, over)) in acts.iter().zip(&over).enumerate() {
            let me = 1 << i;
            if done & me != 0 || over & musts & !done & !me != 0 || (a.read && a.value != value) {
                continue;
            }
            let next = done | me | (over & !musts);
            let value = if a.read { value } else { a.value };
            if seen.insert((next, value)) {
                if seen.len() > MAX_STATES {
                    return Found::TooMany;
                }
                todo.push((next, value));
            }
        }
    }
    Found::None
}
