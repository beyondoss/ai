//! History to verdict: one function per promise of `crates/execd/docs/PROMISES.md`.
//!
//! An operation with no answer may or may not have happened. Each function accuses only when no
//! possibility explains what was seen. Promises marked "after calm" read only what was seen after
//! [`Event::Settled`], and are listed as not judged when the history has something for them to
//! judge and no such sight of it.

use std::collections::{BTreeMap, BTreeSet};

use crate::history::{Answer, Event, History, Leftover, Op, Row, Witness};
use crate::register::{Act, Found, search};

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub enum Promise {
    P1,
    P2,
    P3,
    P4,
    P5,
    P6,
    P7,
    P8,
    P9,
    P10,
}

/// A broken promise, with the places in the history that show it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Violation {
    pub promise: Promise,
    pub events: Vec<usize>,
    pub what: String,
}

#[derive(Debug, Default)]
pub struct Verdict {
    pub violations: Vec<Violation>,
    /// Too many possibilities to decide within the bound: not a pass, and counted.
    pub too_ambiguous: Vec<(Promise, String)>,
    /// The history lacks what would decide it.
    pub not_judged: BTreeSet<Promise>,
    /// Events no run of execd produces: the director's fault, and nothing is trusted.
    pub malformed: Vec<String>,
}

impl Verdict {
    /// Every promise was judged, and held.
    pub fn passed(&self) -> bool {
        self.violations.is_empty()
            && self.too_ambiguous.is_empty()
            && self.not_judged.is_empty()
            && self.malformed.is_empty()
    }

    pub fn broke(&self, p: Promise) -> bool {
        self.violations.iter().any(|v| v.promise == p)
    }

    fn accuse(&mut self, promise: Promise, events: Vec<usize>, what: impl Into<String>) {
        self.violations.push(Violation {
            promise,
            events,
            what: what.into(),
        });
    }
}

/// One operation, with where it was sent and answered.
struct Call<'h> {
    sent: usize,
    scope: &'h str,
    op: &'h Op,
    answer: Option<(usize, &'h Answer)>,
}

impl Call<'_> {
    fn ok(&self) -> bool {
        !matches!(self.answer, None | Some((_, Answer::Error { .. })))
    }
}

struct Index<'h> {
    h: &'h History,
    calls: Vec<Call<'h>>,
    seen: Vec<(usize, &'h Witness)>,
    settled: Option<usize>,
}

impl<'h> Index<'h> {
    fn new(h: &'h History, v: &mut Verdict) -> Self {
        let mut calls: Vec<Call<'h>> = Vec::new();
        let mut ids: BTreeMap<u32, usize> = BTreeMap::new();
        let mut left = BTreeSet::new();
        let (mut seen, mut settled) = (Vec::new(), None);
        for (at, event) in h.events.iter().enumerate() {
            match event {
                Event::Sent { id, scope, op } => {
                    if ids.insert(*id, calls.len()).is_some() {
                        v.malformed
                            .push(format!("event {at}: operation {id} sent twice"));
                    }
                    calls.push(Call {
                        sent: at,
                        scope,
                        op,
                        answer: None,
                    });
                }
                Event::Answered { id, answer } => {
                    match ids.get(id).and_then(|i| calls.get_mut(*i)) {
                        Some(c) if c.answer.is_none() && !left.contains(id) => {
                            if !answers(c.op, answer) {
                                v.malformed
                                    .push(format!("event {at}: not an answer to {:?}", c.op));
                            }
                            c.answer = Some((at, answer));
                        }
                        _ => v.malformed.push(format!(
                            "event {at}: an answer operation {id} is not waiting for"
                        )),
                    }
                }
                Event::Left { id } => {
                    left.insert(*id);
                }
                Event::Witness(w) => seen.push((at, w)),
                Event::Settled => settled = Some(at),
                Event::Point { .. } | Event::Injected { .. } | Event::Fault(_) | Event::Calm => {}
            }
        }
        Self {
            h,
            calls,
            seen,
            settled,
        }
    }

    /// The scope that started `run`, and where.
    fn started(&self, run: &str) -> Option<(usize, &'h str)> {
        self.calls.iter().find_map(|c| {
            matches!(c.op, Op::Start { run: r, .. } if r == run).then_some((c.sent, c.scope))
        })
    }

    /// Every run something was started or seen for.
    fn runs(&self) -> BTreeSet<&'h str> {
        let started = self.calls.iter().filter_map(|c| match c.op {
            Op::Start { run, .. } => Some(run.as_str()),
            _ => None,
        });
        let ran = self.seen.iter().filter_map(|(_, w)| match w {
            Witness::Ran { run, .. } => Some(run.as_str()),
            _ => None,
        });
        started.chain(ran).collect()
    }

    /// The last sight of `run`'s processes after the settle bound.
    fn processes(&self, run: &str) -> Option<(usize, &'h [u32])> {
        let settled = self.settled?;
        self.seen.iter().rev().find_map(|(at, w)| match w {
            Witness::Processes { run: r, alive } if r == run && *at > settled => {
                Some((*at, alive.as_slice()))
            }
            _ => None,
        })
    }

    /// The last list `scope` asked for after the settle bound, and its answer.
    fn list(&self, scope: &str) -> Option<(usize, &'h [Row])> {
        let settled = self.settled?;
        self.calls
            .iter()
            .rev()
            .find_map(|c| match (c.op, c.answer) {
                (Op::List, Some((at, Answer::Rows(rows))))
                    if c.scope == scope && c.sent > settled =>
                {
                    Some((at, rows.as_slice()))
                }
                _ => None,
            })
    }

    /// Whether a removal of `run` was asked for, answered or not.
    fn removal_asked(&self, run: &str) -> bool {
        self.calls.iter().any(|c| {
            matches!(c.op, Op::Remove { run: r } | Op::Stop { run: r, remove: true } if r == run)
        })
    }
}

/// Whether `answer` is of the kind `op` is answered with.
fn answers(op: &Op, answer: &Answer) -> bool {
    matches!(
        (op, answer),
        (_, Answer::Error { .. })
            | (Op::Start { .. }, Answer::Started { .. })
            | (Op::Stop { .. }, Answer::Stopped { .. })
            | (Op::List, Answer::Rows(_))
            | (Op::Output { .. }, Answer::Output { .. })
            | (Op::Read { .. }, Answer::Value(_))
            | (
                Op::Remove { .. }
                    | Op::Keep { .. }
                    | Op::Write { .. }
                    | Op::Delete { .. }
                    | Op::Upload { .. },
                Answer::Ok
            )
    )
}

/// Judge a whole history by every promise.
pub fn judge(history: &History) -> Verdict {
    let mut v = Verdict::default();
    let ix = Index::new(history, &mut v);
    p1_supervised(&ix, &mut v);
    p2_stop_kills(&ix, &mut v);
    p3_output(&ix, &mut v);
    p4_runs_once(&ix, &mut v);
    p5_p6_files(&ix, &mut v);
    p6_refused_start(&ix, &mut v);
    p7_answers(&ix, &mut v);
    p8_leaks(&ix, &mut v);
    p9_scopes(&ix, &mut v);
    p10_loss(&ix, &mut v);
    v
}

/// P1: after calm, a job with processes is listed running, and one with none is not.
fn p1_supervised(ix: &Index<'_>, v: &mut Verdict) {
    for run in ix.runs() {
        let Some((start, scope)) = ix.started(run) else {
            continue;
        };
        let (Some((seen, alive)), Some((listed, rows))) = (ix.processes(run), ix.list(scope))
        else {
            v.not_judged.insert(Promise::P1);
            continue;
        };
        let row = rows.iter().find(|r| r.run == run);
        if !alive.is_empty() && row.is_none_or(|r| r.ended.is_some()) {
            v.accuse(
                Promise::P1,
                vec![start, seen, listed],
                format!("{run} has processes {alive:?} and is not listed running"),
            );
        }
        if alive.is_empty() && row.is_some_and(|r| r.ended.is_none()) {
            v.accuse(
                Promise::P1,
                vec![start, seen, listed],
                format!("{run} has no process and is listed running"),
            );
        }
    }
}

/// P2: an accepted stop leaves alive only the survivors it named. It is accepted when it was
/// answered, or when the job's own record shows its signal arrived, answer or none.
fn p2_stop_kills(ix: &Index<'_>, v: &mut Verdict) {
    for c in &ix.calls {
        let Op::Stop { run, .. } = c.op else { continue };
        let (accepted, named) = match c.answer {
            Some((at, Answer::Stopped { survivors })) => (at, survivors.as_slice()),
            Some(_) => continue,
            None => {
                let signalled = ix.seen.iter().find(|(at, w)| {
                    *at > c.sent && matches!(w, Witness::Signalled { run: r } if r == run)
                });
                match signalled {
                    Some((at, _)) => (*at, &[][..]),
                    None => continue,
                }
            }
        };
        match ix.processes(run) {
            None => {
                v.not_judged.insert(Promise::P2);
            }
            Some((seen, alive)) => {
                if alive.iter().any(|p| !named.contains(p)) {
                    v.accuse(
                        Promise::P2,
                        vec![c.sent, accepted, seen],
                        format!("stop of {run} named survivors {named:?}, and {alive:?} are alive"),
                    );
                }
            }
        }
    }
}

/// P3: every byte served is the byte the job wrote at that offset; what is missing is a declared gap.
fn p3_output(ix: &Index<'_>, v: &mut Verdict) {
    for run in ix.runs() {
        // The record, per stream; the command's own, never execd's.
        let mut wrote = [Vec::new(), Vec::new()];
        for (_, w) in &ix.seen {
            if let Witness::Wrote {
                run: r,
                stderr,
                data,
            } = w
                && r == run
            {
                wrote[usize::from(*stderr)].extend_from_slice(data.as_bytes());
            }
        }
        let total = (wrote[0].len() + wrote[1].len()) as u64;
        let finished = ix.seen.iter().find_map(|(at, w)| {
            matches!(w, Witness::Exited { run: r, .. } if r == run).then_some(*at)
        });
        // Every byte served, by offset, with the answer that first served it.
        let mut served: BTreeMap<u64, (u8, bool, usize)> = BTreeMap::new();
        for c in &ix.calls {
            let (
                Op::Output {
                    run: r,
                    from: asked,
                },
                Some((at, Answer::Output { from, chunks, done })),
            ) = (c.op, c.answer)
            else {
                continue;
            };
            if r != run {
                continue;
            }
            if from < asked {
                v.accuse(
                    Promise::P3,
                    vec![c.sent, at],
                    format!("{run}: asked from {asked}, served from {from}"),
                );
            }
            let mut offset = *from;
            for chunk in chunks {
                for &byte in chunk.data.as_bytes() {
                    let first = *served.entry(offset).or_insert((byte, chunk.stderr, at));
                    if (first.0, first.1) != (byte, chunk.stderr) {
                        v.accuse(
                            Promise::P3,
                            vec![first.2, at],
                            format!("{run}: offset {offset} served as two different bytes"),
                        );
                        return;
                    }
                    offset += 1;
                }
            }
            // A finished command's output ends where its record does: short is a loss no gap names.
            if *done
                && let Some(exit) = finished
                && offset != total
            {
                v.accuse(
                    Promise::P3,
                    vec![at, exit],
                    format!("{run}: output ends at {offset}, the job wrote {total} bytes"),
                );
            }
        }
        // Each run of consecutive offsets is, per stream, a piece of the record: at its start if
        // nothing is missing before it, and after the last piece otherwise.
        let mut cursor = [0usize; 2];
        let mut next = 0u64;
        let mut segment = [Vec::new(), Vec::new()];
        let mut answers = Vec::new();
        let mut bytes = served.iter().peekable();
        let mut whole = true;
        while let Some((&offset, &(byte, stderr, at))) = bytes.next() {
            if offset != next {
                whole = false;
            }
            segment[usize::from(stderr)].push(byte);
            if !answers.contains(&at) {
                answers.push(at);
            }
            next = offset + 1;
            if bytes.peek().is_some_and(|(o, _)| **o == next) {
                continue;
            }
            for stream in 0..2 {
                let piece = std::mem::take(&mut segment[stream]);
                if piece.is_empty() {
                    continue;
                }
                let rest = &wrote[stream][cursor[stream]..];
                let found = if whole {
                    rest.starts_with(&piece).then_some(0)
                } else {
                    rest.windows(piece.len()).position(|w| w == piece)
                };
                let Some(found) = found else {
                    v.accuse(
                        Promise::P3,
                        answers.clone(),
                        format!(
                            "{run}: bytes ending at offset {next} are not what the job wrote there"
                        ),
                    );
                    return;
                };
                cursor[stream] += found + piece.len();
            }
            answers.clear();
        }
    }
}

/// P4: a start runs its command once, however often it is retried and execd restarted. A removal
/// frees the key, so a start sent after one may run it again.
fn p4_runs_once(ix: &Index<'_>, v: &mut Verdict) {
    for run in ix.runs() {
        let mut pids = BTreeSet::new();
        let mut spawns = Vec::new();
        for (at, w) in &ix.seen {
            if let Witness::Ran { run: r, pid } = w
                && r == run
                && pids.insert(*pid)
            {
                spawns.push(*at);
            }
        }
        let starts = ix
            .calls
            .iter()
            .filter(|c| matches!(c.op, Op::Start { run: r, .. } if r == run));
        let (mut keyed, mut unkeyed) = (Vec::new(), 0);
        for c in starts {
            match c.op {
                Op::Start { key: Some(_), .. } => keyed.push(c.sent),
                _ => unkeyed += 1,
            }
        }
        let freed = ix
            .calls
            .iter()
            .filter(|c| {
                matches!(c.op, Op::Remove { run: r } | Op::Stop { run: r, remove: true } if r == run)
                    && keyed.iter().any(|s| *s > c.sent)
            })
            .count();
        let allowed = unkeyed + usize::from(!keyed.is_empty()) + freed;
        if spawns.len() > allowed {
            keyed.extend(spawns.iter().copied());
            v.accuse(
                Promise::P4,
                keyed,
                format!("{run} ran {} times, {allowed} allowed", spawns.len()),
            );
        }
    }
}

/// One operation on one path, before it is known how strictly to read an error.
struct FileOp<'h> {
    sent: usize,
    call: Option<&'h Call<'h>>,
    read: bool,
    value: Option<&'h str>,
}

impl<'h> FileOp<'h> {
    /// The register's view of it as known at event `now`. `strict` reads an error as P6 does: it
    /// happened before its answer, and only to the paths it names.
    fn act(&self, path: &str, now: usize, strict: bool) -> Option<Act<'h>> {
        let (by, must) = match self.call.and_then(|c| c.answer) {
            // A witness's read is an instant.
            _ if self.call.is_none() => (Some(self.sent), true),
            Some((at, Answer::Error { changed, later, .. })) if at <= now && strict => {
                let names = |paths: &[String]| paths.iter().any(|p| p == path);
                if names(later) {
                    (None, false)
                } else if names(changed) {
                    (Some(at), false)
                } else {
                    return None;
                }
            }
            Some((at, Answer::Error { .. })) if at <= now => (None, false),
            Some((at, _)) if at <= now => (Some(at), true),
            _ => (None, false),
        };
        Some(Act {
            sent: self.sent,
            by,
            must,
            read: self.read,
            value: self.value,
        })
    }
}

/// P5: a read returns the latest completed write, or one that overlapped it. P6: an operation
/// answered with an error changes only what it names, and nothing later.
///
/// Both are one search: P5 lets a failed write happen at any time, P6 holds it to its answer.
fn p5_p6_files(ix: &Index<'_>, v: &mut Verdict) {
    let mut paths: BTreeMap<&str, Vec<FileOp<'_>>> = BTreeMap::new();
    for c in &ix.calls {
        let mut on = |path, read, value| {
            paths.entry(path).or_default().push(FileOp {
                sent: c.sent,
                call: Some(c),
                read,
                value,
            });
        };
        match (c.op, c.answer) {
            (Op::Write { path, value }, _) => on(path.as_str(), false, Some(value.as_str())),
            (Op::Delete { path }, _) => on(path.as_str(), false, None),
            (Op::Upload { files }, _) => {
                for (path, value) in files {
                    on(path.as_str(), false, Some(value.as_str()));
                }
            }
            (Op::Read { path }, Some((_, Answer::Value(value)))) => {
                on(path.as_str(), true, value.as_deref());
            }
            _ => {}
        }
    }
    for (at, w) in &ix.seen {
        if let Witness::File { path, value } = w {
            paths.entry(path).or_default().push(FileOp {
                sent: *at,
                call: None,
                read: true,
                value: value.as_deref(),
            });
        }
    }
    for (path, ops) in paths {
        // Each read in the order it was answered: the first that cannot be explained is the evidence.
        let answered = |o: &FileOp<'_>| o.call.and_then(|c| c.answer).map_or(o.sent, |a| a.0);
        let mut reads: Vec<usize> = ops.iter().filter(|o| o.read).map(answered).collect();
        reads.sort_unstable();
        'reads: for now in reads {
            let known = |o: &&FileOp<'_>| {
                if o.read {
                    answered(o) <= now
                } else {
                    o.sent < now
                }
            };
            for (strict, promise) in [(false, Promise::P5), (true, Promise::P6)] {
                let acts: Vec<Act<'_>> = ops
                    .iter()
                    .filter(known)
                    .filter_map(|o| o.act(path, now, strict))
                    .collect();
                match search(&acts) {
                    Found::Order => {}
                    Found::TooMany => {
                        v.too_ambiguous.push((promise, path.to_string()));
                        break 'reads;
                    }
                    Found::None => {
                        let mut events: Vec<usize> =
                            ops.iter().filter(known).map(|o| o.sent).collect();
                        events.push(now);
                        events.sort_unstable();
                        events.dedup();
                        v.accuse(
                            promise,
                            events,
                            format!(
                                "{path}: no order of its writes explains the read answered at {now}"
                            ),
                        );
                        break 'reads;
                    }
                }
            }
        }
    }
}

/// P6, for a start: one that failed never runs.
fn p6_refused_start(ix: &Index<'_>, v: &mut Verdict) {
    for run in ix.runs() {
        let starts: Vec<&Call<'_>> = ix
            .calls
            .iter()
            .filter(|c| matches!(c.op, Op::Start { run: r, .. } if r == run))
            .collect();
        let failed = |c: &&Call<'_>| matches!(c.answer, Some((_, Answer::Error { .. })));
        if starts.is_empty() || !starts.iter().all(failed) {
            continue;
        }
        let ran = ix
            .seen
            .iter()
            .find(|(_, w)| matches!(w, Witness::Ran { run: r, .. } if r == run));
        if let Some((at, _)) = ran {
            let mut events: Vec<usize> = starts.iter().map(|c| c.sent).collect();
            events.push(*at);
            v.accuse(
                Promise::P6,
                events,
                format!("{run}: every start was answered with an error, and it ran"),
            );
        }
    }
}

/// P7: what waits on nothing is answered within the bound, and execd does not die.
fn p7_answers(ix: &Index<'_>, v: &mut Verdict) {
    let bound = ix.h.probe_bound_ms;
    let probed = |w: &Witness| matches!(w, Witness::Probe { .. });
    if !ix.calls.is_empty() && !ix.seen.iter().any(|(_, w)| probed(w)) {
        v.not_judged.insert(Promise::P7);
    }
    for (at, w) in &ix.seen {
        match w {
            Witness::Probe { what, took_ms } if took_ms.is_none_or(|t| t > bound) => v.accuse(
                Promise::P7,
                vec![*at],
                format!("{what} took {took_ms:?} ms, bound {bound}"),
            ),
            Witness::ExecdDied => v.accuse(Promise::P7, vec![*at], "execd died"),
            _ => {}
        }
    }
}

/// P8: after calm, nothing is left that was not there before.
fn p8_leaks(ix: &Index<'_>, v: &mut Verdict) {
    let mut looked = false;
    for (at, w) in &ix.seen {
        if let Witness::Leftovers(found) = w
            && ix.settled.is_some_and(|s| *at > s)
        {
            looked = true;
            let leaks: Vec<&Leftover> = found
                .iter()
                .filter(|l| {
                    !matches!(
                        l,
                        Leftover::Process {
                            contained: false,
                            ..
                        }
                    )
                })
                .collect();
            if !leaks.is_empty() {
                v.accuse(Promise::P8, vec![*at], format!("left behind: {leaks:?}"));
            }
        }
    }
    if !looked && !ix.calls.is_empty() {
        v.not_judged.insert(Promise::P8);
    }
}

/// P9: an answer to one scope never shows or changes another's job.
fn p9_scopes(ix: &Index<'_>, v: &mut Verdict) {
    for c in &ix.calls {
        if !c.ok() {
            continue;
        }
        let mut about: Vec<&str> = Vec::new();
        match c.op {
            Op::Stop { run, .. }
            | Op::Remove { run }
            | Op::Keep { run, .. }
            | Op::Output { run, .. } => about.push(run),
            _ => {}
        }
        match c.answer {
            Some((_, Answer::Rows(rows))) => about.extend(rows.iter().map(|r| r.run.as_str())),
            Some((_, Answer::Started { run })) => about.push(run),
            _ => {}
        }
        for run in about {
            if let Some((start, owner)) = ix.started(run)
                && owner != c.scope
            {
                v.accuse(
                    Promise::P9,
                    vec![start, c.sent],
                    format!("scope {} reached {run} of scope {owner}", c.scope),
                );
            }
        }
    }
}

/// P10: a job, its status or the callback it owes is never lost without a caller being told.
fn p10_loss(ix: &Index<'_>, v: &mut Verdict) {
    for run in ix.runs() {
        let Some((start, scope)) = ix.started(run) else {
            continue;
        };
        let accepted = ix.calls.iter().any(|c| {
            matches!(c.answer, Some((_, Answer::Started { run: r })) if r == run && c.scope == scope)
        });
        let exit = ix.seen.iter().find_map(|(at, w)| match w {
            Witness::Exited { run: r, code } if r == run => Some((*at, *code)),
            _ => None,
        });
        // An accepted job stays listed until a removal, with its own status or the one that says it is lost.
        if accepted && !ix.removal_asked(run) {
            match ix.list(scope) {
                None => {
                    v.not_judged.insert(Promise::P10);
                }
                Some((at, rows)) => match rows.iter().find(|r| r.run == run) {
                    None => v.accuse(
                        Promise::P10,
                        vec![start, at],
                        format!("{run} is gone and nothing said so"),
                    ),
                    Some(row) => {
                        if let (Some(code), Some((seen, own))) = (row.ended, exit)
                            && code != own
                            && code != -1
                        {
                            v.accuse(
                                Promise::P10,
                                vec![seen, at],
                                format!("{run} exited {own} and is listed as {code}"),
                            );
                        }
                    }
                },
            }
        }
        // A callback accepted is made once the job has ended.
        for c in &ix.calls {
            let asked = matches!(c.op, Op::Keep { run: r, notify: true } if r == run) && c.ok();
            if !asked || ix.removal_asked(run) {
                continue;
            }
            let called = ix
                .seen
                .iter()
                .any(|(_, w)| matches!(w, Witness::Called { run: r } if r == run));
            match ix.processes(run) {
                Some((at, alive)) if alive.is_empty() && !called => v.accuse(
                    Promise::P10,
                    vec![c.sent, at],
                    format!("{run} ended and the callback it was asked for never came"),
                ),
                Some(_) => {}
                None => {
                    v.not_judged.insert(Promise::P10);
                }
            }
        }
    }
}
