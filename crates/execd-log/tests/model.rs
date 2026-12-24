//! Stateright model of the one log in segments: a writer that appends, starts segments and deletes old ones; a
//! reader that opens one thing at a time while it does; execd restarting; the job ending or its keeper dying; a disk
//! that damages an ended job's newest segment; and a power cut that keeps any subset of what was not synced (nothing
//! of a running job is).
//!
//! Every decision is the real kernel's: which segment a listing leaves it with is `newest_step`, the reader's answer is `execd_log::read_log` over what it saw, a segment fed a
//! record a slice with `next_head`, `list_again` when its newest is gone, and the writer deletes what `retire` says.
//! The model owns the disk and the order in which the shell looks (`src/lib.rs`, "what the shell owes"): each other
//! [`Shell`] breaks one rule of it and must turn a property red. A check that holds is equal content by construction
//! (`execd_log::honest`).
//!
//! **Bounds.** 6 records of 1 or 2 bytes, 2 to a segment, a limit of 3 bytes; one restart of execd, one power cut,
//! one damage, one refused look; a reader lists twice (execd's three) before it says it was outrun.
//!
//! **The listing** is any set of names holding every one there from its start to its end, and no other than those
//! there at some time in between: all a `readdir` may answer, whatever its order.
//!
//! **Not covered.** The mid-line rule (`fragment`, proved and tested alone). Damage and torn writes inside a record of
//! a running job: the checksum's. More than one reader: they share nothing. Content other than offsets and lengths.

#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

use execd_log::{
    Block, Listed, Look, Newest, Piece, Step, list_again, newest_step, next_head, past_hole,
    read_log, retire,
};
use stateright::{Checker, Model, Property};

const RECORDS: u8 = 6;
const PER_SEG: usize = 2;
const LIMIT: u64 = 3;
const LISTINGS: u8 = 2;

/// The length of the `n`th record written.
fn len(n: usize) -> u64 {
    1 + (n % 2) as u64
}

/// The text offset of the `n`th record.
fn offset(n: usize) -> u64 {
    (0..n).map(len).sum()
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Hash)]
struct Seg {
    /// Whether the name is in the directory.
    named: bool,
    /// Whether the header is there.
    head: bool,
    /// The records appended: whether each is there. Content outlives the name, for whoever holds the file.
    recs: Vec<bool>,
}

/// What a reader saw of one segment.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
struct Seen {
    seg: usize,
    head: Look,
    recs: Vec<Look>,
}

#[derive(Clone, Debug, PartialEq, Eq, Hash)]
enum At {
    Idle,
    /// A listing is running: the names there when it began, and every name there at any time since.
    Listing {
        before: u8,
        ever: u8,
    },
    /// Listed: open what is below `lo`, down to the first name that is not there.
    Down {
        lo: usize,
        top: usize,
    },
    /// Looking, from the highest number listed down, for the newest that says something.
    Newest {
        lo: usize,
        at: usize,
        top: usize,
    },
    /// `at` was not there: looking at the newest listed again.
    Hole {
        lo: usize,
        at: usize,
        top: usize,
    },
    /// Open the first segment at or past `from`, and none past `hi`.
    Open {
        from: usize,
        hi: usize,
    },
    /// Looking at `cur`, which it holds open.
    Look {
        cur: usize,
        hi: usize,
    },
}

#[derive(Clone, Debug, PartialEq, Eq, Hash)]
struct State {
    segs: Vec<Seg>,
    written: u8,
    keeper: bool,
    /// The job ended: the end its ledger row saved.
    ended: Option<u64>,
    /// The power is off: what was not synced is being lost.
    dark: bool,
    cuts: u8,
    restarts: u8,
    refusals: u8,
    damages: u8,
    /// The client's place in the output. It survives execd.
    pos: u64,
    at: At,
    seen: Vec<Seen>,
    /// Records there and checkable since this read listed: each must be given.
    stable: Vec<(usize, usize)>,
    /// Whether there was anything past the client's place when this read listed.
    owed: bool,
    /// Whether this read was refused a look.
    refused: bool,
    listings: u8,
    /// The saved end as it was when this read listed.
    saved: Option<u64>,
    /// The newest segment this read holds open, and the records it could be trusted for when opened.
    newest: Option<(usize, usize)>,
    broke: Option<&'static str>,
    /// Whether the writer deleted a segment since this read first listed.
    deleted: bool,
    /// Whether this read's last listing named anything.
    named_any: bool,
    gapped: bool,
    held: bool,
    outrun: bool,
    jumped: bool,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
enum Act {
    Write,
    KeeperDies,
    PowerOff,
    LoseName(usize),
    NameBack(usize),
    LoseHead(usize),
    LoseRecord(usize, usize),
    PowerOn,
    /// The job ends: the keeper has synced everything and the ledger saves the end.
    Ends,
    /// The disk loses a record of an ended job's newest segment.
    Damage,
    ExecdRestarts,
    List,
    /// The listing answers with these names: every one there throughout, and any others that were there at all.
    Listed(u8),
    ListFails,
    Step,
    /// The next look is refused.
    StepFails,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Shell {
    Right,
    /// Goes on to segments made since it listed.
    ReadsOn,
    /// Takes the lowest name listed for the oldest segment.
    TrustsTheListing,
    /// Begins a segment's next slice where the last answer ended.
    SlicesFromTheAnswer,
    /// Opens oldest first and, finding all gone, answers with nothing.
    OldestFirst,
    /// Does not append an ended job's saved end.
    ForgetsTheEnd,
    /// Reads an ended job's saved end after it listed, not before.
    AsksForTheEndLast,
}

struct Log {
    shell: Shell,
}

/// The names in the directory, a bit a segment.
fn names(segs: &[Seg]) -> u8 {
    segs.iter()
        .enumerate()
        .filter(|(_, s)| s.named)
        .fold(0, |mask, (k, _)| mask | 1 << k)
}

/// The number, in writing order, of record `i` of segment `k`.
fn number(k: usize, i: usize) -> usize {
    k * PER_SEG + i
}

/// One step of the writer: make the next segment's name, write its header, or append a record.
fn write(s: &mut State) {
    let n = usize::from(s.written);
    let k = n / PER_SEG;
    if k == s.segs.len() {
        s.segs.push(Seg {
            named: true,
            head: false,
            recs: Vec::new(),
        });
        if let At::Listing { ever, .. } = &mut s.at {
            *ever |= 1 << k;
        }
        return;
    }
    // A header that a power cut lost is not written again: the keeper is gone with it.
    if n % PER_SEG == 0 && !s.segs[k].head {
        s.segs[k].head = true;
        return;
    }
    s.segs[k].recs.push(true);
    s.written += 1;
    let held: Vec<usize> = (0..s.segs.len()).filter(|&k| s.segs[k].named).collect();
    let starts: Vec<u64> = held.iter().map(|&k| offset(number(k, 0))).collect();
    let go = retire(&starts, offset(n + 1), LIMIT, 64);
    for &old in &held[..go] {
        s.segs[old].named = false;
        s.deleted |= s.at != At::Idle;
        s.stable.retain(|&(seg, _)| seg != old);
    }
    // Retention, both sides of it.
    let kept = offset(n + 1) - starts[go];
    let first = (starts.get(go + 1).copied().unwrap_or(offset(n + 1))) - starts[go];
    if kept < LIMIT.min(offset(n + 1)) {
        s.broke = Some("less than the limit is kept");
    } else if kept >= LIMIT + first && go + 1 < starts.len() {
        s.broke = Some("more than the limit and a segment is kept");
    }
}

/// How many of `k`'s records can be trusted: its header, then each to the first that does not check.
fn good(seg: &Seg) -> usize {
    if seg.head {
        seg.recs.iter().take_while(|&&r| r).count()
    } else {
        0
    }
}

/// What the kernel makes of what was seen: a segment at a time and a record at a time within it, each call from where
/// the last ended.
fn reading(shell: Shell, s: &mut State, outrun: bool) {
    let (mut pieces, mut end, mut refused) = (Vec::new(), s.pos, false);
    if outrun {
        let a = read_log(&Listed::Outrun, s.pos);
        (pieces, end, refused) = (a.pieces, a.end, a.refused);
        s.outrun = true;
        if !refused {
            s.broke = Some("an empty answer that looks like nothing new");
        }
        // With nothing deleted the next read finds the same, and the one after: never an answer. (A listing that
        // names nothing is a client's cursor into a log that is gone: the job's end answers it.)
        if s.named_any && !s.deleted {
            s.broke = Some("told it was outrun with nothing deleted");
        }
    }
    let ended = match shell {
        Shell::ForgetsTheEnd => None,
        Shell::AsksForTheEndLast => s.ended,
        _ => s.saved,
    };
    let saved = ended.map(|at| Seen {
        seg: usize::MAX,
        head: Look::Gone(at),
        recs: Vec::new(),
    });
    let all = s.seen.iter().chain(saved.iter().filter(|_| !outrun));
    'all: for (index, seen) in all.enumerate() {
        let mut head = seen.head;
        for slice in 0..seen.recs.len().max(1) {
            let recs: Vec<Look> = seen.recs.get(slice).copied().into_iter().collect();
            let block = Block {
                head,
                recs: recs.clone(),
            };
            let a = read_log(&Listed::Seen(vec![block]), end);
            pieces.extend(a.pieces.into_iter().map(|p| match p {
                Piece::Data { off, len, .. } => Piece::Data {
                    block: index,
                    rec: slice,
                    off,
                    len,
                },
                gap => gap,
            }));
            end = a.end;
            refused = a.refused;
            if refused {
                break 'all;
            }
            let Look::Seen(at) = head else { break };
            head = match shell {
                Shell::SlicesFromTheAnswer => Look::Seen(end),
                _ => next_head(at, &recs),
            };
            if head == Look::Nothing {
                break;
            }
        }
    }
    judge(s, &pieces, end, refused);
    s.pos = end;
    idle(s);
}

fn judge(s: &mut State, pieces: &[Piece], end: u64, refused: bool) {
    let mut upto = s.pos;
    for p in pieces {
        let (from, to) = match *p {
            Piece::Data {
                block,
                rec,
                off,
                len: n,
            } => {
                let at = number(s.seen[block].seg, rec);
                if off < offset(at) || off + n != offset(at) + len(at) {
                    s.broke = Some("bytes given that are not those written there");
                }
                (off, off + n)
            }
            Piece::Gap { from, to } => {
                s.gapped = true;
                // Also of what was written since the read listed: the client moves past a gap for good.
                let there = s.segs.iter().enumerate().any(|(k, seg)| {
                    seg.named
                        && (0..good(seg)).any(|i| {
                            let at = offset(number(k, i));
                            at >= from && at < to
                        })
                });
                if there {
                    s.broke = Some("a gap over bytes that are there");
                }
                if !(0..=s.segs.len()).any(|k| offset(number(k, 0)) == to) && s.ended != Some(to) {
                    s.broke = Some("a gap that is not of the exact size");
                }
                (from, to)
            }
        };
        if from != upto {
            s.broke = Some("bytes skipped with nothing said");
        }
        upto = to;
    }
    if upto != end {
        s.broke = Some("bytes skipped with nothing said");
    }
    if s.refused && !refused {
        s.broke = Some("a refused look read as nothing there");
    }
    if refused {
        return;
    }
    let given = |seg: usize, rec: usize| {
        pieces.iter().any(|p| {
            matches!(*p, Piece::Data { block, rec: r, .. } if s.seen[block].seg == seg && r == rec)
        })
    };
    let past = |(seg, rec): (usize, usize)| {
        let n = number(seg, rec);
        offset(n) + len(n)
    };
    if s.stable
        .iter()
        .any(|&(k, i)| past((k, i)) > s.pos && !given(k, i))
    {
        s.broke = Some("a kept byte is not given");
    }
    if s.owed && pieces.is_empty() {
        s.broke = Some("an empty answer that looks like nothing new");
    }
    // The ranking, for any writer: a read that opened its newest ends at or past where that begins, and past all it
    // could be trusted for then.
    if let Some((hi, good)) = s.newest {
        let reach = if good == 0 {
            offset(number(hi, 0))
        } else {
            past((hi, good - 1))
        };
        if end < reach {
            s.broke = Some("a read did not get past the newest it opened");
        }
    }
    let owes = if s.newest.is_some() { s.saved } else { None };
    if owes.is_some_and(|saved| end < saved) {
        s.broke = Some("an ended job's output ends short with nothing said");
    }
}

fn idle(s: &mut State) {
    s.at = At::Idle;
    s.seen.clear();
    s.stable.clear();
    s.owed = false;
    s.refused = false;
    s.listings = 0;
    s.deleted = false;
    s.named_any = false;
    s.newest = None;
    s.saved = None;
}

/// What a look at the header of `k` answers.
fn head(s: &State, k: usize) -> Look {
    if s.segs[k].head {
        Look::Seen(offset(number(k, 0)))
    } else {
        Look::Nothing
    }
}

fn record(s: &State, k: usize, i: usize) -> Look {
    match s.segs[k].recs.get(i) {
        Some(true) => Look::Seen(len(number(k, i))),
        _ => Look::Nothing,
    }
}

/// What a look for the newest that says something finds at `k`.
fn newest(s: &State, k: usize, refused: bool) -> Newest {
    if refused {
        Newest::Failed
    } else if !s.segs[k].named {
        Newest::Absent
    } else if s.segs[k].head {
        Newest::Says
    } else {
        Newest::Silent
    }
}

/// Start a listing, and note what it owes.
fn list(s: &mut State) {
    s.saved = s.ended;
    let named = names(&s.segs);
    s.stable = (0..s.segs.len())
        .filter(|&k| s.segs[k].named)
        .flat_map(|k| (0..good(&s.segs[k])).map(move |i| (k, i)))
        .collect();
    s.owed = s.stable.iter().any(|&(k, i)| {
        let n = number(k, i);
        offset(n) + len(n) > s.pos
    });
    s.listings += 1;
    s.at = At::Listing {
        before: named,
        ever: named,
    };
}

impl Log {
    /// The newest listed is not there.
    fn missing(&self, s: &mut State) {
        if self.shell == Shell::OldestFirst {
            return reading(self.shell, s, false);
        }
        if list_again(s.listings, LISTINGS) {
            list(s);
        } else {
            reading(self.shell, s, true);
        }
    }

    fn looked_failed(&self, s: &mut State, seg: usize) {
        s.refused = true;
        s.seen.push(Seen {
            seg,
            head: Look::Failed,
            recs: Vec::new(),
        });
        reading(self.shell, s, false);
    }

    fn go(&self, s: &mut State, step: Step, lo: usize, at: usize, top: usize, refused: bool) {
        match step {
            Step::Take if refused => self.looked_failed(s, at),
            Step::Take => {
                s.newest = Some((at, good(&s.segs[at])));
                s.at = At::Open { from: lo, hi: top };
            }
            Step::Below => {
                s.at = At::Newest {
                    lo,
                    at: at - 1,
                    top,
                }
            }
            Step::AskTop => s.at = At::Hole { lo, at, top },
            Step::ListAgain => self.missing(s),
            Step::Nothing => s.at = At::Open { from: lo, hi: top },
        }
    }

    fn step(&self, s: &mut State, refused: bool) {
        match s.at {
            At::Idle | At::Listing { .. } => {}
            At::Down { lo, top } => match lo.checked_sub(1).filter(|&k| s.segs[k].named) {
                Some(below) if refused => self.looked_failed(s, below),
                Some(below) => s.at = At::Down { lo: below, top },
                None => s.at = At::Newest { lo, at: top, top },
            },
            At::Newest { lo, at, top } => {
                let seen = newest(s, at, refused);
                let step = newest_step(at as u64, lo as u64, top as u64, seen);
                self.go(s, step, lo, at, top, refused);
            }
            At::Hole { lo, at, top } => {
                let step = past_hole(at as u64, lo as u64, newest(s, top, refused));
                self.go(s, step, lo, at, top, false);
            }
            At::Open { from, hi } => {
                let hi_now = match self.shell {
                    Shell::ReadsOn => s.segs.len().saturating_sub(1),
                    _ => hi,
                };
                // By number, the next of the range. The newest is already open.
                let cur = from;
                if cur > hi_now {
                    return reading(self.shell, s, false);
                }
                let open = s.newest.is_some_and(|n| n.0 == cur);
                let head = if open {
                    head(s, cur)
                } else if refused {
                    return self.looked_failed(s, cur);
                } else if s.segs[cur].named {
                    head(s, cur)
                } else {
                    Look::Nothing
                };
                s.seen.push(Seen {
                    seg: cur,
                    head,
                    recs: Vec::new(),
                });
                s.at = match head {
                    Look::Seen(_) => At::Look { cur, hi },
                    _ => At::Open { from: cur + 1, hi },
                };
            }
            At::Look { cur, hi } => {
                if !s.segs[cur].named {
                    s.held = true;
                }
                let i = s.seen.last().unwrap().recs.len();
                let look = if refused {
                    s.refused = true;
                    Look::Failed
                } else {
                    record(s, cur, i)
                };
                s.seen.last_mut().unwrap().recs.push(look);
                // The first that does not check, or is refused, ends what is looked at of this segment.
                match look {
                    Look::Seen(_) => {}
                    Look::Failed => reading(self.shell, s, false),
                    _ => s.at = At::Open { from: cur + 1, hi },
                }
            }
        }
    }
}

impl Model for Log {
    type State = State;
    type Action = Act;

    fn init_states(&self) -> Vec<State> {
        vec![State {
            segs: Vec::new(),
            written: 0,
            keeper: true,
            ended: None,
            dark: false,
            cuts: 0,
            restarts: 0,
            refusals: 0,
            damages: 0,
            pos: 0,
            at: At::Idle,
            seen: Vec::new(),
            stable: Vec::new(),
            owed: false,
            refused: false,
            listings: 0,
            newest: None,
            saved: None,
            broke: None,
            deleted: false,
            named_any: false,
            gapped: false,
            held: false,
            outrun: false,
            jumped: false,
        }]
    }

    fn actions(&self, s: &State, out: &mut Vec<Act>) {
        if s.broke.is_some() {
            return;
        }
        if s.dark {
            for (k, seg) in s.segs.iter().enumerate() {
                out.push(if seg.named {
                    Act::LoseName(k)
                } else {
                    Act::NameBack(k)
                });
                if seg.head {
                    out.push(Act::LoseHead(k));
                }
                out.extend(
                    (0..seg.recs.len())
                        .filter(|&i| seg.recs[i])
                        .map(|i| Act::LoseRecord(k, i)),
                );
            }
            out.push(Act::PowerOn);
            return;
        }
        if s.keeper && s.written < RECORDS {
            out.push(Act::Write);
        }
        if s.keeper {
            out.push(Act::KeeperDies);
            if s.written > 0 {
                out.push(Act::Ends);
            }
        }
        // What an ended job wrote is synced before its row says ended.
        if s.cuts == 0 && s.written > 0 && s.ended.is_none() {
            out.push(Act::PowerOff);
        }
        if s.restarts == 0 && s.at != At::Idle {
            out.push(Act::ExecdRestarts);
        }
        if s.at == At::Idle {
            if s.ended.is_some() && s.damages == 0 {
                out.push(Act::Damage);
            }
            // A read with nothing to gain changes nothing.
            let more = s.ended.is_some_and(|end| end > s.pos)
                || (0..s.segs.len()).any(|k| {
                    s.segs[k].named
                        && (0..s.segs[k].recs.len())
                            .any(|i| offset(number(k, i)) + len(number(k, i)) > s.pos)
                });
            if more && names(&s.segs) != 0 {
                out.push(Act::List);
                if s.refusals == 0 {
                    out.push(Act::ListFails);
                }
            }
        } else if let At::Listing { before, ever } = s.at {
            let must = before & names(&s.segs);
            out.extend(
                (0..=ever)
                    .filter(|m| m & must == must && m & !ever == 0)
                    .map(Act::Listed),
            );
        } else {
            out.push(Act::Step);
            if s.refusals == 0 {
                out.push(Act::StepFails);
            }
        }
    }

    fn next_state(&self, s: &State, act: Act) -> Option<State> {
        let mut s = s.clone();
        match act {
            Act::Write => write(&mut s),
            Act::KeeperDies => s.keeper = false,
            Act::Ends => {
                s.keeper = false;
                s.ended = Some(offset(usize::from(s.written)));
            }
            Act::Damage => {
                s.damages += 1;
                let newest = s.segs.iter_mut().rev().find(|g| !g.recs.is_empty())?;
                *newest.recs.last_mut()? = false;
            }
            Act::PowerOff => {
                s.dark = true;
                s.cuts += 1;
                s.keeper = false;
                idle(&mut s);
            }
            Act::LoseName(k) => s.segs[k].named = false,
            Act::NameBack(k) => s.segs[k].named = true,
            Act::LoseHead(k) => s.segs[k].head = false,
            Act::LoseRecord(k, i) => s.segs[k].recs[i] = false,
            Act::PowerOn => s.dark = false,
            Act::ExecdRestarts => {
                s.restarts += 1;
                idle(&mut s);
            }
            Act::List => list(&mut s),
            Act::Listed(found) => {
                let named: Vec<usize> = (0..s.segs.len())
                    .filter(|&k| found & (1 << k) != 0)
                    .collect();
                match (named.first(), named.last()) {
                    (Some(&lo), Some(&top)) => {
                        s.named_any = true;
                        s.at = match self.shell {
                            Shell::TrustsTheListing => At::Newest { lo, at: top, top },
                            _ => At::Down { lo, top },
                        };
                    }
                    // Nothing listed. A client past the start knows there is output: the newest was missed.
                    _ if s.pos > 0 => {
                        s.named_any = false;
                        self.missing(&mut s);
                    }
                    _ => idle(&mut s),
                }
            }
            Act::ListFails => {
                s.refusals += 1;
                let a = read_log(&Listed::Failed, s.pos);
                if !a.refused || !a.pieces.is_empty() || a.end != s.pos {
                    s.broke = Some("a refused look read as nothing there");
                }
            }
            Act::Step => self.step(&mut s, false),
            Act::StepFails => {
                s.refusals += 1;
                self.step(&mut s, true);
            }
        }
        Some(s)
    }

    fn properties(&self) -> Vec<Property<Self>> {
        vec![
            Property::always("what a reader is told is true", |_, s: &State| {
                s.broke.is_none()
            }),
            // That the model gets where it is meant to.
            Property::sometimes("a gap is told", |_, s: &State| s.gapped),
            Property::sometimes(
                "a deleted segment is read through its handle",
                |_, s: &State| s.held,
            ),
            Property::sometimes("a reader is told it was outrun", |m: &Log, s: &State| {
                m.shell != Shell::Right || s.outrun
            }),
            Property::sometimes(
                "a reader catches up behind a finished writer",
                |_, s: &State| {
                    usize::from(s.written) == usize::from(RECORDS)
                        && s.pos == offset(usize::from(RECORDS))
                },
            ),
        ]
    }
}

#[test]
fn every_state_gives_kept_bytes_at_their_offsets_or_says_the_gap() {
    let done = Log {
        shell: Shell::Right,
    }
    .checker()
    .threads(4)
    .spawn_bfs()
    .join();
    println!("states: {}", done.unique_state_count());
    done.assert_properties();
}

fn caught(shell: Shell, as_one_of: &[&str]) {
    let done = Log { shell }.checker().threads(4).spawn_bfs().join();
    let path = done
        .discovery("what a reader is told is true")
        .expect("a counterexample");
    let why = path.last_state().broke.unwrap();
    assert!(as_one_of.contains(&why), "{why}");
}

#[test]
fn a_shell_that_reads_past_what_it_listed_is_caught() {
    caught(Shell::ReadsOn, &["a gap over bytes that are there"]);
}

#[test]
fn a_shell_that_takes_the_lowest_name_listed_for_the_oldest_is_caught() {
    caught(
        Shell::TrustsTheListing,
        &[
            "a gap over bytes that are there",
            "an empty answer that looks like nothing new",
        ],
    );
}

#[test]
fn a_shell_that_begins_a_slice_where_the_answer_ended_is_caught() {
    caught(
        Shell::SlicesFromTheAnswer,
        &[
            "bytes given that are not those written there",
            "a kept byte is not given",
            "a read did not get past the newest it opened",
            "a gap over bytes that are there",
        ],
    );
}

#[test]
fn a_shell_that_answers_nothing_when_outrun_is_caught() {
    caught(
        Shell::OldestFirst,
        &["an empty answer that looks like nothing new"],
    );
}

#[test]
fn a_shell_that_forgets_an_ended_jobs_saved_end_is_caught() {
    caught(
        Shell::ForgetsTheEnd,
        &["an ended job's output ends short with nothing said"],
    );
}

#[test]
fn a_shell_that_asks_for_the_saved_end_after_listing_is_caught() {
    caught(
        Shell::AsksForTheEndLast,
        &["a gap over bytes that are there"],
    );
}
