//! Stateright model of the one log in segments: a writer that appends, starts segments and deletes old ones; a
//! reader that looks at one thing at a time while it does; execd restarting; the keeper dying; and a power cut that
//! keeps any subset of what was not synced (nothing of a running job is).
//!
//! Every decision is the real kernel's: the reader's answer is `execd_log::read_log` over what it saw, the writer
//! deletes what `execd_log::retire` says. The model owns the disk, and the order in which the shell looks
//! (`src/lib.rs`, "what the shell owes"): [`Shell::ReadsOn`] breaks it, and must turn a property red. A kernel
//! mutant (`--features mut_x`) turns the first test red.
//! A check that holds is equal content by construction (`execd_log::honest`).
//!
//! **Bounds.** 6 records of 1 or 2 bytes, 2 to a segment, a limit of 3 bytes; one restart of execd, one power
//! cut, one refused look.
//!
//! **The listing** is any set of names holding every one there from its start to its end, and no other than those
//! there at some time in between: all a `readdir` may answer, whatever its order.
//!
//! **Progress** is judged a read at a time, so no bound on the writer is used. For any writer, a read ends at or past
//! where the newest segment it listed begins, and past its end if that was gone: among them the reader that finds all
//! it listed deleted. A read the writer was fair to (the segment holding the newest record at its listing was not
//! deleted before it was opened) ends at or past that record.
//!
//! **Not covered.** A record split over segments, and a line over records (the format is not settled). Damage and a
//! torn write inside a record: the checksum's, which this takes as given. More than one reader: they share nothing.
//! Content other than offsets and lengths.

#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

use execd_log::{Block, Listed, Look, Piece, next_head, read_log, retire};
use stateright::{Checker, Model, Property};

const RECORDS: u8 = 6;
const PER_SEG: usize = 2;
const LIMIT: u64 = 3;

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
        hi: usize,
    },
    /// Listed: open the first segment at or past `from`, and none past `hi`.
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
    /// The power is off: what was not synced is being lost.
    dark: bool,
    cuts: u8,
    restarts: u8,
    refusals: u8,
    /// The client's place in the output. It survives execd.
    pos: u64,
    at: At,
    seen: Vec<Seen>,
    /// Records there and checkable since this read listed: each must be given.
    stable: Vec<(usize, usize)>,
    /// Whether this read was refused a look.
    refused: bool,
    /// The newest name this read's listing answered with.
    newest: Option<usize>,
    /// Whether the newest record there when this read listed has been there to open since.
    fair: bool,
    target: Option<(usize, usize)>,
    broke: Option<&'static str>,
    gapped: bool,
    held: bool,
    outrun: bool,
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
    /// Looks at nothing past the newest segment it listed: those below it were finished before it looked.
    Right,
    /// Goes on to segments made since it listed.
    ReadsOn,
    /// Takes the lowest name listed for the oldest segment.
    TrustsTheListing,
    /// Begins a segment's next slice where the last answer ended.
    SlicesFromTheAnswer,
}

struct Log {
    shell: Shell,
    /// Whether a segment's name says where it ends, so that one that is not there is [`Look::Gone`]. Format 4's names
    /// do not: it is [`Look::Nothing`].
    offsets: bool,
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
        s.stable.retain(|&(seg, _)| seg != old);
        if s.target.is_some_and(|t| t.0 == old) && !s.seen.iter().any(|seen| seen.seg == old) {
            s.fair = false;
        }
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

fn answer(shell: Shell, offsets: bool, s: &mut State) {
    // A segment at a time and a record at a time within it, each call from where the last ended.
    let (mut pieces, mut end, mut refused) = (Vec::new(), s.pos, false);
    'all: for (index, seen) in s.seen.iter().enumerate() {
        let mut head = seen.head;
        for slice in 0..seen.recs.len().max(1) {
            let recs: Vec<Look> = seen.recs.get(slice).copied().into_iter().collect();
            let a = read_log(
                &Listed::Seen(vec![Block {
                    head,
                    recs: recs.clone(),
                }]),
                end,
            );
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
    let mut upto = s.pos;
    for p in &pieces {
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
                        && seg.head
                        && seg
                            .recs
                            .iter()
                            .take_while(|&&r| r)
                            .enumerate()
                            .any(|(i, _)| {
                                let at = offset(number(k, i));
                                at >= from && at < to
                            })
                });
                if there {
                    s.broke = Some("a gap over bytes that are there");
                }
                if !(0..=s.segs.len()).any(|k| offset(number(k, 0)) == to) {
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
    let given = |seg: usize, rec: usize| {
        pieces.iter().any(|p| {
            matches!(*p, Piece::Data { block, rec: r, .. } if s.seen[block].seg == seg && r == rec)
        })
    };
    let owed = |&(seg, rec): &(usize, usize)| {
        let n = number(seg, rec);
        offset(n) + len(n) > s.pos && !given(seg, rec)
    };
    if !refused && s.stable.iter().any(owed) {
        s.broke = Some("a kept byte is not given");
    }
    if s.refused && !refused {
        s.broke = Some("a refused look read as nothing there");
    }
    let past = |(seg, rec): (usize, usize)| {
        let n = number(seg, rec);
        offset(n) + len(n)
    };
    // The ranking, for any writer: every segment below the newest name listed was whole, so the read ends at or
    // past where that one begins, and past its end if it was gone.
    if offsets && !refused {
        // A newest segment that is there with no header (a power cut) says nothing of where it begins.
        let said = |hi: usize| {
            s.segs[hi].head
                || s.seen
                    .iter()
                    .any(|seen| seen.seg == hi && matches!(seen.head, Look::Gone(_)))
        };
        let owed = s.newest.filter(|&hi| said(hi)).map(|hi| {
            let gone = s
                .seen
                .iter()
                .any(|seen| seen.seg == hi && matches!(seen.head, Look::Gone(_)));
            offset(number(hi + usize::from(gone), 0))
        });
        if owed.is_some_and(|to| end < to) {
            s.broke = Some("a read did not get past what its listing showed");
        }
    }
    // With a writer that was fair to it, it ends at or past the newest record there when it listed.
    if s.fair && !refused && s.target.is_some_and(|t| end < past(t)) {
        s.broke = Some("a fair read did not reach what was there when it listed");
    }
    if !s.seen.is_empty()
        && s.seen.iter().all(|seen| matches!(seen.head, Look::Gone(_)))
        && end > s.pos
    {
        s.outrun = true;
    }
    s.pos = end;
    idle(s);
}

fn idle(s: &mut State) {
    s.at = At::Idle;
    s.seen.clear();
    s.stable.clear();
    s.refused = false;
    s.fair = false;
    s.target = None;
    s.newest = None;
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

impl Log {
    fn done(&self, s: &mut State) {
        answer(self.shell, self.offsets, s);
    }

    fn step(&self, s: &mut State, refused: bool) {
        match s.at {
            At::Idle | At::Listing { .. } => {}
            At::Down { lo, hi } => match lo.checked_sub(1).filter(|&k| s.segs[k].named) {
                Some(below) if refused => {
                    s.refused = true;
                    s.seen.push(Seen {
                        seg: below,
                        head: Look::Failed,
                        recs: Vec::new(),
                    });
                    self.done(s);
                }
                Some(below) => s.at = At::Down { lo: below, hi },
                None => s.at = At::Open { from: lo, hi },
            },
            At::Open { from, hi } => {
                let hi_now = match self.shell {
                    Shell::ReadsOn => s.segs.len().saturating_sub(1),
                    _ => hi,
                };
                // By number, the next of the range.
                let cur = from;
                if cur > hi_now {
                    return self.done(s);
                }
                if !refused && !s.segs[cur].named {
                    // Not there: its bytes ended where the next begins, which its number says.
                    s.seen.push(Seen {
                        seg: cur,
                        head: if self.offsets {
                            Look::Gone(offset(number(cur + 1, 0)))
                        } else {
                            Look::Nothing
                        },
                        recs: Vec::new(),
                    });
                    s.at = At::Open { from: cur + 1, hi };
                    return;
                }
                // Opened by name and its header looked at; what it holds stays, whatever is deleted.
                let head = if refused {
                    s.refused = true;
                    Look::Failed
                } else {
                    head(s, cur)
                };
                s.seen.push(Seen {
                    seg: cur,
                    head,
                    recs: Vec::new(),
                });
                match head {
                    Look::Seen(_) => s.at = At::Look { cur, hi },
                    Look::Nothing => s.at = At::Open { from: cur + 1, hi },
                    Look::Gone(_) => unreachable!("a header that was opened"),
                    Look::Failed => self.done(s),
                }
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
                    Look::Nothing | Look::Gone(_) => s.at = At::Open { from: cur + 1, hi },
                    Look::Failed => self.done(s),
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
            dark: false,
            cuts: 0,
            restarts: 0,
            refusals: 0,
            pos: 0,
            at: At::Idle,
            seen: Vec::new(),
            stable: Vec::new(),
            refused: false,
            newest: None,
            fair: false,
            target: None,
            broke: None,
            gapped: false,
            held: false,
            outrun: false,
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
        }
        if s.cuts == 0 && s.written > 0 {
            out.push(Act::PowerOff);
        }
        if s.restarts == 0 && s.at != At::Idle {
            out.push(Act::ExecdRestarts);
        }
        if s.at == At::Idle {
            // A read with nothing to gain changes nothing.
            let more = (0..s.segs.len()).any(|k| {
                s.segs[k].named
                    && (0..s.segs[k].recs.len())
                        .any(|i| offset(number(k, i)) + len(number(k, i)) > s.pos)
            });
            if more {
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
            Act::List => {
                let named = names(&s.segs);
                // Owed: what is there now, from the start of each segment to the first that does not check.
                s.stable = (0..s.segs.len())
                    .filter(|&k| s.segs[k].named && s.segs[k].head)
                    .flat_map(|k| {
                        let good = s.segs[k].recs.iter().take_while(|&&r| r).count();
                        (0..good).map(move |i| (k, i))
                    })
                    .collect();
                s.target = s.stable.last().copied();
                s.fair = true;
                s.at = At::Listing {
                    before: named,
                    ever: named,
                };
            }
            Act::Listed(found) => {
                let named: Vec<usize> = (0..s.segs.len())
                    .filter(|&k| found & (1 << k) != 0)
                    .collect();
                s.newest = named.last().copied();
                match (named.first(), named.last()) {
                    (Some(&lo), Some(&hi)) => {
                        s.at = match self.shell {
                            Shell::TrustsTheListing => At::Open { from: lo, hi },
                            _ => At::Down { lo, hi },
                        }
                    }
                    // Nothing listed: nothing is said.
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
                if let Some(why) = s.broke {
                    eprintln!("broke: {why}");
                }
                s.broke.is_none()
            }),
            // That the model gets where it is meant to.
            Property::sometimes("a gap is told", |_, s: &State| s.gapped),
            // Everything a read listed was deleted before it opened any of it, and it still got further.
            Property::sometimes("all that was listed is gone", |m: &Log, s: &State| {
                !m.offsets || (s.outrun && s.pos > 0)
            }),
            Property::sometimes(
                "a deleted segment is read through its handle",
                |_, s: &State| s.held,
            ),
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

fn holds(offsets: bool) {
    let done = Log {
        shell: Shell::Right,
        offsets,
    }
    .checker()
    .threads(4)
    .spawn_bfs()
    .join();
    println!("states: {}", done.unique_state_count());
    done.assert_properties();
}

#[test]
fn every_state_of_format_4_gives_kept_bytes_at_their_offsets_or_says_the_gap() {
    holds(false);
}

/// With names that say where a segment ends, progress needs nothing of the writer.
#[test]
fn every_state_with_offsets_in_names_also_gets_past_what_was_listed() {
    holds(true);
}

#[test]
fn a_shell_that_begins_a_slice_where_the_answer_ended_is_caught() {
    let done = Log {
        shell: Shell::SlicesFromTheAnswer,
        offsets: false,
    }
    .checker()
    .threads(4)
    .spawn_bfs()
    .join();
    let path = done
        .discovery("what a reader is told is true")
        .expect("a counterexample");
    println!("why: {:?}", path.last_state().broke);
}

/// The two things the shell owes about a listing: what either breaks is told as a gap over bytes that are there.
fn caught(shell: Shell) {
    let done = Log {
        shell,
        offsets: false,
    }
    .checker()
    .threads(4)
    .spawn_bfs()
    .join();
    let path = done
        .discovery("what a reader is told is true")
        .expect("a counterexample");
    let why = path.last_state().broke.unwrap();
    assert!(why == "a gap over bytes that are there", "{why}");
}

#[test]
fn a_shell_that_reads_past_what_it_listed_is_caught() {
    caught(Shell::ReadsOn);
}

#[test]
fn a_shell_that_takes_the_lowest_name_listed_for_the_oldest_is_caught() {
    caught(Shell::TrustsTheListing);
}
